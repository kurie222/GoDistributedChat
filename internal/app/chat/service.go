package chat

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/kurie222/GoDistributedChat/internal/app/auth"
	"github.com/kurie222/GoDistributedChat/internal/infra/rabbitmq"
	redisInfra "github.com/kurie222/GoDistributedChat/internal/infra/redis"
	"github.com/kurie222/GoDistributedChat/internal/pkg/snowflake"
	publicModel "github.com/kurie222/GoDistributedChat/internal/public/model"
	"gorm.io/gorm"
)

type ChatEvent struct {
	EventType string         `json:"event_type"`
	MsgID     string         `json:"msg_id"`
	TraceID   string         `json:"trace_id"`
	FromUser  int            `json:"from_user"`
	ToUser    *int           `json:"to_user,omitempty"`
	GroupID   *int           `json:"group_id,omitempty"`
	Payload   map[string]any `json:"payload"`
	CreatedAt int64          `json:"created_at"`
	Ack       bool           `json:"ack,omitempty"`
	Error     string         `json:"error,omitempty"`
}

type LoadSnapshot struct {
	NodeID      string  `json:"node_id"`
	Connections int64   `json:"connections"`
	TPS         float64 `json:"tps"`
	QueueDepth  int64   `json:"queue_depth"`
	CPUPercent  float64 `json:"cpu_percent"`
	MemMB       float64 `json:"mem_mb"`
}

type forwardRequest struct {
	Event      ChatEvent `json:"event"`
	Recipients []int     `json:"recipients,omitempty"`
}

type session struct {
	conn *websocket.Conn
	send chan ChatEvent
}

type Service struct {
	nodeID      string
	wsPath      string
	internalKey string
	peers       map[string]string
	auth        *auth.Service
	db          *gorm.DB
	redis       *redisInfra.Client
	rabbit      *rabbitmq.Client
	idgen       *snowflake.Generator
	upgrader    websocket.Upgrader

	sessions map[int]*session
	mu       sync.RWMutex

	connections atomic.Int64
	incoming    atomic.Int64
	outgoing    atomic.Int64
	queueDepth  atomic.Int64

	snapshotMu sync.Mutex
	lastIn     int64
	lastAt     time.Time

	groupLoadLocks sync.Map // map[int]*sync.Mutex
}

func NewService(
	nodeID, wsPath, internalKey string,
	peers map[string]string,
	authSvc *auth.Service,
	db *gorm.DB,
	redisClient *redisInfra.Client,
	rabbitClient *rabbitmq.Client,
	idgen *snowflake.Generator,
) *Service {
	return &Service{
		nodeID:      nodeID,
		wsPath:      wsPath,
		internalKey: internalKey,
		peers:       peers,
		auth:        authSvc,
		db:          db,
		redis:       redisClient,
		rabbit:      rabbitClient,
		idgen:       idgen,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(_ *http.Request) bool { return true },
		},
		sessions: make(map[int]*session),
		lastAt:   time.Now(),
	}
}

func (s *Service) RegisterRoutes(r *gin.Engine) {
	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true, "node_id": s.nodeID})
	})
	r.GET("/internal/load", s.handleLoad)
	r.POST("/internal/forward", s.handleForward)
	r.POST("/internal/group_fanout", s.handleGroupFanout)
	r.GET(s.wsPath, s.handleWS)
}

func (s *Service) handleWS(c *gin.Context) {
	userID, err := strconv.Atoi(c.Query("user_id"))
	if err != nil || userID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user_id"})
		return
	}
	token := c.Query("token")
	if token == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "missing token"})
		return
	}
	if err := s.auth.ValidateToken(userID, token); err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}
	conn, err := s.upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}

	sess := &session{
		conn: conn,
		send: make(chan ChatEvent, 128),
	}
	s.mu.Lock()
	s.sessions[userID] = sess
	s.mu.Unlock()
	s.connections.Add(1)
	_ = s.redis.SetUserRoute(c.Request.Context(), userID, s.nodeID, 24*time.Hour)

	go s.writePump(userID, sess)
	s.readPump(userID, sess)
}

func (s *Service) readPump(userID int, sess *session) {
	defer func() {
		s.mu.Lock()
		delete(s.sessions, userID)
		s.mu.Unlock()
		s.connections.Add(-1)
		close(sess.send)
		_ = sess.conn.Close()
		_ = s.redis.ClearUserRoute(context.Background(), userID)
	}()

	for {
		var event ChatEvent
		if err := sess.conn.ReadJSON(&event); err != nil {
			return
		}
		s.incoming.Add(1)
		if event.MsgID == "" {
			event.MsgID = s.idgen.NextString()
		}
		if event.TraceID == "" {
			event.TraceID = event.MsgID
		}
		if event.CreatedAt == 0 {
			event.CreatedAt = time.Now().UnixMilli()
		}
		event.FromUser = userID

		switch event.EventType {
		case "single_message":
			s.handleSingleMessage(context.Background(), event)
		case "group_message":
			s.handleGroupMessage(context.Background(), event)
		case "ack":
		default:
			_ = s.enqueue(userID, ChatEvent{
				EventType: "ack",
				MsgID:     event.MsgID,
				Ack:       false,
				Error:     "unknown event type",
			})
			continue
		}

		_ = s.enqueue(userID, ChatEvent{
			EventType: "ack",
			MsgID:     event.MsgID,
			Ack:       true,
		})
	}
}

func (s *Service) writePump(_ int, sess *session) {
	for event := range sess.send {
		s.queueDepth.Add(-1)
		if err := sess.conn.WriteJSON(event); err != nil {
			return
		}
		s.outgoing.Add(1)
	}
}

func (s *Service) handleSingleMessage(ctx context.Context, event ChatEvent) {
	if event.ToUser == nil {
		return
	}
	_ = s.publishPersist(ctx, event, []int{*event.ToUser})

	toUserID := *event.ToUser
	if s.enqueue(toUserID, event) == nil {
		return
	}
	targetNode, err := s.redis.GetUserRoute(ctx, toUserID)
	if err != nil || targetNode == "" || targetNode == s.nodeID {
		return
	}
	_ = s.forwardToNode(ctx, targetNode, "/internal/forward", forwardRequest{
		Event: event,
	})
}

func (s *Service) handleGroupMessage(ctx context.Context, event ChatEvent) {
	if event.GroupID == nil {
		return
	}
	memberIDs, err := s.getGroupMembers(ctx, *event.GroupID)
	if err != nil || len(memberIDs) == 0 {
		return
	}

	fromUserInGroup := false
	recipients := make([]int, 0, len(memberIDs))
	nodeToUsers := make(map[string][]int)
	for _, memberID := range memberIDs {
		if memberID == event.FromUser {
			fromUserInGroup = true
			continue
		}
		recipients = append(recipients, memberID)
		nodeID, err := s.redis.GetUserRoute(ctx, memberID)
		if err != nil || nodeID == "" {
			continue
		}
		nodeToUsers[nodeID] = append(nodeToUsers[nodeID], memberID)
	}
	if !fromUserInGroup {
		return
	}
	_ = s.publishPersist(ctx, event, recipients)

	for nodeID, userIDs := range nodeToUsers {
		if nodeID == s.nodeID {
			for _, userID := range userIDs {
				_ = s.enqueue(userID, event)
			}
			continue
		}
		_ = s.forwardToNode(ctx, nodeID, "/internal/group_fanout", forwardRequest{
			Event:      event,
			Recipients: userIDs,
		})
	}
}

func (s *Service) getGroupMembers(ctx context.Context, groupID int) ([]int, error) {
	memberIDs, err := s.redis.GetGroupMembers(ctx, groupID)
	if err == nil && len(memberIDs) > 0 {
		return memberIDs, nil
	}

	lock := s.getGroupLoadLock(groupID)
	lock.Lock()
	defer lock.Unlock()

	// Double-check after acquiring lock to avoid cache stampede.
	memberIDs, err = s.redis.GetGroupMembers(ctx, groupID)
	if err == nil && len(memberIDs) > 0 {
		return memberIDs, nil
	}

	var members []publicModel.GroupUser
	if err := s.db.Select("user_id").Where("group_id = ?", groupID).Find(&members).Error; err != nil {
		return nil, err
	}
	memberIDs = make([]int, 0, len(members))
	for _, member := range members {
		memberIDs = append(memberIDs, member.UserID)
	}
	if len(memberIDs) > 0 {
		_ = s.redis.SetGroupMembers(ctx, groupID, memberIDs)
	}
	return memberIDs, nil
}

func (s *Service) getGroupLoadLock(groupID int) *sync.Mutex {
	lock, _ := s.groupLoadLocks.LoadOrStore(groupID, &sync.Mutex{})
	return lock.(*sync.Mutex)
}

func (s *Service) publishPersist(ctx context.Context, event ChatEvent, recipients []int) error {
	if s.rabbit == nil {
		return nil
	}
	payload, _ := jsonString(event.Payload)
	return s.rabbit.PublishPersistEvent(ctx, rabbitmq.PersistEvent{
		MsgID:      event.MsgID,
		EventType:  event.EventType,
		TraceID:    event.TraceID,
		FromUserID: event.FromUser,
		ToUserID:   event.ToUser,
		GroupID:    event.GroupID,
		Payload:    payload,
		CreatedAt:  event.CreatedAt,
		Recipients: recipients,
	})
}

func (s *Service) forwardToNode(ctx context.Context, nodeID, path string, req forwardRequest) error {
	baseURL, ok := s.peers[nodeID]
	if !ok {
		return errors.New("target node not configured in peers")
	}
	fullURL := strings.TrimRight(baseURL, "/") + path
	return postJSON(ctx, fullURL, req, map[string]string{
		"X-Internal-Key": s.internalKey,
	})
}

func (s *Service) handleForward(c *gin.Context) {
	if c.GetHeader("X-Internal-Key") != s.internalKey {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid internal key"})
		return
	}
	var req forwardRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
		return
	}
	if req.Event.ToUser == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "missing to_user"})
		return
	}
	if err := s.enqueue(*req.Event.ToUser, req.Event); err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Service) handleGroupFanout(c *gin.Context) {
	if c.GetHeader("X-Internal-Key") != s.internalKey {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid internal key"})
		return
	}
	var req forwardRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
		return
	}
	for _, userID := range req.Recipients {
		_ = s.enqueue(userID, req.Event)
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Service) enqueue(userID int, event ChatEvent) error {
	s.mu.RLock()
	sess, ok := s.sessions[userID]
	s.mu.RUnlock()
	if !ok {
		return errors.New("user is not connected to this node")
	}
	select {
	case sess.send <- event:
		s.queueDepth.Add(1)
		return nil
	default:
		return errors.New("user outbound queue is full")
	}
}

func (s *Service) handleLoad(c *gin.Context) {
	c.JSON(http.StatusOK, s.snapshot())
}

func (s *Service) snapshot() LoadSnapshot {
	now := time.Now()
	totalIn := s.incoming.Load()

	s.snapshotMu.Lock()
	deltaIn := totalIn - s.lastIn
	elapsed := now.Sub(s.lastAt).Seconds()
	s.lastIn = totalIn
	s.lastAt = now
	s.snapshotMu.Unlock()

	tps := 0.0
	if elapsed > 0 {
		tps = float64(deltaIn) / elapsed
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	return LoadSnapshot{
		NodeID:      s.nodeID,
		Connections: s.connections.Load(),
		TPS:         tps,
		QueueDepth:  s.queueDepth.Load(),
		CPUPercent:  0,
		MemMB:       float64(mem.Alloc) / 1024.0 / 1024.0,
	}
}
