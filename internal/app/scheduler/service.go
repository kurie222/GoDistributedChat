package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/kurie222/GoDistributedChat/internal/app/auth"
	"github.com/kurie222/GoDistributedChat/internal/config"
	redisInfra "github.com/kurie222/GoDistributedChat/internal/infra/redis"
)

type NodeLoad struct {
	NodeID      string  `json:"node_id"`
	Connections int64   `json:"connections"`
	TPS         float64 `json:"tps"`
	QueueDepth  int64   `json:"queue_depth"`
	CPUPercent  float64 `json:"cpu_percent"`
	MemMB       float64 `json:"mem_mb"`
	Score       float64 `json:"score"`
}

type Service struct {
	cfg     config.SchedulerConfig
	auth    *auth.Service
	redis   *redisInfra.Client
	client  *http.Client
	mu      sync.RWMutex
	nodeMap map[string]NodeLoad
}

func NewService(cfg config.SchedulerConfig, authSvc *auth.Service, redisClient *redisInfra.Client) *Service {
	return &Service{
		cfg:     cfg,
		auth:    authSvc,
		redis:   redisClient,
		client:  &http.Client{Timeout: 3 * time.Second},
		nodeMap: make(map[string]NodeLoad),
	}
}

func (s *Service) RegisterRoutes(r *gin.Engine) {
	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})
	r.POST("/register", s.handleRegister)
	r.POST("/login", s.handleLogin)
	r.POST("/logout", s.handleLogout)
	r.GET("/nodes/load", s.handleNodeLoad)
}

func (s *Service) StartCollector(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(s.cfg.LoadIntervalSec) * time.Second)
	defer ticker.Stop()
	s.collectOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.collectOnce(ctx)
		}
	}
}

func (s *Service) handleRegister(c *gin.Context) {
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
		return
	}
	userID, err := s.auth.Register(req.Username, req.Password)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"user_id": userID})
}

func (s *Service) handleLogin(c *gin.Context) {
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
		return
	}
	userID, token, err := s.auth.Login(req.Username, req.Password)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		return
	}
	nodeID, baseURL, err := s.chooseNode()
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
		return
	}
	wsEndpoint := toWSEndpoint(baseURL, s.cfg.WSPath)
	c.JSON(http.StatusOK, gin.H{
		"user_id":     userID,
		"token":       token,
		"node_id":     nodeID,
		"ws_endpoint": wsEndpoint,
	})
}

func (s *Service) handleLogout(c *gin.Context) {
	var req struct {
		UserID int    `json:"user_id"`
		Token  string `json:"token"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
		return
	}
	if err := s.auth.Logout(req.UserID, req.Token); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Service) handleNodeLoad(c *gin.Context) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rows := make([]NodeLoad, 0, len(s.nodeMap))
	for _, load := range s.nodeMap {
		rows = append(rows, load)
	}
	c.JSON(http.StatusOK, rows)
}

func (s *Service) chooseNode() (string, string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.cfg.Nodes) == 0 {
		return "", "", errors.New("no chat nodes configured")
	}
	if len(s.nodeMap) == 0 {
		for nodeID, baseURL := range s.cfg.Nodes {
			return nodeID, baseURL, nil
		}
	}
	bestScore := math.MaxFloat64
	var bestNode string
	for nodeID, load := range s.nodeMap {
		if load.Score < bestScore {
			bestScore = load.Score
			bestNode = nodeID
		}
	}
	if bestNode == "" {
		return "", "", errors.New("no alive node")
	}
	return bestNode, s.cfg.Nodes[bestNode], nil
}

func (s *Service) collectOnce(ctx context.Context) {
	type raw struct {
		nodeID      string
		baseURL     string
		connections int64
		tps         float64
		queueDepth  int64
		cpu         float64
		mem         float64
		ok          bool
	}
	rows := make([]raw, 0, len(s.cfg.Nodes))
	for nodeID, baseURL := range s.cfg.Nodes {
		url := strings.TrimRight(baseURL, "/") + "/internal/load"
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		resp, err := s.client.Do(req)
		if err != nil {
			rows = append(rows, raw{nodeID: nodeID, baseURL: baseURL})
			continue
		}
		var nodeLoad NodeLoad
		if err := json.NewDecoder(resp.Body).Decode(&nodeLoad); err != nil {
			_ = resp.Body.Close()
			rows = append(rows, raw{nodeID: nodeID, baseURL: baseURL})
			continue
		}
		_ = resp.Body.Close()
		rows = append(rows, raw{
			nodeID:      nodeID,
			baseURL:     baseURL,
			connections: nodeLoad.Connections,
			tps:         nodeLoad.TPS,
			queueDepth:  nodeLoad.QueueDepth,
			cpu:         nodeLoad.CPUPercent,
			mem:         nodeLoad.MemMB,
			ok:          true,
		})
	}

	var maxConn int64
	var maxTPS float64
	var maxQueue int64
	var maxCPU float64
	for _, row := range rows {
		if !row.ok {
			continue
		}
		if row.connections > maxConn {
			maxConn = row.connections
		}
		if row.tps > maxTPS {
			maxTPS = row.tps
		}
		if row.queueDepth > maxQueue {
			maxQueue = row.queueDepth
		}
		if row.cpu > maxCPU {
			maxCPU = row.cpu
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	next := make(map[string]NodeLoad, len(rows))
	for _, row := range rows {
		if !row.ok {
			continue
		}
		connNorm := normalizeInt64(row.connections, maxConn)
		tpsNorm := normalizeFloat(row.tps, maxTPS)
		queueNorm := normalizeInt64(row.queueDepth, maxQueue)
		cpuNorm := normalizeFloat(row.cpu, maxCPU)
		score := s.cfg.Weights.Connection*connNorm +
			s.cfg.Weights.TPS*tpsNorm +
			s.cfg.Weights.Queue*queueNorm +
			s.cfg.Weights.CPU*cpuNorm
		load := NodeLoad{
			NodeID:      row.nodeID,
			Connections: row.connections,
			TPS:         row.tps,
			QueueDepth:  row.queueDepth,
			CPUPercent:  row.cpu,
			MemMB:       row.mem,
			Score:       score,
		}
		next[row.nodeID] = load
		_ = s.redis.SetNodeLoad(ctx, row.nodeID, score, row.tps, row.connections)
	}
	s.nodeMap = next
}

func normalizeInt64(v, max int64) float64 {
	if max <= 0 {
		return 0
	}
	return float64(v) / float64(max)
}

func normalizeFloat(v, max float64) float64 {
	if max <= 0 {
		return 0
	}
	return v / max
}

func toWSEndpoint(httpBase, wsPath string) string {
	trimmed := strings.TrimRight(httpBase, "/")
	if strings.HasPrefix(trimmed, "https://") {
		return "wss://" + strings.TrimPrefix(trimmed, "https://") + wsPath
	}
	return "ws://" + strings.TrimPrefix(trimmed, "http://") + wsPath
}
