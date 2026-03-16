package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

type registerReq struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type loginReq struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type loginResp struct {
	UserID     int    `json:"user_id"`
	Token      string `json:"token"`
	NodeID     string `json:"node_id"`
	WSEndpoint string `json:"ws_endpoint"`
	Error      string `json:"error"`
}

type chatEvent struct {
	EventType string         `json:"event_type"`
	MsgID     string         `json:"msg_id,omitempty"`
	TraceID   string         `json:"trace_id,omitempty"`
	FromUser  int            `json:"from_user,omitempty"`
	ToUser    *int           `json:"to_user,omitempty"`
	GroupID   *int           `json:"group_id,omitempty"`
	Payload   map[string]any `json:"payload,omitempty"`
	CreatedAt int64          `json:"created_at,omitempty"`
	Ack       bool           `json:"ack,omitempty"`
	Error     string         `json:"error,omitempty"`
}

type stats struct {
	registerOK   atomic.Int64
	registerFail atomic.Int64
	loginOK      atomic.Int64
	loginFail    atomic.Int64
	wsOK         atomic.Int64
	wsFail       atomic.Int64
	sendOK       atomic.Int64
	sendFail     atomic.Int64
	ackOK        atomic.Int64
	ackFail      atomic.Int64
	singleSent   atomic.Int64
	groupSent    atomic.Int64

	latMu sync.Mutex
	lats  []time.Duration
}

func (s *stats) addLatency(d time.Duration) {
	s.latMu.Lock()
	s.lats = append(s.lats, d)
	s.latMu.Unlock()
}

func main() {
	var (
		schedulerAddr = flag.String("scheduler", "http://127.0.0.1:8080", "scheduler http address")
		users         = flag.Int("users", 100, "total virtual users")
		msgsPerUser   = flag.Int("msgs", 20, "messages per user")
		ramp          = flag.Duration("ramp", 10*time.Second, "ramp up duration")
		sendInterval  = flag.Duration("send-interval", 50*time.Millisecond, "interval between ws messages")
		settle        = flag.Duration("settle", 2*time.Second, "wait time for final acks")
		timeout       = flag.Duration("timeout", 5*time.Minute, "global test timeout")
		password      = flag.String("password", "123456", "password for all test users")
		prefix        = flag.String("prefix", "", "username prefix, default auto timestamp")
		mode          = flag.String("mode", "single_message", "message mode: single_message or group_message or mixed")
		groupID       = flag.Int("group-id", 1, "group id when mode=group_message")
		singleRatio   = flag.Int("mixed-single-ratio", 70, "single message percentage when mode=mixed (0-100)")
	)
	flag.Parse()

	if *users <= 0 || *msgsPerUser <= 0 {
		log.Fatal("users and msgs must be > 0")
	}
	if *mode != "single_message" && *mode != "group_message" && *mode != "mixed" {
		log.Fatal("mode must be single_message or group_message or mixed")
	}
	if *singleRatio < 0 || *singleRatio > 100 {
		log.Fatal("mixed-single-ratio must be in [0,100]")
	}
	if *prefix == "" {
		*prefix = fmt.Sprintf("go_load_%d_", time.Now().Unix())
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	ctx, timeoutCancel := context.WithTimeout(ctx, *timeout)
	defer timeoutCancel()

	client := &http.Client{Timeout: 5 * time.Second}
	st := &stats{}
	start := time.Now()

	var wg sync.WaitGroup
	delay := perUserDelay(*ramp, *users)
	for i := 0; i < *users; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			if delay > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Duration(i) * delay):
				}
			}
			runUser(ctx, client, st, userConfig{
				Scheduler:   *schedulerAddr,
				Username:    fmt.Sprintf("%s%d", *prefix, i),
				Password:    *password,
				MsgsPerUser: *msgsPerUser,
				SendEvery:   *sendInterval,
				Settle:      *settle,
				Mode:        *mode,
				GroupID:     *groupID,
				SingleRatio: *singleRatio,
				UserIndex:   i,
			})
		}()
	}

	wg.Wait()
	printSummary(st, time.Since(start))
}

type userConfig struct {
	Scheduler   string
	Username    string
	Password    string
	MsgsPerUser int
	SendEvery   time.Duration
	Settle      time.Duration
	Mode        string
	GroupID     int
	SingleRatio int
	UserIndex   int
}

func runUser(ctx context.Context, client *http.Client, st *stats, cfg userConfig) {
	if err := register(ctx, client, cfg.Scheduler, cfg.Username, cfg.Password); err != nil {
		st.registerFail.Add(1)
	} else {
		st.registerOK.Add(1)
	}

	login, err := login(ctx, client, cfg.Scheduler, cfg.Username, cfg.Password)
	if err != nil {
		st.loginFail.Add(1)
		return
	}
	st.loginOK.Add(1)

	wsURL, err := wsURL(login.WSEndpoint, login.UserID, login.Token)
	if err != nil {
		st.wsFail.Add(1)
		return
	}
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		st.wsFail.Add(1)
		return
	}
	st.wsOK.Add(1)
	defer conn.Close()

	ackCh := make(chan chatEvent, cfg.MsgsPerUser*2)
	readErrCh := make(chan error, 1)
	go wsReader(conn, ackCh, readErrCh)

	sendTimes := make(map[string]time.Time, cfg.MsgsPerUser)
	processIncoming := func(block bool) bool {
		for {
			if block {
				select {
				case <-ctx.Done():
					return false
				case err := <-readErrCh:
					if err != nil {
						st.ackFail.Add(int64(len(sendTimes)))
						return false
					}
				case ev := <-ackCh:
					if !ev.Ack {
						st.ackFail.Add(1)
						if _, ok := sendTimes[ev.MsgID]; ok {
							delete(sendTimes, ev.MsgID)
						}
						return true
					}
					sendAt, ok := sendTimes[ev.MsgID]
					if !ok {
						return true
					}
					st.ackOK.Add(1)
					st.addLatency(time.Since(sendAt))
					delete(sendTimes, ev.MsgID)
					return true
				}
			} else {
				select {
				case err := <-readErrCh:
					if err != nil {
						st.ackFail.Add(int64(len(sendTimes)))
						return false
					}
				case ev := <-ackCh:
					if !ev.Ack {
						st.ackFail.Add(1)
						if _, ok := sendTimes[ev.MsgID]; ok {
							delete(sendTimes, ev.MsgID)
						}
						continue
					}
					sendAt, ok := sendTimes[ev.MsgID]
					if !ok {
						continue
					}
					st.ackOK.Add(1)
					st.addLatency(time.Since(sendAt))
					delete(sendTimes, ev.MsgID)
					continue
				default:
					return true
				}
			}
		}
	}
	for i := 0; i < cfg.MsgsPerUser; i++ {
		if !processIncoming(false) {
			return
		}
		msgID := fmt.Sprintf("%d-%d-%d", login.UserID, cfg.UserIndex, i)
		eventType := resolveEventType(cfg.Mode, cfg.SingleRatio, i)
		event := chatEvent{
			EventType: eventType,
			MsgID:     msgID,
			TraceID:   msgID,
			Payload: map[string]any{
				"body": fmt.Sprintf("hello-%d-%d", login.UserID, i),
				"seq":  i,
			},
			CreatedAt: time.Now().UnixMilli(),
		}
		if eventType == "group_message" {
			event.GroupID = &cfg.GroupID
			st.groupSent.Add(1)
		} else {
			event.ToUser = &login.UserID
			st.singleSent.Add(1)
		}
		if err := conn.WriteJSON(event); err != nil {
			st.sendFail.Add(1)
			continue
		}
		sendTimes[msgID] = time.Now()
		st.sendOK.Add(1)
		if cfg.SendEvery > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(cfg.SendEvery):
			}
		}
	}

	waitUntil := time.Now().Add(cfg.Settle)
	for time.Now().Before(waitUntil) {
		if len(sendTimes) == 0 {
			return
		}
		if !processIncoming(true) {
			return
		}
	}
	if len(sendTimes) > 0 {
		st.ackFail.Add(int64(len(sendTimes)))
	}
}

func resolveEventType(mode string, singleRatio int, seq int) string {
	switch mode {
	case "single_message":
		return "single_message"
	case "group_message":
		return "group_message"
	default:
		if seq%100 < singleRatio {
			return "single_message"
		}
		return "group_message"
	}
}

func register(ctx context.Context, client *http.Client, scheduler, username, password string) error {
	body, _ := json.Marshal(registerReq{Username: username, Password: password})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, scheduler+"/register", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// 允许重复压测时用户名已存在
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusBadRequest {
		return nil
	}
	raw, _ := io.ReadAll(resp.Body)
	return fmt.Errorf("register status=%d body=%s", resp.StatusCode, string(raw))
}

func login(ctx context.Context, client *http.Client, scheduler, username, password string) (loginResp, error) {
	body, _ := json.Marshal(loginReq{Username: username, Password: password})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, scheduler+"/login", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return loginResp{}, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return loginResp{}, fmt.Errorf("login status=%d body=%s", resp.StatusCode, string(raw))
	}
	var out loginResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return loginResp{}, err
	}
	if out.UserID == 0 || out.Token == "" || out.WSEndpoint == "" {
		return loginResp{}, fmt.Errorf("invalid login response: %s", string(raw))
	}
	return out, nil
}

func wsURL(base string, userID int, token string) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("user_id", strconv.Itoa(userID))
	q.Set("token", token)
	u.RawQuery = q.Encode()
	if strings.HasPrefix(u.Scheme, "http") {
		u.Scheme = strings.Replace(u.Scheme, "http", "ws", 1)
	}
	return u.String(), nil
}

func wsReader(conn *websocket.Conn, ackCh chan<- chatEvent, errCh chan<- error) {
	for {
		var ev chatEvent
		if err := conn.ReadJSON(&ev); err != nil {
			errCh <- err
			return
		}
		if ev.EventType == "ack" {
			ackCh <- ev
		}
	}
}

func perUserDelay(ramp time.Duration, users int) time.Duration {
	if users <= 1 || ramp <= 0 {
		return 0
	}
	return ramp / time.Duration(users)
}

func printSummary(st *stats, elapsed time.Duration) {
	totalSend := st.sendOK.Load()
	totalAck := st.ackOK.Load()
	ackRate := 0.0
	if totalSend > 0 {
		ackRate = float64(totalAck) / float64(totalSend) * 100
	}
	rps := 0.0
	if elapsed.Seconds() > 0 {
		rps = float64(totalSend) / elapsed.Seconds()
	}

	avg, p50, p95, p99, max := latencyStats(st)

	fmt.Println("========== Load Test Summary ==========")
	fmt.Printf("elapsed:                %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("register ok/fail:       %d / %d\n", st.registerOK.Load(), st.registerFail.Load())
	fmt.Printf("login ok/fail:          %d / %d\n", st.loginOK.Load(), st.loginFail.Load())
	fmt.Printf("ws connect ok/fail:     %d / %d\n", st.wsOK.Load(), st.wsFail.Load())
	fmt.Printf("message send ok/fail:   %d / %d\n", st.sendOK.Load(), st.sendFail.Load())
	fmt.Printf("single/group sent:      %d / %d\n", st.singleSent.Load(), st.groupSent.Load())
	fmt.Printf("ack ok/fail:            %d / %d\n", st.ackOK.Load(), st.ackFail.Load())
	fmt.Printf("ack rate:               %.2f%%\n", ackRate)
	fmt.Printf("send throughput:        %.2f msg/s\n", rps)
	fmt.Printf("latency avg/p50/p95/p99/max: %v / %v / %v / %v / %v\n",
		avg.Round(time.Millisecond),
		p50.Round(time.Millisecond),
		p95.Round(time.Millisecond),
		p99.Round(time.Millisecond),
		max.Round(time.Millisecond),
	)
	fmt.Println("=======================================")
}

func latencyStats(st *stats) (avg, p50, p95, p99, max time.Duration) {
	st.latMu.Lock()
	defer st.latMu.Unlock()
	if len(st.lats) == 0 {
		return 0, 0, 0, 0, 0
	}
	values := make([]time.Duration, len(st.lats))
	copy(values, st.lats)
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })

	var sum time.Duration
	for _, v := range values {
		sum += v
	}
	avg = sum / time.Duration(len(values))
	p50 = percentile(values, 0.50)
	p95 = percentile(values, 0.95)
	p99 = percentile(values, 0.99)
	max = values[len(values)-1]
	return
}

func percentile(values []time.Duration, p float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	if p <= 0 {
		return values[0]
	}
	if p >= 1 {
		return values[len(values)-1]
	}
	idx := int(math.Ceil(float64(len(values))*p)) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(values) {
		idx = len(values) - 1
	}
	return values[idx]
}
