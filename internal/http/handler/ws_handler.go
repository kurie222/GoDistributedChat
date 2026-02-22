package handler

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/kurie222/GoDistributedChat/internal/cache"
	"github.com/kurie222/GoDistributedChat/internal/http/middleware"
	"github.com/kurie222/GoDistributedChat/internal/pkg/response"
	"github.com/kurie222/GoDistributedChat/internal/ws"
)

type WSHandler struct {
	hub   *ws.Hub
	cache cache.Store
}

func NewWSHandler(hub *ws.Hub, cache cache.Store) *WSHandler {
	return &WSHandler{hub: hub, cache: cache}
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(_ *http.Request) bool { return true },
}

func (h *WSHandler) Connect(c *gin.Context) {
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		response.Error(c, http.StatusBadRequest, 40021, err.Error())
		return
	}
	userID := middleware.UserID(c)
	h.hub.Register(userID, conn)
	if h.cache != nil {
		_ = h.cache.SetOnline(c.Request.Context(), userID)
	}

	go func() {
		defer h.hub.Unregister(userID)
		defer func() {
			if h.cache != nil {
				_ = h.cache.SetOffline(c.Request.Context(), userID)
			}
		}()
		for {
			_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
}
