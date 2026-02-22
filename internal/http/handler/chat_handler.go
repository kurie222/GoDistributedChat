package handler

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/kurie222/GoDistributedChat/internal/http/middleware"
	"github.com/kurie222/GoDistributedChat/internal/model"
	"github.com/kurie222/GoDistributedChat/internal/pkg/response"
	"github.com/kurie222/GoDistributedChat/internal/service"
)

type ChatHandler struct {
	chat *service.ChatService
}

func NewChatHandler(chat *service.ChatService) *ChatHandler {
	return &ChatHandler{chat: chat}
}

func (h *ChatHandler) Send(c *gin.Context) {
	var req model.SendMessageRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		response.Error(c, http.StatusBadRequest, 40011, err.Error())
		return
	}
	msg, err := h.chat.SendMessage(c.Request.Context(), middleware.UserID(c), req)
	if err != nil {
		response.Error(c, http.StatusInternalServerError, 50011, err.Error())
		return
	}
	response.OK(c, msg)
}

func (h *ChatHandler) History(c *gin.Context) {
	peerID, _ := strconv.ParseUint(c.Query("peer_id"), 10, 64)
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	pageSize, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))

	rows, err := h.chat.ListHistory(c.Request.Context(), middleware.UserID(c), uint(peerID), page, pageSize)
	if err != nil {
		response.Error(c, http.StatusInternalServerError, 50012, err.Error())
		return
	}
	response.OK(c, rows)
}
