package service

import (
	"context"
	"encoding/json"

	"github.com/kurie222/GoDistributedChat/internal/cache"
	"github.com/kurie222/GoDistributedChat/internal/model"
	"github.com/kurie222/GoDistributedChat/internal/mq"
	"github.com/kurie222/GoDistributedChat/internal/repo"
	"github.com/kurie222/GoDistributedChat/internal/ws"
)

type ChatService struct {
	messages repo.MessageRepository
	hub      *ws.Hub
	cache    cache.Store
	mq       mq.Producer
}

func NewChatService(messages repo.MessageRepository, hub *ws.Hub, cache cache.Store, producer mq.Producer) *ChatService {
	return &ChatService{
		messages: messages,
		hub:      hub,
		cache:    cache,
		mq:       producer,
	}
}

func (s *ChatService) SendMessage(ctx context.Context, fromUserID uint, req model.SendMessageRequest) (*model.Message, error) {
	msg := &model.Message{
		FromUserID: fromUserID,
		ToUserID:   req.ToUserID,
		Content:    req.Content,
		Status:     model.MessageStatusSent,
	}
	if err := s.messages.Create(ctx, msg); err != nil {
		return nil, err
	}
	event := model.ChatMessageEvent{
		MessageID:  msg.ID,
		FromUserID: msg.FromUserID,
		ToUserID:   msg.ToUserID,
		Content:    msg.Content,
		CreatedAt:  msg.CreatedAt,
	}

	if s.mq != nil {
		body, _ := json.Marshal(event)
		if err := s.mq.Publish(ctx, body); err == nil {
			return msg, nil
		}
	}
	s.deliver(ctx, event)
	return msg, nil
}

func (s *ChatService) OnConsume(ctx context.Context, event model.ChatMessageEvent) {
	s.deliver(ctx, event)
}

func (s *ChatService) ListHistory(ctx context.Context, userID, peerID uint, page, pageSize int) ([]model.Message, error) {
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 || pageSize > 100 {
		pageSize = 20
	}
	return s.messages.ListByPeer(ctx, userID, peerID, pageSize, (page-1)*pageSize)
}

func (s *ChatService) deliver(ctx context.Context, event model.ChatMessageEvent) {
	ok := s.hub.Deliver(event.ToUserID, map[string]interface{}{
		"type": "chat_message",
		"data": event,
	})
	if ok {
		_ = s.messages.UpdateStatus(ctx, event.MessageID, model.MessageStatusDelivered)
	}
	if s.cache != nil {
		_ = s.cache.SetOnline(ctx, event.FromUserID)
	}
}
