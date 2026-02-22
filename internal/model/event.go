package model

import "time"

type ChatMessageEvent struct {
	MessageID  uint      `json:"message_id"`
	FromUserID uint      `json:"from_user_id"`
	ToUserID   uint      `json:"to_user_id"`
	Content    string    `json:"content"`
	CreatedAt  time.Time `json:"created_at"`
}
