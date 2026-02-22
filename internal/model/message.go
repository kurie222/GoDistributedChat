package model

import "time"

type MessageStatus string

const (
	MessageStatusSent      MessageStatus = "sent"
	MessageStatusDelivered MessageStatus = "delivered"
)

type Message struct {
	ID         uint          `json:"id" gorm:"primaryKey"`
	FromUserID uint          `json:"from_user_id" gorm:"index;not null"`
	ToUserID   uint          `json:"to_user_id" gorm:"index;not null"`
	Content    string        `json:"content" gorm:"type:text;not null"`
	Status     MessageStatus `json:"status" gorm:"type:varchar(32);index;not null"`
	CreatedAt  time.Time     `json:"created_at" gorm:"index"`
}
