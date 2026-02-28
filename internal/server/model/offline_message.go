package model

type OfflineMessage struct {
	ID      int    `json:"id" gorm:"primaryKey;autoIncrement"`
	UserID  int    `json:"user_id" gorm:"not null"`
	Message string `json:"message" gorm:"type:varchar(500);not null"`
}
