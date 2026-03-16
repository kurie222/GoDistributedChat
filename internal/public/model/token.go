package model

type Token struct {
	ID     int    `json:"id" gorm:"primaryKey"`
	UserID int    `json:"user_id" gorm:"not null;uniqueIndex"`
	Token  string `json:"token" gorm:"type:varchar(255);not null;uniqueIndex"`
}
