package model

type Friend struct {
	UserID   int `json:"user_id" gorm:"not null;primaryKey"`
	FriendID int `json:"friend_id" gorm:"not null;primaryKey"`
}
