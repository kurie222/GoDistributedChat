package model

type GroupUser struct {
	GroupID   int    `json:"group_id" gorm:"not null;primaryKey"`
	UserID    int    `json:"user_id" gorm:"not null;primaryKey"`
	GroupRole string `json:"group_role" gorm:"type:enum('creator','member');default:'member'"`
}
