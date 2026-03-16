package model

type Group struct {
	ID        int    `json:"id" gorm:"primaryKey;autoIncrement"`
	GroupName string `json:"group_name" gorm:"type:varchar(50);not null;uniqueIndex"`
	GroupDesc string `json:"group_desc" gorm:"type:varchar(255)"`
}
