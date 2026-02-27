package model

type User struct {
	ID       int    `json:"id" gorm:"primaryKey"`
	Username string `json:"username" gorm:"type:varchar(50);not null;uniqueIndex"`
	Password string `json:"password" gorm:"type:varchar(50);not null"`
	State    string `json:"state" gorm:"type:enum('online','offline');default:'offline'"`
}
