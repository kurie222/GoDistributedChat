package mysql

import (
	"time"

	publicModel "github.com/kurie222/GoDistributedChat/internal/public/model"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Message struct {
	ID         uint64    `gorm:"primaryKey;autoIncrement"`
	MsgID      string    `gorm:"type:varchar(64);uniqueIndex;not null"`
	EventType  string    `gorm:"type:varchar(32);not null"`
	TraceID    string    `gorm:"type:varchar(64);not null"`
	FromUserID int       `gorm:"index;not null"`
	ToUserID   *int      `gorm:"index"`
	GroupID    *int      `gorm:"index"`
	Payload    string    `gorm:"type:text;not null"`
	CreatedAt  time.Time `gorm:"not null"`
	StoredAt   time.Time `gorm:"autoCreateTime"`
}

type Conversation struct {
	ID             uint64    `gorm:"primaryKey;autoIncrement"`
	ConversationID string    `gorm:"type:varchar(128);uniqueIndex;not null"`
	LastMsgID      string    `gorm:"type:varchar(64);index;not null"`
	UpdatedAt      time.Time `gorm:"autoUpdateTime"`
}

type MessageReceipt struct {
	ID         uint64    `gorm:"primaryKey;autoIncrement"`
	MsgID      string    `gorm:"type:varchar(64);not null;index:idx_msg_user,unique"`
	UserID     int       `gorm:"not null;index:idx_msg_user,unique"`
	Status     string    `gorm:"type:varchar(32);not null"`
	ReceivedAt time.Time `gorm:"autoCreateTime"`
}

type Store struct {
	db *gorm.DB
}

func Connect(dsn string) (*gorm.DB, error) {
	return gorm.Open(mysql.Open(dsn), &gorm.Config{})
}

func NewStore(db *gorm.DB) *Store {
	return &Store{db: db}
}

func Migrate(db *gorm.DB) error {
	return db.AutoMigrate(
		&publicModel.User{},
		&publicModel.Group{},
		&publicModel.GroupUser{},
		&publicModel.Friend{},
		&Message{},
		&Conversation{},
		&MessageReceipt{},
	)
}

func (s *Store) DB() *gorm.DB {
	return s.db
}

func (s *Store) UpsertMessage(msg Message) error {
	return s.db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "msg_id"}},
		DoNothing: true,
	}).Create(&msg).Error
}

func (s *Store) UpsertConversation(conversationID string, msgID string) error {
	row := Conversation{
		ConversationID: conversationID,
		LastMsgID:      msgID,
		UpdatedAt:      time.Now(),
	}
	return s.db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "conversation_id"}},
		DoUpdates: clause.AssignmentColumns([]string{"last_msg_id", "updated_at"}),
	}).Create(&row).Error
}

func (s *Store) UpsertReceipt(msgID string, userID int, status string) error {
	row := MessageReceipt{
		MsgID:  msgID,
		UserID: userID,
		Status: status,
	}
	return s.db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "msg_id"}, {Name: "user_id"}},
		DoNothing: true,
	}).Create(&row).Error
}
