package repo

import (
	"context"

	"github.com/kurie222/GoDistributedChat/internal/model"
	"gorm.io/gorm"
)

type MessageRepository interface {
	Create(ctx context.Context, msg *model.Message) error
	ListByPeer(ctx context.Context, userID, peerID uint, limit, offset int) ([]model.Message, error)
	UpdateStatus(ctx context.Context, id uint, status model.MessageStatus) error
}

type messageRepo struct {
	db *gorm.DB
}

func NewMessageRepository(db *gorm.DB) MessageRepository {
	return &messageRepo{db: db}
}

func (r *messageRepo) Create(ctx context.Context, msg *model.Message) error {
	return r.db.WithContext(ctx).Create(msg).Error
}

func (r *messageRepo) ListByPeer(ctx context.Context, userID, peerID uint, limit, offset int) ([]model.Message, error) {
	var rows []model.Message
	err := r.db.WithContext(ctx).
		Where("(from_user_id = ? and to_user_id = ?) OR (from_user_id = ? and to_user_id = ?)", userID, peerID, peerID, userID).
		Order("id desc").
		Limit(limit).
		Offset(offset).
		Find(&rows).Error
	return rows, err
}

func (r *messageRepo) UpdateStatus(ctx context.Context, id uint, status model.MessageStatus) error {
	return r.db.WithContext(ctx).Model(&model.Message{}).Where("id = ?", id).Update("status", status).Error
}
