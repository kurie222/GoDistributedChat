package writer

import (
	"context"
	"fmt"
	"time"

	mysqlInfra "github.com/kurie222/GoDistributedChat/internal/infra/mysql"
	"github.com/kurie222/GoDistributedChat/internal/infra/rabbitmq"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Service struct {
	store         *mysqlInfra.Store
	rabbit        *rabbitmq.Client
	batchSize     int
	flushInterval time.Duration
}

func NewService(store *mysqlInfra.Store, rabbit *rabbitmq.Client, batchSize int, flushInterval time.Duration) *Service {
	if batchSize <= 0 {
		batchSize = 200
	}
	if flushInterval <= 0 {
		flushInterval = 200 * time.Millisecond
	}
	return &Service{
		store:         store,
		rabbit:        rabbit,
		batchSize:     batchSize,
		flushInterval: flushInterval,
	}
}

func (s *Service) Run(ctx context.Context) error {
	return s.rabbit.ConsumeBatch(ctx, s.batchSize, s.flushInterval, s.handlePersistBatch)
}

func (s *Service) handlePersistBatch(events []rabbitmq.PersistEvent) error {
	if len(events) == 0 {
		return nil
	}

	messages := make([]mysqlInfra.Message, 0, len(events))
	conversations := make(map[string]string, len(events))
	receipts := make([]mysqlInfra.MessageReceipt, 0, len(events)*4)
	receiptSeen := make(map[string]struct{}, len(events)*8)

	now := time.Now()
	for _, event := range events {
		createdAt := time.UnixMilli(event.CreatedAt)
		if createdAt.IsZero() {
			createdAt = now
		}
		messages = append(messages, mysqlInfra.Message{
			MsgID:      event.MsgID,
			EventType:  event.EventType,
			TraceID:    event.TraceID,
			FromUserID: event.FromUserID,
			ToUserID:   event.ToUserID,
			GroupID:    event.GroupID,
			Payload:    event.Payload,
			CreatedAt:  createdAt,
		})
		conversations[conversationID(event)] = event.MsgID

		for _, userID := range uniqueInts(event.Recipients) {
			key := fmt.Sprintf("%s:%d", event.MsgID, userID)
			if _, exists := receiptSeen[key]; exists {
				continue
			}
			receiptSeen[key] = struct{}{}
			receipts = append(receipts, mysqlInfra.MessageReceipt{
				MsgID:  event.MsgID,
				UserID: userID,
				Status: "delivered",
			})
		}
	}

	db := s.store.DB()
	return db.Transaction(func(tx *gorm.DB) error {
		if len(messages) > 0 {
			if err := tx.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "msg_id"}},
				DoNothing: true,
			}).Create(&messages).Error; err != nil {
				return err
			}
		}
		for conversationID, msgID := range conversations {
			row := mysqlInfra.Conversation{
				ConversationID: conversationID,
				LastMsgID:      msgID,
				UpdatedAt:      now,
			}
			if err := tx.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "conversation_id"}},
				DoUpdates: clause.AssignmentColumns([]string{"last_msg_id", "updated_at"}),
			}).Create(&row).Error; err != nil {
				return err
			}
		}
		if len(receipts) > 0 {
			if err := tx.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "msg_id"}, {Name: "user_id"}},
				DoNothing: true,
			}).Create(&receipts).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func uniqueInts(input []int) []int {
	if len(input) == 0 {
		return input
	}
	seen := make(map[int]struct{}, len(input))
	dst := make([]int, 0, len(input))
	for _, v := range input {
		if _, exists := seen[v]; exists {
			continue
		}
		seen[v] = struct{}{}
		dst = append(dst, v)
	}
	return dst
}

func conversationID(event rabbitmq.PersistEvent) string {
	if event.GroupID != nil {
		return fmt.Sprintf("group:%d", *event.GroupID)
	}
	if event.ToUserID == nil {
		return fmt.Sprintf("single:%d:0", event.FromUserID)
	}
	a, b := event.FromUserID, *event.ToUserID
	if a > b {
		a, b = b, a
	}
	return fmt.Sprintf("single:%d:%d", a, b)
}
