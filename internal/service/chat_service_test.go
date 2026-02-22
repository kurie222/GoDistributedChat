package service

import (
	"context"
	"testing"
	"time"

	"github.com/kurie222/GoDistributedChat/internal/model"
	"github.com/kurie222/GoDistributedChat/internal/ws"
)

type fakeMessageRepo struct {
	rows []model.Message
}

func (f *fakeMessageRepo) Create(_ context.Context, msg *model.Message) error {
	msg.ID = uint(len(f.rows) + 1)
	msg.CreatedAt = time.Now()
	f.rows = append(f.rows, *msg)
	return nil
}

func (f *fakeMessageRepo) ListByPeer(_ context.Context, userID, peerID uint, limit, offset int) ([]model.Message, error) {
	res := make([]model.Message, 0, len(f.rows))
	for _, m := range f.rows {
		if (m.FromUserID == userID && m.ToUserID == peerID) || (m.FromUserID == peerID && m.ToUserID == userID) {
			res = append(res, m)
		}
	}
	if offset > len(res) {
		return []model.Message{}, nil
	}
	end := offset + limit
	if end > len(res) {
		end = len(res)
	}
	return res[offset:end], nil
}

func (f *fakeMessageRepo) UpdateStatus(_ context.Context, id uint, status model.MessageStatus) error {
	for i := range f.rows {
		if f.rows[i].ID == id {
			f.rows[i].Status = status
		}
	}
	return nil
}

func TestChatService_SendAndHistory(t *testing.T) {
	repo := &fakeMessageRepo{}
	svc := NewChatService(repo, ws.NewHub(), nil, nil)

	_, err := svc.SendMessage(context.Background(), 1, model.SendMessageRequest{
		ToUserID: 2,
		Content:  "hello",
	})
	if err != nil {
		t.Fatalf("send failed: %v", err)
	}

	rows, err := svc.ListHistory(context.Background(), 1, 2, 1, 20)
	if err != nil {
		t.Fatalf("history failed: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
}
