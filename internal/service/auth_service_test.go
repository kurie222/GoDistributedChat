package service

import (
	"context"
	"errors"
	"testing"

	"github.com/kurie222/GoDistributedChat/internal/model"
	"gorm.io/gorm"
)

type fakeUserRepo struct {
	usersByName map[string]*model.User
	usersByID   map[uint]*model.User
	nextID      uint
}

func (f *fakeUserRepo) Create(_ context.Context, user *model.User) error {
	f.nextID++
	user.ID = f.nextID
	if f.usersByName == nil {
		f.usersByName = map[string]*model.User{}
	}
	if f.usersByID == nil {
		f.usersByID = map[uint]*model.User{}
	}
	copyUser := *user
	f.usersByName[user.Username] = &copyUser
	f.usersByID[user.ID] = &copyUser
	return nil
}

func (f *fakeUserRepo) FindByUsername(_ context.Context, username string) (*model.User, error) {
	if u, ok := f.usersByName[username]; ok {
		c := *u
		return &c, nil
	}
	return nil, gorm.ErrRecordNotFound
}

func (f *fakeUserRepo) FindByID(_ context.Context, id uint) (*model.User, error) {
	if u, ok := f.usersByID[id]; ok {
		c := *u
		return &c, nil
	}
	return nil, gorm.ErrRecordNotFound
}

func TestAuthService_RegisterAndLogin(t *testing.T) {
	repo := &fakeUserRepo{}
	svc := NewAuthService(repo, nil, "secret", 24)

	user, err := svc.Register(context.Background(), model.RegisterRequest{
		Username: "alice",
		Password: "123456",
	})
	if err != nil {
		t.Fatalf("register failed: %v", err)
	}
	if user.ID == 0 {
		t.Fatalf("expected user id")
	}

	loginResp, err := svc.Login(context.Background(), model.LoginRequest{
		Username: "alice",
		Password: "123456",
	})
	if err != nil {
		t.Fatalf("login failed: %v", err)
	}
	if loginResp.Token == "" {
		t.Fatalf("token should not be empty")
	}
}

func TestAuthService_LoginFail(t *testing.T) {
	repo := &fakeUserRepo{}
	svc := NewAuthService(repo, nil, "secret", 24)
	_, _ = svc.Register(context.Background(), model.RegisterRequest{
		Username: "alice",
		Password: "123456",
	})

	_, err := svc.Login(context.Background(), model.LoginRequest{
		Username: "alice",
		Password: "bad-password",
	})
	if !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("expected ErrAuthFailed, got: %v", err)
	}
}
