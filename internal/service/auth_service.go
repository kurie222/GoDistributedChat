package service

import (
	"context"
	"errors"
	"time"

	"github.com/kurie222/GoDistributedChat/internal/cache"
	"github.com/kurie222/GoDistributedChat/internal/model"
	"github.com/kurie222/GoDistributedChat/internal/pkg/auth"
	"github.com/kurie222/GoDistributedChat/internal/repo"
	"gorm.io/gorm"
)

var (
	ErrUserExists    = errors.New("username already exists")
	ErrAuthFailed    = errors.New("invalid username or password")
	ErrInvalidUserID = errors.New("invalid user")
)

type AuthService struct {
	users       repo.UserRepository
	cache       cache.Store
	jwtSecret   string
	expireHours int
}

func NewAuthService(users repo.UserRepository, cache cache.Store, jwtSecret string, expireHours int) *AuthService {
	return &AuthService{
		users:       users,
		cache:       cache,
		jwtSecret:   jwtSecret,
		expireHours: expireHours,
	}
}

func (s *AuthService) Register(ctx context.Context, req model.RegisterRequest) (*model.User, error) {
	exists, err := s.users.FindByUsername(ctx, req.Username)
	if err == nil && exists != nil {
		return nil, ErrUserExists
	}
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	hash, err := auth.HashPassword(req.Password)
	if err != nil {
		return nil, err
	}
	user := &model.User{
		Username:     req.Username,
		PasswordHash: hash,
	}
	if err := s.users.Create(ctx, user); err != nil {
		return nil, err
	}
	return user, nil
}

func (s *AuthService) Login(ctx context.Context, req model.LoginRequest) (*model.LoginResponse, error) {
	user, err := s.users.FindByUsername(ctx, req.Username)
	if err != nil {
		return nil, ErrAuthFailed
	}
	if !auth.ComparePassword(user.PasswordHash, req.Password) {
		return nil, ErrAuthFailed
	}
	token, err := auth.GenerateToken(s.jwtSecret, user.ID, user.Username, s.expireHours)
	if err != nil {
		return nil, err
	}
	if s.cache != nil {
		_ = s.cache.CacheUser(ctx, *user, 6*time.Hour)
	}
	return &model.LoginResponse{Token: token, User: *user}, nil
}

func (s *AuthService) GetUserByID(ctx context.Context, id uint) (*model.User, error) {
	if id == 0 {
		return nil, ErrInvalidUserID
	}
	if s.cache != nil {
		if cached, err := s.cache.GetCachedUser(ctx, id); err == nil && cached != nil {
			return cached, nil
		}
	}
	user, err := s.users.FindByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if s.cache != nil {
		_ = s.cache.CacheUser(ctx, *user, 6*time.Hour)
	}
	return user, nil
}

func (s *AuthService) Logout(ctx context.Context, token string) error {
	if s.cache == nil || token == "" {
		return nil
	}
	return s.cache.BlacklistToken(ctx, token, time.Duration(s.expireHours)*time.Hour)
}
