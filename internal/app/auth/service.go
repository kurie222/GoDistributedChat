package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	redisInfra "github.com/kurie222/GoDistributedChat/internal/infra/redis"
	publicModel "github.com/kurie222/GoDistributedChat/internal/public/model"
	"gorm.io/gorm"
)

type Service struct {
	db       *gorm.DB
	redis    *redisInfra.Client
	tokenTTL time.Duration
}

func NewService(db *gorm.DB, redisClient *redisInfra.Client, tokenTTL time.Duration) *Service {
	if tokenTTL <= 0 {
		tokenTTL = 24 * time.Hour
	}
	return &Service{
		db:       db,
		redis:    redisClient,
		tokenTTL: tokenTTL,
	}
}

func (s *Service) Register(username, password string) (int, error) {
	if username == "" || password == "" {
		return 0, errors.New("username and password are required")
	}
	user := publicModel.User{
		Username: username,
		Password: password,
		State:    "offline",
	}
	if err := s.db.Create(&user).Error; err != nil {
		return 0, err
	}
	return user.ID, nil
}

func (s *Service) Login(username, password string) (int, string, error) {
	var user publicModel.User
	if err := s.db.Where("username = ? AND password = ?", username, password).First(&user).Error; err != nil {
		return 0, "", err
	}
	token, err := randToken(24)
	if err != nil {
		return 0, "", err
	}
	if err := s.db.Model(&user).Update("state", "online").Error; err != nil {
		return 0, "", err
	}
	if s.redis == nil {
		return 0, "", errors.New("redis is required for token storage")
	}
	if err := s.redis.SetUserToken(context.Background(), user.ID, token, s.tokenTTL); err != nil {
		return 0, "", err
	}
	return user.ID, token, nil
}

func (s *Service) Logout(userID int, token string) error {
	if s.redis == nil {
		return errors.New("redis is required for token storage")
	}
	cachedToken, err := s.redis.GetUserToken(context.Background(), userID)
	if err != nil || cachedToken != token {
		return errors.New("invalid token")
	}
	if err := s.redis.DeleteUserToken(context.Background(), userID); err != nil {
		return err
	}
	return s.db.Model(&publicModel.User{}).Where("id = ?", userID).Update("state", "offline").Error
}

func (s *Service) ValidateToken(userID int, token string) error {
	if s.redis == nil {
		return errors.New("redis is required for token validation")
	}
	cachedToken, err := s.redis.GetUserToken(context.Background(), userID)
	if err != nil || cachedToken != token {
		return errors.New("invalid token")
	}
	return nil
}

func randToken(size int) (string, error) {
	raw := make([]byte, size)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw), nil
}
