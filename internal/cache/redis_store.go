package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/kurie222/GoDistributedChat/internal/model"
)

type Store interface {
	SetOnline(ctx context.Context, userID uint) error
	SetOffline(ctx context.Context, userID uint) error
	IsBlacklisted(ctx context.Context, token string) (bool, error)
	BlacklistToken(ctx context.Context, token string, ttl time.Duration) error
	CacheUser(ctx context.Context, user model.User, ttl time.Duration) error
	GetCachedUser(ctx context.Context, userID uint) (*model.User, error)
}

type RedisStore struct {
	client    *redis.Client
	keyPrefix string
}

func NewRedisStore(client *redis.Client, keyPrefix string) *RedisStore {
	return &RedisStore{client: client, keyPrefix: keyPrefix}
}

func (s *RedisStore) SetOnline(ctx context.Context, userID uint) error {
	return s.client.Set(ctx, s.key("online", fmt.Sprintf("%d", userID)), "1", 15*time.Minute).Err()
}

func (s *RedisStore) SetOffline(ctx context.Context, userID uint) error {
	return s.client.Del(ctx, s.key("online", fmt.Sprintf("%d", userID))).Err()
}

func (s *RedisStore) IsBlacklisted(ctx context.Context, token string) (bool, error) {
	n, err := s.client.Exists(ctx, s.key("blacklist", token)).Result()
	return n > 0, err
}

func (s *RedisStore) BlacklistToken(ctx context.Context, token string, ttl time.Duration) error {
	return s.client.Set(ctx, s.key("blacklist", token), "1", ttl).Err()
}

func (s *RedisStore) CacheUser(ctx context.Context, user model.User, ttl time.Duration) error {
	payload, err := json.Marshal(user)
	if err != nil {
		return err
	}
	return s.client.Set(ctx, s.key("user", fmt.Sprintf("%d", user.ID)), payload, ttl).Err()
}

func (s *RedisStore) GetCachedUser(ctx context.Context, userID uint) (*model.User, error) {
	raw, err := s.client.Get(ctx, s.key("user", fmt.Sprintf("%d", userID))).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var user model.User
	if err := json.Unmarshal([]byte(raw), &user); err != nil {
		return nil, err
	}
	return &user, nil
}

func (s *RedisStore) key(parts ...string) string {
	return fmt.Sprintf("%s:%s", s.keyPrefix, join(parts...))
}

func join(parts ...string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += ":"
		}
		out += p
	}
	return out
}
