package redis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

type Client struct {
	rdb *redis.Client
}

func New(addr, password string, db int) *Client {
	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})
	return &Client{rdb: rdb}
}

func (c *Client) Ping(ctx context.Context) error {
	return c.rdb.Ping(ctx).Err()
}

func (c *Client) Close() error {
	return c.rdb.Close()
}

func (c *Client) SetUserRoute(ctx context.Context, userID int, nodeID string, ttl time.Duration) error {
	key := fmt.Sprintf("user:%d:online", userID)
	return c.rdb.Set(ctx, key, nodeID, ttl).Err()
}

func (c *Client) GetUserRoute(ctx context.Context, userID int) (string, error) {
	key := fmt.Sprintf("user:%d:online", userID)
	return c.rdb.Get(ctx, key).Result()
}

func (c *Client) ClearUserRoute(ctx context.Context, userID int) error {
	key := fmt.Sprintf("user:%d:online", userID)
	return c.rdb.Del(ctx, key).Err()
}

func (c *Client) SetNodeLoad(ctx context.Context, nodeID string, score float64, qps float64, connections int64) error {
	key := fmt.Sprintf("node:%s:load", nodeID)
	values := map[string]any{
		"score":       score,
		"qps":         qps,
		"connections": connections,
		"updated_at":  time.Now().Unix(),
	}
	return c.rdb.HSet(ctx, key, values).Err()
}

func (c *Client) GetNodeScore(ctx context.Context, nodeID string) (float64, error) {
	key := fmt.Sprintf("node:%s:load", nodeID)
	v, err := c.rdb.HGet(ctx, key, "score").Result()
	if err != nil {
		return 0, err
	}
	return strconv.ParseFloat(v, 64)
}

func (c *Client) SetGroupMembers(ctx context.Context, groupID int, userIDs []int) error {
	key := fmt.Sprintf("group:%d:members", groupID)
	pipe := c.rdb.TxPipeline()
	pipe.Del(ctx, key)
	if len(userIDs) > 0 {
		members := make([]any, 0, len(userIDs))
		for _, id := range userIDs {
			members = append(members, strconv.Itoa(id))
		}
		pipe.SAdd(ctx, key, members...)
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (c *Client) GetGroupMembers(ctx context.Context, groupID int) ([]int, error) {
	key := fmt.Sprintf("group:%d:members", groupID)
	values, err := c.rdb.SMembers(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	userIDs := make([]int, 0, len(values))
	for _, v := range values {
		id, parseErr := strconv.Atoi(v)
		if parseErr != nil {
			continue
		}
		userIDs = append(userIDs, id)
	}
	return userIDs, nil
}

func (c *Client) SetUserToken(ctx context.Context, userID int, token string, ttl time.Duration) error {
	key := fmt.Sprintf("user:%d:token", userID)
	return c.rdb.Set(ctx, key, token, ttl).Err()
}

func (c *Client) GetUserToken(ctx context.Context, userID int) (string, error) {
	key := fmt.Sprintf("user:%d:token", userID)
	return c.rdb.Get(ctx, key).Result()
}

func (c *Client) DeleteUserToken(ctx context.Context, userID int) error {
	key := fmt.Sprintf("user:%d:token", userID)
	return c.rdb.Del(ctx, key).Err()
}
