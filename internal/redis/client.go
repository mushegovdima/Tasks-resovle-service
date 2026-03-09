package redis

import (
	"context"
	"fmt"

	goredis "github.com/redis/go-redis/v9"
)

// RedisClient is a minimal Redis wrapper for initialization and access.
type RedisClient struct {
	client *goredis.Client
}

// New initializes Redis client from URL, for example: redis://:pass@localhost:6379/0.
func New(redisURL string) (*RedisClient, error) {
	opts, err := goredis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}

	client := goredis.NewClient(opts)
	if err = client.Ping(context.Background()).Err(); err != nil {
		return nil, fmt.Errorf("redis ping: %w", err)
	}

	return &RedisClient{client: client}, nil
}

// Raw returns underlying go-redis client for direct commands.
func (c *RedisClient) Raw() *goredis.Client {
	return c.client
}

func (c *RedisClient) Close() error {
	return c.client.Close()
}
