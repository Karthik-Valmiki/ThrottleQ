package queue

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"throttleq/internal/config"
)

// Message represents a single job reference delivered from a Redis Stream.
type Message struct {
	ID    string
	JobID string
}

// Queue wraps a go-redis client for Redis Streams producer/consumer operations.
type Queue struct {
	rdb    *redis.Client
	stream string
	group  string
}

// NewRedisClient opens a go-redis client and verifies connectivity with a 3-second ping.
func NewRedisClient(cfg *config.Config) (*redis.Client, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return rdb, nil
}

// New creates a Queue bound to the specified stream name and consumer group.
func New(rdb *redis.Client, stream, group string) *Queue {
	return &Queue{
		rdb:    rdb,
		stream: stream,
		group:  group,
	}
}

// Ping checks Redis availability for readiness/health probes.
func (q *Queue) Ping(ctx context.Context) error {
	return q.rdb.Ping(ctx).Err()
}

// EnsureConsumerGroup creates the stream and consumer group if they do not exist, ignoring BUSYGROUP.
// Starting from "0" ensures jobs enqueued before the first worker startup are still delivered.
func (q *Queue) EnsureConsumerGroup(ctx context.Context) error {
	err := q.rdb.XGroupCreateMkStream(ctx, q.stream, q.group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("create consumer group %s on %s: %w", q.group, q.stream, err)
	}
	return nil
}

// Enqueue appends a lightweight job_id pointer to the Redis Stream (keeping payloads in MySQL).
func (q *Queue) Enqueue(ctx context.Context, jobID string) (string, error) {
	msgID, err := q.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: q.stream,
		Values: map[string]any{
			"job_id": jobID,
		},
	}).Result()
	if err != nil {
		return "", fmt.Errorf("xadd job %s: %w", jobID, err)
	}
	return msgID, nil
}

// ReadGroup fetches up to count new (">") messages for consumerName, blocking up to block duration.
func (q *Queue) ReadGroup(ctx context.Context, consumerName string, count int64, block time.Duration) ([]Message, error) {
	streams, err := q.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    q.group,
		Consumer: consumerName,
		Streams:  []string{q.stream, ">"},
		Count:    count,
		Block:    block,
	}).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		return nil, fmt.Errorf("xreadgroup: %w", err)
	}

	var msgs []Message
	for _, stream := range streams {
		for _, m := range stream.Messages {
			jobID, _ := m.Values["job_id"].(string)
			msgs = append(msgs, Message{
				ID:    m.ID,
				JobID: jobID,
			})
		}
	}
	return msgs, nil
}

// Ack acknowledges a processed message so Redis removes it from the consumer's Pending Entries List (PEL).
func (q *Queue) Ack(ctx context.Context, messageID string) error {
	if err := q.rdb.XAck(ctx, q.stream, q.group, messageID).Err(); err != nil {
		return fmt.Errorf("xack %s: %w", messageID, err)
	}
	return nil
}
