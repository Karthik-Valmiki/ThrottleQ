package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultTTL keeps recent idempotency keys hot in Redis to absorb client retries without hitting MySQL.
const DefaultTTL = 5 * time.Minute

// Record stores the job ID and SHA-256 payload digest for an idempotency key.
type Record struct {
	JobID       string `json:"job_id"`
	PayloadHash string `json:"payload_hash"`
}

// Store provides a Redis fast-path cache in front of MySQL's UNIQUE(client_id, idempotency_key) constraint.
type Store struct {
	rdb *redis.Client
	ttl time.Duration
}

// New creates an idempotency cache store with DefaultTTL.
func New(rdb *redis.Client) *Store {
	return &Store{
		rdb: rdb,
		ttl: DefaultTTL,
	}
}

// HashPayload returns the deterministic lowercase SHA-256 hex digest of the raw request payload.
func HashPayload(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// Get looks up a cached idempotency entry. Returns (nil, nil) on a cache miss.
func (s *Store) Get(ctx context.Context, clientID, key string) (*Record, error) {
	raw, err := s.rdb.Get(ctx, cacheKey(clientID, key)).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		return nil, fmt.Errorf("get idempotency cache: %w", err)
	}

	var rec Record
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, fmt.Errorf("unmarshal idempotency cache: %w", err)
	}
	return &rec, nil
}

// Set caches the mapping from (clientID, key) to (jobID, payloadHash).
func (s *Store) Set(ctx context.Context, clientID, key, jobID, payloadHash string) error {
	raw, err := json.Marshal(Record{
		JobID:       jobID,
		PayloadHash: payloadHash,
	})
	if err != nil {
		return fmt.Errorf("marshal idempotency cache: %w", err)
	}
	if err := s.rdb.Set(ctx, cacheKey(clientID, key), raw, s.ttl).Err(); err != nil {
		return fmt.Errorf("set idempotency cache: %w", err)
	}
	return nil
}

func cacheKey(clientID, key string) string {
	return "idem:" + clientID + ":" + key
}
