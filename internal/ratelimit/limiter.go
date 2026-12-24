package ratelimit

import (
	"context"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

// tokenBucketScript executes the full read -> refill -> consume -> write cycle atomically inside
// Redis's single-threaded event loop, eliminating TOCTOU races across concurrent API instances.
// Using Redis server TIME avoids clock-skew bugs between multiple API hosts.
var tokenBucketScript = redis.NewScript(`
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_sec = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

local time_parts = redis.call('TIME')
local now_ms = tonumber(time_parts[1]) * 1000 + math.floor(tonumber(time_parts[2]) / 1000)

local bucket = redis.call('HMGET', key, 'tokens', 'last_refill_ms')
local tokens = tonumber(bucket[1])
local last_refill_ms = tonumber(bucket[2])

if tokens == nil or last_refill_ms == nil then
	tokens = capacity
	last_refill_ms = now_ms
end

local elapsed_ms = math.max(0, now_ms - last_refill_ms)
local refill = (elapsed_ms / 1000.0) * refill_per_sec
tokens = math.min(capacity, tokens + refill)

local allowed = 0
local retry_after_ms = 0

if tokens >= requested then
	tokens = tokens - requested
	allowed = 1
else
	local deficit = requested - tokens
	if refill_per_sec > 0 then
		retry_after_ms = math.ceil((deficit / refill_per_sec) * 1000)
	else
		retry_after_ms = 1000
	end
end

redis.call('HSET', key, 'tokens', string.format('%.6f', tokens), 'last_refill_ms', now_ms)

-- Expire idle buckets after roughly 2x the full-refill window (floor 60s) to bound memory growth.
local ttl_ms = 60000
if refill_per_sec > 0 then
	ttl_ms = math.max(60000, math.ceil((capacity / refill_per_sec) * 2000))
end
redis.call('PEXPIRE', key, ttl_ms)

return {allowed, string.format('%.6f', tokens), retry_after_ms}
`)

// Limiter enforces per-client Token Bucket rate limits backed by Redis Lua.
type Limiter struct {
	rdb          *redis.Client
	capacity     int
	refillPerSec float64
}

// New creates a Token Bucket limiter with the given burst capacity and sustained refill rate.
func New(rdb *redis.Client, capacity int, refillPerSec float64) *Limiter {
	return &Limiter{
		rdb:          rdb,
		capacity:     capacity,
		refillPerSec: refillPerSec,
	}
}

// Allow attempts to consume one token for clientID.
// Returns whether the request is permitted, remaining tokens, and retry-after delay in milliseconds.
func (l *Limiter) Allow(ctx context.Context, clientID string) (bool, float64, int64, error) {
	key := "rl:" + clientID
	res, err := tokenBucketScript.Run(ctx, l.rdb, []string{key}, l.capacity, l.refillPerSec, 1).Slice()
	if err != nil {
		return false, 0, 0, fmt.Errorf("run rate limit script: %w", err)
	}
	if len(res) != 3 {
		return false, 0, 0, fmt.Errorf("unexpected rate limit script result length: %d", len(res))
	}

	allowedInt, ok := res[0].(int64)
	if !ok {
		return false, 0, 0, fmt.Errorf("unexpected allowed type: %T", res[0])
	}
	remainingStr, ok := res[1].(string)
	if !ok {
		return false, 0, 0, fmt.Errorf("unexpected remaining type: %T", res[1])
	}
	remaining, err := strconv.ParseFloat(remainingStr, 64)
	if err != nil {
		return false, 0, 0, fmt.Errorf("parse remaining tokens: %w", err)
	}
	retryAfterMs, ok := res[2].(int64)
	if !ok {
		return false, 0, 0, fmt.Errorf("unexpected retry_after_ms type: %T", res[2])
	}

	return allowedInt == 1, remaining, retryAfterMs, nil
}
