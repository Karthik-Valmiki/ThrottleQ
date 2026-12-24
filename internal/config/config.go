package config

import (
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

// Config holds all runtime settings loaded from .env and process environment variables.
type Config struct {
	AppEnv  string
	APIPort string

	MySQLDSN          string
	MySQLMaxOpenConns int
	MySQLMaxIdleConns int

	RedisAddr     string
	RedisPassword string
	RedisDB       int

	RateLimitCapacity     int
	RateLimitRefillPerSec float64

	StreamName            string
	RetryZSet             string
	ConsumerGroup         string
	WorkerConcurrency     int
	JobTimeoutSec         int
	ZombieIdleMs          int64
	ReconcilerIntervalSec int
	ReaperIntervalSec     int
}

// Load reads .env if present (ignoring missing file so real env vars work in production)
// and populates Config with typed defaults.
func Load() *Config {
	_ = godotenv.Load()

	return &Config{
		AppEnv:  getEnv("APP_ENV", "local"),
		APIPort: getEnv("API_PORT", "8080"),

		MySQLDSN:          getEnv("MYSQL_DSN", "root:@tcp(127.0.0.1:3306)/throttleq?parseTime=true&loc=UTC&multiStatements=false"),
		MySQLMaxOpenConns: getEnvInt("MYSQL_MAX_OPEN_CONNS", 50),
		MySQLMaxIdleConns: getEnvInt("MYSQL_MAX_IDLE_CONNS", 25),

		RedisAddr:     getEnv("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword: getEnv("REDIS_PASSWORD", ""),
		RedisDB:       getEnvInt("REDIS_DB", 0),

		RateLimitCapacity:     getEnvInt("RATE_LIMIT_CAPACITY", 100),
		RateLimitRefillPerSec: getEnvFloat("RATE_LIMIT_REFILL_PER_SEC", 50),

		StreamName:            getEnv("STREAM_NAME", "jobs:stream"),
		RetryZSet:             getEnv("RETRY_ZSET", "jobs:retry"),
		ConsumerGroup:         getEnv("CONSUMER_GROUP", "workers"),
		WorkerConcurrency:     getEnvInt("WORKER_CONCURRENCY", 16),
		JobTimeoutSec:         getEnvInt("JOB_TIMEOUT_SEC", 30),
		ZombieIdleMs:          getEnvInt64("ZOMBIE_IDLE_MS", 30000),
		ReconcilerIntervalSec: getEnvInt("RECONCILER_INTERVAL_SEC", 5),
		ReaperIntervalSec:     getEnvInt("REAPER_INTERVAL_SEC", 10),
	}
}

// JobTimeout returns the per-job execution timeout as a time.Duration.
func (c *Config) JobTimeout() time.Duration {
	if c.JobTimeoutSec <= 0 {
		return 30 * time.Second
	}
	return time.Duration(c.JobTimeoutSec) * time.Second
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func getEnvInt64(key string, fallback int64) int64 {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}

func getEnvFloat(key string, fallback float64) float64 {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback
	}
	return f
}
