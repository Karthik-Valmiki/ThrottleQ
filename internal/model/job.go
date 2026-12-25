package model

import (
	"encoding/json"
	"time"
)

// Status mirrors the MySQL jobs.status ENUM values.
type Status string

const (
	StatusPending    Status = "PENDING"
	StatusRunning    Status = "RUNNING"
	StatusSuccess    Status = "SUCCESS"
	StatusFailed     Status = "FAILED"
	StatusDeadLetter Status = "DEAD_LETTER"
)

// Job represents a single row in the jobs table.
type Job struct {
	ID             string          `json:"id"`
	ClientID       string          `json:"client_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	PayloadHash    string          `json:"payload_hash"`
	Payload        json.RawMessage `json:"payload"`
	Status         Status          `json:"status"`
	AttemptID      uint32          `json:"attempt_id"`
	MaxAttempts    uint32          `json:"max_attempts"`
	WorkerID       *string         `json:"worker_id,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
	EnqueuedAt     *time.Time      `json:"enqueued_at,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	CompletedAt    *time.Time      `json:"completed_at,omitempty"`
	UpdatedAt      time.Time       `json:"updated_at"`
}
