package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"

	"throttleq/internal/model"
)

const mysqlErrDuplicateEntry = 1062

var (
	// ErrDuplicateIdempotencyKey is returned when UNIQUE(client_id, idempotency_key) is violated.
	ErrDuplicateIdempotencyKey = errors.New("duplicate idempotency key")
	// ErrJobNotFound is returned when no row matches the query.
	ErrJobNotFound = errors.New("job not found")
)

// Repository wraps a pooled MySQL connection for job persistence.
type Repository struct {
	db *sql.DB
}

// Open initializes a tuned InnoDB connection pool and verifies connectivity within 3 seconds.
func Open(dsn string, maxOpen, maxIdle int) (*Repository, error) {
	conn, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}

	// Explicit pool bounds prevent exhausting InnoDB thread/connection limits under burst traffic
	// while keeping warm connections ready. Lifetime recycling avoids stale NAT/server-side sockets.
	conn.SetMaxOpenConns(maxOpen)
	conn.SetMaxIdleConns(maxIdle)
	conn.SetConnMaxLifetime(5 * time.Minute)
	conn.SetConnMaxIdleTime(2 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := conn.PingContext(ctx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}

	return &Repository{db: conn}, nil
}

// Ping checks MySQL availability for readiness/health probes.
func (r *Repository) Ping(ctx context.Context) error {
	return r.db.PingContext(ctx)
}

// Close releases all pooled database connections.
func (r *Repository) Close() error {
	return r.db.Close()
}

// CreateJob persists a new job in PENDING state.
// MySQL error 1062 is mapped to ErrDuplicateIdempotencyKey so callers can handle concurrent replays safely.
func (r *Repository) CreateJob(ctx context.Context, job *model.Job) error {
	maxAttempts := job.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = 3
	}

	const query = `
		INSERT INTO jobs (id, client_id, idempotency_key, payload_hash, payload, status, max_attempts)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`
	_, err := r.db.ExecContext(
		ctx,
		query,
		job.ID,
		job.ClientID,
		job.IdempotencyKey,
		job.PayloadHash,
		[]byte(job.Payload),
		model.StatusPending,
		maxAttempts,
	)
	if err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == mysqlErrDuplicateEntry {
			return ErrDuplicateIdempotencyKey
		}
		return fmt.Errorf("insert job: %w", err)
	}

	job.Status = model.StatusPending
	job.MaxAttempts = maxAttempts
	return nil
}

const selectJobCols = `
	id, client_id, idempotency_key, payload_hash, payload, status,
	attempt_id, max_attempts, worker_id, last_error,
	enqueued_at, created_at, started_at, completed_at, updated_at
`

// GetJobByID fetches a job by its ULID primary key.
func (r *Repository) GetJobByID(ctx context.Context, id string) (*model.Job, error) {
	query := "SELECT " + selectJobCols + " FROM jobs WHERE id = ?"
	return r.scanJob(r.db.QueryRowContext(ctx, query, id))
}

// GetJobByIdempotencyKey fetches a job using the unique (client_id, idempotency_key) index.
func (r *Repository) GetJobByIdempotencyKey(ctx context.Context, clientID, key string) (*model.Job, error) {
	query := "SELECT " + selectJobCols + " FROM jobs WHERE client_id = ? AND idempotency_key = ?"
	return r.scanJob(r.db.QueryRowContext(ctx, query, clientID, key))
}

// MarkEnqueued records the first successful Redis Stream publish timestamp.
// Guarding on `enqueued_at IS NULL` keeps the operation idempotent.
func (r *Repository) MarkEnqueued(ctx context.Context, id string) error {
	const query = `
		UPDATE jobs
		SET enqueued_at = CURRENT_TIMESTAMP(6)
		WHERE id = ? AND enqueued_at IS NULL
	`
	if _, err := r.db.ExecContext(ctx, query, id); err != nil {
		return fmt.Errorf("mark enqueued %s: %w", id, err)
	}
	return nil
}

// UpdateJobStatusSimple is a temporary Phase 1 helper to transition a job to RUNNING, SUCCESS, or FAILED.
// Phase 2 replaces this with fencing-token-guarded transitions and job_attempts audit rows.
func (r *Repository) UpdateJobStatusSimple(ctx context.Context, id string, status model.Status, lastError string) error {
	var (
		err error
	)
	switch status {
	case model.StatusRunning:
		_, err = r.db.ExecContext(ctx,
			`UPDATE jobs SET status = 'RUNNING', started_at = CURRENT_TIMESTAMP(6) WHERE id = ?`,
			id,
		)
	case model.StatusSuccess:
		_, err = r.db.ExecContext(ctx,
			`UPDATE jobs SET status = 'SUCCESS', completed_at = CURRENT_TIMESTAMP(6) WHERE id = ?`,
			id,
		)
	case model.StatusFailed:
		_, err = r.db.ExecContext(ctx,
			`UPDATE jobs SET status = 'FAILED', completed_at = CURRENT_TIMESTAMP(6), last_error = ? WHERE id = ?`,
			lastError, id,
		)
	default:
		return fmt.Errorf("unsupported status transition: %s", status)
	}
	if err != nil {
		return fmt.Errorf("update job %s status to %s: %w", id, status, err)
	}
	return nil
}

func (r *Repository) scanJob(row *sql.Row) (*model.Job, error) {
	var (
		j           model.Job
		payload     []byte
		workerID    sql.NullString
		lastError   sql.NullString
		enqueuedAt  sql.NullTime
		startedAt   sql.NullTime
		completedAt sql.NullTime
	)

	err := row.Scan(
		&j.ID,
		&j.ClientID,
		&j.IdempotencyKey,
		&j.PayloadHash,
		&payload,
		&j.Status,
		&j.AttemptID,
		&j.MaxAttempts,
		&workerID,
		&lastError,
		&enqueuedAt,
		&j.CreatedAt,
		&startedAt,
		&completedAt,
		&j.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrJobNotFound
		}
		return nil, fmt.Errorf("scan job: %w", err)
	}

	j.Payload = payload
	if workerID.Valid {
		v := workerID.String
		j.WorkerID = &v
	}
	if lastError.Valid {
		v := lastError.String
		j.LastError = &v
	}
	if enqueuedAt.Valid {
		t := enqueuedAt.Time
		j.EnqueuedAt = &t
	}
	if startedAt.Valid {
		t := startedAt.Time
		j.StartedAt = &t
	}
	if completedAt.Valid {
		t := completedAt.Time
		j.CompletedAt = &t
	}

	return &j, nil
}
