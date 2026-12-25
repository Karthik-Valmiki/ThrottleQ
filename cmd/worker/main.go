package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/oklog/ulid/v2"

	"throttleq/internal/config"
	"throttleq/internal/db"
	"throttleq/internal/executor"
	"throttleq/internal/model"
	"throttleq/internal/queue"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	cfg := config.Load()
	workerID := buildWorkerID()

	repo, err := db.Open(cfg.MySQLDSN, cfg.MySQLMaxOpenConns, cfg.MySQLMaxIdleConns)
	if err != nil {
		logger.Error("failed to initialize mysql", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := repo.Close(); err != nil {
			logger.Error("mysql close error", "error", err)
		}
	}()

	rdb, err := queue.NewRedisClient(cfg)
	if err != nil {
		logger.Error("failed to initialize redis", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := rdb.Close(); err != nil {
			logger.Error("redis close error", "error", err)
		}
	}()

	q := queue.New(rdb, cfg.StreamName, cfg.ConsumerGroup)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := q.EnsureConsumerGroup(ctx); err != nil {
		logger.Error("failed to ensure consumer group", "error", err)
		os.Exit(1)
	}

	concurrency := cfg.WorkerConcurrency
	if concurrency < 1 {
		concurrency = 1
	}

	// Bounded channel enforces backpressure between the Redis dispatcher and worker goroutines,
	// preventing unbounded goroutine creation and OOM during traffic spikes.
	jobsCh := make(chan queue.Message, concurrency*2)
	exec := &executor.SimulatedExecutor{}

	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			for msg := range jobsCh {
				processMessage(ctx, repo, q, exec, cfg.JobTimeout(), workerID, slot, msg, logger)
			}
		}(i)
	}

	logger.Info("worker pool started",
		"worker_id", workerID,
		"stream", cfg.StreamName,
		"group", cfg.ConsumerGroup,
		"concurrency", concurrency,
		"buffer_size", cap(jobsCh),
	)

	dispatchLoop(ctx, q, workerID, int64(concurrency), jobsCh, logger)

	// Closing jobsCh after the dispatcher stops lets workers drain already-buffered messages cleanly.
	close(jobsCh)
	wg.Wait()
	logger.Info("worker pool stopped", "worker_id", workerID)
}

func dispatchLoop(
	ctx context.Context,
	q *queue.Queue,
	workerID string,
	batchSize int64,
	jobsCh chan<- queue.Message,
	logger *slog.Logger,
) {
	for {
		if ctx.Err() != nil {
			return
		}

		msgs, err := q.ReadGroup(ctx, workerID, batchSize, 2*time.Second)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Error("readgroup failed", "worker_id", workerID, "error", err)
			timer := time.NewTimer(500 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			continue
		}

		for _, msg := range msgs {
			select {
			case jobsCh <- msg:
			case <-ctx.Done():
				return
			}
		}
	}
}

func processMessage(
	parentCtx context.Context,
	repo *db.Repository,
	q *queue.Queue,
	exec executor.Executor,
	jobTimeout time.Duration,
	workerID string,
	slot int,
	msg queue.Message,
	logger *slog.Logger,
) {
	log := logger.With("worker_id", workerID, "slot", slot, "message_id", msg.ID, "job_id", msg.JobID)

	if msg.JobID == "" {
		log.Warn("stream message missing job_id; acknowledging")
		ackWithTimeout(q, msg.ID, log)
		return
	}

	jobCtx, cancel := context.WithTimeout(parentCtx, jobTimeout)
	defer cancel()

	job, err := repo.GetJobByID(jobCtx, msg.JobID)
	if err != nil {
		if errors.Is(err, db.ErrJobNotFound) {
			log.Warn("job row not found; acknowledging orphan message")
			ackWithTimeout(q, msg.ID, log)
			return
		}
		log.Error("failed to fetch job", "error", err)
		return
	}

	if err := repo.UpdateJobStatusSimple(jobCtx, job.ID, model.StatusRunning, ""); err != nil {
		log.Error("failed to mark job RUNNING", "error", err)
		return
	}

	start := time.Now()
	execErr := exec.Execute(jobCtx, job.Payload)
	durationMs := time.Since(start).Milliseconds()

	// Use a fresh short-timeout context for final persistence and XACK so an expired jobCtx
	// does not block recording the FAILED status or acknowledging the stream entry.
	persistCtx, persistCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer persistCancel()

	if execErr != nil {
		if err := repo.UpdateJobStatusSimple(persistCtx, job.ID, model.StatusFailed, execErr.Error()); err != nil {
			log.Error("failed to mark job FAILED", "error", err)
			return
		}
		log.Info("job failed", "duration_ms", durationMs, "error", execErr)
	} else {
		if err := repo.UpdateJobStatusSimple(persistCtx, job.ID, model.StatusSuccess, ""); err != nil {
			log.Error("failed to mark job SUCCESS", "error", err)
			return
		}
		log.Info("job succeeded", "duration_ms", durationMs)
	}

	ackWithTimeout(q, msg.ID, log)
}

func ackWithTimeout(q *queue.Queue, msgID string, log *slog.Logger) {
	ackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := q.Ack(ackCtx, msgID); err != nil {
		log.Error("failed to ack message", "error", err)
	}
}

func buildWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "worker"
	}
	suffix := ulid.Make().String()
	id := fmt.Sprintf("%s-%d-%s", host, os.Getpid(), suffix[len(suffix)-8:])
	if len(id) > 64 {
		id = id[:64]
	}
	return id
}
