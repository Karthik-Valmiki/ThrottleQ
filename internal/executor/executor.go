package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// Executor runs a single job payload under a cancellation-aware context.
type Executor interface {
	Execute(ctx context.Context, payload json.RawMessage) error
}

type simPayload struct {
	SleepMs    int     `json:"sleep_ms"`
	FailRate   float64 `json:"fail_rate"`
	ShouldFail bool    `json:"should_fail"`
}

// SimulatedExecutor mimics variable latency and transient/deterministic job failures.
type SimulatedExecutor struct{}

// Execute sleeps for sleep_ms (aborting immediately on ctx.Done()) and simulates failures.
func (s *SimulatedExecutor) Execute(ctx context.Context, payload json.RawMessage) error {
	var p simPayload
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &p); err != nil {
			return fmt.Errorf("decode job payload: %w", err)
		}
	}

	if p.SleepMs > 0 {
		// Use a stoppable timer + select rather than time.Sleep so timeouts and shutdown signals
		// release worker goroutines immediately instead of blocking until sleep_ms elapses.
		timer := time.NewTimer(time.Duration(p.SleepMs) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}

	if p.ShouldFail {
		return errors.New("simulated failure (should_fail=true)")
	}
	if p.FailRate > 0 && rand.Float64() < p.FailRate {
		return fmt.Errorf("simulated probabilistic failure (fail_rate=%.2f)", p.FailRate)
	}
	return nil
}
