package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"

	"throttleq/internal/db"
	"throttleq/internal/idempotency"
	"throttleq/internal/model"
	"throttleq/internal/queue"
	"throttleq/internal/ratelimit"
)

const maxPayloadBytes = 1 << 20 // 1 MiB guard against oversized ingestion bodies

// Handler serves the ThrottleQ HTTP API using Go 1.22+ stdlib routing.
type Handler struct {
	repo    *db.Repository
	queue   *queue.Queue
	limiter *ratelimit.Limiter
	idem    *idempotency.Store
	logger  *slog.Logger
}

// NewHandler constructs an API Handler with its required dependencies.
func NewHandler(
	repo *db.Repository,
	q *queue.Queue,
	limiter *ratelimit.Limiter,
	idem *idempotency.Store,
	logger *slog.Logger,
) *Handler {
	return &Handler{
		repo:    repo,
		queue:   q,
		limiter: limiter,
		idem:    idem,
		logger:  logger,
	}
}

// RegisterRoutes attaches all API routes to mux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /jobs", h.handleCreateJob)
	mux.HandleFunc("GET /jobs/{id}", h.handleGetJob)
	mux.HandleFunc("GET /healthz", h.handleHealthz)
}

func (h *Handler) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	clientID := strings.TrimSpace(r.Header.Get("X-Client-ID"))
	if clientID == "" {
		clientID = "default"
	}
	if len(clientID) > 64 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "X-Client-ID exceeds 64 characters"})
		return
	}

	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key header is required"})
		return
	}
	if len(idemKey) > 128 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key exceeds 128 characters"})
		return
	}

	// Step 1: Atomic per-client token bucket check before doing any DB or JSON work.
	allowed, remaining, retryAfterMs, err := h.limiter.Allow(ctx, clientID)
	if err != nil {
		h.logger.Error("rate limiter error", "client_id", clientID, "error", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "rate limiter unavailable"})
		return
	}
	if !allowed {
		retryAfterSec := int(math.Ceil(float64(retryAfterMs) / 1000.0))
		if retryAfterSec < 1 {
			retryAfterSec = 1
		}
		w.Header().Set("Retry-After", strconv.Itoa(retryAfterSec))
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"error":          "rate limit exceeded",
			"retry_after_ms": retryAfterMs,
			"remaining":      remaining,
		})
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxPayloadBytes)
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
		return
	}
	payloadHash := idempotency.HashPayload(rawBody)

	// Step 2: Fast-path Redis idempotency cache check.
	cached, err := h.idem.Get(ctx, clientID, idemKey)
	if err != nil {
		// Cache errors degrade gracefully to MySQL's UNIQUE constraint (source of truth).
		h.logger.Warn("idempotency cache read failed", "client_id", clientID, "error", err)
	} else if cached != nil {
		if cached.PayloadHash != payloadHash {
			writeJSON(w, http.StatusConflict, map[string]string{
				"error": "idempotency key reused with a different payload",
			})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{
			"job_id":   cached.JobID,
			"status":   model.StatusPending,
			"replayed": true,
		})
		return
	}

	// Step 3: Validate JSON payload, generate monotonic ULID, and persist in MySQL.
	if len(rawBody) == 0 || !json.Valid(rawBody) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "request body must be valid JSON"})
		return
	}

	job := &model.Job{
		ID:             ulid.Make().String(),
		ClientID:       clientID,
		IdempotencyKey: idemKey,
		PayloadHash:    payloadHash,
		Payload:        json.RawMessage(rawBody),
		Status:         model.StatusPending,
		MaxAttempts:    3,
	}

	if err := h.repo.CreateJob(ctx, job); err != nil {
		if errors.Is(err, db.ErrDuplicateIdempotencyKey) {
			existing, getErr := h.repo.GetJobByIdempotencyKey(ctx, clientID, idemKey)
			if getErr != nil {
				h.logger.Error("fetch duplicate job failed", "client_id", clientID, "error", getErr)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to resolve duplicate job"})
				return
			}
			if setErr := h.idem.Set(ctx, clientID, idemKey, existing.ID, existing.PayloadHash); setErr != nil {
				h.logger.Warn("idempotency cache write failed", "job_id", existing.ID, "error", setErr)
			}
			if existing.PayloadHash != payloadHash {
				writeJSON(w, http.StatusConflict, map[string]string{
					"error": "idempotency key reused with a different payload",
				})
				return
			}
			writeJSON(w, http.StatusAccepted, map[string]any{
				"job_id":   existing.ID,
				"status":   existing.Status,
				"replayed": true,
			})
			return
		}
		h.logger.Error("create job failed", "client_id", clientID, "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to persist job"})
		return
	}

	// Best-effort warm of the Redis idempotency cache after durable commit.
	if err := h.idem.Set(ctx, clientID, idemKey, job.ID, job.PayloadHash); err != nil {
		h.logger.Warn("idempotency cache write failed", "job_id", job.ID, "error", err)
	}

	// Step 4: Publish job_id to Redis Stream and mark enqueued_at.
	// If this fails, the row remains durable with enqueued_at IS NULL (Phase 2 reconciler target).
	if _, err := h.queue.Enqueue(ctx, job.ID); err != nil {
		h.logger.Error("enqueue job failed", "job_id", job.ID, "error", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error":  "job persisted but enqueue failed",
			"job_id": job.ID,
		})
		return
	}
	if err := h.repo.MarkEnqueued(ctx, job.ID); err != nil {
		h.logger.Error("mark enqueued failed", "job_id", job.ID, "error", err)
	}

	writeJSON(w, http.StatusAccepted, map[string]string{
		"job_id": job.ID,
		"status": string(model.StatusPending),
	})
}

func (h *Handler) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing job id"})
		return
	}

	job, err := h.repo.GetJobByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, db.ErrJobNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "job not found"})
			return
		}
		h.logger.Error("get job failed", "job_id", id, "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to fetch job"})
		return
	}

	writeJSON(w, http.StatusOK, job)
}

func (h *Handler) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	status := map[string]string{
		"mysql": "ok",
		"redis": "ok",
	}
	httpCode := http.StatusOK

	if err := h.repo.Ping(ctx); err != nil {
		status["mysql"] = err.Error()
		httpCode = http.StatusServiceUnavailable
	}
	if err := h.queue.Ping(ctx); err != nil {
		status["redis"] = err.Error()
		httpCode = http.StatusServiceUnavailable
	}

	writeJSON(w, httpCode, status)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
