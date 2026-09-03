// Package httpapi implements GhostGuard's HTTP surface: job submission, job status lookup,
// liveness, and (in server.go) the Prometheus /metrics route. See implementation.md Phase 2.5
// and Phase 8.
package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/domain"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/metrics"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/pool"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/storage"
)

// Handler holds the dependencies every HTTP endpoint needs: the repository for persistence,
// the worker pool for job submission, and the default retry ceiling applied when a request
// doesn't specify its own max_attempts.
type Handler struct {
	repo               *storage.Repository
	pool               *pool.Pool
	defaultMaxAttempts int
}

// NewHandler constructs a Handler. Called once from cmd/ghostguard/main.go (Phase 8.5).
func NewHandler(repo *storage.Repository, p *pool.Pool, defaultMaxAttempts int) *Handler {
	return &Handler{repo: repo, pool: p, defaultMaxAttempts: defaultMaxAttempts}
}

type createProbeRequest struct {
	TargetURL   string `json:"target_url"`
	Method      string `json:"method,omitempty"`
	MaxAttempts int    `json:"max_attempts,omitempty"`
}

type errorResponse struct {
	Error string `json:"error"`
}

// probeStatusResponse is what GET /probes/{id} returns: the mutable pointer row plus the
// full immutable execution history, so a caller never needs a second request to see both.
type probeStatusResponse struct {
	Job        domain.Job              `json:"job"`
	Executions []domain.ExecutionState `json:"executions"`
}

// CreateProbe handles POST /probes. Implements the backpressure contract from
// implementation.md §2.5/§2.6: the job's pointer row is persisted to Postgres FIRST (the
// durable source of truth), then offered to the in-memory pool. A full queue returns 503 with
// Retry-After rather than blocking — the job is not lost, since it already sits in Postgres as
// `queued` and will be picked up by the DB-to-channel poller (Phase 8.4) on a later tick.
func (h *Handler) CreateProbe(w http.ResponseWriter, r *http.Request) {
	var req createProbeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid JSON body"})
		return
	}
	if req.TargetURL == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "target_url is required"})
		return
	}

	maxAttempts := req.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = h.defaultMaxAttempts
	}
	job := domain.NewJob(req.TargetURL, req.Method, maxAttempts)

	if err := h.repo.InsertJob(r.Context(), job); err != nil {
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to persist job"})
		return
	}

	if err := h.pool.Submit(job); err != nil {
		if errors.Is(err, pool.ErrQueueFull) {
			// THE BACKPRESSURE CONTRACT: queue is saturated. Tell the client to back off
			// instead of piling more work onto an already-overloaded system.
			w.Header().Set("Retry-After", "2")
			metrics.RecordRejection()
			writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "queue full, retry shortly"})
			return
		}
		// pool.ErrPoolClosed: shutting down, no longer accepting new work.
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "server shutting down"})
		return
	}

	writeJSON(w, http.StatusAccepted, job)
}

// GetProbe handles GET /probes/{id} — returns current status plus full execution history.
func (h *Handler) GetProbe(w http.ResponseWriter, r *http.Request) {
	idParam := chi.URLParam(r, "id")
	id, err := uuid.Parse(idParam)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid job id"})
		return
	}

	job, err := h.repo.GetJob(r.Context(), id)
	if err != nil {
		if errors.Is(err, storage.ErrJobNotFound) {
			writeJSON(w, http.StatusNotFound, errorResponse{Error: "job not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to fetch job"})
		return
	}

	executions, err := h.repo.ListExecutions(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "failed to fetch executions"})
		return
	}

	writeJSON(w, http.StatusOK, probeStatusResponse{Job: job, Executions: executions})
}

// Healthz handles GET /healthz — a plain liveness probe. It deliberately does not touch the
// database; by the time this route is registered and serving (implementation.md §8.2 step 7),
// the DB pool and worker pool are already known-good, so this endpoint only needs to answer
// "is the HTTP process itself alive".
func (h *Handler) Healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
