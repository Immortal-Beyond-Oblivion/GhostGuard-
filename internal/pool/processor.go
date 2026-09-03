package pool

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/domain"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/prober"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/retry"
)

// JobRepository is the subset of storage.Repository the processor needs, declared as an
// interface so unit tests can supply an in-memory fake instead of a real Postgres pool.
// Signatures mirror storage.Repository exactly (uuid.UUID job IDs, not the dependency-free
// placeholder from implementation.md §6.4 — this repo already depends on google/uuid
// everywhere else, so there's no reason to abstract it away here).
type JobRepository interface {
	InsertExecutionState(ctx context.Context, jobID uuid.UUID, attempt int, workerID string, state domain.ExecutionState) error
	ScheduleRetry(ctx context.Context, jobID uuid.UUID, nextAttempt int, runAt time.Time) error
	MarkSucceeded(ctx context.Context, jobID uuid.UUID) error
	MarkDeadLetter(ctx context.Context, jobID uuid.UUID) error
	HeartbeatLease(ctx context.Context, jobID uuid.UUID, workerID string, leaseDuration time.Duration) (bool, error)
}

// Dependencies bundles everything BuildProcessor needs to assemble the per-job worker
// function: instrumentation (prober), persistence (repo), lease heartbeating, and retry
// scheduling. See implementation.md §6.4.
type Dependencies struct {
	Repo          JobRepository
	Prober        *prober.Prober
	Backoff       retry.Backoff
	ProbeTimeout  time.Duration
	LeaseDuration time.Duration
	// OnMetrics is called once per completed attempt. May be nil (e.g. in tests) — callers
	// must guard against that, since Phase 7 (metrics) hasn't wired a real implementation in
	// yet at the point this file is written.
	OnMetrics func(state domain.ExecutionState, retried, deadLettered bool)
}

// BuildProcessor returns the JobProcessor closure the Pool invokes for every dequeued job.
// This is where instrumentation (Phase 3), persistence (Phase 4), lease heartbeating
// (Phase 5), and retry scheduling (Phase 6) all come together for a single attempt.
func BuildProcessor(deps Dependencies) JobProcessor {
	return func(ctx context.Context, job domain.Job, workerID string) {
		probeCtx, cancel := context.WithTimeout(ctx, deps.ProbeTimeout)
		defer cancel()

		hbCtx, cancelHB := context.WithCancel(probeCtx)
		go heartbeatLoop(hbCtx, deps.Repo, job.ID, workerID, deps.LeaseDuration, cancelHB)

		started := time.Now()
		result := deps.Prober.Probe(probeCtx, job.Method, job.TargetURL)
		cancelHB()

		state := domain.ExecutionState{
			JobID:      job.ID,
			Attempt:    job.Attempt,
			WorkerID:   workerID,
			StartedAt:  started,
			FinishedAt: time.Now(),
			Timing:     result.Timing,
		}

		// Retry classification (implementation.md §6.2): GhostGuard is a monitoring tool, so
		// a target legitimately returning any HTTP status (including 4xx) is a SUCCESSFUL
		// probe — the measurement itself succeeded. Only transport-level failures, timeouts,
		// and the target's own 5xx are worth retrying.
		retryable := false
		switch {
		case result.Err != nil:
			state.Error = result.Err.Error()
			if errors.Is(result.Err, context.DeadlineExceeded) {
				state.Outcome = "timeout"
			} else {
				state.Outcome = "error"
			}
			retryable = true
		default:
			state.HTTPStatus = result.StatusCode
			state.Outcome = "success"
			retryable = result.StatusCode >= 500
		}

		if err := deps.Repo.InsertExecutionState(ctx, job.ID, job.Attempt, workerID, state); err != nil {
			slog.Error("failed to persist execution state", "job_id", job.ID, "error", err)
			// Do not attempt to also finalize job status if we couldn't even record what
			// happened — leave the lease to expire naturally and let the reaper (Phase 5)
			// reclaim it, rather than risk marking succeeded/retry on top of an unrecorded
			// attempt.
			return
		}

		nextAttempt := job.Attempt + 1
		willRetry := retryable && nextAttempt < job.MaxAttempts
		willDeadLetter := retryable && !willRetry

		if deps.OnMetrics != nil {
			deps.OnMetrics(state, willRetry, willDeadLetter)
		}

		switch {
		case willRetry:
			delay := deps.Backoff.Next(job.Attempt)
			if err := deps.Repo.ScheduleRetry(ctx, job.ID, nextAttempt, time.Now().Add(delay)); err != nil {
				slog.Error("failed to schedule retry", "job_id", job.ID, "error", err)
			}
		case willDeadLetter:
			if err := deps.Repo.MarkDeadLetter(ctx, job.ID); err != nil {
				slog.Error("failed to mark dead letter", "job_id", job.ID, "error", err)
			}
		default:
			if err := deps.Repo.MarkSucceeded(ctx, job.ID); err != nil {
				slog.Error("failed to mark succeeded", "job_id", job.ID, "error", err)
			}
		}
	}
}

// heartbeatLoop periodically extends the lease on jobID while the worker is actively
// processing it. If HeartbeatLease reports the lease is no longer ours (another process
// already reclaimed it after our lease lapsed), we abort via the supplied cancel func so the
// in-flight probe's context is cancelled and we never write a now-orphaned execution state —
// see implementation.md §5.4/§5.5.
func heartbeatLoop(ctx context.Context, repo JobRepository, jobID uuid.UUID, workerID string, leaseDuration time.Duration, abort context.CancelFunc) {
	ticker := time.NewTicker(leaseDuration / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ok, err := repo.HeartbeatLease(ctx, jobID, workerID, leaseDuration)
			if err != nil {
				slog.Error("heartbeat error", "job_id", jobID, "error", err)
				continue
			}
			if !ok {
				slog.Warn("lease lost mid-processing; aborting to avoid split-brain write", "job_id", jobID)
				abort()
				return
			}
		}
	}
}
