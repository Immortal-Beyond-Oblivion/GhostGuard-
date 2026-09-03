package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/domain"
)

// ClaimNextJob atomically claims exactly one claimable job for workerID, or returns
// (nil, nil) if there is currently no claimable work — this is not an error, just "queue empty".
//
// THE ZERO-CONTENTION GUARANTEE:
//
//	FOR UPDATE   → prevents two transactions from claiming the same row
//	SKIP LOCKED  → prevents a worker from blocking on a row another worker is concurrently
//	               claiming; it just moves on to the next candidate
//
// Together, N workers calling ClaimNextJob concurrently each get a DIFFERENT row (or nil),
// with no worker ever waiting on another worker's transaction to commit. See
// implementation.md §5.2/§5.3.
func (r *Repository) ClaimNextJob(ctx context.Context, workerID string, leaseDuration time.Duration) (*domain.Job, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin claim tx: %w", err)
	}
	defer tx.Rollback(ctx) // no-op if committed below

	var job domain.Job
	err = tx.QueryRow(ctx, `
		SELECT id, target_url, method, attempt, max_attempts
		FROM jobs
		WHERE status IN ('queued', 'retry_pending')
		  AND next_run_at <= now()
		ORDER BY next_run_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT 1
	`).Scan(&job.ID, &job.TargetURL, &job.Method, &job.Attempt, &job.MaxAttempts)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // nothing claimable right now — not an error
	}
	if err != nil {
		return nil, fmt.Errorf("select claimable job: %w", err)
	}

	leaseExpiry := time.Now().Add(leaseDuration)
	_, err = tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'running', lease_owner = $2, lease_expires_at = $3
		WHERE id = $1
	`, job.ID, workerID, leaseExpiry)
	if err != nil {
		return nil, fmt.Errorf("mark job running: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit claim tx: %w", err)
	}

	job.Status = domain.StatusRunning
	job.LeaseOwner = workerID
	job.LeaseExpiresAt = leaseExpiry
	return &job, nil
}

// HeartbeatLease extends the lease on a job the caller currently owns and is still actively
// processing. It is a conditional UPDATE (WHERE lease_owner = workerID) — if another process
// already reclaimed this job (because the previous lease expired before this heartbeat landed),
// the WHERE clause matches zero rows and rowsAffected == 0, signaling the caller should abort
// processing rather than write a now-orphaned execution state. See implementation.md §5.2.
func (r *Repository) HeartbeatLease(ctx context.Context, jobID uuid.UUID, workerID string, leaseDuration time.Duration) (stillOwned bool, err error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET lease_expires_at = now() + $3::interval
		WHERE id = $1 AND lease_owner = $2 AND status = 'running'
	`, jobID, workerID, leaseDuration.String())
	if err != nil {
		return false, fmt.Errorf("heartbeat lease: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// ReclaimStrandedJobs is the reaper's core operation: find every job stuck in `running` whose
// lease has expired (meaning whatever worker held it is presumed dead) and return it to the
// claimable pool. No coordination with other reaper instances is required — this single
// UPDATE...WHERE is itself atomic and safe to run concurrently from multiple app instances.
func (r *Repository) ReclaimStrandedJobs(ctx context.Context) (int64, error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'retry_pending',
		    lease_owner = NULL,
		    lease_expires_at = NULL,
		    next_run_at = now()
		WHERE status = 'running' AND lease_expires_at < now()
	`)
	if err != nil {
		return 0, fmt.Errorf("reclaim stranded jobs: %w", err)
	}
	return tag.RowsAffected(), nil
}

// RunReaper starts the periodic + startup reclamation sweep. Call this once from main() after
// the DB pool is ready and BEFORE the HTTP server starts accepting traffic (implementation.md
// §8.2 step 3), then let it keep running in the background for the process lifetime.
func RunReaper(ctx context.Context, repo *Repository, interval time.Duration) {
	// Immediate sweep on startup — catches anything stranded by a PREVIOUS crashed instance
	// before this instance begins serving.
	if n, err := repo.ReclaimStrandedJobs(ctx); err != nil {
		slog.Error("startup reaper sweep failed", "error", err)
	} else if n > 0 {
		slog.Warn("reclaimed stranded jobs on startup", "count", n)
	}

	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				n, err := repo.ReclaimStrandedJobs(ctx)
				if err != nil {
					slog.Error("periodic reaper sweep failed", "error", err)
					continue
				}
				if n > 0 {
					slog.Warn("reclaimed stranded jobs", "count", n)
				}
			}
		}
	}()
}
