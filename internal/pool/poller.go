package pool

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/domain"
)

// Claimer is implemented by storage.Repository — abstracted here (rather than importing
// storage directly) so the pool package stays decoupled from storage's concrete type and so
// tests can supply a fake. Signature mirrors storage.Repository.ClaimNextJob exactly.
type Claimer interface {
	ClaimNextJob(ctx context.Context, workerID string, leaseDuration time.Duration) (*domain.Job, error)
}

// RunPoller periodically claims work from Postgres and offers it to the in-memory pool. This
// is what makes retry_pending jobs (whose next_run_at has just elapsed) and reaper-reclaimed
// jobs automatically flow back into processing without any HTTP request triggering them —
// implementation.md §8.3.
//
// The poller only claims a NEW job once local channel capacity is confirmed available (via
// hasCapacity), and simply waits for the next tick otherwise. This avoids starting a job's
// lease clock in Postgres (ClaimNextJob marks it `running` immediately) only to have nowhere
// to put it locally — see implementation.md §8.4's inline rationale.
func RunPoller(ctx context.Context, claimer Claimer, submit func(domain.Job) error, hasCapacity func() bool, pollerID string, leaseDuration, pollInterval time.Duration) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			slog.Info("poller stopping", "poller_id", pollerID)
			return
		case <-ticker.C:
			if !hasCapacity() {
				continue // don't claim (and start its lease clock) if we can't submit it immediately
			}
			job, err := claimer.ClaimNextJob(ctx, pollerID, leaseDuration)
			if err != nil {
				slog.Error("poller claim failed", "poller_id", pollerID, "error", err)
				continue
			}
			if job == nil {
				continue // nothing claimable right now
			}
			if err := submit(*job); err != nil {
				// Extremely unlikely given the hasCapacity() check above, but if the pool
				// filled in the narrow window between the check and Submit, the job is left
				// `running` with a live lease in Postgres — the reaper (Phase 5) will reclaim
				// it once that lease lapses, since this worker never heartbeats it. Logged
				// loudly because it indicates a hasCapacity()/Submit() race worth investigating
				// if seen frequently, not a silent data-loss path.
				logStrandedClaim(pollerID, job.ID, err)
			}
		}
	}
}

func logStrandedClaim(pollerID string, jobID uuid.UUID, err error) {
	slog.Error("claimed job but pool rejected it; will self-heal via reaper on lease expiry",
		"poller_id", pollerID, "job_id", jobID, "error", err)
}
