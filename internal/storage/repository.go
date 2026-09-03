package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/domain"
)

var ErrJobNotFound = errors.New("job not found")

// pgUniqueViolation is Postgres's SQLSTATE code for a unique_violation.
const pgUniqueViolation = "23505"

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// InsertJob persists a brand-new job's pointer row. Called synchronously by the HTTP handler
// BEFORE the job is offered to the in-memory pool — see implementation.md §2.5 rationale.
func (r *Repository) InsertJob(ctx context.Context, job domain.Job) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO jobs (id, target_url, method, status, attempt, max_attempts, next_run_at, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`, job.ID, job.TargetURL, job.Method, job.Status, job.Attempt, job.MaxAttempts,
		job.NextRunAt, job.CreatedAt, job.UpdatedAt)
	if err != nil {
		return fmt.Errorf("insert job: %w", err)
	}
	return nil
}

// InsertExecutionState appends one immutable attempt record. Never call UPDATE/DELETE against
// job_executions — the database trigger rejects it anyway (migrations/0001_init.up.sql), but
// application code should never even try.
//
// A unique-violation on (job_id, attempt) is treated as a benign no-op rather than a fatal
// error: it means another worker already recorded this exact attempt (the narrow double-
// processing window described in implementation.md §5.5), and the record already on disk is
// just as valid as the one we tried to write.
func (r *Repository) InsertExecutionState(ctx context.Context, jobID uuid.UUID, attempt int, workerID string, state domain.ExecutionState) error {
	payload, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal execution state: %w", err)
	}
	_, err = r.pool.Exec(ctx, `
		INSERT INTO job_executions (job_id, attempt, worker_id, execution_state)
		VALUES ($1, $2, $3, $4)
	`, jobID, attempt, workerID, payload)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolation {
			return nil // benign: this (job_id, attempt) was already recorded by another worker
		}
		return fmt.Errorf("insert execution state: %w", err)
	}
	return nil
}

// GetJob returns the current pointer row for status endpoints.
//
// lease_expires_at is scanned into a nullable *time.Time first: a freshly `queued` row has
// never been claimed, so the column is NULL, and scanning straight into a non-pointer
// time.Time would panic on that (very common) case.
func (r *Repository) GetJob(ctx context.Context, id uuid.UUID) (domain.Job, error) {
	var j domain.Job
	var leaseExpiresAt *time.Time
	err := r.pool.QueryRow(ctx, `
		SELECT id, target_url, method, status, attempt, max_attempts, next_run_at,
		       COALESCE(lease_owner, ''), lease_expires_at, created_at, updated_at
		FROM jobs WHERE id = $1
	`, id).Scan(&j.ID, &j.TargetURL, &j.Method, &j.Status, &j.Attempt, &j.MaxAttempts,
		&j.NextRunAt, &j.LeaseOwner, &leaseExpiresAt, &j.CreatedAt, &j.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Job{}, ErrJobNotFound
	}
	if err != nil {
		return domain.Job{}, fmt.Errorf("get job: %w", err)
	}
	if leaseExpiresAt != nil {
		j.LeaseExpiresAt = *leaseExpiresAt
	}
	return j, nil
}

// ListExecutions returns the full immutable history for a job, oldest first.
func (r *Repository) ListExecutions(ctx context.Context, jobID uuid.UUID) ([]domain.ExecutionState, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT execution_state FROM job_executions WHERE job_id = $1 ORDER BY attempt ASC
	`, jobID)
	if err != nil {
		return nil, fmt.Errorf("list executions: %w", err)
	}
	defer rows.Close()

	var states []domain.ExecutionState
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan execution row: %w", err)
		}
		var s domain.ExecutionState
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, fmt.Errorf("unmarshal execution state: %w", err)
		}
		states = append(states, s)
	}
	return states, rows.Err()
}

// MarkSucceeded finalizes a job as terminally successful. Idempotent — safe to call twice.
func (r *Repository) MarkSucceeded(ctx context.Context, jobID uuid.UUID) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE jobs SET status = 'succeeded', lease_owner = NULL, lease_expires_at = NULL
		WHERE id = $1
	`, jobID)
	return err
}

// MarkDeadLetter finalizes a job as terminally failed after exhausting all attempts.
// Idempotent — safe to call twice.
func (r *Repository) MarkDeadLetter(ctx context.Context, jobID uuid.UUID) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE jobs SET status = 'dead_letter', lease_owner = NULL, lease_expires_at = NULL
		WHERE id = $1
	`, jobID)
	return err
}

// ScheduleRetry records a failed attempt's outcome on the pointer row and schedules the next
// attempt at runAt (computed by the exponential-backoff-with-jitter algorithm, Phase 6).
func (r *Repository) ScheduleRetry(ctx context.Context, jobID uuid.UUID, nextAttempt int, runAt time.Time) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'retry_pending', attempt = $2, next_run_at = $3,
		    lease_owner = NULL, lease_expires_at = NULL
		WHERE id = $1
	`, jobID, nextAttempt, runAt)
	return err
}
