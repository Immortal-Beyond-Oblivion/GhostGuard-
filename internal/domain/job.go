package domain

import (
	"time"

	"github.com/google/uuid"
)

// JobStatus is the closed set of states for a probe job.
type JobStatus string

const (
	StatusQueued       JobStatus = "queued"
	StatusRunning      JobStatus = "running"
	StatusRetryPending JobStatus = "retry_pending"
	StatusSucceeded    JobStatus = "succeeded"
	StatusDeadLetter   JobStatus = "dead_letter"
)

// Job is the mutable current-state row for a submitted probe.
type Job struct {
	ID             uuid.UUID
	TargetURL      string
	Method         string
	Status         JobStatus
	Attempt        int
	MaxAttempts    int
	NextRunAt      time.Time
	LeaseOwner     string
	LeaseExpiresAt time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// NewJob constructs an immediately claimable job with safe defaults.
func NewJob(targetURL, method string, maxAttempts int) Job {
	now := time.Now().UTC()
	if method == "" {
		method = "GET"
	}
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	return Job{
		ID: uuid.New(), TargetURL: targetURL, Method: method, Status: StatusQueued,
		MaxAttempts: maxAttempts, NextRunAt: now, CreatedAt: now, UpdatedAt: now,
	}
}

// LatencyTiming captures timings from the HTTP trace hooks.
type LatencyTiming struct {
	DNSStart      time.Time `json:"dns_start,omitempty"`
	DNSDone       time.Time `json:"dns_done,omitempty"`
	DNSDurationMS float64   `json:"dns_duration_ms"`
	ConnectStart  time.Time `json:"connect_start,omitempty"`
	ConnectDone   time.Time `json:"connect_done,omitempty"`
	TCPDurationMS float64   `json:"tcp_duration_ms"`
	TLSStart      time.Time `json:"tls_start,omitempty"`
	TLSDone       time.Time `json:"tls_done,omitempty"`
	TLSDurationMS float64   `json:"tls_duration_ms"`
	RequestStart  time.Time `json:"request_start,omitempty"`
	FirstByteAt   time.Time `json:"first_byte_at,omitempty"`
	TTFBMS        float64   `json:"ttfb_ms"`
	TotalMS       float64   `json:"total_ms"`
	ConnReused    bool      `json:"conn_reused"`
}

// ExecutionState is an immutable record of a single probe attempt.
type ExecutionState struct {
	JobID      uuid.UUID     `json:"job_id"`
	Attempt    int           `json:"attempt"`
	WorkerID   string        `json:"worker_id"`
	StartedAt  time.Time     `json:"started_at"`
	FinishedAt time.Time     `json:"finished_at"`
	Outcome    string        `json:"outcome"`
	HTTPStatus int           `json:"http_status,omitempty"`
	Error      string        `json:"error,omitempty"`
	Timing     LatencyTiming `json:"timing"`
}
