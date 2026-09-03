// Package metrics defines GhostGuard's Prometheus collectors and the glue functions that
// record observations from the pool/prober/storage layers. See implementation.md Phase 7 for
// design rationale (gauge vs counter vs histogram choices, label-cardinality discipline).
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/domain"
)

var (
	QueueDepth = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ghostguard_queue_depth",
		Help: "Current number of jobs buffered in the in-memory dispatch channel.",
	})

	QueueCapacity = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ghostguard_queue_capacity",
		Help: "Fixed capacity of the bounded dispatch channel (set once at startup).",
	})

	ActiveWorkers = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ghostguard_active_workers",
		Help: "Number of worker goroutines currently processing a job (vs. idle/blocked on channel receive).",
	})

	BackpressureRejectionsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ghostguard_backpressure_rejections_total",
		Help: "Total HTTP requests rejected with 503 because the bounded queue was at capacity.",
	})

	JobsProcessedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ghostguard_jobs_processed_total",
		Help: "Total probe attempts completed, labeled by outcome.",
	}, []string{"outcome"}) // outcome: success | error | timeout

	RetriesScheduledTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ghostguard_retries_scheduled_total",
		Help: "Total attempts that failed and were rescheduled with backoff.",
	})

	DeadLettersTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ghostguard_dead_letters_total",
		Help: "Total jobs that exhausted max_attempts and were moved to dead_letter.",
	})

	StrandedJobsReclaimedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ghostguard_stranded_jobs_reclaimed_total",
		Help: "Total jobs reclaimed by the reaper after their lease expired (crash recovery events).",
	})

	// Buckets span 1ms to ~16s, tuned for network round-trip latency distributions rather than
	// Prometheus's generic default buckets (implementation.md §7.2).
	PhaseLatencyMS = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ghostguard_phase_latency_ms",
		Help:    "Latency of each HTTP round-trip phase in milliseconds.",
		Buckets: []float64{1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 16000},
	}, []string{"phase"}) // phase: dns | tcp | tls | ttfb | total
)

// Register attaches every collector to the given registry. Call once at startup with
// prometheus.DefaultRegisterer (see cmd/ghostguard/main.go), or a custom registry in tests.
func Register(reg prometheus.Registerer) {
	reg.MustRegister(
		QueueDepth, QueueCapacity, ActiveWorkers,
		BackpressureRejectionsTotal, JobsProcessedTotal,
		RetriesScheduledTotal, DeadLettersTotal, StrandedJobsReclaimedTotal,
		PhaseLatencyMS,
	)
}

// ObserveExecution records one completed attempt's phase timings and outcome. Wired as
// pool.Dependencies.OnMetrics in cmd/ghostguard/main.go (Phase 8). processor.go already
// nil-guards this call, so ObserveExecution itself doesn't need to handle a nil receiver case.
func ObserveExecution(state domain.ExecutionState, retried, deadLettered bool) {
	JobsProcessedTotal.WithLabelValues(state.Outcome).Inc()

	if state.Timing.DNSDurationMS > 0 {
		PhaseLatencyMS.WithLabelValues("dns").Observe(state.Timing.DNSDurationMS)
	}
	if state.Timing.TCPDurationMS > 0 {
		PhaseLatencyMS.WithLabelValues("tcp").Observe(state.Timing.TCPDurationMS)
	}
	if state.Timing.TLSDurationMS > 0 {
		PhaseLatencyMS.WithLabelValues("tls").Observe(state.Timing.TLSDurationMS)
	}
	if state.Timing.TTFBMS > 0 {
		PhaseLatencyMS.WithLabelValues("ttfb").Observe(state.Timing.TTFBMS)
	}
	PhaseLatencyMS.WithLabelValues("total").Observe(state.Timing.TotalMS)

	if retried {
		RetriesScheduledTotal.Inc()
	}
	if deadLettered {
		DeadLettersTotal.Inc()
	}
}

// RecordRejection increments the backpressure-rejection counter. Called from
// internal/httpapi.Handler.CreateProbe when pool.Submit returns pool.ErrQueueFull (Phase 8).
func RecordRejection() { BackpressureRejectionsTotal.Inc() }

// RecordReclaim increments the stranded-jobs-reclaimed counter. Called from the reaper
// (internal/storage.RunReaper) after each sweep that reclaims 1 or more jobs.
func RecordReclaim(n int64) {
	if n > 0 {
		StrandedJobsReclaimedTotal.Add(float64(n))
	}
}
