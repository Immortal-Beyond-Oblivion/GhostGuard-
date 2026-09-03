// Package httpapi implements GhostGuard's HTTP surface: job submission, job status lookup,
// liveness, and the Prometheus /metrics route. See implementation.md Phase 8.5 and Phase 7.4.
package httpapi

import (
	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// NewRouter builds the fully-wired chi.Router for GhostGuard: panic-recovery + request-logging
// middleware, then the three application routes on Handler plus the Prometheus /metrics route
// (implementation.md §7.4). cmd/ghostguard/main.go (Phase 8.5) calls this once at startup and
// hands the result straight to http.Server.Handler.
func NewRouter(h *Handler) *chi.Mux {
	router := chi.NewRouter()

	// Panic recovery must wrap every handler: a single handler panic (e.g. a nil-pointer bug
	// in a future change) must never take down the whole process — workers keep running,
	// other in-flight requests keep being served. chi's Recoverer converts a panic into a
	// clean 500 plus a logged stack trace instead of crashing the goroutine.
	router.Use(chimiddleware.Recoverer)
	// Structured request logging via this project's own log/slog-based RequestLogger
	// (internal/httpapi/middleware.go), status-aware (5xx=Error/4xx=Warn/else=Info) —
	// replaces the earlier chimiddleware.Logger placeholder now that middleware.go exists.
	router.Use(RequestLogger)

	router.Post("/probes", h.CreateProbe)
	router.Get("/probes/{id}", h.GetProbe)
	router.Get("/healthz", h.Healthz)

	// Prometheus scrape endpoint (implementation.md §7.4). Deliberately NOT wrapped in any
	// application-level auth beyond the two middlewares above — Prometheus scrapes this every
	// few seconds and Recoverer still protects it like any other route.
	router.Handle("/metrics", promhttp.Handler())

	return router
}
