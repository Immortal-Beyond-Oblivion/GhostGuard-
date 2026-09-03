// Command ghostguard is the composition root: it wires config, Postgres, the reaper, metrics,
// the worker pool, the DB-to-channel poller, and the HTTP server together, then runs an
// ordered graceful shutdown on SIGINT/SIGTERM. See implementation.md Phase 8.5 for the
// canonical startup-ordering rationale (§8.2) this file follows.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/config"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/httpapi"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/metrics"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/pool"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/prober"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/retry"
	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/storage"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal startup error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	rootCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. Config — fail fast on missing/invalid env vars before touching any external system.
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	// 2. Database — nothing else can function without it.
	dbPool, err := storage.NewPool(rootCtx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer dbPool.Close()
	repo := storage.NewRepository(dbPool)

	// 3. Startup reaper sweep BEFORE the worker pool starts (implementation.md §8.2 step 3):
	// any job stranded by a previous crashed instance is back in `retry_pending` before workers
	// begin polling, so it's claimable on the very first poll cycle rather than sitting idle for
	// up to ReaperInterval extra seconds. RunReaper also starts the recurring periodic sweep
	// that runs for the rest of the process lifetime.
	storage.RunReaper(rootCtx, repo, cfg.ReaperInterval)

	// 4. Metrics — register before the pool starts producing them, so there's no race on
	// first-write-registers-a-metric behavior.
	metrics.Register(prometheus.DefaultRegisterer)
	metrics.QueueCapacity.Set(float64(cfg.QueueCapacity))

	// 5. Worker pool.
	prb := prober.New(5*time.Second, 5*time.Second, 10*time.Second)
	backoff := retry.NewDefault(cfg.RetryBaseDelay, cfg.RetryMaxDelay)
	processor := pool.BuildProcessor(pool.Dependencies{
		Repo:          repo,
		Prober:        prb,
		Backoff:       backoff,
		ProbeTimeout:  cfg.ProbeTimeout,
		LeaseDuration: cfg.LeaseDuration,
		OnMetrics:     metrics.ObserveExecution,
	})
	workerPool := pool.New(
		cfg.QueueCapacity, cfg.WorkerCount, processor,
		func(depth int) { metrics.QueueDepth.Set(float64(depth)) },
		func(delta int) { metrics.ActiveWorkers.Add(float64(delta)) },
	)
	workerPool.Start(rootCtx)

	// 6. DB-to-channel poller — feeds retry_pending jobs and reaper-reclaimed jobs back into
	// the in-memory pool without any HTTP request triggering them (implementation.md §8.3/§8.4).
	go pool.RunPoller(
		rootCtx, repo, workerPool.Submit,
		func() bool { return workerPool.Depth() < workerPool.Capacity() },
		"poller-1", cfg.LeaseDuration, 1*time.Second,
	)

	// 7. HTTP server — started last: only once the pool and DB are ready to actually accept
	// and process work should the service start advertising itself as available to clients.
	handler := httpapi.NewHandler(repo, workerPool, cfg.DefaultMaxAttempts)
	router := httpapi.NewRouter(handler)

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrCh := make(chan error, 1)
	go func() {
		slog.Info("http server listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			serverErrCh <- err
		}
	}()

	select {
	case <-rootCtx.Done():
		slog.Info("shutdown signal received")
	case err := <-serverErrCh:
		slog.Error("http server error", "error", err)
	}

	// 8. Ordered graceful shutdown (implementation.md §8.2 step 8): stop accepting new HTTP
	// requests first, then drain the worker pool's in-flight jobs, then close the DB pool last
	// (deferred above). A worker pool that doesn't fully drain within the grace period is not a
	// fatal condition — any job left stranded self-heals via the reaper on the next process
	// start (or the next periodic sweep, if this process keeps running in a degraded state).
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGracePeriod)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Warn("http server shutdown error", "error", err)
	}
	if err := workerPool.Shutdown(shutdownCtx); err != nil {
		slog.Warn("worker pool shutdown incomplete — any stranded jobs will self-heal via reaper on next start", "error", err)
	}

	return nil
}
