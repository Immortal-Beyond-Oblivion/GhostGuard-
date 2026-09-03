package pool

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/domain"
)

// JobProcessor is the function each worker invokes for a dequeued job. In production this
// is prober.Probe + retry.Backoff + storage.Repository wired together (see Phase 6/8).
type JobProcessor func(ctx context.Context, job domain.Job, workerID string)

// Pool owns the bounded buffered channel and the fixed set of worker goroutines that drain it.
type Pool struct {
	jobs      chan domain.Job
	process   JobProcessor
	workerCnt int

	wg      sync.WaitGroup
	closed  atomic.Bool
	closeMu sync.Mutex

	depthGauge  func(depth int) // hook for metrics.QueueDepth.Set — injected, see Phase 7
	activeGauge func(delta int) // hook for metrics.ActiveWorkers.Add
}

// New builds a Pool with a channel of the given capacity. It does not start workers —
// call Start explicitly so callers control the goroutine lifecycle against a context.
func New(capacity, workerCount int, process JobProcessor, depthGauge func(int), activeGauge func(int)) *Pool {
	if capacity <= 0 {
		capacity = 1
	}
	if workerCount <= 0 {
		workerCount = 1
	}
	return &Pool{
		jobs:        make(chan domain.Job, capacity),
		process:     process,
		workerCnt:   workerCount,
		depthGauge:  depthGauge,
		activeGauge: activeGauge,
	}
}

// Start launches workerCount goroutines. They exit when ctx is cancelled, or when the jobs
// channel has been closed and drained — see Shutdown.
func (p *Pool) Start(ctx context.Context) {
	for i := 0; i < p.workerCnt; i++ {
		workerID := "worker-" + strconv.Itoa(i)
		p.wg.Add(1)
		go p.runWorker(ctx, workerID)
	}
	slog.Info("worker pool started", "workers", p.workerCnt, "capacity", cap(p.jobs))
}

func (p *Pool) runWorker(ctx context.Context, workerID string) {
	defer p.wg.Done()
	for {
		select {
		case job, ok := <-p.jobs:
			if !ok {
				// Channel closed and drained — clean exit.
				return
			}
			p.reportDepth()
			if p.activeGauge != nil {
				p.activeGauge(1)
			}
			p.process(ctx, job, workerID)
			if p.activeGauge != nil {
				p.activeGauge(-1)
			}
		case <-ctx.Done():
			// Stop pulling new work; let the caller decide whether to also Shutdown() to
			// drain in-flight sends before hard exit.
			return
		}
	}
}

// Submit performs a NON-BLOCKING send onto the bounded channel. This is the crux of the
// backpressure contract: it returns instantly, either succeeding (job accepted) or failing
// with ErrQueueFull (caller — the HTTP handler — must translate this to 503) or ErrPoolClosed.
func (p *Pool) Submit(job domain.Job) error {
	if p.closed.Load() {
		return ErrPoolClosed
	}
	select {
	case p.jobs <- job:
		p.reportDepth()
		return nil
	default:
		return ErrQueueFull
	}
}

func (p *Pool) reportDepth() {
	if p.depthGauge != nil {
		p.depthGauge(len(p.jobs))
	}
}

// Shutdown stops accepting new jobs, closes the channel so workers drain remaining buffered
// jobs and exit cleanly, then waits up to the caller's context deadline for all workers to finish.
func (p *Pool) Shutdown(ctx context.Context) error {
	p.closeMu.Lock()
	if !p.closed.Load() {
		p.closed.Store(true)
		close(p.jobs)
	}
	p.closeMu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		slog.Info("worker pool drained cleanly")
		return nil
	case <-ctx.Done():
		slog.Warn("worker pool shutdown grace period exceeded; jobs may be left stranded (recoverable via reaper)")
		return ctx.Err()
	}
}

// Depth returns the current number of buffered jobs (for health/debug endpoints).
func (p *Pool) Depth() int { return len(p.jobs) }

// Capacity returns the fixed channel capacity.
func (p *Pool) Capacity() int { return cap(p.jobs) }
