package pool

import "errors"

// ErrQueueFull is returned by Submit when the bounded channel has no free capacity.
// httpapi.Handler translates this into an HTTP 503 response.
var ErrQueueFull = errors.New("job queue is at capacity")

// ErrPoolClosed is returned by Submit after Shutdown has been called.
var ErrPoolClosed = errors.New("worker pool is shutting down")
