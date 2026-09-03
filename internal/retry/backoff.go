// Package retry implements the "Full Jitter" exponential backoff algorithm used to space out
// probe retry attempts. See implementation.md Phase 6 (§6.2) for the rationale on why Full
// Jitter specifically was chosen over fixed-interval or narrower-jitter strategies.
package retry

import (
	"math"
	"math/rand"
	"time"
)

// Backoff implements the "Full Jitter" algorithm from AWS's exponential backoff analysis:
//
//	sleep = random_between(0, min(cap, base * factor^attempt))
//
// This gives the widest possible spread of retry timing across many concurrently-retrying
// jobs, which is what actually prevents synchronized retry storms — narrower jitter strategies
// (e.g. only jittering +/-50% around the exponential value) still leave retries clustered.
type Backoff struct {
	Base   time.Duration
	Max    time.Duration
	Factor float64
}

// NewDefault builds a Backoff with the standard doubling factor (2.0), matching
// implementation.md §6.3.
func NewDefault(base, max time.Duration) Backoff {
	return Backoff{Base: base, Max: max, Factor: 2.0}
}

// Next returns the delay to wait before the given attempt number (0-indexed: the delay
// BEFORE attempt 1 is Next(0), before attempt 2 is Next(1), etc). The result is always in
// [0, min(Max, Base*Factor^attempt)] — callers past saturation (large attempt numbers) are
// safely capped at Max rather than overflowing into an astronomically large duration.
func (b Backoff) Next(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	exp := float64(b.Base) * math.Pow(b.Factor, float64(attempt))
	if math.IsInf(exp, 1) || exp > float64(b.Max) {
		exp = float64(b.Max)
	}
	capped := math.Min(exp, float64(b.Max))
	if capped <= 0 {
		return 0
	}
	return time.Duration(rand.Float64() * capped) //nolint:gosec // jitter timing, not security-sensitive
}
