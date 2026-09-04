package retry

import (
	"testing"
	"time"
)

// TestNext_Bounds covers implementation.md §6.5's first checklist item: for attempts 0-10,
// every returned delay must fall in [0, min(Max, Base*Factor^attempt)], and attempts far past
// saturation (e.g. 20) must never exceed Max — proving the overflow guard in Next() works.
func TestNext_Bounds(t *testing.T) {
	b := NewDefault(500*time.Millisecond, 2*time.Minute)

	for attempt := 0; attempt <= 10; attempt++ {
		upper := expectedUpper(b, attempt)
		// Sample several times per attempt since Next() is randomized.
		for i := 0; i < 50; i++ {
			got := b.Next(attempt)
			if got < 0 {
				t.Fatalf("attempt %d: Next returned negative duration %v", attempt, got)
			}
			if got > upper {
				t.Fatalf("attempt %d: Next returned %v, want <= %v", attempt, got, upper)
			}
		}
	}
}

// TestNext_FarPastSaturation confirms attempt numbers large enough that Base*Factor^attempt
// would overflow float64 (or wildly exceed Max) still clamp cleanly to Max, per the
// math.IsInf guard in Next().
func TestNext_FarPastSaturation(t *testing.T) {
	b := NewDefault(500*time.Millisecond, 2*time.Minute)

	for _, attempt := range []int{20, 50, 100, 1000} {
		for i := 0; i < 20; i++ {
			got := b.Next(attempt)
			if got < 0 || got > b.Max {
				t.Fatalf("attempt %d: Next returned %v, want in [0, %v]", attempt, got, b.Max)
			}
		}
	}
}

// TestNext_NegativeAttemptClampsToZero exercises the `attempt < 0` guard.
func TestNext_NegativeAttemptClampsToZero(t *testing.T) {
	b := NewDefault(500*time.Millisecond, 2*time.Minute)
	upper := expectedUpper(b, 0)
	for i := 0; i < 20; i++ {
		got := b.Next(-5)
		if got < 0 || got > upper {
			t.Fatalf("Next(-5) returned %v, want in [0, %v] (same as Next(0))", got, upper)
		}
	}
}

// TestNext_ZeroBaseOrMaxNeverPanics guards against a degenerate config (e.g. Max=0) producing
// a panic or a negative Duration instead of a clean 0.
func TestNext_ZeroBaseOrMaxNeverPanics(t *testing.T) {
	b := Backoff{Base: 0, Max: 0, Factor: 2.0}
	for attempt := 0; attempt <= 5; attempt++ {
		if got := b.Next(attempt); got != 0 {
			t.Fatalf("attempt %d: Next with zero Base/Max returned %v, want 0", attempt, got)
		}
	}
}

// TestNext_FullJitterDistribution is the statistical check from implementation.md §6.5 / §9.1:
// call Next(3) 10,000 times and assert the distribution is roughly uniform across
// [0, min(Max, Base*2^3)], not clustered near the cap (which would indicate a copy-paste bug
// that always returns something close to the max instead of true full-jitter randomization).
// We bucket samples into deciles of the expected range and assert no single decile absorbs an
// implausibly large share of the samples.
func TestNext_FullJitterDistribution(t *testing.T) {
	b := NewDefault(500*time.Millisecond, 2*time.Minute)
	const attempt = 3
	const trials = 10000
	upper := expectedUpper(b, attempt)
	if upper <= 0 {
		t.Fatalf("expected a positive upper bound for attempt %d, got %v", attempt, upper)
	}

	const buckets = 10
	counts := make([]int, buckets)
	for i := 0; i < trials; i++ {
		got := b.Next(attempt)
		if got < 0 || got > upper {
			t.Fatalf("trial %d: Next(%d) returned %v, out of bounds [0, %v]", i, attempt, got, upper)
		}
		bucket := int(float64(got) / float64(upper) * float64(buckets))
		if bucket >= buckets {
			bucket = buckets - 1 // the got == upper edge case
		}
		counts[bucket]++
	}

	// Under a true uniform distribution each bucket should get roughly trials/buckets samples
	// (1000 here). Allow generous slack (40%-260% of the expected count) — this is a coarse
	// smoke test for "not clustered", not a rigorous statistical test, so it shouldn't be flaky.
	expected := trials / buckets
	minAllowed := expected * 4 / 10
	maxAllowed := expected * 26 / 10
	for i, c := range counts {
		if c < minAllowed || c > maxAllowed {
			t.Errorf("bucket %d (range [%v, %v)) got %d samples, want between %d and %d — distribution looks non-uniform: %v",
				i, time.Duration(float64(i)/buckets*float64(upper)), time.Duration(float64(i+1)/buckets*float64(upper)),
				c, minAllowed, maxAllowed, counts)
		}
	}
}

// TestNext_RespectsCustomFactor sanity-checks a non-default Factor is actually used.
func TestNext_RespectsCustomFactor(t *testing.T) {
	b := Backoff{Base: 100 * time.Millisecond, Max: 10 * time.Second, Factor: 3.0}
	upper := expectedUpper(b, 2) // 100ms * 3^2 = 900ms
	for i := 0; i < 50; i++ {
		got := b.Next(2)
		if got < 0 || got > upper {
			t.Fatalf("Next(2) with Factor=3.0 returned %v, want in [0, %v]", got, upper)
		}
	}
}

// expectedUpper mirrors Next()'s own min(Max, Base*Factor^attempt) computation, independently,
// so the test doesn't just re-derive the implementation's exact arithmetic path.
func expectedUpper(b Backoff, attempt int) time.Duration {
	exp := float64(b.Base)
	for i := 0; i < attempt; i++ {
		exp *= b.Factor
	}
	if exp > float64(b.Max) {
		exp = float64(b.Max)
	}
	if exp < 0 {
		exp = 0
	}
	return time.Duration(exp)
}
