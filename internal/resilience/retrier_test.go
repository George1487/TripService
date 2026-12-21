package resilience

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRetrier_Do(t *testing.T) {
	const retryOutcome = "retry"
	t.Parallel()
	type in struct {
		attempts int
		setup    func(*testing.T) context.Context
		call     func(int) error
		check    func(error) (*time.Duration, bool)
	}
	type out struct {
		assert func(*testing.T, error, []time.Duration, time.Duration, []string)
	}

	failure := errors.New("temporary failure")
	fail := func(int) error { return failure }
	retry := func(error) (*time.Duration, bool) { return nil, true }
	stop := func(error) (*time.Duration, bool) { return nil, false }
	canceled := func(t *testing.T) context.Context {
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		time.AfterFunc(50*time.Millisecond, cancel)
		return ctx
	}
	want := func(wantErr error, elapsed time.Duration, outcomes []string, attempts ...time.Duration) out {
		return out{assert: func(t *testing.T, err error, calls []time.Duration, d time.Duration, got []string) {
			require.Equal(t, outcomes, got)
			t.Helper()
			require.ErrorIs(t, err, wantErr)
			require.Equal(t, attempts, calls)
			require.Equal(t, elapsed, d)
		}}
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "fractional multiplier and ceiling, no wait after last failure",
			in:   in{attempts: 4, setup: (*testing.T).Context, call: fail, check: retry},
			out:  want(failure, 450*time.Millisecond, []string{retryOutcome, retryOutcome, retryOutcome, "exhausted"}, 0, 100*time.Millisecond, 250*time.Millisecond, 450*time.Millisecond),
		},
		{
			name: "cancellation interrupts backoff",
			in:   in{attempts: 3, setup: canceled, call: fail, check: retry},
			out:  want(context.Canceled, 50*time.Millisecond, nil, 0),
		},
		{
			name: "permanent error stops immediately",
			in:   in{attempts: 3, setup: (*testing.T).Context, call: fail, check: stop},
			out:  want(failure, 0, nil, 0),
		},
		{
			name: "one attempt includes the first call",
			in:   in{attempts: 1, setup: (*testing.T).Context, call: fail, check: retry},
			out:  want(failure, 0, []string{"exhausted"}, 0),
		},
		{
			name: "local rejection after backoff does not count as a sent retry",
			in: in{attempts: 3, setup: (*testing.T).Context, call: func(i int) error {
				return []error{failure, &NotAttempted{Cause: ErrCircuitOpen}}[i]
			}, check: retry},
			out: want(ErrCircuitOpen, 100*time.Millisecond, nil, 0, 100*time.Millisecond),
		},
		{
			name: "success on second attempt",
			in:   in{attempts: 3, setup: (*testing.T).Context, call: func(i int) error { return []error{failure, nil}[i] }, check: retry},
			out:  want(nil, 100*time.Millisecond, []string{retryOutcome, "success"}, 0, 100*time.Millisecond),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := NewRetrier(tt.in.attempts, 100*time.Millisecond, 200*time.Millisecond, 1.5, 0)
				var outcomes []string
				r = r.WithMetrics("operation", func(_ context.Context, operation, outcome string) {
					require.Equal(t, "operation", operation)
					outcomes = append(outcomes, outcome)
				})
				ctx := tt.in.setup(t)
				var calls []time.Duration
				start := time.Now()
				err := r.Do(ctx, func(context.Context) error {
					calls = append(calls, time.Since(start))
					return tt.in.call(len(calls) - 1)
				}, tt.in.check)
				tt.out.assert(t, err, calls, time.Since(start), outcomes)
			})
		})
	}
}

func TestRetrier_Delay(t *testing.T) {
	t.Parallel()
	type in struct {
		attempt int
		jitter  float64
		sample  func(int) int
	}
	type out struct {
		assert func(*testing.T, time.Duration)
	}
	want := func(expected time.Duration) out {
		return out{assert: func(t *testing.T, delay time.Duration) {
			t.Helper()
			require.Equal(t, expected, delay)
		}}
	}
	largest := func(n int) int { return n - 1 }
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: "zero jitter skips random draw", in: in{attempt: 0, jitter: 0}, out: want(100 * time.Millisecond)},
		{name: "lower bound", in: in{attempt: 1, jitter: 0.2, sample: func(int) int { return 0 }}, out: want(200 * time.Millisecond)},
		{name: "upper bound is exclusive", in: in{attempt: 1, jitter: 0.2, sample: largest}, out: want(220*time.Millisecond - time.Nanosecond)},
		{name: "persistent retries saturate without overflow", in: in{attempt: 1024, jitter: 0.2, sample: largest}, out: want(250 * time.Millisecond)},
		{name: "jitter cannot exceed ceiling", in: in{attempt: 1, jitter: 0.9, sample: largest}, out: want(250 * time.Millisecond)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := NewRetrier(3, 100*time.Millisecond, 250*time.Millisecond, 2, tt.in.jitter)
			tt.out.assert(t, r.delay(tt.in.attempt, tt.in.sample))
		})
	}
}
