package resilience_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/George1487/MalyginGeorge/internal/resilience"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestRateLimiter_Wait(t *testing.T) {
	t.Parallel()
	type in struct {
		rps   float64
		burst int
		run   func(context.Context, *resilience.RateLimiter) error
	}
	type out struct {
		assert func(*testing.T, error, time.Duration)
	}

	waitN := func(n int) func(context.Context, *resilience.RateLimiter) error {
		return func(ctx context.Context, l *resilience.RateLimiter) error {
			for range n {
				if _, err := l.Wait(ctx); err != nil {
					return err
				}
			}
			return nil
		}
	}
	elapsed := func(want time.Duration) out {
		return out{assert: func(t *testing.T, err error, d time.Duration) {
			t.Helper()
			require.NoError(t, err)
			require.Equal(t, want, d)
		}}
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "full burst is available immediately",
			in:   in{rps: 10, burst: 4, run: waitN(4)},
			out:  elapsed(0),
		},
		{
			name: "ten new tokens per second after the initial token",
			in:   in{rps: 10, burst: 1, run: waitN(11)},
			out:  elapsed(time.Second),
		},
		{
			name: "fractional rate",
			in:   in{rps: 2.5, burst: 1, run: waitN(2)},
			out:  elapsed(400 * time.Millisecond),
		},
		{
			name: "idle bucket cannot accumulate more than burst",
			in: in{rps: 10, burst: 2, run: func(ctx context.Context, l *resilience.RateLimiter) error {
				if err := waitN(2)(ctx, l); err != nil {
					return err
				}
				time.Sleep(time.Second)
				return waitN(3)(ctx, l)
			}},
			out: elapsed(1100 * time.Millisecond),
		},
		{
			name: "deadline expires before refill",
			in: in{rps: 10, burst: 1, run: func(ctx context.Context, l *resilience.RateLimiter) error {
				ctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
				defer cancel()
				return waitN(2)(ctx, l)
			}},
			out: out{assert: func(t *testing.T, err error, d time.Duration) {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, 25*time.Millisecond, d)
			}},
		},
		{
			name: "cancellation interrupts wait without reserving the next token",
			in: in{rps: 10, burst: 1, run: func(ctx context.Context, l *resilience.RateLimiter) error {
				waiting, cancel := context.WithCancel(ctx)
				defer cancel()
				time.AfterFunc(30*time.Millisecond, cancel)
				err := waitN(2)(waiting, l)
				if _, nextErr := l.Wait(ctx); nextErr != nil {
					return nextErr
				}
				return err
			}},
			out: out{assert: func(t *testing.T, err error, d time.Duration) {
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, 100*time.Millisecond, d)
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				limiter := resilience.NewRateLimiter(tt.in.rps, tt.in.burst)
				start := time.Now()
				err := tt.in.run(t.Context(), limiter)
				tt.out.assert(t, err, time.Since(start))
			})
		})
	}
}

func TestRateLimiter_Concurrent(t *testing.T) {
	t.Parallel()
	type in struct {
		burst   int
		workers int
		setup   func(context.Context) (context.Context, context.CancelFunc)
	}
	type out struct {
		assert func(*testing.T, map[error]int)
	}
	deadline := func(d time.Duration) func(context.Context) (context.Context, context.CancelFunc) {
		return func(ctx context.Context) (context.Context, context.CancelFunc) { return context.WithTimeout(ctx, d) }
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "concurrent workers share one burst",
			in:   in{burst: 5, workers: 50, setup: deadline(50 * time.Millisecond)},
			out: out{assert: func(t *testing.T, results map[error]int) {
				require.Equal(t, map[error]int{nil: 5, context.DeadlineExceeded: 45}, results)
			}},
		},
		{
			name: "one additional token per 100ms across workers",
			in:   in{burst: 1, workers: 50, setup: deadline(950 * time.Millisecond)},
			out: out{assert: func(t *testing.T, results map[error]int) {
				require.Equal(t, map[error]int{nil: 10, context.DeadlineExceeded: 40}, results)
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				limiter := resilience.NewRateLimiter(10, tt.in.burst)
				ctx, cancel := tt.in.setup(t.Context())
				defer cancel()
				errs := make(chan error, tt.in.workers)
				var wg sync.WaitGroup
				for range tt.in.workers {
					wg.Go(func() { _, err := limiter.Wait(ctx); errs <- err })
				}
				wg.Wait()
				close(errs)
				results := make(map[error]int)
				for err := range errs {
					results[err]++
				}
				tt.out.assert(t, results)
			})
		})
	}
}
