package resilience_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/George1487/MalyginGeorge/internal/resilience"
)

const (
	tripped   = "closed->open"
	probing   = "open->half-open"
	recovered = "half-open->closed"
)

func TestBreaker(t *testing.T) {
	t.Parallel()
	type in struct {
		run func(*testing.T, *resilience.Breaker)
	}
	type out struct {
		assert func(*testing.T, []string)
	}
	want := func(transitions ...string) out {
		return out{assert: func(t *testing.T, got []string) { require.Equal(t, transitions, got) }}
	}
	take := func(t *testing.T, b *resilience.Breaker) resilience.Permit {
		t.Helper()
		p, err := b.Acquire(t.Context())
		require.NoError(t, err)
		return p
	}
	reject := func(t *testing.T, b *resilience.Breaker) {
		t.Helper()
		_, err := b.Acquire(t.Context())
		require.ErrorIs(t, err, resilience.ErrCircuitOpen)
	}
	trip := func(t *testing.T, b *resilience.Breaker) {
		t.Helper()
		require.False(t, take(t, b).Done(t.Context(), resilience.Failure))
		require.True(t, take(t, b).Done(t.Context(), resilience.Failure))
		reject(t, b)
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "two successful probes close the circuit",
			in: in{run: func(t *testing.T, b *resilience.Breaker) {
				trip(t, b)
				<-time.After(time.Second - time.Nanosecond)
				reject(t, b)
				<-time.After(time.Nanosecond)
				take(t, b).Done(t.Context(), resilience.Success)
				take(t, b).Done(t.Context(), resilience.Ignored)
				take(t, b).Done(t.Context(), resilience.Success)
				take(t, b).Done(t.Context(), resilience.Failure)
			}},
			out: want(tripped, probing, recovered),
		},
		{
			name: "a failed probe restarts the full pause and invalidates outstanding probes",
			in: in{run: func(t *testing.T, b *resilience.Breaker) {
				trip(t, b)
				<-time.After(time.Second)
				late := take(t, b)
				take(t, b).Done(t.Context(), resilience.Failure)
				require.False(t, late.Valid())
				late.Done(t.Context(), resilience.Success)
				reject(t, b)
				<-time.After(time.Second)
				take(t, b).Done(t.Context(), resilience.Success)
				take(t, b).Done(t.Context(), resilience.Success)
			}},
			out: want(tripped, probing, "half-open->open", probing, recovered),
		},
		{
			name: "success resets consecutive failures",
			in: in{run: func(t *testing.T, b *resilience.Breaker) {
				for _, result := range []resilience.Outcome{resilience.Failure, resilience.Success, resilience.Failure} {
					require.False(t, take(t, b).Done(t.Context(), result))
				}
			}},
			out: want(),
		},
		{
			name: "all workers share the same probe budget",
			in: in{run: func(t *testing.T, b *resilience.Breaker) {
				late := take(t, b)
				trip(t, b)
				<-time.After(time.Second)
				var wg sync.WaitGroup
				admitted := make(chan resilience.Permit, 32)
				for range cap(admitted) {
					wg.Go(func() {
						p, err := b.Acquire(t.Context())
						if err == nil {
							admitted <- p
						}
					})
				}
				wg.Wait()
				require.Len(t, admitted, 2)
				late.Done(t.Context(), resilience.Failure)
				(<-admitted).Done(t.Context(), resilience.Success)
				reject(t, b)
				(<-admitted).Done(t.Context(), resilience.Success)
			}},
			out: want(tripped, probing, recovered),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var transitions []string
				b := resilience.NewBreaker(2, time.Second, 2, func(_ context.Context, from, to string) {
					transitions = append(transitions, from+"->"+to)
				})
				tt.in.run(t, b)
				tt.out.assert(t, transitions)
			})
		})
	}
}
