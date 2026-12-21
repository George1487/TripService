package kafka

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
	"github.com/George1487/MalyginGeorge/internal/resilience"
)

type produceFunc func(context.Context, *kgo.Record, func(*kgo.Record, error))

func (f produceFunc) Produce(ctx context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
	f(ctx, r, done)
}

func TestPublishRetry(t *testing.T) {
	t.Parallel()
	type in struct {
		respond func(int, *kgo.Record, func(*kgo.Record, error))
	}
	type out struct {
		assert func(*testing.T, error, int, time.Duration)
	}

	replies := func(errs ...error) in {
		return in{respond: func(i int, r *kgo.Record, done func(*kgo.Record, error)) {
			done(r, errs[i])
		}}
	}
	want := func(wantErr error, count int, elapsed time.Duration) out {
		return out{assert: func(t *testing.T, err error, calls int, d time.Duration) {
			t.Helper()
			require.ErrorIs(t, err, wantErr)
			require.Equal(t, count, calls)
			require.Equal(t, elapsed, d)
		}}
	}
	var lateAck func()
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: "leader changed", in: replies(kerr.NotLeaderForPartition, nil), out: want(nil, 2, 100*time.Millisecond)},
		{name: "not authorized", in: replies(kerr.TopicAuthorizationFailed), out: want(kerr.TopicAuthorizationFailed, 1, 0)},
		{
			name: "last transient error is returned",
			in:   replies(kgo.ErrRecordTimeout, kgo.ErrRecordRetries, kgo.ErrMaxBuffered),
			out:  want(kgo.ErrMaxBuffered, 3, 300*time.Millisecond),
		},
		{
			name: "late acknowledgement does not block after timeout",
			in: in{respond: func(_ int, r *kgo.Record, done func(*kgo.Record, error)) {
				lateAck = func() { done(r, nil) }
			}},
			out: out{assert: func(t *testing.T, err error, calls int, elapsed time.Duration) {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, 1, calls)
				require.Equal(t, time.Second, elapsed)
				require.NotNil(t, lateAck)
				lateAck()
			}},
		},
	}
	metrics, err := telemetry.NewTransportMetrics()
	require.NoError(t, err)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := Broker{timeout: time.Second, metrics: metrics, retrier: resilience.NewRetrier(3, 100*time.Millisecond, time.Second, 2, 0)}
				record := &kgo.Record{Topic: "events", Key: []byte("trip"), Value: []byte("event")}
				calls := 0
				client := produceFunc(func(_ context.Context, r *kgo.Record, done func(*kgo.Record, error)) {
					require.Equal(t, record, r)
					require.NotSame(t, record, r)
					r.Offset = 42
					calls++
					tt.in.respond(calls-1, r, done)
				})
				start := time.Now()
				err := b.publish(t.Context(), client, record)
				tt.out.assert(t, err, calls, time.Since(start))
			})
		})
	}
}
