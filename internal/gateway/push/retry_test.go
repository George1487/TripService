package push

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/George1487/MalyginGeorge/internal/resilience"
)

func TestRetryPush(t *testing.T) {
	t.Parallel()
	type in struct {
		response func() error
	}
	type out struct {
		assert func(*testing.T, error, error, int, time.Duration)
	}

	send := func(err error) in {
		return in{response: func() error { return fmt.Errorf("send: %w", err) }}
	}
	attempts := func(n int, elapsed time.Duration) out {
		return out{assert: func(t *testing.T, response, err error, calls int, d time.Duration) {
			t.Helper()
			require.ErrorIs(t, err, response)
			require.Equal(t, n, calls)
			require.Equal(t, elapsed, d)
		}}
	}
	retried := attempts(3, 3*time.Millisecond)
	stopped := attempts(1, 0)
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{"gRPC unavailable", send(status.Error(codes.Unavailable, "offline")), retried},
		{"gRPC exhausted", send(status.Error(codes.ResourceExhausted, "busy")), retried},
		{"gRPC deadline", send(status.Error(codes.DeadlineExceeded, "timeout")), retried},
		{"gRPC invalid argument", send(status.Error(codes.InvalidArgument, "invalid")), stopped},
		{"HTTP bad request", send(&HTTPStatusError{StatusCode: http.StatusBadRequest}), stopped},
		{"HTTP unauthorized", send(&HTTPStatusError{StatusCode: http.StatusUnauthorized}), stopped},
		{"HTTP unavailable", send(&HTTPStatusError{StatusCode: http.StatusServiceUnavailable}), retried},
		{"invalid Retry-After falls back to backoff", send(&HTTPStatusError{StatusCode: 429, RetryAfter: "invalid"}), retried},
		{"request timeout", send(context.DeadlineExceeded), retried},
		{"request canceled", send(context.Canceled), stopped},
		{
			name: "HTTP date cannot extend the task deadline",
			in: in{response: func() error {
				return &HTTPStatusError{StatusCode: 429, RetryAfter: time.Now().UTC().Add(5 * time.Second).Format(http.TimeFormat)}
			}},
			out: out{assert: func(t *testing.T, _, err error, calls int, d time.Duration) {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, 1, calls)
				require.Equal(t, time.Second, d)
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				r := resilience.NewRetrier(3, time.Millisecond, time.Second, 2, 0)
				response := tt.in.response()
				start := time.Now()
				calls := 0
				err := r.Do(ctx, func(context.Context) error {
					calls++
					return response
				}, retryPush)
				tt.out.assert(t, response, err, calls, time.Since(start))
			})
		})
	}
}

func TestPushOutcome(t *testing.T) {
	t.Parallel()
	type in struct{ result func() error }
	type out struct {
		assert func(*testing.T, resilience.Outcome)
	}
	want := func(value resilience.Outcome) out {
		return out{assert: func(t *testing.T, got resilience.Outcome) { require.Equal(t, value, got) }}
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{"accepted", in{func() error { return nil }}, want(resilience.Success)},
		{"local cancellation", in{func() error { return fmt.Errorf("%w: %w", ErrTransport, context.Canceled) }}, want(resilience.Ignored)},
		{"invalid request", in{func() error { return &HTTPStatusError{StatusCode: 400} }}, want(resilience.Ignored)},
		{"busy", in{func() error { return &HTTPStatusError{StatusCode: 429} }}, want(resilience.Failure)},
		{"HTTP timeout", in{func() error { return fmt.Errorf("%w: %w", ErrTransport, context.DeadlineExceeded) }}, want(resilience.Failure)},
		{"gRPC timeout", in{func() error { return status.Error(codes.DeadlineExceeded, "timeout") }}, want(resilience.Failure)},
		{"gRPC cancellation", in{func() error { return status.Error(codes.Canceled, "shutdown") }}, want(resilience.Ignored)},
		{"gRPC invalid argument", in{func() error { return status.Error(codes.InvalidArgument, "invalid") }}, want(resilience.Ignored)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.out.assert(t, pushOutcome(tt.in.result()))
		})
	}
}
