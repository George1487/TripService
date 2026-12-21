package push_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/George1487/MalyginGeorge/internal/gateway/push"
	"github.com/George1487/MalyginGeorge/internal/resilience"
)

type roundTripperFunc func(req *http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

const (
	allowed   = "allowed"
	throttled = "throttled"
)

func testBreaker() *resilience.Breaker {
	return resilience.NewBreaker(5, time.Second, 2, func(context.Context, string, string) {})
}

type decisions []string

func (d *decisions) RateLimitDecision(_ context.Context, _, result string) {
	*d = append(*d, result)
}

func TestPushRetryHTTP(t *testing.T) {
	t.Parallel()
	type in struct {
		rps     float64
		timeout time.Duration
		respond func(int) int
	}
	type out struct {
		assert func(*testing.T, error, []time.Duration, decisions)
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "Retry-After takes precedence, then exponential backoff",
			in:   in{rps: 10, timeout: 3 * time.Second, respond: func(i int) int { return []int{429, 503, 202}[i] }},
			out: out{assert: func(t *testing.T, err error, calls []time.Duration, results decisions) {
				require.NoError(t, err)
				require.Equal(t, []time.Duration{0, 2 * time.Second, 2200 * time.Millisecond}, calls)
				require.Equal(t, decisions{allowed, allowed, allowed}, results)
			}},
		},
		{
			name: "retry waits for another token",
			in:   in{rps: 2, timeout: time.Second, respond: func(i int) int { return []int{503, 202}[i] }},
			out: out{assert: func(t *testing.T, err error, calls []time.Duration, results decisions) {
				require.NoError(t, err)
				require.Equal(t, []time.Duration{0, 500 * time.Millisecond}, calls)
				require.Equal(t, decisions{allowed, throttled}, results)
			}},
		},
		{
			name: "deadline while waiting prevents a second send",
			in:   in{rps: 1, timeout: 300 * time.Millisecond, respond: func(int) int { return 503 }},
			out: out{assert: func(t *testing.T, err error, calls []time.Duration, results decisions) {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, []time.Duration{0}, calls)
				require.Equal(t, decisions{allowed, throttled}, results)
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var calls []time.Duration
				var results decisions
				var ids []string
				client := &http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
					var body struct {
						ID string `json:"request_id"`
					}
					require.NoError(t, json.NewDecoder(req.Body).Decode(&body))
					ids = append(ids, body.ID)
					require.NotEmpty(t, body.ID)
					require.Equal(t, ids[0], body.ID)
					calls = append(calls, time.Since(start))
					return &http.Response{
						StatusCode: tt.in.respond(len(calls) - 1), Body: http.NoBody,
						Header: http.Header{"Retry-After": {"2"}},
					}, nil
				})}
				sender := push.WithProtection(push.NewWithClient("http://localhost", client), testBreaker(), resilience.NewRateLimiter(tt.in.rps, 1), &results)
				gateway := push.WithRetry(sender, resilience.NewRetrier(3, 100*time.Millisecond, time.Second, 2, 0))
				ctx, cancel := context.WithTimeout(t.Context(), tt.in.timeout)
				defer cancel()
				err := gateway.RequestPosition(ctx, uuid.New(), uuid.New())
				tt.out.assert(t, err, calls, results)
			})
		})
	}
}

func TestProtectedPush(t *testing.T) {
	t.Parallel()
	type in struct {
		run func(*testing.T, func(context.Context) error)
	}
	type out struct {
		assert func(*testing.T, int, decisions, []string, time.Duration)
	}
	want := func(calls int, results decisions, transitions []string, duration time.Duration) out {
		return out{assert: func(t *testing.T, n int, got decisions, states []string, elapsed time.Duration) {
			require.Equal(t, calls, n)
			require.Equal(t, results, got)
			require.Equal(t, transitions, states)
			require.Equal(t, duration, elapsed)
		}}
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "opening prevents backoff and immediately rejects new tasks before token wait",
			in: in{run: func(t *testing.T, send func(context.Context) error) {
				require.ErrorIs(t, send(t.Context()), resilience.ErrCircuitOpen)
				require.ErrorIs(t, send(t.Context()), resilience.ErrCircuitOpen)
			}},
			out: want(2, decisions{allowed, throttled}, []string{"closed->open"}, time.Second),
		},
		{
			name: "limiter timeout does not count as a second Push failure",
			in: in{run: func(t *testing.T, send func(context.Context) error) {
				ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
				defer cancel()
				require.ErrorIs(t, send(ctx), context.DeadlineExceeded)
			}},
			out: want(1, decisions{allowed, throttled}, nil, 200*time.Millisecond),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var transitions []string
				var results decisions
				calls := 0
				client := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
					calls++
					return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
				})}
				b := resilience.NewBreaker(2, time.Minute, 2, func(_ context.Context, from, to string) {
					transitions = append(transitions, from+"->"+to)
				})
				s := push.WithProtection(push.NewWithClient("http://localhost", client), b, resilience.NewRateLimiter(1, 1), &results)
				g := push.WithRetry(s, resilience.NewRetrier(3, 100*time.Millisecond, time.Second, 2, 0))
				start := time.Now()
				tt.in.run(t, func(ctx context.Context) error { return g.RequestPosition(ctx, uuid.New(), uuid.New()) })
				tt.out.assert(t, calls, results, transitions, time.Since(start))
			})
		})
	}
}

func TestGateway_RequestPosition(t *testing.T) {
	t.Parallel()

	driverID := uuid.New()
	tripID := uuid.New()

	t.Run("success 202 accepted", func(t *testing.T) {
		t.Parallel()

		client := &http.Client{
			Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				require.Equal(t, http.MethodPost, r.Method)
				require.Equal(t, "/api/v1/push", r.URL.Path)
				require.Equal(t, "application/json", r.Header.Get("Content-Type"))

				body, err := io.ReadAll(r.Body)
				require.NoError(t, err)

				var req struct {
					RequestID   string            `json:"request_id"`
					RecipientID uuid.UUID         `json:"recipient_id"`
					Kind        string            `json:"kind"`
					Data        map[string]string `json:"data"`
				}
				err = json.Unmarshal(body, &req)
				require.NoError(t, err)
				require.NotEmpty(t, req.RequestID)
				require.Equal(t, driverID, req.RecipientID)
				require.Equal(t, "REQUEST_POSITION", req.Kind)
				require.Equal(t, tripID.String(), req.Data["trip_id"])

				return &http.Response{
					StatusCode: http.StatusAccepted,
					Body:       io.NopCloser(bytes.NewBufferString(`{"message_id":"msg-123","accepted_at":"2026-08-24T12:00:00Z"}`)),
					Header:     make(http.Header),
				}, nil
			}),
		}

		gw := push.NewWithClient("http://localhost:8090", client)
		err := gw.RequestPosition(context.Background(), driverID, tripID)
		require.NoError(t, err)
	})

	t.Run("server returns 400 bad request", func(t *testing.T) {
		t.Parallel()

		client := &http.Client{
			Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(bytes.NewBufferString("bad request format")),
					Header:     make(http.Header),
				}, nil
			}),
		}

		gw := push.NewWithClient("http://localhost:8090", client)
		err := gw.RequestPosition(context.Background(), driverID, tripID)
		require.Error(t, err)

		var httpErr *push.HTTPStatusError
		require.True(t, errors.As(err, &httpErr))
		require.Equal(t, http.StatusBadRequest, httpErr.StatusCode)
		require.Equal(t, "bad request format", httpErr.Body)
	})

	t.Run("server returns 503 unavailable", func(t *testing.T) {
		t.Parallel()

		client := &http.Client{
			Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Body:       io.NopCloser(bytes.NewBufferString("service unavailable")),
					Header:     make(http.Header),
				}, nil
			}),
		}

		gw := push.NewWithClient("http://localhost:8090", client)
		err := gw.RequestPosition(context.Background(), driverID, tripID)
		require.Error(t, err)

		var httpErr *push.HTTPStatusError
		require.True(t, errors.As(err, &httpErr))
		require.Equal(t, http.StatusServiceUnavailable, httpErr.StatusCode)
		require.Equal(t, "service unavailable", httpErr.Body)
	})

	t.Run("transport error on network failure", func(t *testing.T) {
		t.Parallel()

		client := &http.Client{
			Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
				return nil, errors.New("network unreachable")
			}),
		}

		gw := push.NewWithClient("http://localhost:8090", client)
		err := gw.RequestPosition(context.Background(), driverID, tripID)
		require.Error(t, err)
		require.True(t, errors.Is(err, push.ErrTransport))
	})
}
