//go:build integration

package push_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/ory/dockertest/v3"
	"github.com/ory/dockertest/v3/docker"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/George1487/MalyginGeorge/internal/gateway/push"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
	"github.com/George1487/MalyginGeorge/internal/resilience"
	"github.com/George1487/MalyginGeorge/internal/testenv"
)

func startFailingPush(t *testing.T) *dockertest.Resource {
	t.Helper()
	pool := testenv.Docker(t)
	images, err := pool.Client.ListImages(docker.ListImagesOptions{Context: t.Context()})
	require.NoError(t, err)
	const repo = "localhost:5001/tripgo-push-service"
	var tag string
	for _, image := range images {
		for _, name := range image.RepoTags {
			if strings.HasPrefix(name, repo+":embedded-") {
				tag = strings.TrimPrefix(name, repo+":")
				break
			}
		}
		if tag != "" {
			break
		}
	}
	if tag == "" {
		t.Skip("tripgoctl push image missing, run tripgoctl environment start first")
	}
	service := testenv.Run(t, pool, &dockertest.RunOptions{
		Repository: repo, Tag: tag,
		Env: []string{
			"HTTP_ADDR=:8090", "GRPC_ADDR=:9095", "LOG_LEVEL=info", "SHUTDOWN_TIMEOUT=10s",
			"PUSH_FAIL_RATE=1", "PUSH_LATENCY_MS=0", "PUSH_RATE_LIMIT_RPS=0", "PUSH_RATE_LIMIT_BURST=40",
		},
		ExposedPorts: []string{"8090/tcp", "9095/tcp"},
		PortBindings: map[docker.Port][]docker.PortBinding{
			"8090/tcp": {{HostIP: "127.0.0.1"}},
			"9095/tcp": {{HostIP: "127.0.0.1"}},
		},
	})
	client := http.Client{Timeout: time.Second}
	require.NoError(t, pool.Retry(func() error {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+service.GetHostPort("8090/tcp")+"/health", nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("push health: %s", resp.Status)
		}
		return nil
	}))
	return service
}

func TestPushRetriesAgainstService(t *testing.T) {
	type in struct {
		setup func(*testing.T) push.Sender
	}
	type out struct {
		assert func(*testing.T, error)
	}
	service := startFailingPush(t)
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "HTTP 503",
			in: in{setup: func(*testing.T) push.Sender {
				return push.New("http://"+service.GetHostPort("8090/tcp"), time.Second)
			}},
			out: out{assert: func(t *testing.T, err error) {
				var response *push.HTTPStatusError
				require.ErrorAs(t, err, &response)
				require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
			}},
		},
		{
			name: "gRPC unavailable",
			in: in{setup: func(t *testing.T) push.Sender {
				metrics, err := telemetry.NewTransportMetrics()
				require.NoError(t, err)
				g, err := push.NewGRPC(service.GetHostPort("9095/tcp"), time.Second, metrics)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, g.Close()) })
				return g
			}},
			out: out{assert: func(t *testing.T, err error) {
				require.Equal(t, codes.Unavailable, status.Code(err))
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var results decisions
			breaker := resilience.NewBreaker(3, time.Minute, 2, func(context.Context, string, string) {})
			limited := push.WithProtection(tt.in.setup(t), breaker, resilience.NewRateLimiter(10, 2), &results)
			gateway := push.WithRetry(limited, resilience.NewRetrier(2, 0, time.Second, 2, 0))
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			err := gateway.RequestPosition(ctx, uuid.New(), uuid.New())
			tt.out.assert(t, err)
			require.Equal(t, decisions{allowed, allowed}, results)
			// The third actual failure opens the breaker. The next task never reaches the limiter.
			require.ErrorIs(t, gateway.RequestPosition(ctx, uuid.New(), uuid.New()), resilience.ErrCircuitOpen)
			require.Len(t, results, 3)
			require.ErrorIs(t, gateway.RequestPosition(ctx, uuid.New(), uuid.New()), resilience.ErrCircuitOpen)
			require.Len(t, results, 3)
		})
	}
}
