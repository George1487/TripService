package push

import (
	"context"

	"github.com/George1487/MalyginGeorge/internal/resilience"
)

const Operation = "push.request_position"

type rateLimitMetrics interface {
	RateLimitDecision(ctx context.Context, operation, result string)
}

func waitForToken(ctx context.Context, limiter *resilience.RateLimiter, metrics rateLimitMetrics) error {
	waited, err := limiter.Wait(ctx)
	switch {
	case waited:
		metrics.RateLimitDecision(ctx, Operation, "throttled")
	case err == nil:
		metrics.RateLimitDecision(ctx, Operation, "allowed")
	}
	return err
}
