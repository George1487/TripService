package push

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/George1487/MalyginGeorge/internal/resilience"
)

type protectedSender struct {
	sender  Sender
	breaker *resilience.Breaker
	limiter *resilience.RateLimiter
	metrics rateLimitMetrics
}

func WithProtection(sender Sender, breaker *resilience.Breaker, limiter *resilience.RateLimiter, metrics rateLimitMetrics) Sender {
	return &protectedSender{sender: sender, breaker: breaker, limiter: limiter, metrics: metrics}
}

func (s *protectedSender) send(ctx context.Context, requestID string, driverID, tripID uuid.UUID) error {
	permit, err := s.breaker.Acquire(ctx)
	if err != nil {
		return &resilience.NotAttempted{Cause: err}
	}
	if err := waitForToken(ctx, s.limiter, s.metrics); err != nil {
		permit.Done(ctx, resilience.Ignored)
		return &resilience.NotAttempted{Cause: err}
	}
	if !permit.Valid() {
		return &resilience.NotAttempted{Cause: resilience.ErrCircuitOpen}
	}
	err = s.sender.send(ctx, requestID, driverID, tripID)
	stop := permit.Done(ctx, pushOutcome(err))
	if stop && err != nil {
		// Preserve the original Push error and avoid sleeping before a guaranteed rejection.
		return errors.Join(resilience.ErrCircuitOpen, err)
	}
	return err
}

func pushOutcome(err error) resilience.Outcome {
	if err == nil {
		return resilience.Success
	}
	if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
		return resilience.Ignored
	}
	if _, retry := retryPush(err); retry || errors.Is(err, ErrTransport) {
		return resilience.Failure
	}
	return resilience.Ignored
}
