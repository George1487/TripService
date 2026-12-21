package resilience

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"time"
)

// NotAttempted marks a local rejection before the operation reached the transport.
type NotAttempted struct{ Cause error }

func (e *NotAttempted) Error() string { return e.Cause.Error() }
func (e *NotAttempted) Unwrap() error { return e.Cause }

type Retrier struct {
	observe           func(context.Context, string)
	RetryMaxAttempts  int
	BackoffInitial    time.Duration
	BackoffMax        time.Duration
	BackoffMultiplier float64
	BackoffJitter     float64
}

func NewRetrier(
	maxAttempts int,
	initial, maxDelay time.Duration,
	multiplier, jitter float64,
) *Retrier {
	return &Retrier{
		RetryMaxAttempts:  maxAttempts,
		BackoffInitial:    initial,
		BackoffMax:        maxDelay,
		BackoffMultiplier: multiplier,
		BackoffJitter:     jitter,
	}
}

// WithMetrics binds an operation to a copy, leaving the shared retry policy unchanged.
func (r Retrier) WithMetrics(operation string, record func(context.Context, string, string)) *Retrier {
	r.observe = func(ctx context.Context, outcome string) { record(ctx, operation, outcome) }
	return &r
}

func (r *Retrier) record(ctx context.Context, outcome string) {
	if r.observe != nil {
		r.observe(ctx, outcome)
	}
}

func (r *Retrier) Do(ctx context.Context,
	sourceCall func(ctx context.Context) error,
	errCheck func(err error) (*time.Duration, bool),
) error {
	var err error
	for i := 0; i < r.RetryMaxAttempts; i++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err = sourceCall(ctx)
		var skipped *NotAttempted
		if err != nil && errors.As(err, &skipped) {
			return skipped.Cause
		}
		if i > 0 {
			r.record(ctx, "retry")
		}
		if err == nil {
			r.record(ctx, "success")
			return nil
		}
		retryAfterFromSource, ok := errCheck(err)
		if !ok {
			return err
		}
		if i == r.RetryMaxAttempts-1 {
			r.record(ctx, "exhausted")
			return err
		}
		delay := r.Delay(i)
		if retryAfterFromSource != nil {
			delay = *retryAfterFromSource
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return err
}

func (r *Retrier) Delay(attempt int) time.Duration {
	return r.delay(attempt, rand.Intn) // #nosec G404 -- jitter only spreads retries over time.
}

func (r *Retrier) delay(attempt int, intn func(int) int) time.Duration {
	// Persistent outbox retries can exceed the range of time.Duration.
	base := float64(r.BackoffInitial) * math.Pow(r.BackoffMultiplier, float64(attempt))
	if base >= float64(r.BackoffMax) {
		return r.BackoffMax
	}
	backoff := time.Duration(base)
	maxJitter := int(float64(r.BackoffInitial) * r.BackoffJitter)
	var jitter time.Duration
	if maxJitter > 0 {
		jitter = time.Duration(intn(maxJitter))
	}
	return backoff + min(jitter, r.BackoffMax-backoff)
}
