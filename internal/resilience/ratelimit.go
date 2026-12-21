package resilience

import (
	"context"
	"math"
	"sync"
	"time"
)

// RateLimiter is a token bucket shared by all callers. It starts full.
type RateLimiter struct {
	mu     sync.Mutex
	rps    float64
	burst  float64
	tokens float64
	last   time.Time
}

func NewRateLimiter(rps float64, burst int) *RateLimiter {
	return &RateLimiter{
		rps: rps, burst: float64(burst), tokens: float64(burst), last: time.Now(),
	}
}

// Wait reports whether the caller had to wait, even if it eventually got a token.
func (l *RateLimiter) Wait(ctx context.Context) (throttled bool, err error) {
	for {
		if err := ctx.Err(); err != nil {
			return throttled, err
		}
		delay := l.take()
		if delay == 0 {
			return throttled, nil
		}
		throttled = true
		select {
		case <-ctx.Done():
			return throttled, ctx.Err()
		case <-time.After(delay):
			// Another worker may have consumed the token while we slept.
		}
	}
}

func (l *RateLimiter) take() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := time.Now()
	l.tokens = min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rps)
	l.last = now
	if l.tokens >= 1 {
		l.tokens--
		return 0
	}
	ns := math.Ceil((1 - l.tokens) * float64(time.Second) / l.rps)
	if ns >= math.MaxInt64 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(ns)
}
