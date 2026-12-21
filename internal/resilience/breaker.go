package resilience

import (
	"context"
	"errors"
	"sync"
	"time"
)

var ErrCircuitOpen = errors.New("circuit breaker open")

const (
	closed   = "closed"
	open     = "open"
	halfOpen = "half-open"
)

type Outcome int

const (
	Ignored Outcome = iota
	Success
	Failure
)

type Breaker struct {
	mu                                 sync.Mutex
	state                              string
	epoch                              uint64
	probeAt                            time.Time
	failures, successes, probes        int
	failureThreshold, successThreshold int
	timeout                            time.Duration
	observe                            func(context.Context, string, string)
}

func NewBreaker(failures int, timeout time.Duration, successes int, observe func(context.Context, string, string)) *Breaker {
	return &Breaker{state: closed, failureThreshold: failures, timeout: timeout, successThreshold: successes, observe: observe}
}

// A permit belongs to one generation. A late reply cannot close a newer circuit.
type Permit struct {
	breaker *Breaker
	epoch   uint64
}

func (b *Breaker) Acquire(ctx context.Context) (Permit, error) {
	b.mu.Lock()
	defer b.unlock(ctx, b.state)
	if b.state == open {
		if time.Now().Before(b.probeAt) {
			return Permit{}, ErrCircuitOpen
		}
		b.transition(halfOpen)
	}
	if b.state == halfOpen {
		if b.probes+b.successes >= b.successThreshold {
			return Permit{}, ErrCircuitOpen
		}
		b.probes++
	}
	return Permit{breaker: b, epoch: b.epoch}, nil
}

// Valid rechecks admission after a potentially long wait for a token.
func (p Permit) Valid() bool {
	b := p.breaker
	b.mu.Lock()
	defer b.mu.Unlock()
	return p.epoch == b.epoch
}

// Done releases a probe and reports whether further attempts should stop.
func (p Permit) Done(ctx context.Context, outcome Outcome) bool {
	b := p.breaker
	b.mu.Lock()
	defer b.unlock(ctx, b.state)
	if p.epoch != b.epoch {
		return b.state != closed
	}
	if b.state == halfOpen {
		b.probes--
	}
	switch outcome {
	case Success:
		b.failures = 0
		if b.state == halfOpen {
			b.successes++
			if b.successes == b.successThreshold {
				b.transition(closed)
			}
		}
	case Failure:
		b.failures++
		if b.state == halfOpen || b.failures >= b.failureThreshold {
			b.probeAt = time.Now().Add(b.timeout)
			b.transition(open)
		}
	}
	return b.state == open
}

func (b *Breaker) transition(next string) {
	b.state = next
	b.epoch++
	b.failures, b.successes, b.probes = 0, 0, 0
}

func (b *Breaker) unlock(ctx context.Context, prev string) {
	next := b.state
	b.mu.Unlock()
	if prev != next {
		b.observe(ctx, prev, next)
	}
}
