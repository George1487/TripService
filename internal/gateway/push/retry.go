package push

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/George1487/MalyginGeorge/internal/resilience"
)

type Sender interface {
	send(ctx context.Context, requestID string, driverID, tripID uuid.UUID) error
}

type RetryGateway struct {
	sender  Sender
	retrier *resilience.Retrier
}

func WithRetry(sender Sender, retrier *resilience.Retrier) *RetryGateway {
	return &RetryGateway{sender: sender, retrier: retrier}
}

func (g *RetryGateway) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	requestID := uuid.NewString()
	return g.retrier.Do(ctx, func(ctx context.Context) error {
		return g.sender.send(ctx, requestID, driverID, tripID)
	}, retryPush)
}

func retryPush(err error) (*time.Duration, bool) {
	if errors.Is(err, resilience.ErrCircuitOpen) {
		return nil, false
	}
	var response *HTTPStatusError
	if errors.As(err, &response) {
		if response.StatusCode == http.StatusTooManyRequests {
			return retryAfter(response.RetryAfter), true
		}
		return nil, response.StatusCode >= 500 && response.StatusCode < 600
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded:
		return nil, true
	}
	var networkErr net.Error
	return nil, errors.As(err, &networkErr) && networkErr.Timeout()
}

func retryAfter(value string) *time.Duration {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseUint(value, 10, 32); err == nil {
		delay := time.Duration(seconds) * time.Second
		return &delay
	}
	if date, err := http.ParseTime(value); err == nil {
		delay := max(time.Until(date), 0)
		return &delay
	}
	return nil
}
