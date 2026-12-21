package telemetry

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
)

type TransportMetrics struct {
	retryAttempts, breakerTransitions               metric.Int64Counter
	serverDuration, clientDuration, publishDuration metric.Float64Histogram
	published, consumed, rateLimitDecisions         metric.Int64Counter
	lag                                             metric.Int64Gauge
	outboxPending                                   metric.Int64Gauge
	outboxPublished                                 metric.Int64Counter
	outboxAge                                       metric.Float64Histogram
}

func NewTransportMetrics() (*TransportMetrics, error) {
	return newTransportMetrics(otel.Meter("trip-service"))
}

func newTransportMetrics(m metric.Meter) (*TransportMetrics, error) {
	server, e1 := m.Float64Histogram("rpc.server.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
	client, e2 := m.Float64Histogram("rpc.client.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
	publish, e3 := m.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
	published, e4 := m.Int64Counter("tripgo.events.published")
	consumed, e5 := m.Int64Counter("tripgo.commands.consumed")
	lag, e6 := m.Int64Gauge("tripgo.consumer.lag")
	decisions, e7 := m.Int64Counter("tripgo.ratelimit.decisions")
	pending, e8 := m.Int64Gauge("tripgo.outbox.pending")
	deliveries, e9 := m.Int64Counter("tripgo.outbox.published")
	age, e10 := m.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.1, 0.5, 1, 2, 5, 10, 30, 60, 300, 900, 3600))
	retries, e11 := m.Int64Counter("tripgo.retry.attempts")
	transitions, e12 := m.Int64Counter("tripgo.circuit_breaker.transitions")
	if err := errors.Join(e1, e2, e3, e4, e5, e6, e7, e8, e9, e10, e11, e12); err != nil {
		return nil, err
	}
	return &TransportMetrics{
		serverDuration: server, clientDuration: client, publishDuration: publish,
		published: published, consumed: consumed, lag: lag, rateLimitDecisions: decisions,
		retryAttempts: retries, breakerTransitions: transitions,
		outboxPending: pending, outboxPublished: deliveries, outboxAge: age,
	}, nil
}

func (m *TransportMetrics) OutboxPending(ctx context.Context, count int64, oldestSeconds float64) {
	m.outboxPending.Record(ctx, count)
	m.outboxAge.Record(ctx, oldestSeconds)
}

func (m *TransportMetrics) OutboxPublished(ctx context.Context, result string) {
	m.outboxPublished.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *TransportMetrics) RetryAttempt(ctx context.Context, operation, outcome string) {
	m.retryAttempts.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation), attribute.String("outcome", outcome)))
}

func (m *TransportMetrics) BreakerTransition(ctx context.Context, from, to string) {
	m.breakerTransitions.Add(ctx, 1, metric.WithAttributes(attribute.String("from", from), attribute.String("to", to)))
}

func (m *TransportMetrics) RateLimitDecision(ctx context.Context, operation, result string) {
	m.rateLimitDecisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation), attribute.String("result", result)))
}

func recordRPC(ctx context.Context, h metric.Float64Histogram, method string, code codes.Code, d time.Duration) {
	h.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("rpc.method", method), attribute.Int("rpc.grpc.status_code", int(code))))
}

func (m *TransportMetrics) ServerRPC(ctx context.Context, method string, code codes.Code, d time.Duration) {
	recordRPC(ctx, m.serverDuration, method, code, d)
}

func (m *TransportMetrics) ClientRPC(ctx context.Context, method string, code codes.Code, d time.Duration) {
	recordRPC(ctx, m.clientDuration, method, code, d)
}

func (m *TransportMetrics) PublishDuration(ctx context.Context, topic string, d time.Duration) {
	m.publishDuration.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", topic)))
}

func (m *TransportMetrics) Published(ctx context.Context, eventType, result string) {
	m.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", eventType), attribute.String("result", result)))
}

func (m *TransportMetrics) Consumed(ctx context.Context, result string) {
	m.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}
func (m *TransportMetrics) Lag(ctx context.Context, lag int64) { m.lag.Record(ctx, lag) }
