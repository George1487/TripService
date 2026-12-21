package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/George1487/MalyginGeorge/internal/config"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
	"github.com/George1487/MalyginGeorge/internal/resilience"
)

type Broker struct {
	Client  *kgo.Client
	metrics *telemetry.TransportMetrics
	timeout time.Duration
	retrier *resilience.Retrier
}

func New(cfg *config.Config, metrics *telemetry.TransportMetrics, retrier *resilience.Retrier) (*Broker, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.BrokerBrokers...),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(cfg.TripCommandsTopic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		// Leave retries to the application when the producer can safely fail a record.
		kgo.RecordRetries(0),
		kgo.RecordDeliveryTimeout(cfg.BrokerTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("configure Kafka: %w", err)
	}
	return &Broker{Client: cl, metrics: metrics, timeout: cfg.BrokerTimeout, retrier: retrier}, nil
}

func (b *Broker) Publish(ctx context.Context, r *kgo.Record) error {
	return b.publish(ctx, b.Client, r)
}

func (b *Broker) publish(ctx context.Context, client producer, r *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	start := time.Now()
	err := b.retrier.Do(ctx, func(ctx context.Context) error {
		return produce(ctx, client, *r)
	}, retryPublish)
	b.metrics.PublishDuration(ctx, r.Topic, time.Since(start))
	return err
}

type producer interface {
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
}

// Each attempt owns its record because franz-go updates it before the callback.
func produce(ctx context.Context, client producer, record kgo.Record) error {
	result := make(chan error, 1)
	client.Produce(ctx, &record, func(_ *kgo.Record, err error) {
		result <- err
	})

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func retryPublish(err error) (*time.Duration, bool) {
	var networkErr net.Error
	return nil, kerr.IsRetriable(err) || errors.Is(err, kgo.ErrRecordTimeout) ||
		errors.Is(err, kgo.ErrRecordRetries) || errors.Is(err, kgo.ErrMaxBuffered) ||
		(errors.As(err, &networkErr) && networkErr.Timeout())
}
