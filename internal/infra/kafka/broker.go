package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/George1487/MalyginGeorge/internal/config"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
)

type Broker struct {
	Client  *kgo.Client
	metrics *telemetry.TransportMetrics
	timeout time.Duration
}

func New(cfg *config.Config, metrics *telemetry.TransportMetrics) (*Broker, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.BrokerBrokers...),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(cfg.TripCommandsTopic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.RecordDeliveryTimeout(cfg.BrokerTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("configure Kafka: %w", err)
	}
	return &Broker{Client: cl, metrics: metrics, timeout: cfg.BrokerTimeout}, nil
}

func (b *Broker) Publish(ctx context.Context, r *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()
	start := time.Now()
	topic := r.Topic

	result := make(chan error, 1)
	b.Client.Produce(ctx, r, func(_ *kgo.Record, err error) {
		result <- err
	})

	var err error
	select {
	case err = <-result:
	case <-ctx.Done():
		err = ctx.Err()
	}
	b.metrics.PublishDuration(ctx, topic, time.Since(start))
	return err
}
