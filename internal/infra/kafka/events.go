package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/George1487/MalyginGeorge/internal/model"
)

//go:generate go tool mockgen -source=events.go -destination=events_mocks_test.go -package=kafka

type recordPublisher interface {
	Publish(context.Context, *kgo.Record) error
}

type eventMetrics interface {
	Published(context.Context, string, string)
}

type EventPublisher struct {
	broker  recordPublisher
	metrics eventMetrics
	topic   string
}

func NewEventPublisher(b *Broker, topic string) *EventPublisher {
	return &EventPublisher{broker: b, metrics: b.metrics, topic: topic}
}

func (p *EventPublisher) Publish(ctx context.Context, event model.OutboxEvent) error {
	err := p.broker.Publish(ctx, &kgo.Record{
		Topic: p.topic, Key: []byte(event.AggregateID.String()), Value: event.Payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "event_id", Value: []byte(event.ID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	})
	result := "ok"
	if err != nil {
		result = "error"
	}
	p.metrics.Published(ctx, event.EventType, result)
	return err
}
