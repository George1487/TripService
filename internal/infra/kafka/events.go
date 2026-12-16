package kafka

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
)

//go:generate go tool mockgen -source=events.go -destination=events_mocks_test.go -package=kafka
const completedType = "trip.completed"

type TripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

type recordPublisher interface {
	Publish(context.Context, *kgo.Record) error
}

type eventMetrics interface {
	Published(context.Context, string, string)
}

type CompletionPublisher struct {
	broker  recordPublisher
	metrics eventMetrics
	topic   string
	logger  *slog.Logger
}

func NewCompletionPublisher(b *Broker, topic string, logger *slog.Logger) *CompletionPublisher {
	return &CompletionPublisher{broker: b, metrics: b.metrics, topic: topic, logger: logger}
}

func (p *CompletionPublisher) PublishCompleted(ctx context.Context, t trip.Trip) {
	event := TripCompletedEvent{
		EventID: uuid.New(), EventType: completedType, TripID: t.ID,
		UserID: t.UserID, DriverID: t.DriverID, Price: t.Price,
		StartedAt: t.StartedAt.UTC(), FinishedAt: t.FinishedAt.UTC(), OccurredAt: time.Now().UTC().Truncate(time.Millisecond),
	}
	body, err := json.Marshal(event)
	if err == nil {
		err = p.broker.Publish(ctx, &kgo.Record{
			Topic: p.topic, Key: []byte(t.ID.String()), Value: body,
			Headers: []kgo.RecordHeader{
				{Key: "event_type", Value: []byte(completedType)},
				{Key: "event_id", Value: []byte(event.EventID.String())},
				{Key: "content-type", Value: []byte("application/json")},
			},
		})
	}
	result := "ok"
	if err != nil {
		result = "error"
		p.logger.ErrorContext(ctx, "failed to publish trip completion", "trip_id", t.ID, "event_id", event.EventID, "error", err)
	}
	p.metrics.Published(ctx, completedType, result)
}
