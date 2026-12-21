package kafka

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"

	"github.com/George1487/MalyginGeorge/internal/model"
)

func TestEventPublisher_Publish(t *testing.T) {
	t.Parallel()
	const topic = "trip.events.v1"
	type in struct {
		setup func(*MockrecordPublisher, *kgo.Record)
	}
	type out struct {
		result string
		assert func(*testing.T, error)
	}
	failure := errors.New("broker unavailable")
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "broker acknowledged",
			in:   in{setup: func(b *MockrecordPublisher, r *kgo.Record) { b.EXPECT().Publish(gomock.Any(), r).Return(nil) }},
			out:  out{result: "ok", assert: func(t *testing.T, err error) { require.NoError(t, err) }},
		},
		{
			name: "error propagated for rescheduling",
			in:   in{setup: func(b *MockrecordPublisher, r *kgo.Record) { b.EXPECT().Publish(gomock.Any(), r).Return(failure) }},
			out:  out{result: "error", assert: func(t *testing.T, err error) { require.ErrorIs(t, err, failure) }},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			broker, metrics := NewMockrecordPublisher(ctrl), NewMockeventMetrics(ctrl)
			p := EventPublisher{broker: broker, metrics: metrics, topic: topic}
			event := model.OutboxEvent{ID: uuid.New(), AggregateID: uuid.New(), EventType: "trip.completed", Payload: []byte(`{"stored":true}`)}
			tt.in.setup(broker, &kgo.Record{
				Topic: topic, Key: []byte(event.AggregateID.String()), Value: event.Payload,
				Headers: []kgo.RecordHeader{
					{Key: "event_type", Value: []byte("trip.completed")},
					{Key: "event_id", Value: []byte(event.ID.String())},
					{Key: "content-type", Value: []byte("application/json")},
				},
			})
			metrics.EXPECT().Published(t.Context(), event.EventType, tt.out.result)
			tt.out.assert(t, p.Publish(t.Context(), event))
		})
	}
}
