package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
)

func TestCompletionPublisher_PublishCompleted(t *testing.T) {
	t.Parallel()
	type in struct{ publishErr error }
	type out struct {
		result    string
		assertLog func(*testing.T, string)
	}
	start := time.Date(2025, 5, 5, 11, 0, 0, 0, time.FixedZone("MSK", 3*3600))
	finish := start.Add(time.Hour)
	finished := trip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 350, StartedAt: start, FinishedAt: &finish}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: "broker acknowledged", in: in{}, out: out{result: "ok", assertLog: func(t *testing.T, line string) { require.Empty(t, line) }}},
		{name: "broker unavailable", in: in{errors.New("broker unavailable")}, out: out{result: "error", assertLog: func(t *testing.T, line string) {
			require.Contains(t, line, `"level":"ERROR"`)
			require.Contains(t, line, "broker unavailable")
		}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			broker, metrics := NewMockrecordPublisher(ctrl), NewMockeventMetrics(ctrl)
			var logs bytes.Buffer
			p := CompletionPublisher{broker: broker, metrics: metrics, topic: "events", logger: slog.New(slog.NewJSONHandler(&logs, nil))}
			before := time.Now()
			broker.EXPECT().Publish(t.Context(), gomock.Any()).DoAndReturn(func(_ context.Context, rec *kgo.Record) error {
				require.Equal(t, "events", rec.Topic)
				require.Equal(t, []byte(finished.ID.String()), rec.Key)
				headers := make(map[string]string)
				for _, h := range rec.Headers {
					headers[h.Key] = string(h.Value)
				}
				eventID, err := uuid.Parse(headers["event_id"])
				require.NoError(t, err)
				require.NotEqual(t, uuid.Nil, eventID)
				require.Equal(t, map[string]string{"event_type": "trip.completed", "content-type": "application/json", "event_id": eventID.String()}, headers)
				var body map[string]any
				require.NoError(t, json.Unmarshal(rec.Value, &body))
				occurred, err := time.Parse(time.RFC3339Nano, body["occurred_at"].(string))
				require.NoError(t, err)
				require.WithinRange(t, occurred, before, time.Now())
				require.Equal(t, map[string]any{"event_id": eventID.String(), "event_type": "trip.completed", "trip_id": finished.ID.String(), "user_id": finished.UserID.String(), "driver_id": finished.DriverID.String(), "price": float64(350), "started_at": "2025-05-05T08:00:00Z", "finished_at": "2025-05-05T09:00:00Z", "occurred_at": occurred.UTC().Format(time.RFC3339Nano)}, body)
				return tt.in.publishErr
			})
			metrics.EXPECT().Published(t.Context(), "trip.completed", tt.out.result)
			p.PublishCompleted(t.Context(), finished)
			tt.out.assertLog(t, logs.String())
		})
	}
}
