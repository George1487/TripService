//go:build integration

package outbox_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	"github.com/George1487/MalyginGeorge/internal/infra/postgres/transaction"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
	"github.com/George1487/MalyginGeorge/internal/model"
	outboxrepo "github.com/George1487/MalyginGeorge/internal/repository/outbox"
	triprepo "github.com/George1487/MalyginGeorge/internal/repository/trip"
	"github.com/George1487/MalyginGeorge/internal/testenv"
	"github.com/George1487/MalyginGeorge/internal/usecase/trip/finish"
	"github.com/George1487/MalyginGeorge/internal/worker/outbox"
)

type completionCounter struct{ count int }

func (c *completionCounter) TripCompleted(context.Context) {
	c.count++
}

func TestFinishAtomicity(t *testing.T) {
	db := testenv.Postgres(t, "../../../migrations")
	repo := triprepo.New(db)
	tx := transaction.NewPgxTxManager(db)
	type in struct{ end func() error }
	type out struct {
		assert func(*testing.T, error, trip.Status, int, int)
	}
	rollback := errors.New("abort after finishing")
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "commit persists all three changes",
			in:   in{end: func() error { return nil }},
			out: out{assert: func(t *testing.T, err error, state trip.Status, history, events int) {
				require.NoError(t, err)
				require.Equal(t, trip.StatusCompleted, state)
				require.Equal(t, 1, history)
				require.Equal(t, 1, events)
			}},
		},
		{
			name: "rollback undoes status history and event",
			in:   in{end: func() error { return rollback }},
			out: out{assert: func(t *testing.T, err error, state trip.Status, history, events int) {
				require.ErrorIs(t, err, rollback)
				require.Equal(t, trip.StatusActive, state)
				require.Zero(t, history)
				require.Zero(t, events)
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			var completed completionCounter
			uc := finish.New(repo, repo, outboxrepo.New(db), tx, &completed)
			id := uuid.New()
			require.NoError(t, repo.Save(ctx, trip.Trip{
				ID: id, UserID: uuid.New(), DriverID: uuid.New(), Price: 100, Status: trip.StatusActive, StartedAt: time.Now().Add(-time.Minute),
			}))
			var staged, beforeCommit int
			err := tx.Do(ctx, func(txCtx context.Context) error {
				if _, err := uc.Execute(txCtx, id); err != nil {
					return err
				}
				beforeCommit = completed.count
				tr, _ := transaction.TxFromContext(txCtx)
				if err := tr.QueryRow(txCtx, "SELECT count(*) FROM outbox_events WHERE aggregate_id=$1", id).Scan(&staged); err != nil {
					return err
				}
				return tt.in.end()
			})
			require.Zero(t, beforeCommit)
			require.Equal(t, 1, staged)
			stored, readErr := repo.GetTrip(ctx, id)
			require.NoError(t, readErr)
			var history, events int
			require.NoError(t, db.QueryRow(ctx, `
                SELECT (SELECT count(*) FROM trip_status_history WHERE trip_id=$1 AND to_status='completed'),
                       (SELECT count(*) FROM outbox_events WHERE aggregate_id=$1)`, id).Scan(&history, &events))
			tt.out.assert(t, err, stored.Status, history, events)
			require.Equal(t, events, completed.count)
		})
	}
}

func insertEvent(t *testing.T, db *pgxpool.Pool, tripID uuid.UUID, created time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := db.Exec(t.Context(), `INSERT INTO outbox_events (id,aggregate_type,aggregate_id,event_type,payload,created_at,next_attempt_at)
        VALUES ($1,'trip',$2,'trip.completed','{}',$3,$3)`, id, tripID, created)
	require.NoError(t, err)
	return id
}

func TestPublisher_Replicas(t *testing.T) {
	db := testenv.Postgres(t, "../../../migrations")
	store := outboxrepo.New(db)
	metrics, err := telemetry.NewTransportMetrics()
	require.NoError(t, err)
	newWorker := func(sender *Mocksender, limit int) *outbox.Publisher {
		return outbox.New(store, transaction.NewPgxTxManager(db), sender, func(int) time.Duration { return time.Hour }, metrics, slog.Default(), limit, 5*time.Second)
	}
	type in struct {
		run func(*testing.T, *Mocksender, uuid.UUID, uuid.UUID)
	}
	type out struct{ assert func(*testing.T, int64) }
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "locked first event blocks its trip but not other trips",
			in: in{run: func(t *testing.T, sender *Mocksender, first, second uuid.UUID) {
				other := insertEvent(t, db, uuid.New(), time.Now().Add(-time.Minute))
				entered, release := make(chan struct{}), make(chan struct{})
				sender.EXPECT().Publish(gomock.Any(), eventID(first)).DoAndReturn(func(ctx context.Context, _ model.OutboxEvent) error {
					close(entered)
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
				sender.EXPECT().Publish(gomock.Any(), eventID(other)).Return(nil)
				a, b := newWorker(sender, 1), newWorker(sender, 10)
				done := make(chan error, 1)
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				go func() { done <- a.Poll(ctx) }()
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				err := b.Poll(ctx)
				close(release)
				require.NoError(t, <-done)
				require.NoError(t, err)
				require.True(t, isPublished(t, db, other))
				require.False(t, isPublished(t, db, second))
				sender.EXPECT().Publish(gomock.Any(), eventID(second)).Return(nil)
				require.NoError(t, b.Poll(ctx))
			}},
			out: out{assert: func(t *testing.T, pending int64) { require.Zero(t, pending) }},
		},
		{
			name: "delayed predecessor prevents overtaking",
			in: in{run: func(t *testing.T, sender *Mocksender, first, second uuid.UUID) {
				worker := newWorker(sender, 10)
				sender.EXPECT().Publish(gomock.Any(), eventID(first)).Return(errors.New("broker unavailable"))
				require.NoError(t, worker.Poll(t.Context()))
				require.NoError(t, worker.Poll(t.Context()))
				require.False(t, isPublished(t, db, first))
				require.False(t, isPublished(t, db, second))
			}},
			out: out{assert: func(t *testing.T, pending int64) { require.EqualValues(t, 2, pending) }},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := db.Exec(t.Context(), "TRUNCATE outbox_events")
			require.NoError(t, err)
			tripID := uuid.New()
			now := time.Now()
			first := insertEvent(t, db, tripID, now.Add(-3*time.Minute))
			second := insertEvent(t, db, tripID, now.Add(-2*time.Minute))
			sender := NewMocksender(gomock.NewController(t))
			tt.in.run(t, sender, first, second)
			count, _, err := store.Pending(t.Context())
			require.NoError(t, err)
			tt.out.assert(t, count)
		})
	}
}

func eventID(id uuid.UUID) gomock.Matcher {
	return gomock.Cond(func(e model.OutboxEvent) bool { return e.ID == id })
}

func isPublished(t *testing.T, db *pgxpool.Pool, id uuid.UUID) bool {
	t.Helper()
	var published bool
	require.NoError(t, db.QueryRow(t.Context(), "SELECT published_at IS NOT NULL FROM outbox_events WHERE id=$1", id).Scan(&published))
	return published
}
