package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/George1487/MalyginGeorge/internal/infra/postgres/transaction"
	"github.com/George1487/MalyginGeorge/internal/model"
)

type Repository struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

func (r *Repository) Enqueue(ctx context.Context, event model.TripCompletedEvent) error {
	tx, ok := transaction.TxFromContext(ctx)
	if !ok {
		return errors.New("outbox insert requires transaction")
	}
	_, err := tx.Exec(ctx, `INSERT INTO outbox_events (id,aggregate_type,aggregate_id,event_type,payload)
        VALUES ($1,'trip',$2,$3,$4::jsonb)`, event.EventID, event.TripID, event.EventType, event)
	return err
}

// Earlier events block their aggregate even while they are locked or waiting for retry.
func (r *Repository) LockPending(ctx context.Context, limit int) ([]model.OutboxEvent, error) {
	tx, ok := transaction.TxFromContext(ctx)
	if !ok {
		return nil, errors.New("outbox selection requires transaction")
	}
	rows, err := tx.Query(ctx, `
        SELECT e.id, e.aggregate_id, e.event_type, e.payload, e.attempts
        FROM outbox_events e
        WHERE e.published_at IS NULL AND e.next_attempt_at <= now()
          AND NOT EXISTS (
              SELECT 1 FROM outbox_events prev
              WHERE prev.published_at IS NULL
                AND prev.aggregate_type = e.aggregate_type AND prev.aggregate_id = e.aggregate_id
                AND (prev.created_at, prev.id) < (e.created_at, e.id)
          )
        ORDER BY e.next_attempt_at, e.created_at, e.id
        LIMIT $1 FOR UPDATE OF e SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("query pending events: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[model.OutboxEvent])
}

func (r *Repository) MarkPublished(ctx context.Context, id uuid.UUID) error {
	tx, ok := transaction.TxFromContext(ctx)
	if !ok {
		return errors.New("outbox update requires transaction")
	}
	_, err := tx.Exec(ctx, `UPDATE outbox_events SET published_at=clock_timestamp(),last_error=NULL WHERE id=$1`, id)
	return err
}

func (r *Repository) MarkFailed(ctx context.Context, id uuid.UUID, message string, delay time.Duration) error {
	tx, ok := transaction.TxFromContext(ctx)
	if !ok {
		return errors.New("outbox update requires transaction")
	}
	_, err := tx.Exec(ctx, `UPDATE outbox_events
        SET attempts=attempts+1, last_error=$2, next_attempt_at=clock_timestamp()+make_interval(secs => $3)
        WHERE id=$1`, id, message, delay.Seconds())
	return err
}

func (r *Repository) Pending(ctx context.Context) (int64, float64, error) {
	var count int64
	var age float64
	err := r.pool.QueryRow(ctx, `
        SELECT count(*), coalesce(extract(epoch FROM now()-min(created_at)), 0)::float8
        FROM outbox_events WHERE published_at IS NULL`).Scan(&count, &age)
	return count, age, err
}
