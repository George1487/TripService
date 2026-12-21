package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/George1487/MalyginGeorge/internal/model"
)

//go:generate go tool mockgen -source=publisher.go -destination=mocks_test.go -package=outbox_test

type repository interface {
	LockPending(ctx context.Context, limit int) ([]model.OutboxEvent, error)
	MarkPublished(ctx context.Context, id uuid.UUID) error
	MarkFailed(ctx context.Context, id uuid.UUID, message string, delay time.Duration) error
	Pending(ctx context.Context) (int64, float64, error)
}

type txManager interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}

type sender interface {
	Publish(context.Context, model.OutboxEvent) error
}

type metrics interface {
	OutboxPublished(context.Context, string)
	OutboxPending(context.Context, int64, float64)
}

type Publisher struct {
	repo      repository
	tx        txManager
	sender    sender
	delay     func(int) time.Duration
	metrics   metrics
	logger    *slog.Logger
	batchSize int
	timeout   time.Duration
}

func New(repo repository, tx txManager, sender sender, delay func(int) time.Duration, metrics metrics,
	logger *slog.Logger, batchSize int, timeout time.Duration,
) *Publisher {
	return &Publisher{repo: repo, tx: tx, sender: sender, delay: delay, metrics: metrics, logger: logger, batchSize: batchSize, timeout: timeout}
}

func (p *Publisher) Run(pollCtx, workCtx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for pollCtx.Err() == nil && workCtx.Err() == nil {
		if err := p.Poll(workCtx); err != nil {
			p.logger.ErrorContext(workCtx, "outbox poll failed", "error", err)
		}
		select {
		case <-pollCtx.Done():
			return
		case <-workCtx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Publisher) Poll(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	var results []error
	err := p.tx.Do(ctx, func(txCtx context.Context) error {
		events, err := p.repo.LockPending(txCtx, p.batchSize)
		if err != nil {
			return fmt.Errorf("lock pending events: %w", err)
		}

		// At most one event per aggregate. Keep the transaction on this goroutine.
		results = make([]error, len(events))
		var wg sync.WaitGroup
		for i, event := range events {
			wg.Go(func() { results[i] = p.sender.Publish(ctx, event) })
		}
		wg.Wait()
		for i, event := range events {
			if err := p.saveResult(txCtx, event, results[i]); err != nil {
				return fmt.Errorf("save delivery of event %s: %w", event.ID, err)
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("outbox transaction: %w", err)
	}

	for _, sendErr := range results {
		result := "ok"
		if sendErr != nil {
			result = "error"
		}
		p.metrics.OutboxPublished(ctx, result)
	}
	count, age, err := p.repo.Pending(ctx)
	if err != nil {
		return fmt.Errorf("read outbox backlog: %w", err)
	}
	p.metrics.OutboxPending(ctx, count, age)
	return nil
}

func (p *Publisher) saveResult(ctx context.Context, event model.OutboxEvent, err error) error {
	if err == nil {
		return p.repo.MarkPublished(ctx, event.ID)
	}
	delay := p.delay(event.Attempts)
	p.logger.ErrorContext(ctx, "failed to publish outbox event", "event_id", event.ID,
		"trip_id", event.AggregateID, "attempt", event.Attempts+1, "retry_in", delay, "error", err)
	return p.repo.MarkFailed(ctx, event.ID, err.Error(), delay)
}
