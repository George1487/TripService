package outbox_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/George1487/MalyginGeorge/internal/model"
	"github.com/George1487/MalyginGeorge/internal/worker/outbox"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestPublisher_Poll(t *testing.T) {
	t.Parallel()
	type mocks struct {
		repo    *Mockrepository
		sender  *Mocksender
		metrics *Mockmetrics
	}
	type in struct {
		setup     func(mocks)
		commitErr error
	}
	type out struct {
		assert func(*testing.T, error)
	}
	first := model.OutboxEvent{ID: uuid.New(), AggregateID: uuid.New()}
	second := model.OutboxEvent{ID: uuid.New(), AggregateID: uuid.New(), Attempts: 2}
	unavailable := errors.New("broker unavailable")
	dbErr := errors.New("database error")
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "persist individual results and measure backlog after commit",
			in: in{setup: func(m mocks) {
				m.repo.EXPECT().LockPending(gomock.Any(), 10).Return([]model.OutboxEvent{first, second}, nil)
				m.sender.EXPECT().Publish(gomock.Any(), first).Return(nil)
				m.sender.EXPECT().Publish(gomock.Any(), second).Return(unavailable)
				m.repo.EXPECT().MarkPublished(gomock.Any(), first.ID)
				m.repo.EXPECT().MarkFailed(gomock.Any(), second.ID, unavailable.Error(), 4*time.Second)
				m.metrics.EXPECT().OutboxPublished(gomock.Any(), "ok")
				m.metrics.EXPECT().OutboxPublished(gomock.Any(), "error")
				m.repo.EXPECT().Pending(gomock.Any()).Return(int64(1), 5.25, nil)
				m.metrics.EXPECT().OutboxPending(gomock.Any(), int64(1), 5.25)
			}},
			out: out{assert: func(t *testing.T, err error) { require.NoError(t, err) }},
		},
		{
			name: "failed commit does not count the acknowledged event as published",
			in: in{commitErr: dbErr, setup: func(m mocks) {
				m.repo.EXPECT().LockPending(gomock.Any(), 10).Return([]model.OutboxEvent{first}, nil)
				m.sender.EXPECT().Publish(gomock.Any(), first).Return(nil)
				m.repo.EXPECT().MarkPublished(gomock.Any(), first.ID)
			}},
			out: out{assert: func(t *testing.T, err error) { require.ErrorIs(t, err, dbErr) }},
		},
		{
			name: "failure to schedule retry aborts the transaction",
			in: in{setup: func(m mocks) {
				m.repo.EXPECT().LockPending(gomock.Any(), 10).Return([]model.OutboxEvent{first}, nil)
				m.sender.EXPECT().Publish(gomock.Any(), first).Return(unavailable)
				m.repo.EXPECT().MarkFailed(gomock.Any(), first.ID, unavailable.Error(), time.Second).Return(dbErr)
			}},
			out: out{assert: func(t *testing.T, err error) { require.ErrorIs(t, err, dbErr) }},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			m := mocks{NewMockrepository(ctrl), NewMocksender(ctrl), NewMockmetrics(ctrl)}
			tt.in.setup(m)
			tx := NewMocktxManager(ctrl)
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
				return errors.Join(fn(ctx), tt.in.commitErr)
			})
			delay := func(attempt int) time.Duration { return time.Second << attempt }
			p := outbox.New(m.repo, tx, m.sender, delay, m.metrics, slog.Default(), 10, 5*time.Second)
			tt.out.assert(t, p.Poll(t.Context()))
		})
	}
}

func TestPublisher_Run(t *testing.T) {
	t.Parallel()
	type in struct {
		stop func(context.CancelFunc, context.CancelFunc)
	}
	type out struct {
		assert func(*testing.T, time.Duration)
	}
	want := out{assert: func(t *testing.T, elapsed time.Duration) {
		require.Equal(t, time.Second, elapsed)
	}}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: "stop polling", in: in{stop: func(stop, _ context.CancelFunc) { stop() }}, out: want},
		{name: "cancel work", in: in{stop: func(_, cancel context.CancelFunc) { cancel() }}, out: want},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				repo, tx, metrics := NewMockrepository(ctrl), NewMocktxManager(ctrl), NewMockmetrics(ctrl)
				pollCtx, stop := context.WithCancel(t.Context())
				defer stop()
				workCtx, cancel := context.WithCancel(t.Context())
				defer cancel()
				tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }).Times(2)
				repo.EXPECT().LockPending(gomock.Any(), 10).Return(nil, nil).Times(2)
				repo.EXPECT().Pending(gomock.Any()).Return(int64(0), 0.0, nil).Times(2)
				gomock.InOrder(
					metrics.EXPECT().OutboxPending(gomock.Any(), int64(0), 0.0),
					metrics.EXPECT().OutboxPending(gomock.Any(), int64(0), 0.0).Do(func(context.Context, int64, float64) {
						tt.in.stop(stop, cancel)
					}),
				)
				p := outbox.New(repo, tx, NewMocksender(ctrl), nil, metrics, slog.Default(), 10, 5*time.Second)
				start := time.Now()
				p.Run(pollCtx, workCtx, time.Second)
				tt.out.assert(t, time.Since(start))
			})
		})
	}
}
