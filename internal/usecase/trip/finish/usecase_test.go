package finish_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	"github.com/George1487/MalyginGeorge/internal/usecase/trip/finish"
)

func TestUsecase_Execute(t *testing.T) {
	t.Parallel()
	type mocks struct {
		tripRepo        *MocktripRepository
		tripHistoryRepo *MocktripHistoryRepository
		outbox          *MockoutboxRepository
		txManager       *MocktxManager
		metrics         *MockmetricsRecorder
	}

	type in struct {
		ctx   context.Context
		id    uuid.UUID
		setup func(m mocks)
	}

	type out struct {
		assert func(t *testing.T, res trip.Trip, err error)
	}

	tripID := uuid.New()
	activeTrip := trip.Trip{
		ID:         tripID,
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		Status:     trip.StatusActive,
		StartedAt:  time.Date(1999, 12, 31, 23, 50, 0, 0, time.UTC),
		FinishedAt: nil,
	}

	now := time.Now()
	finishedTrip := func() trip.Trip {
		finishedAt := time.Now().UTC()
		expected := activeTrip
		expected.Status = trip.StatusCompleted
		expected.FinishedAt = &finishedAt
		return expected
	}
	completedTrip := trip.Trip{
		ID:         tripID,
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		Status:     trip.StatusCompleted,
		StartedAt:  now.Add(-20 * time.Minute),
		FinishedAt: &now,
	}

	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "success",
			in: in{
				ctx: context.Background(),
				id:  tripID,
				setup: func(m mocks) {
					m.txManager.EXPECT().
						Do(gomock.Any(), gomock.Any()).
						DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
							return fn(ctx)
						})
					m.tripRepo.EXPECT().
						GetTripForUpdate(gomock.Any(), tripID).
						Return(activeTrip, nil)
					m.tripRepo.EXPECT().
						Update(gomock.Any(), finishedTrip()).
						Return(nil)
					m.tripHistoryRepo.EXPECT().
						AddTransition(gomock.Any(), tripID, gomock.Any(), trip.StatusCompleted, nil).
						Return(nil)
					m.outbox.EXPECT().Enqueue(gomock.Any(), gomock.Any()).Return(nil)
					m.txManager.EXPECT().AfterCommit(gomock.Any(), gomock.Any()).
						DoAndReturn(func(ctx context.Context, fn func(context.Context)) error {
							fn(ctx)
							return nil
						})
					m.metrics.EXPECT().
						TripCompleted(gomock.Any())
				},
			},
			out: out{
				assert: func(t *testing.T, res trip.Trip, err error) {
					require.NoError(t, err)
					require.Equal(t, finishedTrip(), res)
				},
			},
		},
		{
			name: "outbox insert error",
			in: in{
				ctx: context.Background(), id: tripID,
				setup: func(m mocks) {
					m.txManager.EXPECT().Do(gomock.Any(), gomock.Any()).
						DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
							return fn(ctx)
						})
					m.tripRepo.EXPECT().GetTripForUpdate(gomock.Any(), tripID).Return(activeTrip, nil)
					m.tripRepo.EXPECT().Update(gomock.Any(), finishedTrip()).Return(nil)
					m.tripHistoryRepo.EXPECT().AddTransition(gomock.Any(), tripID, gomock.Any(), trip.StatusCompleted, nil).Return(nil)
					m.outbox.EXPECT().Enqueue(gomock.Any(), gomock.Any()).Return(errors.New("outbox unavailable"))
				},
			},
			out: out{assert: func(t *testing.T, res trip.Trip, err error) {
				require.ErrorContains(t, err, "outbox unavailable")
				require.Empty(t, res)
			}},
		},
		{
			name: "trip not found",
			in: in{
				ctx: context.Background(),
				id:  tripID,
				setup: func(m mocks) {
					m.txManager.EXPECT().
						Do(gomock.Any(), gomock.Any()).
						DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
							return fn(ctx)
						})
					m.tripRepo.EXPECT().
						GetTripForUpdate(gomock.Any(), tripID).
						Return(trip.Trip{}, trip.ErrTripNotFound)
				},
			},
			out: out{
				assert: func(t *testing.T, res trip.Trip, err error) {
					require.Error(t, err)
					require.ErrorIs(t, err, trip.ErrTripNotFound)
					require.Empty(t, res)
				},
			},
		},
		{
			name: "trip already completed",
			in: in{
				ctx: context.Background(),
				id:  tripID,
				setup: func(m mocks) {
					m.txManager.EXPECT().
						Do(gomock.Any(), gomock.Any()).
						DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
							return fn(ctx)
						})
					m.tripRepo.EXPECT().
						GetTripForUpdate(gomock.Any(), tripID).
						Return(completedTrip, nil)
				},
			},
			out: out{
				assert: func(t *testing.T, res trip.Trip, err error) {
					require.Error(t, err)
					require.ErrorIs(t, err, trip.ErrTripCompleted)
					require.Empty(t, res)
				},
			},
		},
		{
			name: "tripRepo.Update error",
			in: in{
				ctx: context.Background(),
				id:  tripID,
				setup: func(m mocks) {
					m.txManager.EXPECT().
						Do(gomock.Any(), gomock.Any()).
						DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
							return fn(ctx)
						})
					m.tripRepo.EXPECT().
						GetTripForUpdate(gomock.Any(), tripID).
						Return(activeTrip, nil)
					m.tripRepo.EXPECT().
						Update(gomock.Any(), finishedTrip()).
						Return(errors.New("db update error"))
				},
			},
			out: out{
				assert: func(t *testing.T, res trip.Trip, err error) {
					require.Error(t, err)
					require.Contains(t, err.Error(), "db update error")
					require.Empty(t, res)
				},
			},
		},
		{
			name: "tripHistoryRepo.AddTransition error",
			in: in{
				ctx: context.Background(),
				id:  tripID,
				setup: func(m mocks) {
					m.txManager.EXPECT().
						Do(gomock.Any(), gomock.Any()).
						DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
							return fn(ctx)
						})
					m.tripRepo.EXPECT().
						GetTripForUpdate(gomock.Any(), tripID).
						Return(activeTrip, nil)
					m.tripRepo.EXPECT().
						Update(gomock.Any(), finishedTrip()).
						Return(nil)
					m.tripHistoryRepo.EXPECT().
						AddTransition(gomock.Any(), tripID, gomock.Any(), trip.StatusCompleted, nil).
						Return(errors.New("db insert history error"))
				},
			},
			out: out{
				assert: func(t *testing.T, res trip.Trip, err error) {
					require.Error(t, err)
					require.Contains(t, err.Error(), "db insert history error")
					require.Empty(t, res)
				},
			},
		},
		{
			name: "txManager error",
			in: in{
				ctx: context.Background(),
				id:  tripID,
				setup: func(m mocks) {
					m.txManager.EXPECT().
						Do(gomock.Any(), gomock.Any()).
						Return(errors.New("tx error"))
				},
			},
			out: out{
				assert: func(t *testing.T, res trip.Trip, err error) {
					require.Error(t, err)
					require.Contains(t, err.Error(), "tx error")
					require.Empty(t, res)
				},
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				m := mocks{
					tripRepo:        NewMocktripRepository(ctrl),
					tripHistoryRepo: NewMocktripHistoryRepository(ctrl),
					outbox:          NewMockoutboxRepository(ctrl),
					txManager:       NewMocktxManager(ctrl),
					metrics:         NewMockmetricsRecorder(ctrl),
				}
				tt.in.setup(m)

				uc := finish.New(m.tripRepo, m.tripHistoryRepo, m.outbox, m.txManager, m.metrics)
				res, err := uc.Execute(tt.in.ctx, tt.in.id)

				tt.out.assert(t, res, err)
			})
		})
	}
}
