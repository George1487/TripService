package finish_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	"github.com/George1487/MalyginGeorge/internal/usecase/trip/finish"
)

type publisherFunc func(context.Context, trip.Trip)

func (f publisherFunc) PublishCompleted(ctx context.Context, value trip.Trip) {
	f(ctx, value)
}

func TestPublishingUsecase_Execute(t *testing.T) {
	t.Parallel()
	type mocks struct {
		repo    *MocktripRepository
		history *MocktripHistoryRepository
		tx      *MocktxManager
	}
	type in struct {
		setup func(t *testing.T, m mocks, committed *bool)
	}
	type out struct {
		published int
		err       error
		assert    func(t *testing.T, value trip.Trip)
	}
	id := uuid.New()
	active := trip.Trip{ID: id, UserID: uuid.New(), DriverID: uuid.New(), Status: trip.StatusActive, StartedAt: time.Now().Add(-time.Hour)}
	commitErr := errors.New("commit failed")
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "success publishes completed trip after commit",
			in: in{setup: func(_ *testing.T, m mocks, committed *bool) {
				m.tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
					err := fn(ctx)
					*committed = err == nil
					return err
				})
				m.repo.EXPECT().GetTripForUpdate(gomock.Any(), id).Return(active, nil)
				update := m.repo.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)
				m.history.EXPECT().AddTransition(gomock.Any(), id, gomock.Any(), trip.StatusCompleted, nil).After(update).Return(nil)
			}},
			out: out{published: 1, assert: func(t *testing.T, value trip.Trip) {
				require.Equal(t, id, value.ID)
				require.Equal(t, trip.StatusCompleted, value.Status)
				require.NotNil(t, value.FinishedAt)
			}},
		},
		{
			name: "finish error does not publish",
			in: in{setup: func(_ *testing.T, m mocks, _ *bool) {
				m.tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
					return fn(ctx)
				})
				m.repo.EXPECT().GetTripForUpdate(gomock.Any(), id).Return(trip.Trip{}, trip.ErrTripNotFound)
			}},
			out: out{err: trip.ErrTripNotFound, assert: func(t *testing.T, value trip.Trip) { require.Empty(t, value) }},
		},
		{
			name: "commit error does not publish",
			in: in{setup: func(t *testing.T, m mocks, _ *bool) {
				m.tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
					require.NoError(t, fn(ctx))
					return commitErr
				})
				m.repo.EXPECT().GetTripForUpdate(gomock.Any(), id).Return(active, nil)
				m.repo.EXPECT().Update(gomock.Any(), gomock.Any()).Return(nil)
				m.history.EXPECT().AddTransition(gomock.Any(), id, gomock.Any(), trip.StatusCompleted, nil).Return(nil)
			}},
			out: out{err: commitErr, assert: func(t *testing.T, value trip.Trip) { require.Empty(t, value) }},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			m := mocks{repo: NewMocktripRepository(ctrl), history: NewMocktripHistoryRepository(ctrl), tx: NewMocktxManager(ctrl)}
			var committed bool
			tt.in.setup(t, m, &committed)
			var published []trip.Trip
			uc := finish.PublishingUsecase{
				Finish: finish.New(m.repo, m.history, m.tx, nil),
				Events: publisherFunc(func(ctx context.Context, value trip.Trip) {
					require.True(t, committed)
					require.Equal(t, t.Context(), ctx)
					published = append(published, value)
				}),
			}

			value, err := uc.Execute(t.Context(), id)

			require.ErrorIs(t, err, tt.out.err)
			require.Len(t, published, tt.out.published)
			tt.out.assert(t, value)
			for _, event := range published {
				require.Equal(t, value, event)
			}
		})
	}
}
