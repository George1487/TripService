package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
)

type Publisher interface {
	PublishCompleted(context.Context, trip.Trip)
}
type PublishingUsecase struct {
	Finish *Usecase
	Events Publisher
}

func (u PublishingUsecase) Execute(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
	t, err := u.Finish.Execute(ctx, id)
	if err != nil {
		return trip.Trip{}, err
	}
	u.Events.PublishCompleted(ctx, t)
	return t, nil
}
