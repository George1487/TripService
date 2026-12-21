package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	pb "github.com/George1487/MalyginGeorge/internal/generated/trip/v1"
	"github.com/George1487/MalyginGeorge/internal/grpc/trip/convert"
)

type Usecase interface {
	Execute(context.Context, uuid.UUID) (trip.Trip, error)
}
type Handler struct{ usecase Usecase }

func New(uc Usecase) *Handler { return &Handler{usecase: uc} }
func (h *Handler) FinishTrip(ctx context.Context, req *pb.FinishTripRequest) (*pb.Trip, error) {
	id, err := convert.ID(req.GetTripId())
	if err != nil {
		return nil, err
	}
	t, err := h.usecase.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	return convert.Trip(t), nil
}
