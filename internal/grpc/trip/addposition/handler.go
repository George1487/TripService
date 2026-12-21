package addposition

import (
	"context"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	pb "github.com/George1487/MalyginGeorge/internal/generated/trip/v1"
	"github.com/George1487/MalyginGeorge/internal/grpc/trip/convert"
	"github.com/George1487/MalyginGeorge/internal/model"
)

type Usecase interface {
	Execute(context.Context, model.CreatePosition) (*trip.Position, error)
}
type Handler struct{ usecase Usecase }

func New(uc Usecase) *Handler { return &Handler{usecase: uc} }
func (h *Handler) AddPosition(ctx context.Context, req *pb.AddPositionRequest) (*pb.Position, error) {
	id, err := convert.ID(req.GetTripId())
	if err != nil {
		return nil, err
	}
	p, err := convert.Coordinates(req.GetCoordinates())
	if err != nil {
		return nil, err
	}
	ts := req.GetRecordedAt()
	if ts.CheckValid() != nil {
		return nil, trip.ErrInvalidRequest
	}
	data := model.CreatePosition{TripID: id, Latitude: p.Latitude, Longitude: p.Longitude, RecordedAt: ts.AsTime()}
	if err := data.Validate(); err != nil {
		return nil, err
	}
	position, err := h.usecase.Execute(ctx, data)
	if err != nil {
		return nil, err
	}
	return convert.Position(*position), nil
}
