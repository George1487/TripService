package create

import (
	"context"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	pb "github.com/George1487/MalyginGeorge/internal/generated/trip/v1"
	"github.com/George1487/MalyginGeorge/internal/grpc/trip/convert"
	"github.com/George1487/MalyginGeorge/internal/model"
)

type Usecase interface {
	Execute(context.Context, model.CreateTripData) (trip.Trip, error)
}
type Handler struct{ usecase Usecase }

func New(uc Usecase) *Handler { return &Handler{usecase: uc} }
func (h *Handler) CreateTrip(ctx context.Context, req *pb.CreateTripRequest) (*pb.Trip, error) {
	user, err := convert.ID(req.GetUserId())
	if err != nil {
		return nil, err
	}
	driver, err := convert.ID(req.GetDriverId())
	if err != nil {
		return nil, err
	}
	start, err := convert.Coordinates(req.GetStartPoint())
	if err != nil {
		return nil, err
	}
	end, err := convert.Coordinates(req.GetEndPoint())
	if err != nil {
		return nil, err
	}
	data := model.CreateTripData{UserID: user, DriverID: driver, StartPoint: start, EndPoint: end, Price: req.GetPrice()}
	if err := data.Validate(); err != nil {
		return nil, err
	}
	t, err := h.usecase.Execute(ctx, data)
	if err != nil {
		return nil, err
	}
	return convert.Trip(t), nil
}
