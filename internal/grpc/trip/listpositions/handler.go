package listpositions

import (
	"context"

	"github.com/google/uuid"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	pb "github.com/George1487/MalyginGeorge/internal/generated/trip/v1"
	"github.com/George1487/MalyginGeorge/internal/grpc/trip/convert"
)

type Usecase interface {
	Execute(context.Context, uuid.UUID) ([]trip.Position, error)
}
type Handler struct{ usecase Usecase }

func New(uc Usecase) *Handler { return &Handler{usecase: uc} }
func (h *Handler) ListPositions(ctx context.Context, req *pb.ListPositionsRequest) (*pb.ListPositionsResponse, error) {
	id, err := convert.ID(req.GetTripId())
	if err != nil {
		return nil, err
	}
	from, to, limit := req.GetFrom(), req.GetTo(), req.GetLimit()
	if limit < 0 || (from != nil && from.CheckValid() != nil) || (to != nil && to.CheckValid() != nil) || (from != nil && to != nil && from.AsTime().After(to.AsTime())) {
		return nil, trip.ErrInvalidRequest
	}
	positions, err := h.usecase.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	out := &pb.ListPositionsResponse{}
	for _, p := range positions {
		if from != nil && p.RecordedAt.Before(from.AsTime()) || to != nil && p.RecordedAt.After(to.AsTime()) {
			continue
		}
		out.Positions = append(out.Positions, convert.Position(p))
		if limit > 0 && len(out.Positions) == int(limit) {
			break
		}
	}
	return out, nil
}
