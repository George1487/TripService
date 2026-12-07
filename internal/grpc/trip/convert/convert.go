package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	pb "github.com/George1487/MalyginGeorge/internal/generated/trip/v1"
)

func ID(s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, trip.ErrInvalidRequest
	}
	return id, nil
}

func Coordinates(c *pb.Coordinates) (trip.Coordinates, error) {
	if c == nil {
		return trip.Coordinates{}, trip.ErrInvalidRequest
	}
	return trip.Coordinates{Latitude: c.Latitude, Longitude: c.Longitude}, nil
}

func point(p trip.Coordinates) *pb.Coordinates {
	return &pb.Coordinates{Latitude: p.Latitude, Longitude: p.Longitude}
}

func timestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil || t.IsZero() {
		return nil
	}
	return timestamppb.New(*t)
}

func Trip(t trip.Trip) *pb.Trip {
	status := pb.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch t.Status {
	case trip.StatusActive:
		status = pb.TripStatus_TRIP_STATUS_ACTIVE
	case trip.StatusCompleted:
		status = pb.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &pb.Trip{
		Id: t.ID.String(), UserId: t.UserID.String(), DriverId: t.DriverID.String(),
		StartPoint: point(t.StartPoint), EndPoint: point(t.EndPoint),
		Price: t.Price, Status: status, StartedAt: timestamp(&t.StartedAt),
		FinishedAt: timestamp(t.FinishedAt), LastPositionAt: timestamp(t.LastPositionAt),
	}
}

func Position(p trip.Position) *pb.Position {
	return &pb.Position{Id: p.ID, TripId: p.TripID.String(), Coordinates: point(p.Coordinates), RecordedAt: timestamp(&p.RecordedAt)}
}
