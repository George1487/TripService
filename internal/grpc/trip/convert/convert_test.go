package convert_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	pb "github.com/George1487/MalyginGeorge/internal/generated/trip/v1"
	"github.com/George1487/MalyginGeorge/internal/grpc/trip/convert"
)

func TestID(t *testing.T) {
	t.Parallel()
	type in struct{ value string }
	type out struct {
		id  uuid.UUID
		err error
	}
	id := uuid.New()
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: "valid UUID", in: in{id.String()}, out: out{id: id}},
		{name: "zero UUID", in: in{uuid.Nil.String()}, out: out{err: trip.ErrInvalidRequest}},
		{name: "malformed", in: in{"abc"}, out: out{err: trip.ErrInvalidRequest}},
		{name: "empty", in: in{}, out: out{err: trip.ErrInvalidRequest}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			id, err := convert.ID(tt.in.value)
			require.ErrorIs(t, err, tt.out.err)
			require.Equal(t, tt.out.id, id)
		})
	}
}

func TestCoordinates(t *testing.T) {
	t.Parallel()
	type in struct{ point *pb.Coordinates }
	type out struct {
		point trip.Coordinates
		err   error
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: "coordinates", in: in{&pb.Coordinates{Latitude: -12.25, Longitude: 85.5}}, out: out{point: trip.Coordinates{Latitude: -12.25, Longitude: 85.5}}},
		{name: "origin", in: in{&pb.Coordinates{}}, out: out{}},
		{name: "missing", in: in{}, out: out{err: trip.ErrInvalidRequest}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			p, err := convert.Coordinates(tt.in.point)
			require.ErrorIs(t, err, tt.out.err)
			require.Equal(t, tt.out.point, p)
		})
	}
}

func TestTrip(t *testing.T) {
	t.Parallel()
	type in struct{ trip trip.Trip }
	type out struct{ trip *pb.Trip }
	start := time.Date(2025, 5, 5, 9, 0, 0, 1234, time.UTC)
	last := start.Add(time.Minute)
	finish := last.Add(time.Minute)
	zero := time.Time{}
	id, user, driver := uuid.New(), uuid.New(), uuid.New()
	active := trip.Trip{ID: id, UserID: user, DriverID: driver, StartPoint: trip.Coordinates{Latitude: 1, Longitude: 2}, EndPoint: trip.Coordinates{Latitude: 3, Longitude: 4}, Price: 150, Status: trip.StatusActive, StartedAt: start}
	want := &pb.Trip{Id: id.String(), UserId: user.String(), DriverId: driver.String(), StartPoint: &pb.Coordinates{Latitude: 1, Longitude: 2}, EndPoint: &pb.Coordinates{Latitude: 3, Longitude: 4}, Price: 150, Status: pb.TripStatus_TRIP_STATUS_ACTIVE, StartedAt: timestamppb.New(start)}
	completed := active
	completed.Status, completed.LastPositionAt, completed.FinishedAt = trip.StatusCompleted, &last, &finish
	wantCompleted := proto.CloneOf(want)
	wantCompleted.Status, wantCompleted.LastPositionAt, wantCompleted.FinishedAt = pb.TripStatus_TRIP_STATUS_COMPLETED, timestamppb.New(last), timestamppb.New(finish)
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: "active with absent optional times", in: in{active}, out: out{want}},
		{name: "completed with both timestamps", in: in{completed}, out: out{wantCompleted}},
		{name: "zero times and unknown status", in: in{trip.Trip{FinishedAt: &zero, LastPositionAt: &zero}}, out: out{&pb.Trip{Id: uuid.Nil.String(), UserId: uuid.Nil.String(), DriverId: uuid.Nil.String(), StartPoint: &pb.Coordinates{}, EndPoint: &pb.Coordinates{}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := convert.Trip(tt.in.trip)
			require.True(t, proto.Equal(tt.out.trip, got), "want %v, got %v", tt.out.trip, got)
		})
	}
}

func TestPosition(t *testing.T) {
	t.Parallel()
	type in struct{ position trip.Position }
	type out struct{ position *pb.Position }
	id := uuid.New()
	at := time.Date(2025, 5, 5, 9, 0, 0, 1234, time.UTC)
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: "recorded position", in: in{trip.Position{ID: 5, TripID: id, Coordinates: trip.Coordinates{Latitude: 10, Longitude: -8}, RecordedAt: at}}, out: out{&pb.Position{Id: 5, TripId: id.String(), Coordinates: &pb.Coordinates{Latitude: 10, Longitude: -8}, RecordedAt: timestamppb.New(at)}}},
		{name: "zero recorded time", in: in{}, out: out{&pb.Position{TripId: uuid.Nil.String(), Coordinates: &pb.Coordinates{}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := convert.Position(tt.in.position)
			require.True(t, proto.Equal(tt.out.position, got), "want %v, got %v", tt.out.position, got)
		})
	}
}
