package trip_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	pb "github.com/George1487/MalyginGeorge/internal/generated/trip/v1"
	"github.com/George1487/MalyginGeorge/internal/model"
)

func TestService_CreateTrip(t *testing.T) {
	t.Parallel()
	type in struct {
		req   *pb.CreateTripRequest
		setup func(m mocks)
	}
	type out struct {
		code     codes.Code
		response *pb.Trip
	}
	id := uuid.New()
	at := time.Date(2025, 2, 1, 13, 0, 0, 0, time.UTC)
	userID, driverID := uuid.New(), uuid.New()
	req := &pb.CreateTripRequest{UserId: userID.String(), DriverId: driverID.String(), StartPoint: &pb.Coordinates{Latitude: 1, Longitude: 2}, EndPoint: &pb.Coordinates{Latitude: 3, Longitude: 4}, Price: 140}
	found := trip.Trip{ID: id, UserID: uuid.New(), DriverID: uuid.New(), Status: trip.StatusActive, StartedAt: at}
	want := &pb.Trip{Id: id.String(), UserId: found.UserID.String(), DriverId: found.DriverID.String(), StartPoint: &pb.Coordinates{}, EndPoint: &pb.Coordinates{}, Status: pb.TripStatus_TRIP_STATUS_ACTIVE, StartedAt: timestamppb.New(at)}
	returns := func(value trip.Trip, err error) func(m mocks) {
		return func(m mocks) {
			m.create.EXPECT().Execute(gomock.Any(), model.CreateTripData{UserID: userID, DriverID: driverID, StartPoint: trip.Coordinates{Latitude: 1, Longitude: 2}, EndPoint: trip.Coordinates{Latitude: 3, Longitude: 4}, Price: 140}).Return(value, err)
		}
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: caseSuccess, in: in{req: req, setup: returns(found, nil)}, out: out{code: codes.OK, response: want}},
		{name: "nil create request", in: in{setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "invalid user ID", in: in{req: &pb.CreateTripRequest{UserId: "invalid-user", DriverId: driverID.String(), StartPoint: req.StartPoint, EndPoint: req.EndPoint}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "invalid driver ID", in: in{req: &pb.CreateTripRequest{UserId: userID.String(), DriverId: "invalid-driver", StartPoint: req.StartPoint, EndPoint: req.EndPoint}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "missing end", in: in{req: &pb.CreateTripRequest{UserId: userID.String(), DriverId: driverID.String(), StartPoint: req.StartPoint}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "invalid coordinates", in: in{req: &pb.CreateTripRequest{UserId: userID.String(), DriverId: driverID.String(), StartPoint: &pb.Coordinates{Longitude: 181}, EndPoint: req.EndPoint}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "missing start", in: in{req: &pb.CreateTripRequest{UserId: userID.String(), DriverId: driverID.String(), EndPoint: req.EndPoint}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "invalid price", in: in{req: &pb.CreateTripRequest{UserId: userID.String(), DriverId: driverID.String(), StartPoint: req.StartPoint, EndPoint: req.EndPoint, Price: -1}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: caseInvalidRequest, in: in{req: req, setup: returns(trip.Trip{}, trip.ErrInvalidRequest)}, out: out{code: codes.InvalidArgument}},
		{name: caseTripNotFound, in: in{req: req, setup: returns(trip.Trip{}, trip.ErrTripNotFound)}, out: out{code: codes.NotFound}},
		{name: caseTripAlreadyCompleted, in: in{req: req, setup: returns(trip.Trip{}, trip.ErrTripCompleted)}, out: out{code: codes.FailedPrecondition}},
		{name: caseDriverBusy, in: in{req: req, setup: returns(trip.Trip{}, trip.ErrDriverBusy)}, out: out{code: codes.AlreadyExists}},
		{name: caseInternalError, in: in{req: req, setup: returns(trip.Trip{}, errors.New("storage failed"))}, out: out{code: codes.Internal}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			client, m := newClient(t)
			tt.in.setup(m)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			res, err := client.CreateTrip(ctx, tt.in.req)
			require.Equal(t, tt.out.code, status.Code(err))
			require.True(t, proto.Equal(tt.out.response, res), "want %v, got %v", tt.out.response, res)
		})
	}
}
