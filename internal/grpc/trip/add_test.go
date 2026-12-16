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

func TestService_AddPosition(t *testing.T) {
	t.Parallel()
	type in struct {
		req   *pb.AddPositionRequest
		setup func(m mocks)
	}
	type out struct {
		code     codes.Code
		response *pb.Position
	}
	id := uuid.New()
	at := time.Date(2025, 2, 1, 13, 0, 0, 0, time.UTC)
	req := &pb.AddPositionRequest{TripId: id.String(), Coordinates: &pb.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: timestamppb.New(at)}
	position := trip.Position{ID: 2, TripID: id, Coordinates: trip.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: at}
	wantPosition := &pb.Position{Id: 2, TripId: id.String(), Coordinates: &pb.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: timestamppb.New(at)}
	returns := func(value *trip.Position, err error) func(m mocks) {
		return func(m mocks) {
			m.add.EXPECT().Execute(gomock.Any(), model.CreatePosition{TripID: id, Latitude: 1, Longitude: 2, RecordedAt: at}).Return(value, err)
		}
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: caseSuccess, in: in{req: req, setup: returns(&position, nil)}, out: out{code: codes.OK, response: wantPosition}},
		{name: "nil add request", in: in{setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "zero trip ID", in: in{req: &pb.AddPositionRequest{TripId: uuid.Nil.String(), Coordinates: req.Coordinates, RecordedAt: req.RecordedAt}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "zero domain time", in: in{req: &pb.AddPositionRequest{TripId: id.String(), Coordinates: req.Coordinates, RecordedAt: timestamppb.New(time.Time{})}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "unix epoch", in: in{req: &pb.AddPositionRequest{TripId: id.String(), Coordinates: req.Coordinates, RecordedAt: &timestamppb.Timestamp{}}, setup: func(m mocks) {
			m.add.EXPECT().Execute(gomock.Any(), model.CreatePosition{TripID: id, Latitude: 1, Longitude: 2, RecordedAt: time.Unix(0, 0).UTC()}).Return(&trip.Position{TripID: id, RecordedAt: time.Unix(0, 0).UTC()}, nil)
		}}, out: out{code: codes.OK, response: &pb.Position{TripId: id.String(), Coordinates: &pb.Coordinates{}, RecordedAt: &timestamppb.Timestamp{}}}},
		{name: "future timestamp", in: in{req: &pb.AddPositionRequest{TripId: id.String(), Coordinates: req.Coordinates, RecordedAt: timestamppb.New(time.Now().Add(time.Hour))}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "invalid latitude", in: in{req: &pb.AddPositionRequest{TripId: id.String(), Coordinates: &pb.Coordinates{Latitude: 91}, RecordedAt: req.RecordedAt}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "missing timestamp", in: in{req: &pb.AddPositionRequest{TripId: id.String(), Coordinates: req.Coordinates}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "invalid timestamp", in: in{req: &pb.AddPositionRequest{TripId: id.String(), Coordinates: req.Coordinates, RecordedAt: &timestamppb.Timestamp{Nanos: -1}}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "missing coordinates", in: in{req: &pb.AddPositionRequest{TripId: id.String(), RecordedAt: req.RecordedAt}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: caseInvalidRequest, in: in{req: req, setup: returns(nil, trip.ErrInvalidRequest)}, out: out{code: codes.InvalidArgument}},
		{name: caseTripNotFound, in: in{req: req, setup: returns(nil, trip.ErrTripNotFound)}, out: out{code: codes.NotFound}},
		{name: caseTripAlreadyCompleted, in: in{req: req, setup: returns(nil, trip.ErrTripCompleted)}, out: out{code: codes.FailedPrecondition}},
		{name: caseDriverBusy, in: in{req: req, setup: returns(nil, trip.ErrDriverBusy)}, out: out{code: codes.AlreadyExists}},
		{name: caseInternalError, in: in{req: req, setup: returns(nil, errors.New("storage failed"))}, out: out{code: codes.Internal}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			client, m := newClient(t)
			tt.in.setup(m)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			res, err := client.AddPosition(ctx, tt.in.req)
			require.Equal(t, tt.out.code, status.Code(err))
			require.True(t, proto.Equal(tt.out.response, res), "want %v, got %v", tt.out.response, res)
		})
	}
}
