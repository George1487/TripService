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
)

func TestService_ListPositions(t *testing.T) {
	t.Parallel()
	type in struct {
		req   *pb.ListPositionsRequest
		setup func(m mocks)
	}
	type out struct {
		code     codes.Code
		response *pb.ListPositionsResponse
	}
	id := uuid.New()
	at := time.Date(2025, 2, 1, 13, 0, 0, 0, time.UTC)
	req := &pb.ListPositionsRequest{TripId: id.String(), From: timestamppb.New(at), To: timestamppb.New(at.Add(time.Minute)), Limit: 1}
	position := trip.Position{ID: 2, TripID: id, Coordinates: trip.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: at}
	wantPosition := &pb.Position{Id: 2, TripId: id.String(), Coordinates: &pb.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: timestamppb.New(at)}
	returns := func(value []trip.Position, err error) func(m mocks) {
		return func(m mocks) { m.list.EXPECT().Execute(gomock.Any(), id).Return(value, err) }
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{name: caseSuccess, in: in{req: req, setup: returns([]trip.Position{{ID: 1, TripID: id, RecordedAt: at.Add(-time.Minute)}, position, {ID: 3, TripID: id, RecordedAt: at.Add(time.Minute)}}, nil)}, out: out{code: codes.OK, response: &pb.ListPositionsResponse{Positions: []*pb.Position{wantPosition}}}},
		{name: "nil list request", in: in{setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "absent filters", in: in{req: &pb.ListPositionsRequest{TripId: id.String()}, setup: returns([]trip.Position{position}, nil)}, out: out{code: codes.OK, response: &pb.ListPositionsResponse{Positions: []*pb.Position{wantPosition}}}},
		{name: "empty positions", in: in{req: &pb.ListPositionsRequest{TripId: id.String()}, setup: returns(nil, nil)}, out: out{code: codes.OK, response: &pb.ListPositionsResponse{}}},
		{name: "time range includes both boundaries", in: in{req: &pb.ListPositionsRequest{TripId: id.String(), From: req.From, To: req.From}, setup: returns([]trip.Position{{TripID: id, RecordedAt: at.Add(-time.Second)}, position, {TripID: id, RecordedAt: at.Add(time.Second)}}, nil)}, out: out{code: codes.OK, response: &pb.ListPositionsResponse{Positions: []*pb.Position{wantPosition}}}},
		{name: "invalid from timestamp", in: in{req: &pb.ListPositionsRequest{TripId: id.String(), From: &timestamppb.Timestamp{Nanos: -1}}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "invalid to timestamp", in: in{req: &pb.ListPositionsRequest{TripId: id.String(), To: &timestamppb.Timestamp{Nanos: -1}}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "negative limit", in: in{req: &pb.ListPositionsRequest{TripId: id.String(), Limit: -1}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
		{name: "inverted time range", in: in{req: &pb.ListPositionsRequest{TripId: id.String(), From: req.To, To: req.From}, setup: func(m mocks) {}}, out: out{code: codes.InvalidArgument}},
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
			res, err := client.ListPositions(ctx, tt.in.req)
			require.Equal(t, tt.out.code, status.Code(err))
			require.True(t, proto.Equal(tt.out.response, res), "want %v, got %v", tt.out.response, res)
		})
	}
}
