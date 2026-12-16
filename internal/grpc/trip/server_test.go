package trip_test

//go:generate go tool mockgen -source=create/handler.go -destination=create_mocks_test.go -package=trip_test -mock_names=Usecase=MockCreate
//go:generate go tool mockgen -source=get/handler.go -destination=get_mocks_test.go -package=trip_test -mock_names=Usecase=MockLookup
//go:generate go tool mockgen -source=addposition/handler.go -destination=addposition_mocks_test.go -package=trip_test -mock_names=Usecase=MockAddPosition
//go:generate go tool mockgen -source=listpositions/handler.go -destination=listpositions_mocks_test.go -package=trip_test -mock_names=Usecase=MockListPositions

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/George1487/MalyginGeorge/internal/generated/trip/v1"
	transport "github.com/George1487/MalyginGeorge/internal/grpc/trip"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
)

const (
	caseSuccess              = "success"
	caseInvalidRequest       = "invalid request"
	caseTripNotFound         = "trip not found"
	caseTripAlreadyCompleted = "trip already completed"
	caseDriverBusy           = "driver busy"
	caseInternalError        = "internal error"
)

type mocks struct {
	create      *MockCreate
	get, finish *MockLookup
	add         *MockAddPosition
	list        *MockListPositions
}

func newClient(t *testing.T) (pb.TripServiceClient, mocks) {
	t.Helper()
	ctrl := gomock.NewController(t)
	m := mocks{create: NewMockCreate(ctrl), get: NewMockLookup(ctrl), finish: NewMockLookup(ctrl), add: NewMockAddPosition(ctrl), list: NewMockListPositions(ctrl)}
	metrics, err := telemetry.NewTransportMetrics()
	require.NoError(t, err)
	server := transport.NewServer(m.create, m.get, m.finish, m.add, m.list, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics, 5*time.Second)
	listener := bufconn.Listen(1 << 16)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); require.NoError(t, <-done) })
	conn, err := grpc.NewClient("passthrough:///trip-service", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return pb.NewTripServiceClient(conn), m
}
