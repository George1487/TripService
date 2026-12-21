package push_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/George1487/MalyginGeorge/internal/gateway/push"
	pb "github.com/George1487/MalyginGeorge/internal/generated/push/v1"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
)

type pushServer struct {
	pb.UnimplementedPushServiceServer
	send func(context.Context, *pb.SendPushRequest) (*pb.SendPushResponse, error)
}

func (s pushServer) SendPush(ctx context.Context, req *pb.SendPushRequest) (*pb.SendPushResponse, error) {
	return s.send(ctx, req)
}

func TestGRPCGateway_RequestPosition(t *testing.T) {
	t.Parallel()
	type in struct {
		timeout time.Duration
		send    func(context.Context, *pb.SendPushRequest) (*pb.SendPushResponse, error)
	}
	type out struct {
		code codes.Code
	}
	tests := []struct {
		name string
		in   in
		out  out
	}{
		{
			name: "success",
			in: in{timeout: 5 * time.Second, send: func(context.Context, *pb.SendPushRequest) (*pb.SendPushResponse, error) {
				return &pb.SendPushResponse{}, nil
			}},
			out: out{code: codes.OK},
		},
		{
			name: "push service unavailable",
			in: in{timeout: 5 * time.Second, send: func(context.Context, *pb.SendPushRequest) (*pb.SendPushResponse, error) {
				return nil, status.Error(codes.Unavailable, "push service unavailable")
			}},
			out: out{code: codes.Unavailable},
		},
		{
			name: "request timeout",
			in: in{timeout: 200 * time.Millisecond, send: func(ctx context.Context, _ *pb.SendPushRequest) (*pb.SendPushResponse, error) {
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			}},
			out: out{code: codes.DeadlineExceeded},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			type received struct {
				request  *pb.SendPushRequest
				deadline time.Time
			}
			requests := make(chan received, 2)
			server := grpc.NewServer()
			pb.RegisterPushServiceServer(server, pushServer{send: func(ctx context.Context, req *pb.SendPushRequest) (*pb.SendPushResponse, error) {
				deadline, _ := ctx.Deadline()
				requests <- received{request: req, deadline: deadline}
				return tt.in.send(ctx, req)
			}})
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- server.Serve(listener) }()
			t.Cleanup(func() { server.Stop(); require.NoError(t, <-done) })
			metrics, err := telemetry.NewTransportMetrics()
			require.NoError(t, err)
			gateway, err := push.NewGRPC(listener.Addr().String(), tt.in.timeout, metrics)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, gateway.Close()) })
			driverID, tripID := uuid.New(), uuid.New()
			before := time.Now()

			firstErr := gateway.RequestPosition(t.Context(), driverID, tripID)
			secondErr := gateway.RequestPosition(t.Context(), driverID, tripID)

			require.Equal(t, tt.out.code, status.Code(firstErr))
			require.Equal(t, tt.out.code, status.Code(secondErr))
			require.Len(t, requests, 2)
			first, second := <-requests, <-requests
			requestID, err := uuid.Parse(first.request.GetRequestId())
			require.NoError(t, err)
			require.NotEqual(t, uuid.Nil, requestID)
			require.NotEqual(t, first.request.GetRequestId(), second.request.GetRequestId())
			require.Equal(t, driverID.String(), first.request.GetRecipientId())
			require.Equal(t, pb.PushKind_PUSH_KIND_REQUEST_POSITION, first.request.GetKind())
			require.Equal(t, map[string]string{"trip_id": tripID.String()}, first.request.GetData())
			require.WithinRange(t, first.deadline, before, before.Add(tt.in.timeout+time.Second))
		})
	}
}
