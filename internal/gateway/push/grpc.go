package push

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/George1487/MalyginGeorge/internal/generated/push/v1"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
)

type GRPCGateway struct {
	conn    *grpc.ClientConn
	client  pb.PushServiceClient
	timeout time.Duration
	metrics *telemetry.TransportMetrics
}

func NewGRPC(addr string, timeout time.Duration, metrics *telemetry.TransportMetrics) (*GRPCGateway, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("open push connection: %w", err)
	}
	return &GRPCGateway{conn: conn, client: pb.NewPushServiceClient(conn), timeout: timeout, metrics: metrics}, nil
}
func (g *GRPCGateway) Close() error { return g.conn.Close() }
func (g *GRPCGateway) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	return g.send(ctx, uuid.NewString(), driverID, tripID)
}

func (g *GRPCGateway) send(ctx context.Context, requestID string, driverID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	start := time.Now()
	_, err := g.client.SendPush(ctx, &pb.SendPushRequest{
		RequestId: requestID, RecipientId: driverID.String(),
		Kind: pb.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{"trip_id": tripID.String()},
	})
	g.metrics.ClientRPC(ctx, pb.PushService_SendPush_FullMethodName, status.Code(err), time.Since(start))
	if err != nil {
		return fmt.Errorf("SendPush %s: %w", status.Code(err), err)
	}
	return nil
}
