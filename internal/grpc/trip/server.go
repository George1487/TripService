package trip

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	pb "github.com/George1487/MalyginGeorge/internal/generated/trip/v1"
	"github.com/George1487/MalyginGeorge/internal/grpc/trip/addposition"
	"github.com/George1487/MalyginGeorge/internal/grpc/trip/create"
	"github.com/George1487/MalyginGeorge/internal/grpc/trip/finish"
	"github.com/George1487/MalyginGeorge/internal/grpc/trip/get"
	"github.com/George1487/MalyginGeorge/internal/grpc/trip/listpositions"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
)

type Service struct {
	pb.UnimplementedTripServiceServer
	create        *create.Handler
	get           *get.Handler
	finish        *finish.Handler
	addposition   *addposition.Handler
	listpositions *listpositions.Handler
}

func (s *Service) CreateTrip(ctx context.Context, req *pb.CreateTripRequest) (*pb.Trip, error) {
	return s.create.CreateTrip(ctx, req)
}

func (s *Service) GetTrip(ctx context.Context, req *pb.GetTripRequest) (*pb.Trip, error) {
	return s.get.GetTrip(ctx, req)
}

func (s *Service) FinishTrip(ctx context.Context, req *pb.FinishTripRequest) (*pb.Trip, error) {
	return s.finish.FinishTrip(ctx, req)
}

func (s *Service) AddPosition(ctx context.Context, req *pb.AddPositionRequest) (*pb.Position, error) {
	return s.addposition.AddPosition(ctx, req)
}

func (s *Service) ListPositions(ctx context.Context, req *pb.ListPositionsRequest) (*pb.ListPositionsResponse, error) {
	return s.listpositions.ListPositions(ctx, req)
}

func NewServer(createUC create.Usecase, getUC get.Usecase, finishUC finish.Usecase, addpositionUC addposition.Usecase, listpositionsUC listpositions.Usecase, logger *slog.Logger, m *telemetry.TransportMetrics, timeout time.Duration) *grpc.Server {
	s := grpc.NewServer(grpc.ChainUnaryInterceptor(observe(logger, m), recoverRPC(logger), deadline(timeout)))
	pb.RegisterTripServiceServer(s, &Service{
		create:        create.New(createUC),
		get:           get.New(getUC),
		finish:        finish.New(finishUC),
		addposition:   addposition.New(addpositionUC),
		listpositions: listpositions.New(listpositionsUC),
	})
	h := health.NewServer()
	h.SetServingStatus(pb.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(s, h)
	reflection.Register(s)
	return s
}
