package trip

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/George1487/MalyginGeorge/internal/domain/trip"
	"github.com/George1487/MalyginGeorge/internal/infra/telemetry"
)

func rpcError(err error) error {
	var invalid *trip.ValidationError
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, trip.ErrInvalidRequest), errors.As(err, &invalid):
		return status.Error(codes.InvalidArgument, "invalid request")
	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, "trip not found")
	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "trip already completed")
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver already has an active trip")
	default:
		if _, ok := status.FromError(err); ok {
			return err
		}
		return status.Error(codes.Internal, "internal server error")
	}
}

func deadline(timeout time.Duration) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return next(ctx, req)
	}
}

func recoverRPC(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if p := recover(); p != nil {
				logger.ErrorContext(ctx, "panic in gRPC handler", "method", info.FullMethod, "panic", p)
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		return next(ctx, req)
	}
}

func observe(logger *slog.Logger, m *telemetry.TransportMetrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		start := time.Now()
		ctx, span := otel.Tracer("trip-service").Start(ctx, info.FullMethod, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		resp, err := next(ctx, req)
		mapped := rpcError(err)
		code := status.Code(mapped)
		duration := time.Since(start)
		m.ServerRPC(ctx, info.FullMethod, code, duration)
		level := slog.LevelInfo
		if err != nil {
			span.RecordError(err)
			span.SetStatus(otelcodes.Error, code.String())
			if code == codes.Internal {
				level = slog.LevelError
			}
		}
		logger.Log(ctx, level, "gRPC request", "method", info.FullMethod, "code", code.String(), "duration", duration, "error", err)
		return resp, mapped
	}
}
