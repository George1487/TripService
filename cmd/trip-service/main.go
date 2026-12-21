package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/George1487/MalyginGeorge/internal/config"
	"github.com/George1487/MalyginGeorge/internal/container"
)

func main() {
	if err := run(); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	appCtx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	c, err := container.New(appCtx, cfg)
	if err != nil {
		return fmt.Errorf("init container: %w", err)
	}
	listener, err := (&net.ListenConfig{}).Listen(appCtx, "tcp", cfg.GRPCAddr)
	if err != nil {
		ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		return errors.Join(fmt.Errorf("listen gRPC: %w", err), c.Shutdown(ctx))
	}
	pollCtx, stopPolling := context.WithCancel(appCtx)
	workCtx, forceStop := context.WithCancel(context.Background())
	defer forceStop()
	scanCtx, stopScanner := context.WithCancel(workCtx)
	defer stopScanner()
	c.WorkerPool.Start(cfg.PositionWorkers, workCtx, cfg.PushRequestTimeout)
	scannerDone := make(chan struct{})
	go func() {
		defer close(scannerDone)
		_ = c.Scaner.Run(scanCtx, cfg.PositionCheckInterval, cfg.PositionStaleAfter, cfg.PositionScanBatchSize)
	}()
	consumerDone := make(chan struct{})
	go func() { defer close(consumerDone); c.Consumer.Run(pollCtx, workCtx) }()
	outboxDone := make(chan struct{})
	go func() {
		defer close(outboxDone)
		c.Outbox.Run(pollCtx, workCtx, cfg.OutboxPollInterval)
	}()
	failures := make(chan error, 2)
	go func() { failures <- c.GRPCServer.Serve(listener) }()
	go func() { failures <- c.HTTPServer.ListenAndServe() }()
	c.Logger.Info("serving trips", "http", cfg.HTTPAddr, "grpc", cfg.GRPCAddr)
	select {
	case <-appCtx.Done():
	case err = <-failures:
	}
	stopPolling()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		grpcDone := make(chan struct{})
		go func() { defer close(grpcDone); c.GRPCServer.GracefulStop() }()
		httpErr := c.HTTPServer.Shutdown(shutdownCtx)
		<-grpcDone
		stopScanner()
		<-scannerDone
		c.WorkerPool.Wait()
		<-consumerDone
		<-outboxDone
		done <- errors.Join(httpErr, c.Shutdown(shutdownCtx))
	}()
	select {
	case shutdownErr := <-done:
		return errors.Join(err, shutdownErr)
	case <-shutdownCtx.Done():
		c.Logger.Warn("shutdown deadline reached")
		forceStop()
		c.GRPCServer.Stop()
		return errors.Join(err, shutdownCtx.Err(), c.HTTPServer.Close())
	}
}
