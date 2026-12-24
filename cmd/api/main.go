package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/badhusha/mobbank-core/internal/adapters/downstream"
	"github.com/badhusha/mobbank-core/internal/adapters/memory"
	"github.com/badhusha/mobbank-core/internal/adapters/postgres"
	"github.com/badhusha/mobbank-core/internal/ports"
	"github.com/badhusha/mobbank-core/internal/resilience"
	"github.com/badhusha/mobbank-core/internal/service"
	"github.com/badhusha/mobbank-core/internal/telemetry"
	httptransport "github.com/badhusha/mobbank-core/internal/transport/http"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var store ports.Store
	storageMode := envOrDefault("STORAGE_MODE", "memory")
	if storageMode == "postgres" {
		pgStore, err := postgres.NewStore(ctx, os.Getenv("DATABASE_URL"))
		if err != nil {
			logger.Error("failed to initialize postgres store", "error", err)
			os.Exit(1)
		}
		defer pgStore.Close()
		store = pgStore
		logger.Info("connected to postgresql store")
	} else {
		store = memory.NewStore()
		logger.Info("running with in-memory store (seeded ACC-1001, ACC-1002, ACC-1003)")
	}

	timeoutRate := envFloat("RAIL_TIMEOUT_RATE", 0.0)
	failureRate := envFloat("RAIL_FAILURE_RATE", 0.0)
	rail := downstream.NewMockRail(5*time.Millisecond, timeoutRate, failureRate)
	breaker := resilience.NewCircuitBreaker(5, 10*time.Second)
	metrics := telemetry.NewMetrics()

	transferSvc := service.NewTransferService(store, rail, breaker, metrics)
	batchSvc := service.NewBatchService(transferSvc, metrics, 8)
	handler := httptransport.NewHandler(store, transferSvc, batchSvc, metrics, logger)

	// Background reconciliation ticker for UNKNOWN_PENDING_RECON transfers
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if resolved, err := transferSvc.ReconcileUnknown(ctx, 50); err == nil && resolved > 0 {
					logger.Info("reconciled uncertain transfers", "count", resolved)
				}
			}
		}
	}()

	port := envOrDefault("PORT", "8080")
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		logger.Info("mobbank-core api listening", "port", port, "storage_mode", storageMode)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received; draining connections")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
	}
	logger.Info("server stopped cleanly")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envFloat(key string, fallback float64) float64 {
	v, err := strconv.ParseFloat(os.Getenv(key), 64)
	if err != nil {
		return fallback
	}
	return v
}
