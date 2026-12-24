package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/badhusha/mobbank-core/internal/adapters/downstream"
	"github.com/badhusha/mobbank-core/internal/adapters/memory"
	"github.com/badhusha/mobbank-core/internal/adapters/postgres"
	"github.com/badhusha/mobbank-core/internal/domain"
	"github.com/badhusha/mobbank-core/internal/ports"
	"github.com/badhusha/mobbank-core/internal/resilience"
	"github.com/badhusha/mobbank-core/internal/service"
	"github.com/badhusha/mobbank-core/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var store ports.Store
	if os.Getenv("STORAGE_MODE") == "postgres" {
		pgStore, err := postgres.NewStore(ctx, os.Getenv("DATABASE_URL"))
		if err != nil {
			logger.Error("failed to initialize postgres store", "error", err)
			os.Exit(1)
		}
		defer pgStore.Close()
		store = pgStore
	} else {
		store = memory.NewStore()
	}

	intervalMs, _ := strconv.Atoi(os.Getenv("POLL_INTERVAL_MS"))
	if intervalMs <= 0 {
		intervalMs = 2000
	}

	rail := downstream.NewMockRail(5*time.Millisecond, 0, 0)
	breaker := resilience.NewCircuitBreaker(5, 10*time.Second)
	metrics := telemetry.NewMetrics()
	transferSvc := service.NewTransferService(store, rail, breaker, metrics)

	logger.Info("batch & outbox worker started", "poll_interval_ms", intervalMs)
	ticker := time.NewTicker(time.Duration(intervalMs) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			logger.Info("batch worker shutting down cleanly")
			return
		case <-ticker.C:
			// 1. Drain transactional outbox events safely (FOR UPDATE SKIP LOCKED in Postgres)
			dispatched, err := transferSvc.DrainOutbox(ctx, 100, func(_ context.Context, ev domain.OutboxEvent) error {
				logger.Info("outbox_event_dispatched", "event_id", ev.ID, "aggregate_id", ev.AggregateID, "type", ev.EventType)
				return nil
			})
			if err != nil {
				logger.Error("outbox drain failed", "error", err)
			} else if dispatched > 0 {
				logger.Info("outbox batch completed", "dispatched", dispatched)
			}

			// 2. Reconcile any transfers stuck in UNKNOWN_PENDING_RECON
			resolved, err := transferSvc.ReconcileUnknown(ctx, 100)
			if err != nil {
				logger.Error("reconciliation sweep failed", "error", err)
			} else if resolved > 0 {
				logger.Info("reconciliation sweep completed", "resolved", resolved)
			}
		}
	}
}
