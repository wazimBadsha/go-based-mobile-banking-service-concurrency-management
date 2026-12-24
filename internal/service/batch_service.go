package service

import (
	"context"
	"time"

	"github.com/badhusha/mobbank-core/internal/domain"
	"github.com/badhusha/mobbank-core/internal/resilience"
	"github.com/badhusha/mobbank-core/internal/telemetry"
)

type BatchService struct {
	transfers *TransferService
	metrics   *telemetry.Metrics
	workers   int
}

func NewBatchService(transfers *TransferService, metrics *telemetry.Metrics, workers int) *BatchService {
	if workers < 1 {
		workers = 8
	}
	return &BatchService{
		transfers: transfers,
		metrics:   metrics,
		workers:   workers,
	}
}

func (b *BatchService) ProcessBatch(ctx context.Context, items []domain.TransferRequest) domain.BatchSummary {
	start := time.Now()

	results := resilience.ExecuteBatch(ctx, b.workers, items, func(c context.Context, req domain.TransferRequest) domain.BatchItemResult {
		itemCtx, cancel := context.WithTimeout(c, 3*time.Second)
		defer cancel()

		t, _, err := b.transfers.ExecuteTransfer(itemCtx, req)
		b.metrics.BatchItemsProcessed.Add(1)
		if err != nil {
			res := domain.BatchItemResult{
				IdempotencyKey: req.IdempotencyKey,
				Status:         domain.StatusFailed,
				Error:          err.Error(),
			}
			if t != nil {
				res.TransferID = t.ID
				res.Status = t.Status
			}
			return res
		}
		return domain.BatchItemResult{
			IdempotencyKey: req.IdempotencyKey,
			TransferID:     t.ID,
			Status:         t.Status,
		}
	})

	summary := domain.BatchSummary{
		BatchID:    newID("BATCH"),
		TotalItems: len(items),
		DurationMs: time.Since(start).Milliseconds(),
		Results:    results,
	}
	for _, r := range results {
		switch r.Status {
		case domain.StatusSucceeded:
			summary.SucceededCount++
		case domain.StatusUnknownPendingRecon:
			summary.UnknownCount++
		default:
			summary.FailedCount++
		}
	}
	return summary
}
