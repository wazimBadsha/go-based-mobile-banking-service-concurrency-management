package downstream

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/badhusha/mobbank-core/internal/domain"
)

// MockRail simulates a core banking / IMPS settlement rail with configurable fault injection.
type MockRail struct {
	mu          sync.RWMutex
	settled     map[string]string
	latency     time.Duration
	timeoutRate float64
	failureRate float64
}

func NewMockRail(latency time.Duration, timeoutRate, failureRate float64) *MockRail {
	return &MockRail{
		settled:     make(map[string]string),
		latency:     latency,
		timeoutRate: timeoutRate,
		failureRate: failureRate,
	}
}

func (r *MockRail) ExecuteSettlement(ctx context.Context, transfer *domain.Transfer) (string, error) {
	if r.latency > 0 {
		select {
		case <-time.After(r.latency):
		case <-ctx.Done():
			return "", domain.ErrDownstreamTimeout
		}
	}

	roll := rand.Float64()
	if roll < r.failureRate {
		return "", errors.New("downstream rail rejected transaction")
	}

	ref := fmt.Sprintf("RAIL-%s", transfer.ID)
	r.mu.Lock()
	r.settled[transfer.ID] = ref
	r.mu.Unlock()

	// Simulate the hardest real-world banking failure: downstream committed, but response timed out!
	if roll < r.failureRate+r.timeoutRate {
		return "", domain.ErrDownstreamTimeout
	}
	return ref, nil
}

func (r *MockRail) QuerySettlementStatus(_ context.Context, transferID string) (domain.TransferStatus, string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if ref, ok := r.settled[transferID]; ok {
		return domain.StatusSucceeded, ref, nil
	}
	return domain.StatusFailed, "", nil
}
