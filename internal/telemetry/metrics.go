package telemetry

import (
	"fmt"
	"net/http"
	"sync/atomic"
)

// Metrics provides zero-dependency Prometheus-compatible counters for low-overhead observability.
type Metrics struct {
	TransfersTotal      atomic.Int64
	TransfersReplayed   atomic.Int64
	TransfersSucceeded  atomic.Int64
	TransfersFailed     atomic.Int64
	TransfersUnknown    atomic.Int64
	ReconResolvedTotal  atomic.Int64
	OutboxDispatched    atomic.Int64
	CircuitOpenRejects  atomic.Int64
	BatchItemsProcessed atomic.Int64
}

func NewMetrics() *Metrics { return &Metrics{} }

func (m *Metrics) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "# TYPE mobbank_transfers_total counter\nmobbank_transfers_total %d\n", m.TransfersTotal.Load())
		fmt.Fprintf(w, "# TYPE mobbank_transfers_replayed_total counter\nmobbank_transfers_replayed_total %d\n", m.TransfersReplayed.Load())
		fmt.Fprintf(w, "# TYPE mobbank_transfers_succeeded_total counter\nmobbank_transfers_succeeded_total %d\n", m.TransfersSucceeded.Load())
		fmt.Fprintf(w, "# TYPE mobbank_transfers_failed_total counter\nmobbank_transfers_failed_total %d\n", m.TransfersFailed.Load())
		fmt.Fprintf(w, "# TYPE mobbank_transfers_unknown_total counter\nmobbank_transfers_unknown_total %d\n", m.TransfersUnknown.Load())
		fmt.Fprintf(w, "# TYPE mobbank_recon_resolved_total counter\nmobbank_recon_resolved_total %d\n", m.ReconResolvedTotal.Load())
		fmt.Fprintf(w, "# TYPE mobbank_outbox_dispatched_total counter\nmobbank_outbox_dispatched_total %d\n", m.OutboxDispatched.Load())
		fmt.Fprintf(w, "# TYPE mobbank_circuit_open_rejects_total counter\nmobbank_circuit_open_rejects_total %d\n", m.CircuitOpenRejects.Load())
		fmt.Fprintf(w, "# TYPE mobbank_batch_items_processed_total counter\nmobbank_batch_items_processed_total %d\n", m.BatchItemsProcessed.Load())
	}
}
