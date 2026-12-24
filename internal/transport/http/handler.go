package httptransport

import (
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/badhusha/mobbank-core/internal/domain"
	"github.com/badhusha/mobbank-core/internal/ports"
	"github.com/badhusha/mobbank-core/internal/service"
	"github.com/badhusha/mobbank-core/internal/telemetry"
)

//go:embed dashboard.html
var dashboardHTML []byte

const maxBodyBytes = 1 << 20 // 1 MiB request body limit

type Handler struct {
	store     ports.Store
	transfers *service.TransferService
	batches   *service.BatchService
	metrics   *telemetry.Metrics
	logger    *slog.Logger
}

func NewHandler(
	store ports.Store,
	transfers *service.TransferService,
	batches *service.BatchService,
	metrics *telemetry.Metrics,
	logger *slog.Logger,
) http.Handler {
	h := &Handler{
		store:     store,
		transfers: transfers,
		batches:   batches,
		metrics:   metrics,
		logger:    logger,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", h.dashboard)
	mux.HandleFunc("GET /dashboard", h.dashboard)
	mux.HandleFunc("POST /api/v1/transfers", h.createTransfer)
	mux.HandleFunc("GET /api/v1/transfers/{id}", h.getTransfer)
	mux.HandleFunc("GET /api/v1/accounts/{id}/balance", h.getBalance)
	mux.HandleFunc("POST /api/v1/batches", h.createBatch)
	mux.HandleFunc("GET /healthz", h.healthz)
	mux.HandleFunc("GET /readyz", h.readyz)
	mux.HandleFunc("GET /metrics", h.metrics.Handler())
	return h.middleware(mux)
}

func (h *Handler) dashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/dashboard" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "route not found"})
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(dashboardHTML)
}

func (h *Handler) createTransfer(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req domain.TransferRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload"})
		return
	}
	if hdr := r.Header.Get("Idempotency-Key"); hdr != "" {
		req.IdempotencyKey = hdr
	}

	transfer, isReplay, err := h.transfers.ExecuteTransfer(r.Context(), req)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrMissingIdempotency), errors.Is(err, domain.ErrInvalidAmount), errors.Is(err, domain.ErrSameAccount):
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		case errors.Is(err, domain.ErrAccountNotFound):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		case errors.Is(err, domain.ErrIdempotencyConflict):
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		case errors.Is(err, domain.ErrInsufficientFunds):
			writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
		case errors.Is(err, domain.ErrCircuitOpen):
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": err.Error(), "transfer": transfer})
		default:
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
		}
		return
	}

	status := http.StatusCreated
	if isReplay {
		status = http.StatusOK
		w.Header().Set("X-Idempotent-Replay", "true")
	}
	writeJSON(w, status, transfer)
}

func (h *Handler) getTransfer(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	t, err := h.transfers.GetTransfer(r.Context(), id)
	if errors.Is(err, domain.ErrTransferNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (h *Handler) getBalance(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	acc, err := h.transfers.GetAccount(r.Context(), id)
	if errors.Is(err, domain.ErrAccountNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
		return
	}
	writeJSON(w, http.StatusOK, acc)
}

func (h *Handler) createBatch(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var body struct {
		Items []domain.TransferRequest `json:"items"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Items) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "items array is required"})
		return
	}
	summary := h.batches.ProcessBatch(r.Context(), body.Items)
	writeJSON(w, http.StatusOK, summary)
}

func (h *Handler) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "alive"})
}

func (h *Handler) readyz(w http.ResponseWriter, r *http.Request) {
	if err := h.store.Ping(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.statusCode = code
	sr.ResponseWriter.WriteHeader(code)
}

func (h *Handler) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := r.Header.Get("X-Request-ID")
		if reqID == "" {
			b := make([]byte, 6)
			_, _ = rand.Read(b)
			reqID = hex.EncodeToString(b)
		}
		w.Header().Set("X-Request-ID", reqID)
		rec := &statusRecorder{ResponseWriter: w, statusCode: http.StatusOK}
		start := time.Now()

		defer func() {
			if recPanic := recover(); recPanic != nil {
				h.logger.Error("http_panic_recovered", "request_id", reqID, "panic", recPanic)
				writeJSON(rec, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
			}
		}()

		next.ServeHTTP(rec, r)
		h.logger.Info("http_request",
			"request_id", reqID,
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.statusCode,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
