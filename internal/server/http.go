package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/example/distributed-rate-limiter/internal/admin"
	"github.com/example/distributed-rate-limiter/internal/engine"
	"github.com/example/distributed-rate-limiter/internal/metrics"
	ratlimitws "github.com/example/distributed-rate-limiter/internal/websocket"
	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
)

type checkRequest struct {
	ClientID string `json:"client_id"`
	Endpoint string `json:"endpoint"`
	Cost     int64  `json:"cost"`
}

type batchCheckRequest struct {
	Requests []checkRequest `json:"requests"`
}

type checkResponse struct {
	Allowed    bool   `json:"allowed"`
	Remaining  int64  `json:"remaining"`
	Limit      int64  `json:"limit"`
	ResetAt    int64  `json:"reset_at_unix"`
	RetryAfter int64  `json:"retry_after_ms"`
	RuleID     string `json:"rule_id,omitempty"`
	Algorithm  string `json:"algorithm_used"`
	Degraded   bool   `json:"degraded,omitempty"`
}

func NewHTTPHandler(limiter *engine.Engine) http.Handler {
	return newHTTPHandler(limiter, nil, nil)
}

func NewHTTPHandlerWithAdmin(limiter *engine.Engine, adminHandler *admin.Handler) http.Handler {
	return newHTTPHandler(limiter, adminHandler, nil)
}

func NewHTTPHandlerWithObservability(limiter *engine.Engine, adminHandler *admin.Handler, observability *metrics.Metrics) http.Handler {
	return newHTTPHandler(limiter, adminHandler, observability)
}

func newHTTPHandler(limiter *engine.Engine, adminHandler *admin.Handler, observability *metrics.Metrics) http.Handler {
	r := chi.NewRouter()
	r.Use(chimiddleware.RequestID)
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	r.Get("/readyz", func(w http.ResponseWriter, req *http.Request) {
		ctx, cancel := context.WithTimeout(req.Context(), time.Second)
		defer cancel()
		if err := limiter.Ready(ctx); err != nil {
			http.Error(w, "rate limiter is not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	if observability != nil {
		r.Handle("/metrics", observability.Handler())
	}
	r.Post("/v1/check/batch", func(w http.ResponseWriter, req *http.Request) {
		req.Body = http.MaxBytesReader(w, req.Body, 1<<20)
		decoder := json.NewDecoder(req.Body)
		decoder.DisallowUnknownFields()
		var input batchCheckRequest
		if err := decoder.Decode(&input); err != nil || len(input.Requests) == 0 || len(input.Requests) > 1000 {
			http.Error(w, "invalid batch request", http.StatusBadRequest)
			return
		}
		checks := make([]engine.Request, 0, len(input.Requests))
		for _, item := range input.Requests {
			checks = append(checks, engine.Request{ClientID: item.ClientID, Endpoint: item.Endpoint, Cost: item.Cost, RequestID: chimiddleware.GetReqID(req.Context())})
		}
		decisions, err := limiter.CheckBatch(req.Context(), checks)
		if err != nil {
			status := http.StatusBadRequest
			var backendErr *engine.BackendError
			if errors.As(err, &backendErr) {
				status = http.StatusServiceUnavailable
			}
			http.Error(w, err.Error(), status)
			return
		}
		results := make([]checkResponse, 0, len(decisions))
		for _, result := range decisions {
			results = append(results, checkResponse{
				Allowed: result.Allowed, Remaining: result.Remaining, Limit: result.Limit,
				ResetAt: result.ResetAt.Unix(), RetryAfter: result.RetryAfter.Milliseconds(),
				RuleID: result.RuleID, Algorithm: result.Algorithm,
				Degraded: result.Degraded,
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	})
	r.Post("/v1/check", func(w http.ResponseWriter, req *http.Request) {
		req.Body = http.MaxBytesReader(w, req.Body, 1<<20)
		decoder := json.NewDecoder(req.Body)
		decoder.DisallowUnknownFields()
		var input checkRequest
		if err := decoder.Decode(&input); err != nil {
			http.Error(w, "invalid JSON request", http.StatusBadRequest)
			return
		}
		result, err := limiter.Check(req.Context(), engine.Request{ClientID: input.ClientID, Endpoint: input.Endpoint, Cost: input.Cost, RequestID: chimiddleware.GetReqID(req.Context())})
		if err != nil {
			status := http.StatusBadRequest
			var backendErr *engine.BackendError
			if errors.As(err, &backendErr) {
				status = http.StatusServiceUnavailable
			}
			http.Error(w, err.Error(), status)
			return
		}
		if result.Limit > 0 {
			w.Header().Set("X-RateLimit-Limit", strconv.FormatInt(result.Limit, 10))
			w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(result.Remaining, 10))
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(result.ResetAt.Unix(), 10))
			if result.RetryAfter > 0 {
				seconds := int64((result.RetryAfter + time.Second - 1) / time.Second)
				w.Header().Set("Retry-After", strconv.FormatInt(seconds, 10))
			}
		}
		status := http.StatusOK
		if !result.Allowed {
			status = http.StatusTooManyRequests
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(checkResponse{
			Allowed: result.Allowed, Remaining: result.Remaining, Limit: result.Limit,
			ResetAt: result.ResetAt.Unix(), RetryAfter: result.RetryAfter.Milliseconds(),
			RuleID: result.RuleID, Algorithm: result.Algorithm,
			Degraded: result.Degraded,
		})
	})
	r.Handle("/v1/ws", ratlimitws.NewHandler(limiter))
	if adminHandler != nil {
		r.Route("/v1", adminHandler.RegisterRoutes)
	}
	return r
}
