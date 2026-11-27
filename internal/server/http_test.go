package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/example/distributed-rate-limiter/internal/algorithm"
	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/engine"
	"github.com/example/distributed-rate-limiter/internal/metrics"
	"github.com/example/distributed-rate-limiter/internal/storage/memory"
)

type failedStorage struct{}

func (failedStorage) CheckTokenBucket(context.Context, string, time.Time, int64, float64, int64) (algorithm.Decision, error) {
	return algorithm.Decision{}, errors.New("storage down")
}
func (failedStorage) CheckSlidingWindow(context.Context, string, time.Time, int64, int64, int64) (algorithm.Decision, error) {
	return algorithm.Decision{}, errors.New("storage down")
}
func (failedStorage) CheckLeakyBucket(context.Context, string, time.Time, int64, float64, int64) (algorithm.Decision, error) {
	return algorithm.Decision{}, errors.New("storage down")
}
func (failedStorage) Ping(context.Context) error { return errors.New("storage down") }

func TestCheckEndpointReturns429AndRateLimitHeaders(t *testing.T) {
	rule := config.Rule{ID: "tiny", Name: "tiny", Endpoint: "*", Limit: 1, WindowSeconds: 60, BurstCapacity: 1, RefillRate: 1, Enabled: true}
	limiter, err := engine.New(memory.New(), []config.Rule{rule})
	if err != nil {
		t.Fatal(err)
	}
	handler := NewHTTPHandler(limiter)

	for i, wantStatus := range []int{http.StatusOK, http.StatusTooManyRequests} {
		request := httptest.NewRequest(http.MethodPost, "/v1/check", strings.NewReader(`{"client_id":"u1","endpoint":"/api"}`))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != wantStatus {
			t.Fatalf("request %d status = %d, want %d: %s", i, response.Code, wantStatus, response.Body.String())
		}
		if response.Header().Get("X-RateLimit-Limit") != "1" || response.Header().Get("X-RateLimit-Remaining") != "0" || response.Header().Get("X-RateLimit-Reset") == "" {
			t.Fatalf("missing rate limit headers: %v", response.Header())
		}
	}
}

func TestCheckEndpointRejectsInvalidRequest(t *testing.T) {
	limiter, err := engine.New(memory.New(), nil)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/check", strings.NewReader(`{"client_id":""}`))
	response := httptest.NewRecorder()
	NewHTTPHandler(limiter).ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", response.Code)
	}
}

func TestBatchCheckEndpointReturnsAllDecisions(t *testing.T) {
	rule := config.Rule{ID: "batch", Name: "Batch", Endpoint: "*", Limit: 2, WindowSeconds: 60, Enabled: true}
	limiter, err := engine.New(memory.New(), []config.Rule{rule})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/check/batch", strings.NewReader(`{"requests":[{"client_id":"a","endpoint":"/api"},{"client_id":"b","endpoint":"/api"}]}`))
	response := httptest.NewRecorder()
	NewHTTPHandler(limiter).ServeHTTP(response, request)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"results":[{"allowed":true`) {
		t.Fatalf("batch response status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestClosedStorageFailureReturns503(t *testing.T) {
	limiter, err := engine.New(failedStorage{}, []config.Rule{{ID: "api", Name: "API", Endpoint: "*", Limit: 1, WindowSeconds: 60, Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/v1/check", strings.NewReader(`{"client_id":"u","endpoint":"/api"}`))
	response := httptest.NewRecorder()
	NewHTTPHandler(limiter).ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d, want 503", response.Code)
	}
}

func TestReadyzAndMetricsEndpoints(t *testing.T) {
	limiter, err := engine.New(memory.New(), []config.Rule{{ID: "api", Name: "API", Endpoint: "*", Limit: 1, WindowSeconds: 60, Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	observability := metrics.New()
	limiter.SetMetrics(observability)
	handler := NewHTTPHandlerWithObservability(limiter, nil, observability)
	check := httptest.NewRequest(http.MethodPost, "/v1/check", strings.NewReader(`{"client_id":"u","endpoint":"/api"}`))
	handler.ServeHTTP(httptest.NewRecorder(), check)
	request := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusNoContent {
		t.Fatalf("ready status=%d", response.Code)
	}
	request = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "ratelimit_decisions_total") {
		t.Fatalf("metrics status=%d body=%s", response.Code, response.Body.String())
	}

	unready, err := engine.New(failedStorage{}, []config.Rule{{ID: "api", Name: "API", Endpoint: "*", Limit: 1, WindowSeconds: 60, Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	request = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	response = httptest.NewRecorder()
	NewHTTPHandler(unready).ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("unready status=%d, want 503", response.Code)
	}
}
