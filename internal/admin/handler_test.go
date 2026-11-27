package admin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/engine"
	"github.com/example/distributed-rate-limiter/internal/storage/memory"
	"github.com/go-chi/chi/v5"
)

func TestAdminRoutesRequireBearerToken(t *testing.T) {
	limiter, _ := engine.New(memory.New(), nil)
	manager, _ := NewManager(newFakeStore(), limiter)
	adminHandler := NewHandler(manager, "secret")
	router := chi.NewRouter()
	adminHandler.RegisterRoutes(router)
	request := httptest.NewRequest(http.MethodGet, "/rules", nil)
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("without bearer token status = %d", response.Code)
	}
	request = httptest.NewRequest(http.MethodGet, "/rules", nil)
	request.Header.Set("Authorization", "secret")
	response = httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("raw token status = %d, want 401", response.Code)
	}
	request = httptest.NewRequest(http.MethodPost, "/rules", strings.NewReader(`{"id":"one","name":"One","endpoint":"*","limit":1,"window_seconds":60,"enabled":true}`))
	request.Header.Set("Authorization", "Bearer secret")
	response = httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("valid create status = %d: %s", response.Code, response.Body.String())
	}
}

func TestUsageReturnsLatestDecision(t *testing.T) {
	store := newFakeStore()
	limiter, _ := engine.New(memory.New(), nil)
	manager, _ := NewManager(store, limiter)
	_ = limiter.ReplaceRules([]config.Rule{{ID: "one", Name: "One", Endpoint: "*", Limit: 1, WindowSeconds: 60, Enabled: true}})
	_, _ = limiter.Check(context.Background(), engine.Request{ClientID: "u1", Endpoint: "/items"})
	if got := len(manager.Usage("u1")); got != 1 {
		t.Fatalf("usage rows = %d, want 1", got)
	}
}
