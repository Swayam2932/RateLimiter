package admin

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/go-chi/chi/v5"
)

type Handler struct {
	manager *Manager
	apiKey  string
}

func NewHandler(manager *Manager, apiKey string) *Handler {
	return &Handler{manager: manager, apiKey: apiKey}
}

func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Group(func(admin chi.Router) {
		admin.Use(h.authenticate)
		admin.Get("/rules", h.listRules)
		admin.Post("/rules", h.createRule)
		admin.Put("/rules/{id}", h.updateRule)
		admin.Delete("/rules/{id}", h.deleteRule)
		admin.Get("/usage/{clientID}", h.getUsage)
	})
}

func (h *Handler) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization := r.Header.Get("Authorization")
		provided := strings.TrimPrefix(authorization, "Bearer ")
		if h.apiKey == "" || !strings.HasPrefix(authorization, "Bearer ") || len(provided) != len(h.apiKey) || subtle.ConstantTimeCompare([]byte(provided), []byte(h.apiKey)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) listRules(w http.ResponseWriter, r *http.Request) {
	rules, err := h.manager.List(r.Context())
	if err != nil {
		http.Error(w, "could not list rules", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, rules)
}

func (h *Handler) createRule(w http.ResponseWriter, r *http.Request) {
	var rule config.Rule
	if !decodeRule(w, r, &rule) {
		return
	}
	saved, err := h.manager.Create(r.Context(), rule)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "already exists") {
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}
	writeJSON(w, http.StatusCreated, saved)
}

func (h *Handler) updateRule(w http.ResponseWriter, r *http.Request) {
	var rule config.Rule
	if !decodeRule(w, r, &rule) {
		return
	}
	saved, err := h.manager.Update(r.Context(), chi.URLParam(r, "id"), rule)
	if err != nil {
		status := http.StatusBadRequest
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (h *Handler) deleteRule(w http.ResponseWriter, r *http.Request) {
	deleted, err := h.manager.Delete(r.Context(), chi.URLParam(r, "id"))
	if err != nil {
		http.Error(w, "could not delete rule", http.StatusInternalServerError)
		return
	}
	if !deleted {
		http.NotFound(w, r)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) getUsage(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.manager.Usage(chi.URLParam(r, "clientID")))
}

func decodeRule(w http.ResponseWriter, r *http.Request, rule *config.Rule) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(rule); err != nil {
		http.Error(w, "invalid rule JSON", http.StatusBadRequest)
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
