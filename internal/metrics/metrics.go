package metrics

import (
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	registry        *prometheus.Registry
	decisions       *prometheus.CounterVec
	checkDuration   *prometheus.HistogramVec
	redisErrors     *prometheus.CounterVec
	circuitState    *prometheus.GaugeVec
	activeRules     prometheus.Gauge
	poolConnections prometheus.Gauge
}

func New() *Metrics {
	registry := prometheus.NewRegistry()
	m := &Metrics{
		registry: registry,
		decisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ratelimit_decisions_total", Help: "Rate limit decisions by outcome, algorithm, rule, and client type.",
		}, []string{"result", "algorithm", "rule_name", "client_type"}),
		checkDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "ratelimit_check_duration_seconds", Help: "Rate limit check latency.",
			Buckets: []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5},
		}, []string{"storage_backend"}),
		redisErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ratelimit_redis_errors_total", Help: "Redis operation and circuit breaker errors.",
		}, []string{"operation", "error_type"}),
		circuitState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ratelimit_circuit_breaker_state", Help: "Circuit breaker state (0=closed, 1=open, 2=half-open).",
		}, []string{"backend"}),
		activeRules: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ratelimit_active_rules", Help: "Number of enabled rate limit rules.",
		}),
		poolConnections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ratelimit_redis_pool_active_connections", Help: "Connections currently in use from the Redis pool.",
		}),
	}
	registry.MustRegister(m.decisions, m.checkDuration, m.redisErrors, m.circuitState, m.activeRules, m.poolConnections)
	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) RecordDecision(allowed bool, algorithm, ruleName, clientType, backend string, elapsed time.Duration) {
	result := "rejected"
	if allowed {
		result = "allowed"
	}
	if algorithm == "" {
		algorithm = "unknown"
	}
	if ruleName == "" {
		ruleName = "unmatched"
	}
	if clientType == "" {
		clientType = "unknown"
	}
	if backend == "" {
		backend = "memory"
	}
	m.decisions.WithLabelValues(result, strings.ToLower(algorithm), ruleName, strings.ToLower(clientType)).Inc()
	m.checkDuration.WithLabelValues(backend).Observe(elapsed.Seconds())
}

func (m *Metrics) RecordRedisError(operation, errorType string) {
	if operation == "" {
		operation = "check"
	}
	if errorType == "" {
		errorType = "unknown"
	}
	m.redisErrors.WithLabelValues(operation, errorType).Inc()
}

func (m *Metrics) SetActiveRules(enabled int) { m.activeRules.Set(float64(enabled)) }

func (m *Metrics) SetCircuitState(backend, state string) {
	value := 0.0
	switch state {
	case "open":
		value = 1
	case "half_open":
		value = 2
	}
	m.circuitState.WithLabelValues(backend).Set(value)
}

func (m *Metrics) SetRedisPoolActiveConnections(active int) {
	m.poolConnections.Set(float64(active))
}
