package metrics

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsExposeDecisionsAndCircuitState(t *testing.T) {
	m := New()
	m.RecordDecision(false, "TOKEN_BUCKET", "login", "USER", "redis", 2*time.Millisecond)
	m.RecordRedisError("check", "circuit_open")
	m.SetActiveRules(3)
	m.SetCircuitState("redis", "open")
	recorder := httptest.NewRecorder()
	m.Handler().ServeHTTP(recorder, httptest.NewRequest("GET", "/metrics", nil))
	body, err := io.ReadAll(recorder.Result().Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{
		`ratelimit_decisions_total{algorithm="token_bucket",client_type="user",result="rejected",rule_name="login"} 1`,
		`ratelimit_circuit_breaker_state{backend="redis"} 1`,
		`ratelimit_active_rules 3`,
		`ratelimit_redis_errors_total`,
	} {
		if !strings.Contains(string(body), expected) {
			t.Fatalf("metrics output missing %q:\n%s", expected, body)
		}
	}
}
