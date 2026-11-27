package redis

import (
	"errors"
	"testing"
	"time"
)

func TestCircuitBreakerTripsAndRecovers(t *testing.T) {
	breaker := NewCircuitBreaker(2, 10*time.Millisecond)
	failure := errors.New("redis down")
	_ = breaker.Do(func() error { return failure })
	_ = breaker.Do(func() error { return failure })
	if breaker.State() != "open" {
		t.Fatalf("state = %s, want open", breaker.State())
	}
	if err := breaker.Do(func() error { return nil }); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("open breaker error = %v", err)
	}
	time.Sleep(15 * time.Millisecond)
	if err := breaker.Do(func() error { return nil }); err != nil {
		t.Fatalf("half-open probe: %v", err)
	}
	if breaker.State() != "closed" {
		t.Fatalf("state = %s, want closed", breaker.State())
	}
}
