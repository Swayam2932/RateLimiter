package redis

import (
	"errors"
	"sync"
	"time"
)

var ErrCircuitOpen = errors.New("Redis circuit breaker is open")

type CircuitBreaker struct {
	mu             sync.Mutex
	threshold      int
	recoveryWindow time.Duration
	failures       int
	openedAt       time.Time
	state          string
	probeInFlight  bool
}

func NewCircuitBreaker(threshold int, recoveryWindow time.Duration) *CircuitBreaker {
	if threshold <= 0 {
		threshold = 5
	}
	if recoveryWindow <= 0 {
		recoveryWindow = 30 * time.Second
	}
	return &CircuitBreaker{threshold: threshold, recoveryWindow: recoveryWindow, state: "closed"}
}

func (b *CircuitBreaker) Do(operation func() error) error {
	if !b.allow() {
		return ErrCircuitOpen
	}
	err := operation()
	b.complete(err)
	return err
}

func (b *CircuitBreaker) allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case "closed":
		return true
	case "open":
		if time.Since(b.openedAt) < b.recoveryWindow {
			return false
		}
		b.state = "half_open"
		b.probeInFlight = true
		return true
	case "half_open":
		if b.probeInFlight {
			return false
		}
		b.probeInFlight = true
		return true
	default:
		return false
	}
}

func (b *CircuitBreaker) complete(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil {
		b.failures = 0
		b.state = "closed"
		b.probeInFlight = false
		return
	}
	b.probeInFlight = false
	b.failures++
	if b.state == "half_open" || b.failures >= b.threshold {
		b.state = "open"
		b.openedAt = time.Now()
	}
}

func (b *CircuitBreaker) State() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}
