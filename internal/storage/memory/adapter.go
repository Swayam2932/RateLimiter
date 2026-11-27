package memory

import (
	"context"
	"sync"
	"time"

	"github.com/example/distributed-rate-limiter/internal/algorithm"
	"github.com/example/distributed-rate-limiter/internal/storage"
)

type entry struct {
	bucket       algorithm.Bucket
	window       algorithm.SlidingWindowState
	windowExpiry time.Time
	leaky        algorithm.LeakyBucketState
	mu           sync.Mutex
}

// Adapter stores rate-limit buckets in a concurrency-safe map.
type Adapter struct {
	mu      sync.RWMutex
	entries map[string]*entry
}

func New() *Adapter { return &Adapter{entries: make(map[string]*entry)} }

func (a *Adapter) BackendName() string        { return "memory" }
func (a *Adapter) Ping(context.Context) error { return nil }

func (a *Adapter) CheckTokenBucket(ctx context.Context, key string, now time.Time, capacity int64, refillPerSecond float64, cost int64) (algorithm.Decision, error) {
	if err := ctx.Err(); err != nil {
		return algorithm.Decision{}, err
	}
	a.mu.RLock()
	e := a.entries[key]
	a.mu.RUnlock()
	if e == nil {
		a.mu.Lock()
		e = a.entries[key]
		if e == nil {
			e = &entry{}
			a.entries[key] = e
		}
		a.mu.Unlock()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.bucket.Expires.IsZero() && !now.Before(e.bucket.Expires) {
		e.bucket = algorithm.Bucket{}
	}
	return (algorithm.TokenBucket{}).Consume(&e.bucket, now, capacity, refillPerSecond, cost), nil
}

func (a *Adapter) CheckSlidingWindow(ctx context.Context, key string, now time.Time, limit, windowSeconds, cost int64) (algorithm.Decision, error) {
	if err := ctx.Err(); err != nil {
		return algorithm.Decision{}, err
	}
	a.mu.RLock()
	e := a.entries[key]
	a.mu.RUnlock()
	if e == nil {
		a.mu.Lock()
		e = a.entries[key]
		if e == nil {
			e = &entry{}
			a.entries[key] = e
		}
		a.mu.Unlock()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.windowExpiry.IsZero() && !now.Before(e.windowExpiry) {
		e.window = algorithm.SlidingWindowState{}
	}
	e.windowExpiry = now.Add(time.Duration(windowSeconds*3) * time.Second)
	return (algorithm.SlidingWindowCounter{}).Consume(&e.window, now, limit, windowSeconds, cost), nil
}

func (a *Adapter) CheckLeakyBucket(ctx context.Context, key string, now time.Time, capacity int64, leakPerSecond float64, cost int64) (algorithm.Decision, error) {
	if err := ctx.Err(); err != nil {
		return algorithm.Decision{}, err
	}
	a.mu.RLock()
	e := a.entries[key]
	a.mu.RUnlock()
	if e == nil {
		a.mu.Lock()
		e = a.entries[key]
		if e == nil {
			e = &entry{}
			a.entries[key] = e
		}
		a.mu.Unlock()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.leaky.Expires.IsZero() && !now.Before(e.leaky.Expires) {
		e.leaky = algorithm.LeakyBucketState{}
	}
	return (algorithm.LeakyBucket{}).Consume(&e.leaky, now, capacity, leakPerSecond, cost), nil
}

func (a *Adapter) CheckTokenBucketBatch(ctx context.Context, checks []storage.TokenBucketCheck) ([]algorithm.Decision, error) {
	decisions := make([]algorithm.Decision, len(checks))
	for i, check := range checks {
		decision, err := a.CheckTokenBucket(ctx, check.Key, check.Now, check.Capacity, check.RefillPerSecond, check.Cost)
		if err != nil {
			return nil, err
		}
		decisions[i] = decision
	}
	return decisions, nil
}
