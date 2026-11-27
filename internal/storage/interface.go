package storage

import (
	"context"
	"time"

	"github.com/example/distributed-rate-limiter/internal/algorithm"
)

// Adapter performs an atomic token-bucket decision for one key.
type Adapter interface {
	CheckTokenBucket(context.Context, string, time.Time, int64, float64, int64) (algorithm.Decision, error)
	CheckSlidingWindow(context.Context, string, time.Time, int64, int64, int64) (algorithm.Decision, error)
	CheckLeakyBucket(context.Context, string, time.Time, int64, float64, int64) (algorithm.Decision, error)
}

type TokenBucketCheck struct {
	Key             string
	Now             time.Time
	Capacity        int64
	RefillPerSecond float64
	Cost            int64
}

type BatchAdapter interface {
	CheckTokenBucketBatch(context.Context, []TokenBucketCheck) ([]algorithm.Decision, error)
}

type BackendNamer interface{ BackendName() string }

type HealthChecker interface{ Ping(context.Context) error }
