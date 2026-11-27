package redis

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/example/distributed-rate-limiter/internal/algorithm"
	"github.com/example/distributed-rate-limiter/internal/storage"
	redisv9 "github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
)

//go:embed scripts/token_bucket.lua
var tokenBucketSource string

//go:embed scripts/sliding_window.lua
var slidingWindowSource string

//go:embed scripts/leaky_bucket.lua
var leakyBucketSource string

type Adapter struct {
	client  redisv9.UniversalClient
	script  *redisv9.Script
	sliding *redisv9.Script
	leaky   *redisv9.Script
	breaker *CircuitBreaker
}

func New(ctx context.Context, client redisv9.UniversalClient) (*Adapter, error) {
	return NewWithCircuitBreaker(ctx, client, 5, 30*time.Second)
}

func NewWithCircuitBreaker(ctx context.Context, client redisv9.UniversalClient, threshold int, recoveryWindow time.Duration) (*Adapter, error) {
	if client == nil {
		return nil, fmt.Errorf("redis client is required")
	}
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	script := redisv9.NewScript(tokenBucketSource)
	if err := script.Load(ctx, client).Err(); err != nil {
		return nil, fmt.Errorf("load token bucket script: %w", err)
	}
	sliding := redisv9.NewScript(slidingWindowSource)
	if err := sliding.Load(ctx, client).Err(); err != nil {
		return nil, fmt.Errorf("load sliding window script: %w", err)
	}
	leaky := redisv9.NewScript(leakyBucketSource)
	if err := leaky.Load(ctx, client).Err(); err != nil {
		return nil, fmt.Errorf("load leaky bucket script: %w", err)
	}
	return &Adapter{client: client, script: script, sliding: sliding, leaky: leaky, breaker: NewCircuitBreaker(threshold, recoveryWindow)}, nil
}

func (a *Adapter) CheckLeakyBucket(ctx context.Context, key string, now time.Time, capacity int64, leakPerSecond float64, cost int64) (algorithm.Decision, error) {
	if capacity <= 0 || leakPerSecond <= 0 || cost <= 0 || cost > capacity {
		return algorithm.Decision{}, fmt.Errorf("capacity, leak rate, and cost must be positive, and cost cannot exceed capacity")
	}
	var decision algorithm.Decision
	ctx, span := otel.Tracer("distributed-rate-limiter/redis").Start(ctx, "redis.leaky_bucket")
	defer span.End()
	err := a.breaker.Do(func() error {
		values, err := a.leaky.Run(ctx, a.client, []string{key}, capacity, strconv.FormatFloat(leakPerSecond, 'g', -1, 64), cost, now.UnixMilli()).Slice()
		if err != nil {
			return fmt.Errorf("run leaky bucket script: %w", err)
		}
		decision, err = decisionFromScript(values)
		return err
	})
	return decision, err
}

func (a *Adapter) CheckSlidingWindow(ctx context.Context, key string, now time.Time, limit, windowSeconds, cost int64) (algorithm.Decision, error) {
	if limit <= 0 || windowSeconds <= 0 || cost <= 0 || cost > limit {
		return algorithm.Decision{}, fmt.Errorf("limit, window, and cost must be positive, and cost cannot exceed limit")
	}
	var decision algorithm.Decision
	ctx, span := otel.Tracer("distributed-rate-limiter/redis").Start(ctx, "redis.sliding_window")
	defer span.End()
	err := a.breaker.Do(func() error {
		values, err := a.sliding.Run(ctx, a.client, []string{key}, limit, windowSeconds, cost, now.UnixMilli()).Slice()
		if err != nil {
			return fmt.Errorf("run sliding window script: %w", err)
		}
		decision, err = decisionFromScript(values)
		return err
	})
	return decision, err
}

func decisionFromScript(values []any) (algorithm.Decision, error) {
	if len(values) != 5 {
		return algorithm.Decision{}, fmt.Errorf("unexpected rate limit script result length: %d", len(values))
	}
	parsed := make([]int64, len(values))
	for i, value := range values {
		v, err := int64Value(value)
		if err != nil {
			return algorithm.Decision{}, err
		}
		parsed[i] = v
	}
	return algorithm.Decision{
		Allowed: parsed[0] == 1, Remaining: parsed[1], Limit: parsed[2],
		ResetAt: time.UnixMilli(parsed[3]), RetryAfter: time.Duration(parsed[4]) * time.Millisecond,
	}, nil
}

func NewClient(options *redisv9.Options) *redisv9.Client {
	if options == nil {
		options = &redisv9.Options{Addr: "127.0.0.1:6379"}
	}
	if options.DialTimeout == 0 {
		options.DialTimeout = 2 * time.Second
	}
	if options.ReadTimeout == 0 {
		options.ReadTimeout = 500 * time.Millisecond
	}
	if options.WriteTimeout == 0 {
		options.WriteTimeout = 500 * time.Millisecond
	}
	if options.PoolSize == 0 {
		options.PoolSize = 20
	}
	return redisv9.NewClient(options)
}

func (a *Adapter) CheckTokenBucket(ctx context.Context, key string, now time.Time, capacity int64, refillPerSecond float64, cost int64) (algorithm.Decision, error) {
	if capacity <= 0 || refillPerSecond <= 0 || cost <= 0 {
		return algorithm.Decision{}, fmt.Errorf("capacity, refill rate, and cost must be positive")
	}
	var decision algorithm.Decision
	ctx, span := otel.Tracer("distributed-rate-limiter/redis").Start(ctx, "redis.token_bucket")
	defer span.End()
	err := a.breaker.Do(func() error {
		values, err := a.script.Run(ctx, a.client, []string{key}, capacity, strconv.FormatFloat(refillPerSecond, 'g', -1, 64), cost, now.UnixMilli()).Slice()
		if err != nil {
			return fmt.Errorf("run token bucket script: %w", err)
		}
		decision, err = decisionFromScript(values)
		return err
	})
	return decision, err
}

func (a *Adapter) CheckTokenBucketBatch(ctx context.Context, checks []storage.TokenBucketCheck) ([]algorithm.Decision, error) {
	if len(checks) == 0 {
		return nil, nil
	}
	for _, check := range checks {
		if check.Key == "" || check.Capacity <= 0 || check.RefillPerSecond <= 0 || check.Cost <= 0 || check.Cost > check.Capacity {
			return nil, fmt.Errorf("each batch check requires a key and valid bucket parameters")
		}
	}
	decisions := make([]algorithm.Decision, len(checks))
	ctx, span := otel.Tracer("distributed-rate-limiter/redis").Start(ctx, "redis.token_bucket_batch")
	defer span.End()
	err := a.breaker.Do(func() error {
		pipeline := a.client.Pipeline()
		defer pipeline.Discard()
		commands := make([]*redisv9.Cmd, len(checks))
		for i, check := range checks {
			commands[i] = pipeline.EvalSha(ctx, a.script.Hash(), []string{check.Key}, check.Capacity,
				strconv.FormatFloat(check.RefillPerSecond, 'g', -1, 64), check.Cost, check.Now.UnixMilli())
		}
		_, err := pipeline.Exec(ctx)
		if err != nil {
			if !strings.Contains(strings.ToUpper(err.Error()), "NOSCRIPT") {
				return err
			}
			for i, check := range checks {
				values, runErr := a.script.Run(ctx, a.client, []string{check.Key}, check.Capacity,
					strconv.FormatFloat(check.RefillPerSecond, 'g', -1, 64), check.Cost, check.Now.UnixMilli()).Slice()
				if runErr != nil {
					return runErr
				}
				decisions[i], runErr = decisionFromScript(values)
				if runErr != nil {
					return runErr
				}
			}
			return nil
		}
		for i, command := range commands {
			values, resultErr := command.Slice()
			if resultErr != nil {
				return resultErr
			}
			decisions[i], resultErr = decisionFromScript(values)
			if resultErr != nil {
				return resultErr
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return decisions, nil
}

func (a *Adapter) Close() error { return a.client.Close() }

func (a *Adapter) BackendName() string            { return "redis" }
func (a *Adapter) Ping(ctx context.Context) error { return a.client.Ping(ctx).Err() }
func (a *Adapter) CircuitState() string           { return a.breaker.State() }
func (a *Adapter) PoolStats() *redisv9.PoolStats  { return a.client.PoolStats() }

func int64Value(value any) (int64, error) {
	switch v := value.(type) {
	case int64:
		return v, nil
	case string:
		return strconv.ParseInt(v, 10, 64)
	case []byte:
		return strconv.ParseInt(string(v), 10, 64)
	default:
		return 0, fmt.Errorf("unexpected Redis script value type %T", value)
	}
}
