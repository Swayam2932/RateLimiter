package engine

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/example/distributed-rate-limiter/internal/algorithm"
	"github.com/example/distributed-rate-limiter/internal/cache"
	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/quota"
	"github.com/example/distributed-rate-limiter/internal/storage"
	"github.com/example/distributed-rate-limiter/internal/storage/memory"
)

func TestCheckEnforcesRuleAndSeparatesClients(t *testing.T) {
	rule := config.Rule{ID: "small", Name: "small", KeyType: "USER", Endpoint: "/api/*", Algorithm: "TOKEN_BUCKET", Limit: 2, WindowSeconds: 60, BurstCapacity: 2, RefillRate: 1, Enabled: true}
	limiter, err := New(memory.New(), []config.Rule{rule})
	if err != nil {
		t.Fatal(err)
	}
	limiter.clock = func() time.Time { return time.Unix(100, 0) }
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		got, err := limiter.Check(ctx, Request{ClientID: "a", Endpoint: "/api/items"})
		if err != nil || !got.Allowed {
			t.Fatalf("request %d: result=%+v err=%v", i, got, err)
		}
	}
	blocked, err := limiter.Check(ctx, Request{ClientID: "a", Endpoint: "/api/items"})
	if err != nil || blocked.Allowed || blocked.RuleID != "small" {
		t.Fatalf("expected client a to be blocked, got %+v err=%v", blocked, err)
	}
	other, err := limiter.Check(ctx, Request{ClientID: "b", Endpoint: "/api/items"})
	if err != nil || !other.Allowed {
		t.Fatalf("client b should have its own bucket: %+v err=%v", other, err)
	}
}

type failingAdapter struct{ err error }

func (a failingAdapter) CheckTokenBucket(context.Context, string, time.Time, int64, float64, int64) (algorithm.Decision, error) {
	return algorithm.Decision{}, a.err
}

type countingAdapter struct {
	delegate *memory.Adapter
	calls    atomic.Int64
}

type countingBatchAdapter struct {
	delegate   *memory.Adapter
	batchCalls atomic.Int64
}

func (a *countingBatchAdapter) CheckTokenBucket(ctx context.Context, key string, now time.Time, limit int64, refill float64, cost int64) (algorithm.Decision, error) {
	return a.delegate.CheckTokenBucket(ctx, key, now, limit, refill, cost)
}
func (a *countingBatchAdapter) CheckSlidingWindow(ctx context.Context, key string, now time.Time, limit, window, cost int64) (algorithm.Decision, error) {
	return a.delegate.CheckSlidingWindow(ctx, key, now, limit, window, cost)
}
func (a *countingBatchAdapter) CheckLeakyBucket(ctx context.Context, key string, now time.Time, capacity int64, leakRate float64, cost int64) (algorithm.Decision, error) {
	return a.delegate.CheckLeakyBucket(ctx, key, now, capacity, leakRate, cost)
}
func (a *countingBatchAdapter) CheckTokenBucketBatch(ctx context.Context, checks []storage.TokenBucketCheck) ([]algorithm.Decision, error) {
	a.batchCalls.Add(1)
	return a.delegate.CheckTokenBucketBatch(ctx, checks)
}

func (a *countingAdapter) CheckTokenBucket(ctx context.Context, key string, now time.Time, limit int64, refill float64, cost int64) (algorithm.Decision, error) {
	a.calls.Add(1)
	return a.delegate.CheckTokenBucket(ctx, key, now, limit, refill, cost)
}
func (a *countingAdapter) CheckSlidingWindow(ctx context.Context, key string, now time.Time, limit, window, cost int64) (algorithm.Decision, error) {
	a.calls.Add(1)
	return a.delegate.CheckSlidingWindow(ctx, key, now, limit, window, cost)
}
func (a *countingAdapter) CheckLeakyBucket(ctx context.Context, key string, now time.Time, capacity int64, leakRate float64, cost int64) (algorithm.Decision, error) {
	a.calls.Add(1)
	return a.delegate.CheckLeakyBucket(ctx, key, now, capacity, leakRate, cost)
}
func (a failingAdapter) CheckSlidingWindow(context.Context, string, time.Time, int64, int64, int64) (algorithm.Decision, error) {
	return algorithm.Decision{}, a.err
}
func (a failingAdapter) CheckLeakyBucket(context.Context, string, time.Time, int64, float64, int64) (algorithm.Decision, error) {
	return algorithm.Decision{}, a.err
}

func TestFailureStrategies(t *testing.T) {
	backendErr := errors.New("backend unavailable")
	request := Request{ClientID: "u", Endpoint: "/api"}
	open, err := New(failingAdapter{err: backendErr}, []config.Rule{{ID: "open", Name: "Open", Endpoint: "*", Limit: 5, WindowSeconds: 60, FailureStrategy: "FAIL_OPEN", Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	allowed, err := open.Check(context.Background(), request)
	if err != nil || !allowed.Allowed || !allowed.Degraded {
		t.Fatalf("fail-open result=%+v err=%v", allowed, err)
	}
	closed, err := New(failingAdapter{err: backendErr}, []config.Rule{{ID: "closed", Name: "Closed", Endpoint: "*", Limit: 5, WindowSeconds: 60, FailureStrategy: "FAIL_CLOSED", Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := closed.Check(context.Background(), request); err == nil {
		t.Fatal("fail-closed strategy should return storage failure")
	}
}

func TestDenialCacheAvoidsRepeatedStorageCalls(t *testing.T) {
	adapter := &countingAdapter{delegate: memory.New()}
	limiter, err := New(adapter, []config.Rule{{ID: "one", Name: "One", Endpoint: "*", Limit: 1, WindowSeconds: 60, Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	limiter.clock = func() time.Time { return time.Unix(100, 0) }
	request := Request{ClientID: "u", Endpoint: "/hot"}
	for i := 0; i < 3; i++ {
		if _, err := limiter.Check(context.Background(), request); err != nil {
			t.Fatal(err)
		}
	}
	if got := adapter.calls.Load(); got != 2 {
		t.Fatalf("storage calls = %d, want 2 (third rejection should be cached)", got)
	}
}

func TestCheckBatchUsesBatchStorageAdapter(t *testing.T) {
	adapter := &countingBatchAdapter{delegate: memory.New()}
	limiter, err := New(adapter, []config.Rule{{ID: "batch", Name: "Batch", Endpoint: "*", Limit: 2, WindowSeconds: 60, Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	results, err := limiter.CheckBatch(context.Background(), []Request{
		{ClientID: "a", Endpoint: "/api"}, {ClientID: "b", Endpoint: "/api"},
	})
	if err != nil || len(results) != 2 || !results[0].Allowed || !results[1].Allowed {
		t.Fatalf("CheckBatch() = %+v, %v", results, err)
	}
	if got := adapter.batchCalls.Load(); got != 1 {
		t.Fatalf("batch calls = %d, want 1", got)
	}
}

func TestCheckAllowsUnmatchedEndpoint(t *testing.T) {
	rule := config.Rule{ID: "api", Name: "api", Endpoint: "/api/*", Limit: 1, WindowSeconds: 60, Enabled: true}
	limiter, err := New(memory.New(), []config.Rule{rule})
	if err != nil {
		t.Fatal(err)
	}
	got, err := limiter.Check(context.Background(), Request{ClientID: "a", Endpoint: "/healthz"})
	if err != nil || !got.Allowed || got.Limit != -1 {
		t.Fatalf("unexpected unmatched decision: %+v err=%v", got, err)
	}
}

func TestCheckUsesSlidingWindowRule(t *testing.T) {
	rule := config.Rule{ID: "login", Name: "login", Endpoint: "/login", Algorithm: "SLIDING_WINDOW", Limit: 2, WindowSeconds: 60, Enabled: true}
	limiter, err := New(memory.New(), []config.Rule{rule})
	if err != nil {
		t.Fatal(err)
	}
	limiter.clock = func() time.Time { return time.Unix(100, 0) }
	for i := 0; i < 2; i++ {
		result, err := limiter.Check(context.Background(), Request{ClientID: "user", Endpoint: "/login"})
		if err != nil || !result.Allowed || result.Algorithm != "SLIDING_WINDOW" {
			t.Fatalf("request %d: result=%+v err=%v", i, result, err)
		}
	}
	blocked, err := limiter.Check(context.Background(), Request{ClientID: "user", Endpoint: "/login"})
	if err != nil || blocked.Allowed {
		t.Fatalf("expected sliding window rejection, got %+v err=%v", blocked, err)
	}
}

func TestCheckUsesLeakyBucketAndConfiguredEndpointCost(t *testing.T) {
	rule := config.Rule{
		ID: "exports", Name: "Exports", Endpoint: "*", Algorithm: "LEAKY_BUCKET",
		Limit: 10, WindowSeconds: 10, BurstCapacity: 10, RefillRate: 1,
		EndpointCosts: map[string]int64{"/export": 8}, Enabled: true,
	}
	limiter, err := New(memory.New(), []config.Rule{rule})
	if err != nil {
		t.Fatal(err)
	}
	first, err := limiter.Check(context.Background(), Request{ClientID: "user", Endpoint: "/export", Cost: 1})
	if err != nil || !first.Allowed || first.Remaining != 2 || first.Algorithm != "LEAKY_BUCKET" {
		t.Fatalf("configured-cost decision=%+v err=%v", first, err)
	}
	blocked, err := limiter.Check(context.Background(), Request{ClientID: "user", Endpoint: "/export"})
	if err != nil || blocked.Allowed {
		t.Fatalf("endpoint pricing should consume the configured quota: %+v err=%v", blocked, err)
	}
}

func TestCheckUsesDynamicQuotaOverride(t *testing.T) {
	rule := config.Rule{ID: "adaptive", Name: "Adaptive", Endpoint: "*", Limit: 10, WindowSeconds: 10, BurstCapacity: 10, RefillRate: 1, Enabled: true}
	limiter, err := New(memory.New(), []config.Rule{rule})
	if err != nil {
		t.Fatal(err)
	}
	overrides := quota.NewOverrides()
	if err := overrides.Set("adaptive", "vip", quota.Values{Limit: 2, BurstCapacity: 2, RefillPerSecond: 0.1}, time.Minute); err != nil {
		t.Fatal(err)
	}
	limiter.SetQuotaProvider(overrides)
	for i := 0; i < 2; i++ {
		result, err := limiter.Check(context.Background(), Request{ClientID: "vip", Endpoint: "/api"})
		if err != nil || !result.Allowed || result.Limit != 2 {
			t.Fatalf("dynamic request %d result=%+v err=%v", i, result, err)
		}
	}
	blocked, err := limiter.Check(context.Background(), Request{ClientID: "vip", Endpoint: "/api"})
	if err != nil || blocked.Allowed || blocked.Limit != 2 {
		t.Fatalf("dynamic quota enforcement result=%+v err=%v", blocked, err)
	}
	regular, err := limiter.Check(context.Background(), Request{ClientID: "regular", Endpoint: "/api"})
	if err != nil || !regular.Allowed || regular.Limit != 10 {
		t.Fatalf("static fallback result=%+v err=%v", regular, err)
	}
}

func TestCheckPrefersSpecificEndpointAtSamePriority(t *testing.T) {
	rules := []config.Rule{
		{ID: "fallback", Name: "Fallback", Endpoint: "*", Limit: 1, WindowSeconds: 60, Enabled: true},
		{ID: "specific", Name: "Specific", Endpoint: "/smoke", Limit: 2, WindowSeconds: 60, Enabled: true},
	}
	limiter, err := New(memory.New(), rules)
	if err != nil {
		t.Fatal(err)
	}
	got, err := limiter.Check(context.Background(), Request{ClientID: "u", Endpoint: "/smoke"})
	if err != nil || got.RuleID != "specific" || got.Limit != 2 {
		t.Fatalf("specific endpoint should win over fallback: %+v err=%v", got, err)
	}
}

func TestQuotaShardingPartitionsLimitAcrossInstances(t *testing.T) {
	rule := config.Rule{ID: "sharded", Name: "Sharded", Endpoint: "*", Limit: 10, WindowSeconds: 60, BurstCapacity: 10, RefillRate: 1, ShardCount: 2, Enabled: true}
	for shardID := 0; shardID < 2; shardID++ {
		limiter, err := NewWithShardID(memory.New(), []config.Rule{rule}, shardID)
		if err != nil {
			t.Fatal(err)
		}
		decision, err := limiter.Check(context.Background(), Request{ClientID: "same-client", Endpoint: "/hot"})
		if err != nil || !decision.Allowed || decision.Limit != 5 {
			t.Fatalf("shard %d decision=%+v err=%v", shardID, decision, err)
		}
	}
}

func BenchmarkEngineMemoryTokenBucket(b *testing.B) {
	rule := config.Rule{ID: "bench", Name: "Bench", Endpoint: "*", Limit: 1_000_000, WindowSeconds: 60, BurstCapacity: 1_000_000, RefillRate: 10000, Enabled: true}
	limiter, err := New(memory.New(), []config.Rule{rule})
	if err != nil {
		b.Fatal(err)
	}
	limiter.SetDenialCache(cache.NewDenialCache(0, 10000))
	limiter.clock = func() time.Time { return time.Unix(100, 0) }
	request := Request{ClientID: "benchmark-client", Endpoint: "/api"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := limiter.Check(context.Background(), request); err != nil {
			b.Fatal(err)
		}
	}
}
