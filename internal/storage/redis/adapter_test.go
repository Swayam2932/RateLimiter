package redis

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/engine"
	"github.com/example/distributed-rate-limiter/internal/storage"
	redisv9 "github.com/redis/go-redis/v9"
)

func TestRedisTokenBucketAtomicAcrossInstances(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client1 := NewClient(&redisv9.Options{Addr: addr})
	client2 := NewClient(&redisv9.Options{Addr: addr})
	t.Cleanup(func() { _ = client1.Close(); _ = client2.Close() })
	adapter1, err := New(ctx, client1)
	if err != nil {
		t.Skipf("Redis integration test unavailable at %s: %v", addr, err)
	}
	adapter2, err := New(ctx, client2)
	if err != nil {
		t.Fatal(err)
	}
	key := fmt.Sprintf("rl:test:%d", time.Now().UnixNano())
	const limit = 25
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			adapter := adapter1
			if i%2 == 1 {
				adapter = adapter2
			}
			decision, err := adapter.CheckTokenBucket(context.Background(), key, time.Now(), limit, 0.01, 1)
			if err != nil {
				t.Errorf("CheckTokenBucket() error = %v", err)
				return
			}
			if decision.Allowed {
				allowed.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if got := allowed.Load(); got != limit {
		t.Fatalf("allowed %d requests across two adapters, want %d", got, limit)
	}
}

func TestRedisSlidingWindowAcrossAdapters(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client1 := NewClient(&redisv9.Options{Addr: addr})
	client2 := NewClient(&redisv9.Options{Addr: addr})
	t.Cleanup(func() { _ = client1.Close(); _ = client2.Close() })
	adapter1, err := New(ctx, client1)
	if err != nil {
		t.Skipf("Redis integration test unavailable at %s: %v", addr, err)
	}
	adapter2, err := New(ctx, client2)
	if err != nil {
		t.Fatal(err)
	}
	key := fmt.Sprintf("rl:sliding-test:%d", time.Now().UnixNano())
	start := time.Unix(200, 0)
	first, err := adapter1.CheckSlidingWindow(ctx, key, start, 10, 10, 10)
	if err != nil || !first.Allowed {
		t.Fatalf("initial sliding window decision=%+v err=%v", first, err)
	}
	blocked, err := adapter2.CheckSlidingWindow(ctx, key, start.Add(10*time.Second), 10, 10, 1)
	if err != nil || blocked.Allowed || blocked.RetryAfter != time.Second {
		t.Fatalf("previous window should be weighted at boundary: decision=%+v err=%v", blocked, err)
	}
	weighted, err := adapter2.CheckSlidingWindow(ctx, key, start.Add(15*time.Second), 10, 10, 5)
	if err != nil || !weighted.Allowed || weighted.Remaining != 0 {
		t.Fatalf("half-weighted previous window decision=%+v err=%v", weighted, err)
	}
}

func TestRedisLeakyBucketDrainsQueuedWork(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := NewClient(&redisv9.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })
	adapter, err := New(ctx, client)
	if err != nil {
		t.Skipf("Redis integration test unavailable at %s: %v", addr, err)
	}
	key := fmt.Sprintf("rl:leaky-test:%d", time.Now().UnixNano())
	start := time.Unix(300, 0)
	first, err := adapter.CheckLeakyBucket(ctx, key, start, 2, 1, 2)
	if err != nil || !first.Allowed {
		t.Fatalf("first leaky bucket decision=%+v err=%v", first, err)
	}
	blocked, err := adapter.CheckLeakyBucket(ctx, key, start, 2, 1, 1)
	if err != nil || blocked.Allowed || blocked.RetryAfter != time.Second {
		t.Fatalf("blocked leaky bucket decision=%+v err=%v", blocked, err)
	}
	allowed, err := adapter.CheckLeakyBucket(ctx, key, start.Add(2*time.Second), 2, 1, 2)
	if err != nil || !allowed.Allowed {
		t.Fatalf("drained leaky bucket decision=%+v err=%v", allowed, err)
	}
}

func TestRedisTokenBucketPipelineBatch(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := NewClient(&redisv9.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })
	adapter, err := New(ctx, client)
	if err != nil {
		t.Skipf("Redis integration test unavailable at %s: %v", addr, err)
	}
	prefix := fmt.Sprintf("rl:batch-test:%d", time.Now().UnixNano())
	checks := []storage.TokenBucketCheck{
		{Key: prefix + ":a", Now: time.Now(), Capacity: 1, RefillPerSecond: 0.01, Cost: 1},
		{Key: prefix + ":b", Now: time.Now(), Capacity: 1, RefillPerSecond: 0.01, Cost: 1},
	}
	decisions, err := adapter.CheckTokenBucketBatch(ctx, checks)
	if err != nil || len(decisions) != 2 || !decisions[0].Allowed || !decisions[1].Allowed {
		t.Fatalf("first batch = %+v, %v", decisions, err)
	}
	decisions, err = adapter.CheckTokenBucketBatch(ctx, checks)
	if err != nil || decisions[0].Allowed || decisions[1].Allowed {
		t.Fatalf("second batch = %+v, %v", decisions, err)
	}
	sameKey := prefix + ":ordered"
	decisions, err = adapter.CheckTokenBucketBatch(ctx, []storage.TokenBucketCheck{
		{Key: sameKey, Now: time.Now(), Capacity: 1, RefillPerSecond: 0.01, Cost: 1},
		{Key: sameKey, Now: time.Now(), Capacity: 1, RefillPerSecond: 0.01, Cost: 1},
	})
	if err != nil || len(decisions) != 2 || !decisions[0].Allowed || decisions[1].Allowed {
		t.Fatalf("ordered same-key batch = %+v, %v", decisions, err)
	}
}

func TestRedisQuotaShardsPartitionAcrossInstances(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client0 := NewClient(&redisv9.Options{Addr: addr})
	client1 := NewClient(&redisv9.Options{Addr: addr})
	t.Cleanup(func() { _ = client0.Close(); _ = client1.Close() })
	adapter0, err := New(ctx, client0)
	if err != nil {
		t.Skipf("Redis integration test unavailable at %s: %v", addr, err)
	}
	adapter1, err := New(ctx, client1)
	if err != nil {
		t.Fatal(err)
	}
	rule := config.Rule{ID: fmt.Sprintf("shard-test-%d", time.Now().UnixNano()), Name: "Shard test", Endpoint: "*", Limit: 4, WindowSeconds: 60, BurstCapacity: 4, RefillRate: 0.01, ShardCount: 2, Enabled: true}
	limiter0, err := engine.NewWithShardID(adapter0, []config.Rule{rule}, 0)
	if err != nil {
		t.Fatal(err)
	}
	limiter1, err := engine.NewWithShardID(adapter1, []config.Rule{rule}, 1)
	if err != nil {
		t.Fatal(err)
	}
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for shard, limiter := range []*engine.Engine{limiter0, limiter1} {
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func(shard int, limiter *engine.Engine) {
				defer wg.Done()
				result, err := limiter.Check(context.Background(), engine.Request{ClientID: "same", Endpoint: "/hot"})
				if err != nil {
					t.Errorf("shard %d Check() error = %v", shard, err)
					return
				}
				if result.Allowed {
					allowed.Add(1)
				}
			}(shard, limiter)
		}
	}
	wg.Wait()
	if got := allowed.Load(); got != 4 {
		t.Fatalf("aggregate shard admissions = %d, want 4", got)
	}
}
