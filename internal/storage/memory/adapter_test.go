package memory

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAdapterSerializesConcurrentUpdates(t *testing.T) {
	adapter := New()
	now := time.Now()
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 1000 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			decision, err := adapter.CheckTokenBucket(context.Background(), "same-key", now, 100, 1, 1)
			if err != nil {
				t.Errorf("Update() error = %v", err)
			}
			if decision.Allowed {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := allowed.Load(); got != 100 {
		t.Fatalf("allowed %d requests, want exactly 100", got)
	}
}

func TestLeakyBucketDrainsQueuedWork(t *testing.T) {
	adapter := New()
	start := time.Unix(100, 0)
	first, err := adapter.CheckLeakyBucket(context.Background(), "queue", start, 2, 1, 2)
	if err != nil || !first.Allowed {
		t.Fatalf("first decision=%+v err=%v", first, err)
	}
	blocked, err := adapter.CheckLeakyBucket(context.Background(), "queue", start, 2, 1, 1)
	if err != nil || blocked.Allowed || blocked.RetryAfter != time.Second {
		t.Fatalf("blocked decision=%+v err=%v", blocked, err)
	}
	allowed, err := adapter.CheckLeakyBucket(context.Background(), "queue", start.Add(2*time.Second), 2, 1, 2)
	if err != nil || !allowed.Allowed {
		t.Fatalf("drained decision=%+v err=%v", allowed, err)
	}
}
