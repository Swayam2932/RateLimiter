package algorithm

import (
	"testing"
	"time"
)

func TestTokenBucketAllowsCapacityAndRejectsNextRequest(t *testing.T) {
	now := time.Unix(100, 0)
	state := Bucket{}
	limiter := TokenBucket{}
	for i := 0; i < 3; i++ {
		decision := limiter.Consume(&state, now, 3, 1, 1)
		if !decision.Allowed {
			t.Fatalf("request %d unexpectedly rejected", i+1)
		}
	}
	decision := limiter.Consume(&state, now, 3, 1, 1)
	if decision.Allowed || decision.Remaining != 0 || decision.RetryAfter != time.Second {
		t.Fatalf("unexpected exhausted decision: %+v", decision)
	}
}

func TestTokenBucketRefillsAndCapsAtCapacity(t *testing.T) {
	start := time.Unix(100, 0)
	state := Bucket{}
	limiter := TokenBucket{}
	limiter.Consume(&state, start, 2, 1, 2)
	decision := limiter.Consume(&state, start.Add(10*time.Second), 2, 1, 1)
	if !decision.Allowed || decision.Remaining != 1 {
		t.Fatalf("expected full refill and one token remaining, got %+v", decision)
	}
}

func TestSlidingWindowWeightsPreviousWindow(t *testing.T) {
	limiter := SlidingWindowCounter{}
	state := SlidingWindowState{}
	start := time.Unix(100, 0)
	first := limiter.Consume(&state, start, 10, 10, 10)
	if !first.Allowed {
		t.Fatalf("initial window should admit its limit: %+v", first)
	}
	blocked := limiter.Consume(&state, start.Add(10*time.Second), 10, 10, 1)
	if blocked.Allowed || blocked.RetryAfter != time.Second {
		t.Fatalf("full previous window should decay after one second: %+v", blocked)
	}
	weighted := limiter.Consume(&state, start.Add(15*time.Second), 10, 10, 5)
	if !weighted.Allowed || weighted.Remaining != 0 {
		t.Fatalf("half of the previous window should be weighted: %+v", weighted)
	}
}

func BenchmarkTokenBucketConsume(b *testing.B) {
	limiter := TokenBucket{}
	state := Bucket{}
	now := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		limiter.Consume(&state, now, 100, 10, 1)
	}
}
