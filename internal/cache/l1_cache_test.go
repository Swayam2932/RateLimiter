package cache

import (
	"testing"
	"time"

	"github.com/example/distributed-rate-limiter/internal/algorithm"
)

func TestDenialCacheExpiresAndDoesNotCacheAllows(t *testing.T) {
	cache := NewDenialCache(100*time.Millisecond, 2)
	now := time.Unix(100, 0)
	allowed := algorithm.Decision{Allowed: true}
	cache.Set("allowed", allowed, now)
	if _, ok := cache.Get("allowed", now); ok {
		t.Fatal("allowed decisions must not be cached")
	}
	denied := algorithm.Decision{Allowed: false, ResetAt: now.Add(time.Second)}
	cache.Set("denied", denied, now)
	got, ok := cache.Get("denied", now.Add(50*time.Millisecond))
	if !ok || got.RetryAfter != 950*time.Millisecond {
		t.Fatalf("cached decision=%+v ok=%v", got, ok)
	}
	if _, ok := cache.Get("denied", now.Add(101*time.Millisecond)); ok {
		t.Fatal("expired denial should miss")
	}
}
