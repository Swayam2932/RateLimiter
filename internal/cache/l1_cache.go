package cache

import (
	"sync"
	"time"

	"github.com/example/distributed-rate-limiter/internal/algorithm"
)

type cacheEntry struct {
	decision  algorithm.Decision
	expiresAt time.Time
}

// DenialCache keeps short-lived negative decisions in the process. It never
// caches allowed decisions, so it can reduce hot rejected-key load without
// spending shared quota locally.
type DenialCache struct {
	mu      sync.Mutex
	entries map[string]cacheEntry
	ttl     time.Duration
	maxSize int
}

func NewDenialCache(ttl time.Duration, maxSize int) *DenialCache {
	if ttl < 0 {
		ttl = 0
	}
	if maxSize <= 0 {
		maxSize = 10000
	}
	return &DenialCache{entries: make(map[string]cacheEntry), ttl: ttl, maxSize: maxSize}
}

func (c *DenialCache) Get(key string, now time.Time) (algorithm.Decision, bool) {
	if c == nil || c.ttl == 0 {
		return algorithm.Decision{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok {
		return algorithm.Decision{}, false
	}
	if !now.Before(entry.expiresAt) || (!entry.decision.ResetAt.IsZero() && !now.Before(entry.decision.ResetAt)) {
		delete(c.entries, key)
		return algorithm.Decision{}, false
	}
	entry.decision.RetryAfter = entry.decision.ResetAt.Sub(now)
	if entry.decision.RetryAfter < 0 {
		entry.decision.RetryAfter = 0
	}
	return entry.decision, true
}

func (c *DenialCache) Set(key string, decision algorithm.Decision, now time.Time) {
	if c == nil || c.ttl == 0 || decision.Allowed {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for existingKey, entry := range c.entries {
		if !now.Before(entry.expiresAt) || (!entry.decision.ResetAt.IsZero() && !now.Before(entry.decision.ResetAt)) {
			delete(c.entries, existingKey)
		}
	}
	if len(c.entries) >= c.maxSize {
		for existingKey := range c.entries {
			delete(c.entries, existingKey)
			break
		}
	}
	c.entries[key] = cacheEntry{decision: decision, expiresAt: now.Add(c.ttl)}
}
