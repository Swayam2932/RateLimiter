package algorithm

import "time"

// Bucket is the state persisted by a storage adapter for one rate-limit key.
type Bucket struct {
	Tokens  float64
	Updated time.Time
	Expires time.Time
}

// Decision contains the result of consuming tokens from a bucket.
type Decision struct {
	Allowed    bool
	Remaining  int64
	Limit      int64
	ResetAt    time.Time
	RetryAfter time.Duration
}

// TokenBucket applies a lazily-refilled token bucket to one state snapshot.
type TokenBucket struct{}

func (TokenBucket) Consume(state *Bucket, now time.Time, capacity int64, refillPerSecond float64, cost int64) Decision {
	if state.Updated.IsZero() {
		state.Tokens = float64(capacity)
		state.Updated = now
	}
	if now.After(state.Updated) {
		state.Tokens += now.Sub(state.Updated).Seconds() * refillPerSecond
		if state.Tokens > float64(capacity) {
			state.Tokens = float64(capacity)
		}
		state.Updated = now
	}
	state.Expires = now.Add(time.Duration(float64(capacity)/refillPerSecond*float64(time.Second)) + time.Minute)

	allowed := state.Tokens >= float64(cost)
	if allowed {
		state.Tokens -= float64(cost)
	}
	remaining := int64(state.Tokens)
	if remaining < 0 {
		remaining = 0
	}
	// Reset indicates when the bucket is expected to be full, matching the
	// conventional X-RateLimit-Reset meaning for this token-bucket policy.
	resetAt := now.Add(time.Duration((float64(capacity) - state.Tokens) / refillPerSecond * float64(time.Second)))
	decision := Decision{Allowed: allowed, Remaining: remaining, Limit: capacity, ResetAt: resetAt}
	if !allowed {
		decision.RetryAfter = time.Duration((float64(cost) - state.Tokens) / refillPerSecond * float64(time.Second))
	}
	return decision
}
