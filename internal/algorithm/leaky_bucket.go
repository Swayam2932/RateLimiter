package algorithm

import "time"

// LeakyBucketState stores the current queued work and the last leak timestamp.
type LeakyBucketState struct {
	Level   float64
	Updated time.Time
	Expires time.Time
}

// LeakyBucket smooths bursts by admitting work into a bounded queue that drains
// at a fixed rate. Capacity is the maximum queued work; leakPerSecond is the
// processing rate.
type LeakyBucket struct{}

func (LeakyBucket) Consume(state *LeakyBucketState, now time.Time, capacity int64, leakPerSecond float64, cost int64) Decision {
	if state.Updated.IsZero() {
		state.Updated = now
	}
	if now.After(state.Updated) {
		state.Level -= now.Sub(state.Updated).Seconds() * leakPerSecond
		if state.Level < 0 {
			state.Level = 0
		}
		state.Updated = now
	}
	state.Expires = now.Add(time.Duration(float64(capacity)/leakPerSecond*float64(time.Second)) + time.Minute)

	allowed := state.Level+float64(cost) <= float64(capacity)
	if allowed {
		state.Level += float64(cost)
	}
	remaining := int64(float64(capacity) - state.Level)
	if remaining < 0 {
		remaining = 0
	}
	resetAt := now.Add(time.Duration(state.Level / leakPerSecond * float64(time.Second)))
	decision := Decision{Allowed: allowed, Remaining: remaining, Limit: capacity, ResetAt: resetAt}
	if !allowed {
		wait := state.Level + float64(cost) - float64(capacity)
		decision.RetryAfter = time.Duration(wait / leakPerSecond * float64(time.Second))
	}
	return decision
}
