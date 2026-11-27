package algorithm

import (
	"math"
	"time"
)

type SlidingWindowState struct {
	WindowIndex   int64
	CurrentCount  int64
	PreviousCount int64
}

// SlidingWindowCounter approximates a rolling window by weighting the previous
// fixed window according to how much of the current window has elapsed.
type SlidingWindowCounter struct{}

func (SlidingWindowCounter) Consume(state *SlidingWindowState, now time.Time, limit, windowSeconds, cost int64) Decision {
	nowMS := now.UnixMilli()
	windowMS := windowSeconds * 1000
	index := nowMS / windowMS
	windowStart := index * windowMS
	if state.WindowIndex == 0 {
		state.WindowIndex = index
	} else if index > state.WindowIndex {
		if index == state.WindowIndex+1 {
			state.PreviousCount = state.CurrentCount
		} else {
			state.PreviousCount = 0
		}
		state.CurrentCount = 0
		state.WindowIndex = index
	}

	elapsedFraction := float64(nowMS-windowStart) / float64(windowMS)
	weighted := float64(state.PreviousCount)*(1-elapsedFraction) + float64(state.CurrentCount)
	allowed := weighted+float64(cost) <= float64(limit)
	used := weighted
	if allowed {
		state.CurrentCount += cost
		used += float64(cost)
	}
	remaining := int64(float64(limit) - used)
	if remaining < 0 {
		remaining = 0
	}
	resetAt := time.UnixMilli(windowStart + windowMS)
	decision := Decision{Allowed: allowed, Remaining: remaining, Limit: limit, ResetAt: resetAt}
	if !allowed {
		elapsedMS := nowMS - windowStart
		boundaryWait := windowMS - elapsedMS
		waitMS := boundaryWait
		if state.PreviousCount > 0 {
			currentWait := int64(math.Ceil((weighted + float64(cost) - float64(limit)) / float64(state.PreviousCount) * float64(windowMS)))
			if currentWait <= boundaryWait {
				waitMS = currentWait
			} else if state.CurrentCount > 0 && state.CurrentCount+cost > limit {
				extra := int64(math.Ceil(float64(state.CurrentCount+cost-limit) / float64(state.CurrentCount) * float64(windowMS)))
				waitMS += extra
			}
		} else if state.CurrentCount > 0 && state.CurrentCount+cost > limit {
			extra := int64(math.Ceil(float64(state.CurrentCount+cost-limit) / float64(state.CurrentCount) * float64(windowMS)))
			waitMS += extra
		}
		if waitMS < 1 {
			waitMS = 1
		}
		decision.RetryAfter = time.Duration(waitMS) * time.Millisecond
		decision.ResetAt = now.Add(decision.RetryAfter)
	}
	return decision
}
