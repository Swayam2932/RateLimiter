package algorithm

import (
	"testing"
	"time"
)

func TestLeakyBucketSmoothsBurstAndLeaksOverTime(t *testing.T) {
	start := time.Unix(100, 0)
	state := LeakyBucketState{}
	first := (LeakyBucket{}).Consume(&state, start, 5, 1, 3)
	if !first.Allowed || first.Remaining != 2 {
		t.Fatalf("first decision = %+v", first)
	}
	blocked := (LeakyBucket{}).Consume(&state, start, 5, 1, 3)
	if blocked.Allowed || blocked.RetryAfter != time.Second {
		t.Fatalf("second decision = %+v", blocked)
	}
	allowed := (LeakyBucket{}).Consume(&state, start.Add(2*time.Second), 5, 1, 3)
	if !allowed.Allowed || allowed.Remaining != 1 {
		t.Fatalf("decision after leak = %+v", allowed)
	}
}
