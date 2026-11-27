package quota

import (
	"context"
	"testing"
	"time"
)

func TestOverridesUseClientValueThenRuleDefaultAndExpire(t *testing.T) {
	overrides := NewOverrides()
	now := time.Unix(100, 0)
	overrides.now = func() time.Time { return now }
	if err := overrides.Set("api", "", Values{Limit: 100, BurstCapacity: 100, RefillPerSecond: 10}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := overrides.Set("api", "vip", Values{Limit: 200, BurstCapacity: 200, RefillPerSecond: 20}, time.Minute); err != nil {
		t.Fatal(err)
	}
	got, found, err := overrides.Get(context.Background(), "api", "vip")
	if err != nil || !found || got.Limit != 200 {
		t.Fatalf("client override=%+v found=%v err=%v", got, found, err)
	}
	got, found, err = overrides.Get(context.Background(), "api", "regular")
	if err != nil || !found || got.Limit != 100 {
		t.Fatalf("rule override=%+v found=%v err=%v", got, found, err)
	}
	now = now.Add(time.Minute)
	if _, found, err := overrides.Get(context.Background(), "api", "vip"); err != nil || found {
		t.Fatalf("expired override found=%v err=%v", found, err)
	}
}
