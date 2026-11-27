package quota

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"
)

// Values describes a runtime quota override. Providers can be backed by an
// adaptive policy service, a regional coordinator, or a local test fixture.
type Values struct {
	Limit           int64
	BurstCapacity   int64
	RefillPerSecond float64
}

// Provider is the integration point for dynamic and region-specific quotas.
// Return found=false to keep the rule's configured quota.
type Provider interface {
	Get(context.Context, string, string) (Values, bool, error)
}

type override struct {
	values  Values
	expires time.Time
}

// Overrides provides expiring local overrides for applications that want to
// adapt quotas without coupling the limiter to a specific model or control API.
type Overrides struct {
	mu    sync.RWMutex
	items map[string]override
	now   func() time.Time
}

func NewOverrides() *Overrides {
	return &Overrides{items: make(map[string]override), now: time.Now}
}

func (o *Overrides) Set(ruleID, clientID string, values Values, ttl time.Duration) error {
	if ruleID == "" || values.Limit <= 0 || values.BurstCapacity <= 0 || values.RefillPerSecond <= 0 || math.IsNaN(values.RefillPerSecond) || math.IsInf(values.RefillPerSecond, 0) || ttl <= 0 {
		return fmt.Errorf("rule ID, positive quota values, and positive TTL are required")
	}
	if values.BurstCapacity > values.Limit {
		return fmt.Errorf("burst capacity cannot exceed dynamic limit")
	}
	key := overrideKey(ruleID, clientID)
	o.mu.Lock()
	o.items[key] = override{values: values, expires: o.now().Add(ttl)}
	o.mu.Unlock()
	return nil
}

func (o *Overrides) Get(ctx context.Context, ruleID, clientID string) (Values, bool, error) {
	if err := ctx.Err(); err != nil {
		return Values{}, false, err
	}
	now := o.now()
	key := overrideKey(ruleID, clientID)
	selectedKey := key
	o.mu.RLock()
	item, ok := o.items[key]
	if !ok && clientID != "" {
		selectedKey = overrideKey(ruleID, "")
		item, ok = o.items[selectedKey]
	}
	o.mu.RUnlock()
	if !ok || !now.Before(item.expires) {
		if ok {
			o.mu.Lock()
			delete(o.items, selectedKey)
			o.mu.Unlock()
		}
		return Values{}, false, nil
	}
	return item.values, true, nil
}

func overrideKey(ruleID, clientID string) string { return ruleID + "\x00" + clientID }
