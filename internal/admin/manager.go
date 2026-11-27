package admin

import (
	"context"
	"fmt"
	"time"

	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/engine"
)

type RuleStore interface {
	List(context.Context) ([]config.Rule, error)
	Save(context.Context, config.Rule) error
	Delete(context.Context, string) (bool, error)
}

type Manager struct {
	store  RuleStore
	engine *engine.Engine
}

func NewManager(store RuleStore, limiter *engine.Engine) (*Manager, error) {
	if store == nil || limiter == nil {
		return nil, fmt.Errorf("rule store and rate limiter are required")
	}
	return &Manager{store: store, engine: limiter}, nil
}

func (m *Manager) Reload(ctx context.Context) error {
	rules, err := m.store.List(ctx)
	if err != nil {
		return err
	}
	return m.engine.ReplaceRules(rules)
}

func (m *Manager) RunHotReload(ctx context.Context, interval time.Duration, report func(error)) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := m.Reload(ctx); err != nil && report != nil {
				report(err)
			}
		}
	}
}

func (m *Manager) List(ctx context.Context) ([]config.Rule, error) {
	return m.store.List(ctx)
}

func (m *Manager) Create(ctx context.Context, rule config.Rule) (config.Rule, error) {
	rules, err := m.store.List(ctx)
	if err != nil {
		return config.Rule{}, err
	}
	for _, existing := range rules {
		if existing.ID == rule.ID {
			return config.Rule{}, fmt.Errorf("rule %q already exists", rule.ID)
		}
	}
	validated := []config.Rule{rule}
	if err := config.ValidateRules(validated); err != nil {
		return config.Rule{}, err
	}
	rule = validated[0]
	if err := m.store.Save(ctx, rule); err != nil {
		return config.Rule{}, err
	}
	if err := m.Reload(ctx); err != nil {
		return config.Rule{}, err
	}
	return rule, nil
}

func (m *Manager) Update(ctx context.Context, id string, rule config.Rule) (config.Rule, error) {
	rules, err := m.store.List(ctx)
	if err != nil {
		return config.Rule{}, err
	}
	found := false
	for _, existing := range rules {
		if existing.ID == id {
			found = true
			break
		}
	}
	if !found {
		return config.Rule{}, fmt.Errorf("rule %q not found", id)
	}
	if rule.ID != id {
		return config.Rule{}, fmt.Errorf("rule ID in body must match path ID")
	}
	validated := []config.Rule{rule}
	if err := config.ValidateRules(validated); err != nil {
		return config.Rule{}, err
	}
	rule = validated[0]
	if err := m.store.Save(ctx, rule); err != nil {
		return config.Rule{}, err
	}
	if err := m.Reload(ctx); err != nil {
		return config.Rule{}, err
	}
	return rule, nil
}

func (m *Manager) Delete(ctx context.Context, id string) (bool, error) {
	deleted, err := m.store.Delete(ctx, id)
	if err != nil || !deleted {
		return deleted, err
	}
	return true, m.Reload(ctx)
}

func (m *Manager) Usage(clientID string) []engine.Usage { return m.engine.UsageFor(clientID) }
