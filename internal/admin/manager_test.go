package admin

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/engine"
	"github.com/example/distributed-rate-limiter/internal/storage/memory"
)

type fakeStore struct {
	mu    sync.Mutex
	rules map[string]config.Rule
}

func newFakeStore() *fakeStore { return &fakeStore{rules: make(map[string]config.Rule)} }

func (s *fakeStore) List(context.Context) ([]config.Rule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rules := make([]config.Rule, 0, len(s.rules))
	for _, rule := range s.rules {
		rules = append(rules, rule)
	}
	return rules, nil
}

func (s *fakeStore) Save(_ context.Context, rule config.Rule) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rules[rule.ID] = rule
	return nil
}

func (s *fakeStore) Delete(_ context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.rules[id]; !ok {
		return false, nil
	}
	delete(s.rules, id)
	return true, nil
}

func TestManagerCreateReloadsEngineAndUpdateTakesEffect(t *testing.T) {
	store := newFakeStore()
	limiter, err := engine.New(memory.New(), nil)
	if err != nil {
		t.Fatal(err)
	}
	manager, err := NewManager(store, limiter)
	if err != nil {
		t.Fatal(err)
	}
	rule := config.Rule{ID: "tiny", Name: "Tiny", Endpoint: "*", Limit: 1, WindowSeconds: 60, Enabled: true}
	created, err := manager.Create(context.Background(), rule)
	if err != nil || created.Algorithm != "TOKEN_BUCKET" {
		t.Fatalf("Create() = %+v, %v", created, err)
	}
	first, err := limiter.Check(context.Background(), engine.Request{ClientID: "u", Endpoint: "/x"})
	if err != nil || !first.Allowed {
		t.Fatalf("expected first request allowed: %+v %v", first, err)
	}
	second, err := limiter.Check(context.Background(), engine.Request{ClientID: "u", Endpoint: "/x"})
	if err != nil || second.Allowed {
		t.Fatalf("expected rule to apply immediately: %+v %v", second, err)
	}
	rule.Enabled = false
	if _, err := manager.Update(context.Background(), rule.ID, rule); err != nil {
		t.Fatal(err)
	}
	third, err := limiter.Check(context.Background(), engine.Request{ClientID: "u", Endpoint: "/x"})
	if err != nil || !third.Allowed || third.Limit != -1 {
		t.Fatalf("disabled rule did not take effect: %+v %v", third, err)
	}
}

func TestManagerUpdateRequiresExistingRule(t *testing.T) {
	limiter, _ := engine.New(memory.New(), nil)
	manager, _ := NewManager(newFakeStore(), limiter)
	_, err := manager.Update(context.Background(), "missing", config.Rule{ID: "missing"})
	if err == nil {
		t.Fatal("expected missing rule error")
	}
	if got := fmt.Sprint(err); got != `rule "missing" not found` {
		t.Fatalf("unexpected error %q", got)
	}
}

func TestHotReloadPicksUpRulesWrittenByAnotherInstance(t *testing.T) {
	store := newFakeStore()
	limiter, _ := engine.New(memory.New(), nil)
	manager, _ := NewManager(store, limiter)
	if err := store.Save(context.Background(), config.Rule{ID: "external", Name: "External", Endpoint: "/external", Limit: 1, WindowSeconds: 60, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go manager.RunHotReload(ctx, 5*time.Millisecond, nil)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		result, err := limiter.Check(context.Background(), engine.Request{ClientID: "u", Endpoint: "/external"})
		if err == nil && result.RuleID == "external" {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("hot reload did not apply the external rule within one second")
}
