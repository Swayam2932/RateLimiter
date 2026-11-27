package postgres

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/example/distributed-rate-limiter/internal/config"
)

func TestPostgresRuleCRUD(t *testing.T) {
	connectionString := os.Getenv("DATABASE_URL")
	if connectionString == "" {
		t.Skip("DATABASE_URL is not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store, err := Open(ctx, connectionString)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	id := fmt.Sprintf("integration-%d", time.Now().UnixNano())
	rule := config.Rule{ID: id, Name: "Integration", Endpoint: "/integration/*", Limit: 3, WindowSeconds: 60, Enabled: true}
	if err := store.Save(ctx, rule); err != nil {
		t.Fatal(err)
	}
	rules, err := store.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, got := range rules {
		if got.ID == id {
			found = true
			if got.Algorithm != "TOKEN_BUCKET" || got.KeyType != "IP" {
				t.Fatalf("stored defaults not normalized: %+v", got)
			}
		}
	}
	if !found {
		t.Fatalf("saved rule %q not found", id)
	}
	deleted, err := store.Delete(ctx, id)
	if err != nil || !deleted {
		t.Fatalf("Delete() = %v, %v", deleted, err)
	}
}
