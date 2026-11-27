package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadRules(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "rules.yaml")
	content := "rules:\n  - id: api\n    name: API\n    endpoint: /api/*\n    limit: 10\n    window_seconds: 60\n    enabled: true\n"
	if err := os.WriteFile(filename, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	rules, err := LoadRules(filename)
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) != 1 || rules[0].ID != "api" {
		t.Fatalf("unexpected rules: %+v", rules)
	}
}

func TestValidateRulesRejectsInvalidPolicy(t *testing.T) {
	err := ValidateRules([]Rule{{ID: "bad", Name: "bad", Endpoint: "[", Limit: 1, WindowSeconds: 1}})
	if err == nil {
		t.Fatal("expected invalid endpoint pattern to fail validation")
	}
}

func TestValidateRulesRejectsEndpointCostLargerThanCapacity(t *testing.T) {
	err := ValidateRules([]Rule{{
		ID: "export", Name: "Export", Endpoint: "*", Limit: 5, WindowSeconds: 60,
		EndpointCosts: map[string]int64{"/export": 6},
	}})
	if err == nil {
		t.Fatal("expected endpoint cost larger than capacity to fail validation")
	}
}

func TestPhase7ExampleRulesLoad(t *testing.T) {
	filename := filepath.Join("..", "..", "configs", "rules.phase7.yaml")
	rules, err := LoadRules(filename)
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) != 4 || rules[0].EndpointCosts["/export"] != 10 {
		t.Fatalf("unexpected phase 7 rules: %+v", rules)
	}
}
