package config

import (
	"fmt"
	"math"
	"os"
	"path"
	"strings"

	"gopkg.in/yaml.v3"
)

type Rule struct {
	ID              string           `yaml:"id" json:"id"`
	Name            string           `yaml:"name" json:"name"`
	KeyType         string           `yaml:"key_type" json:"key_type"`
	Endpoint        string           `yaml:"endpoint" json:"endpoint"`
	Algorithm       string           `yaml:"algorithm" json:"algorithm"`
	FailureStrategy string           `yaml:"failure_strategy" json:"failure_strategy"`
	ShardCount      int              `yaml:"shard_count" json:"shard_count"`
	Limit           int64            `yaml:"limit" json:"limit"`
	WindowSeconds   int64            `yaml:"window_seconds" json:"window_seconds"`
	BurstCapacity   int64            `yaml:"burst_capacity" json:"burst_capacity"`
	RefillRate      float64          `yaml:"refill_rate" json:"refill_rate"`
	EndpointCosts   map[string]int64 `yaml:"endpoint_costs,omitempty" json:"endpoint_costs,omitempty"`
	Priority        int              `yaml:"priority" json:"priority"`
	Enabled         bool             `yaml:"enabled" json:"enabled"`
}

type RulesFile struct {
	Rules []Rule `yaml:"rules"`
}

func LoadRules(filename string) ([]Rule, error) {
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, fmt.Errorf("read rules: %w", err)
	}
	var file RulesFile
	if err := yaml.Unmarshal(data, &file); err != nil {
		return nil, fmt.Errorf("parse rules: %w", err)
	}
	if err := ValidateRules(file.Rules); err != nil {
		return nil, err
	}
	return file.Rules, nil
}

func ValidateRules(rules []Rule) error {
	seen := make(map[string]struct{}, len(rules))
	for i := range rules {
		rule := &rules[i]
		label := rule.ID
		if label == "" {
			label = fmt.Sprintf("rules[%d]", i)
		}
		if rule.ID == "" || rule.Name == "" || rule.Endpoint == "" {
			return fmt.Errorf("%s: id, name, and endpoint are required", label)
		}
		if _, ok := seen[rule.ID]; ok {
			return fmt.Errorf("%s: duplicate rule id", label)
		}
		seen[rule.ID] = struct{}{}
		if rule.KeyType == "" {
			rule.KeyType = "IP"
		}
		rule.KeyType = strings.ToUpper(rule.KeyType)
		if rule.KeyType != "IP" && rule.KeyType != "USER" && rule.KeyType != "API_KEY" && rule.KeyType != "CUSTOM" {
			return fmt.Errorf("%s: unsupported key_type %q", label, rule.KeyType)
		}
		if rule.Algorithm == "" {
			rule.Algorithm = "TOKEN_BUCKET"
		}
		rule.Algorithm = strings.ToUpper(rule.Algorithm)
		if rule.Algorithm != "TOKEN_BUCKET" && rule.Algorithm != "SLIDING_WINDOW" && rule.Algorithm != "LEAKY_BUCKET" {
			return fmt.Errorf("%s: unsupported algorithm %q", label, rule.Algorithm)
		}
		for endpoint, cost := range rule.EndpointCosts {
			if strings.TrimSpace(endpoint) == "" || cost <= 0 {
				return fmt.Errorf("%s: endpoint_costs must map non-empty endpoints to positive costs", label)
			}
		}
		if rule.FailureStrategy == "" {
			rule.FailureStrategy = "FAIL_CLOSED"
		}
		rule.FailureStrategy = strings.ToUpper(rule.FailureStrategy)
		if rule.FailureStrategy != "FAIL_OPEN" && rule.FailureStrategy != "FAIL_CLOSED" {
			return fmt.Errorf("%s: unsupported failure_strategy %q", label, rule.FailureStrategy)
		}
		if rule.Limit <= 0 || rule.WindowSeconds <= 0 {
			return fmt.Errorf("%s: limit and window_seconds must be positive", label)
		}
		if rule.BurstCapacity == 0 {
			rule.BurstCapacity = rule.Limit
		}
		if rule.BurstCapacity < 1 {
			return fmt.Errorf("%s: burst_capacity must be positive", label)
		}
		for endpoint, cost := range rule.EndpointCosts {
			if cost > rule.Limit || cost > rule.BurstCapacity {
				return fmt.Errorf("%s: endpoint cost for %q exceeds the rule limit or burst capacity", label, endpoint)
			}
		}
		if rule.ShardCount == 0 {
			rule.ShardCount = 1
		}
		if rule.ShardCount < 1 || int64(rule.ShardCount) > rule.Limit || int64(rule.ShardCount) > rule.BurstCapacity {
			return fmt.Errorf("%s: shard_count must be between 1 and the rule burst limit", label)
		}
		if rule.RefillRate == 0 {
			rule.RefillRate = float64(rule.Limit) / float64(rule.WindowSeconds)
		}
		if rule.RefillRate <= 0 || math.IsNaN(rule.RefillRate) || math.IsInf(rule.RefillRate, 0) {
			return fmt.Errorf("%s: refill_rate must be positive", label)
		}
		if _, err := path.Match(rule.Endpoint, "/validation"); err != nil {
			return fmt.Errorf("%s: invalid endpoint glob: %w", label, err)
		}
	}
	return nil
}
