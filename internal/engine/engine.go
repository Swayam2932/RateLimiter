package engine

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/example/distributed-rate-limiter/internal/algorithm"
	"github.com/example/distributed-rate-limiter/internal/cache"
	"github.com/example/distributed-rate-limiter/internal/config"
	"github.com/example/distributed-rate-limiter/internal/metrics"
	"github.com/example/distributed-rate-limiter/internal/quota"
	"github.com/example/distributed-rate-limiter/internal/storage"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

type Request struct {
	ClientID  string
	Endpoint  string
	Cost      int64
	RequestID string
}

type Result struct {
	algorithm.Decision
	RuleID     string
	RuleName   string
	Algorithm  string
	Degraded   bool
	ClientType string
	cached     bool
}

type BackendError struct{ Err error }

func (e *BackendError) Error() string { return "rate limit storage unavailable: " + e.Err.Error() }
func (e *BackendError) Unwrap() error { return e.Err }

type Usage struct {
	ClientID    string    `json:"client_id"`
	Endpoint    string    `json:"endpoint"`
	RuleID      string    `json:"rule_id"`
	Allowed     bool      `json:"allowed"`
	Remaining   int64     `json:"remaining"`
	Limit       int64     `json:"limit"`
	ResetAt     time.Time `json:"reset_at"`
	LastChecked time.Time `json:"last_checked"`
}

type Engine struct {
	storage storage.Adapter
	clock   func() time.Time
	shardID int
	backend string
	metrics *metrics.Metrics
	quotas  quota.Provider
	rulesMu sync.RWMutex
	rules   []config.Rule
	usageMu sync.RWMutex
	usage   map[string]Usage
	denials *cache.DenialCache
}

func New(adapter storage.Adapter, rules []config.Rule) (*Engine, error) {
	return NewWithShardID(adapter, rules, 0)
}

func NewWithShardID(adapter storage.Adapter, rules []config.Rule, shardID int) (*Engine, error) {
	if adapter == nil {
		return nil, fmt.Errorf("storage adapter is required")
	}
	if shardID < 0 {
		return nil, fmt.Errorf("shard ID cannot be negative")
	}
	backend := "memory"
	if named, ok := adapter.(storage.BackendNamer); ok {
		backend = named.BackendName()
	}
	e := &Engine{storage: adapter, clock: time.Now, shardID: shardID, backend: backend, usage: make(map[string]Usage), denials: cache.NewDenialCache(250*time.Millisecond, 10000)}
	if err := e.ReplaceRules(rules); err != nil {
		return nil, err
	}
	return e, nil
}

func (e *Engine) SetDenialCache(denials *cache.DenialCache) { e.denials = denials }
func (e *Engine) SetMetrics(m *metrics.Metrics) {
	e.metrics = m
	if m == nil {
		return
	}
	e.rulesMu.RLock()
	active := 0
	for _, rule := range e.rules {
		if rule.Enabled {
			active++
		}
	}
	e.rulesMu.RUnlock()
	m.SetActiveRules(active)
}

// SetQuotaProvider attaches an optional runtime source for adaptive or
// region-specific quota values. A nil provider keeps all configured quotas.
func (e *Engine) SetQuotaProvider(provider quota.Provider) { e.quotas = provider }

func (e *Engine) quotaFor(ctx context.Context, rule config.Rule, clientID string) (config.Rule, error) {
	if e.quotas == nil {
		return rule, nil
	}
	values, found, err := e.quotas.Get(ctx, rule.ID, clientID)
	if err != nil || !found {
		return rule, err
	}
	if values.Limit <= 0 || values.BurstCapacity <= 0 || values.BurstCapacity > values.Limit || values.RefillPerSecond <= 0 || math.IsNaN(values.RefillPerSecond) || math.IsInf(values.RefillPerSecond, 0) {
		return config.Rule{}, fmt.Errorf("quota provider returned invalid values for rule %s", rule.ID)
	}
	rule.Limit = values.Limit
	rule.BurstCapacity = values.BurstCapacity
	rule.RefillRate = values.RefillPerSecond
	return rule, nil
}

func (e *Engine) Ready(ctx context.Context) error {
	if health, ok := e.storage.(storage.HealthChecker); ok {
		return health.Ping(ctx)
	}
	return nil
}

func (e *Engine) ReplaceRules(rules []config.Rule) error {
	ordered := append([]config.Rule(nil), rules...)
	if err := config.ValidateRules(ordered); err != nil {
		return err
	}
	for _, rule := range ordered {
		if rule.ShardCount > 1 && e.shardID >= rule.ShardCount {
			return fmt.Errorf("shard ID %d is outside configured shard_count %d for rule %s", e.shardID, rule.ShardCount, rule.ID)
		}
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Priority != ordered[j].Priority {
			return ordered[i].Priority > ordered[j].Priority
		}
		return patternSpecificity(ordered[i].Endpoint) > patternSpecificity(ordered[j].Endpoint)
	})
	e.rulesMu.Lock()
	e.rules = ordered
	e.rulesMu.Unlock()
	if e.metrics != nil {
		active := 0
		for _, rule := range ordered {
			if rule.Enabled {
				active++
			}
		}
		e.metrics.SetActiveRules(active)
	}
	return nil
}

func patternSpecificity(pattern string) int {
	score := 0
	for _, char := range pattern {
		if char != '*' && char != '?' && char != '[' && char != ']' {
			score++
		}
	}
	return score
}

func (e *Engine) Check(ctx context.Context, req Request) (Result, error) {
	start := time.Now()
	ctx, span := otel.Tracer("distributed-rate-limiter/engine").Start(ctx, "ratelimit.check")
	defer span.End()
	result, err := e.check(ctx, req)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		if _, ok := err.(*BackendError); ok {
			e.recordBackendError(err)
		}
		return result, err
	}
	span.SetAttributes(attribute.String("ratelimit.rule_id", result.RuleID), attribute.String("ratelimit.algorithm", result.Algorithm), attribute.Bool("ratelimit.allowed", result.Allowed))
	backend := e.backend
	if result.cached {
		backend = "l1_cache"
	}
	e.recordObservation(req, result, backend, time.Since(start))
	return result, nil
}

func (e *Engine) check(ctx context.Context, req Request) (Result, error) {
	if strings.TrimSpace(req.ClientID) == "" || strings.TrimSpace(req.Endpoint) == "" {
		return Result{}, fmt.Errorf("client_id and endpoint are required")
	}
	if req.Cost <= 0 {
		req.Cost = 1
	}
	e.rulesMu.RLock()
	rules := append([]config.Rule(nil), e.rules...)
	e.rulesMu.RUnlock()
	for _, rule := range rules {
		if !rule.Enabled {
			continue
		}
		matches := rule.Endpoint == "*"
		var err error
		if !matches {
			matches, err = path.Match(rule.Endpoint, req.Endpoint)
		}
		if err != nil {
			return Result{}, fmt.Errorf("match rule %s: %w", rule.ID, err)
		}
		if !matches {
			continue
		}
		rule, err = e.quotaFor(ctx, rule, req.ClientID)
		if err != nil {
			return Result{}, fmt.Errorf("resolve quota for rule %s: %w", rule.ID, err)
		}
		if endpointCost, ok := rule.EndpointCosts[req.Endpoint]; ok {
			req.Cost = endpointCost
		}
		key := strings.Join([]string{"rl", strings.ToLower(rule.KeyType), rule.ID, req.ClientID, req.Endpoint}, ":")
		if rule.ShardCount > 1 {
			key += fmt.Sprintf(":shard:%d", e.shardID)
		}
		now := e.clock()
		algorithmName := strings.ToUpper(rule.Algorithm)
		cacheKey := key + ":cost:" + strconv.FormatInt(req.Cost, 10)
		if cached, ok := e.denials.Get(cacheKey, now); ok {
			result := Result{Decision: cached, RuleID: rule.ID, RuleName: rule.Name, Algorithm: algorithmName, ClientType: rule.KeyType, cached: true}
			e.recordUsage(req, result, now)
			return result, nil
		}
		var decision algorithm.Decision
		switch algorithmName {
		case "SLIDING_WINDOW":
			shardLimit := shardQuota(rule.Limit, rule.ShardCount, e.shardID)
			if req.Cost > shardLimit {
				return Result{}, fmt.Errorf("cost cannot exceed the rule limit")
			}
			decision, err = e.storage.CheckSlidingWindow(ctx, key, now, shardLimit, rule.WindowSeconds, req.Cost)
		case "LEAKY_BUCKET":
			capacity := rule.BurstCapacity
			leakRate := rule.RefillRate
			if capacity <= 0 {
				capacity = rule.Limit
			}
			if leakRate <= 0 {
				leakRate = float64(rule.Limit) / float64(rule.WindowSeconds)
			}
			if rule.ShardCount > 1 {
				originalCapacity := capacity
				capacity = shardQuota(capacity, rule.ShardCount, e.shardID)
				leakRate *= float64(capacity) / float64(originalCapacity)
			}
			if req.Cost > capacity {
				return Result{}, fmt.Errorf("cost cannot exceed the rule burst capacity")
			}
			decision, err = e.storage.CheckLeakyBucket(ctx, key+":leaky", now, capacity, leakRate, req.Cost)
		default:
			capacity := rule.BurstCapacity
			refill := rule.RefillRate
			if capacity <= 0 {
				capacity = rule.Limit
			}
			if refill <= 0 {
				refill = float64(rule.Limit) / float64(rule.WindowSeconds)
			}
			if rule.ShardCount > 1 {
				originalCapacity := capacity
				capacity = shardQuota(capacity, rule.ShardCount, e.shardID)
				refill *= float64(capacity) / float64(originalCapacity)
			}
			if req.Cost > capacity {
				return Result{}, fmt.Errorf("cost cannot exceed the rule burst capacity")
			}
			decision, err = e.storage.CheckTokenBucket(ctx, key, now, capacity, refill, req.Cost)
		}
		if err != nil {
			if rule.FailureStrategy == "FAIL_OPEN" {
				result := Result{
					Decision: algorithm.Decision{Allowed: true, Remaining: -1, Limit: rule.Limit, ResetAt: now},
					RuleID:   rule.ID, RuleName: rule.Name, Algorithm: algorithmName, Degraded: true, ClientType: rule.KeyType,
				}
				e.recordUsage(req, result, now)
				return result, nil
			}
			return Result{}, &BackendError{Err: err}
		}
		result := Result{Decision: decision, RuleID: rule.ID, RuleName: rule.Name, Algorithm: algorithmName, ClientType: rule.KeyType}
		if !decision.Allowed {
			e.denials.Set(cacheKey, decision, now)
		}
		e.recordUsage(req, result, now)
		return result, nil
	}
	// No matching rule means the request is unrestricted.
	return Result{Decision: algorithm.Decision{Allowed: true, Remaining: -1, Limit: -1}, Algorithm: "NONE"}, nil
}

func (e *Engine) CheckBatch(ctx context.Context, requests []Request) ([]Result, error) {
	start := time.Now()
	ctx, span := otel.Tracer("distributed-rate-limiter/engine").Start(ctx, "ratelimit.check_batch")
	defer span.End()
	results, err := e.checkBatch(ctx, requests)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		if _, ok := err.(*BackendError); ok {
			e.recordBackendError(err)
		}
		return nil, err
	}
	perDecision := time.Since(start) / time.Duration(len(results))
	for i, result := range results {
		backend := e.backend
		if result.cached {
			backend = "l1_cache"
		}
		e.recordObservation(requests[i], result, backend, perDecision)
	}
	span.SetAttributes(attribute.Int("ratelimit.batch_size", len(results)))
	return results, nil
}

func (e *Engine) checkBatch(ctx context.Context, requests []Request) ([]Result, error) {
	if len(requests) == 0 || len(requests) > 1000 {
		return nil, fmt.Errorf("batch must contain between 1 and 1000 requests")
	}
	batchAdapter, ok := e.storage.(storage.BatchAdapter)
	if !ok {
		return e.checkBatchSequential(ctx, requests)
	}
	e.rulesMu.RLock()
	rules := append([]config.Rule(nil), e.rules...)
	e.rulesMu.RUnlock()
	results := make([]Result, len(requests))
	type pending struct {
		index int
		req   Request
		rule  config.Rule
		now   time.Time
		key   string
	}
	items := make([]pending, 0, len(requests))
	checks := make([]storage.TokenBucketCheck, 0, len(requests))
	for i, req := range requests {
		if strings.TrimSpace(req.ClientID) == "" || strings.TrimSpace(req.Endpoint) == "" {
			return nil, fmt.Errorf("client_id and endpoint are required")
		}
		if req.Cost <= 0 {
			req.Cost = 1
		}
		rule, found, err := matchRule(rules, req.Endpoint)
		if err != nil {
			return nil, err
		}
		if !found || strings.ToUpper(rule.Algorithm) != "TOKEN_BUCKET" {
			return e.checkBatchSequential(ctx, requests)
		}
		rule, err = e.quotaFor(ctx, rule, req.ClientID)
		if err != nil {
			return nil, fmt.Errorf("resolve quota for rule %s: %w", rule.ID, err)
		}
		if endpointCost, ok := rule.EndpointCosts[req.Endpoint]; ok {
			req.Cost = endpointCost
		}
		capacity := rule.BurstCapacity
		refill := rule.RefillRate
		if capacity <= 0 {
			capacity = rule.Limit
		}
		if refill <= 0 {
			refill = float64(rule.Limit) / float64(rule.WindowSeconds)
		}
		if rule.ShardCount > 1 {
			originalCapacity := capacity
			capacity = shardQuota(capacity, rule.ShardCount, e.shardID)
			refill *= float64(capacity) / float64(originalCapacity)
		}
		if req.Cost > capacity {
			return nil, fmt.Errorf("cost cannot exceed the rule burst capacity")
		}
		key := strings.Join([]string{"rl", strings.ToLower(rule.KeyType), rule.ID, req.ClientID, req.Endpoint}, ":")
		if rule.ShardCount > 1 {
			key += fmt.Sprintf(":shard:%d", e.shardID)
		}
		now := e.clock()
		cacheKey := key + ":cost:" + strconv.FormatInt(req.Cost, 10)
		if decision, ok := e.denials.Get(cacheKey, now); ok {
			results[i] = Result{Decision: decision, RuleID: rule.ID, RuleName: rule.Name, Algorithm: rule.Algorithm, ClientType: rule.KeyType, cached: true}
			e.recordUsage(req, results[i], now)
			continue
		}
		items = append(items, pending{index: i, req: req, rule: rule, now: now, key: cacheKey})
		checks = append(checks, storage.TokenBucketCheck{Key: key, Now: now, Capacity: capacity, RefillPerSecond: refill, Cost: req.Cost})
	}
	if len(checks) == 0 {
		return results, nil
	}
	decisions, err := batchAdapter.CheckTokenBucketBatch(ctx, checks)
	if err != nil {
		for _, item := range items {
			if item.rule.FailureStrategy != "FAIL_OPEN" {
				return nil, &BackendError{Err: err}
			}
			results[item.index] = Result{
				Decision: algorithm.Decision{Allowed: true, Remaining: -1, Limit: item.rule.Limit, ResetAt: item.now},
				RuleID:   item.rule.ID, RuleName: item.rule.Name, Algorithm: item.rule.Algorithm, Degraded: true, ClientType: item.rule.KeyType,
			}
			e.recordUsage(item.req, results[item.index], item.now)
		}
		return results, nil
	}
	if len(decisions) != len(items) {
		return nil, &BackendError{Err: fmt.Errorf("batch adapter returned %d decisions for %d checks", len(decisions), len(items))}
	}
	for i, item := range items {
		decision := decisions[i]
		result := Result{Decision: decision, RuleID: item.rule.ID, RuleName: item.rule.Name, Algorithm: item.rule.Algorithm, ClientType: item.rule.KeyType}
		results[item.index] = result
		if !decision.Allowed {
			e.denials.Set(item.key, decision, item.now)
		}
		e.recordUsage(item.req, result, item.now)
	}
	return results, nil
}

func (e *Engine) checkBatchSequential(ctx context.Context, requests []Request) ([]Result, error) {
	results := make([]Result, 0, len(requests))
	for _, req := range requests {
		result, err := e.check(ctx, req)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	return results, nil
}

func (e *Engine) recordObservation(req Request, result Result, backend string, elapsed time.Duration) {
	if e.metrics != nil {
		e.metrics.RecordDecision(result.Allowed, result.Algorithm, result.RuleName, result.ClientType, backend, elapsed)
	}
	slog.Info("rate_limit_decision",
		"request_id", req.RequestID,
		"client_id", req.ClientID,
		"endpoint", req.Endpoint,
		"rule_id", result.RuleID,
		"algorithm", result.Algorithm,
		"allowed", result.Allowed,
		"remaining", result.Remaining,
		"limit", result.Limit,
		"latency_ms", float64(elapsed.Microseconds())/1000,
		"degraded", result.Degraded,
	)
}

func (e *Engine) recordBackendError(err error) {
	if e.metrics != nil {
		errorType := "backend_error"
		if strings.Contains(strings.ToLower(err.Error()), "circuit breaker") {
			errorType = "circuit_open"
		}
		e.metrics.RecordRedisError("check", errorType)
	}
	slog.Error("rate_limit_backend_error", "error", err)
}

func matchRule(rules []config.Rule, endpoint string) (config.Rule, bool, error) {
	for _, rule := range rules {
		if !rule.Enabled {
			continue
		}
		matches := rule.Endpoint == "*"
		var err error
		if !matches {
			matches, err = path.Match(rule.Endpoint, endpoint)
		}
		if err != nil {
			return config.Rule{}, false, fmt.Errorf("match rule %s: %w", rule.ID, err)
		}
		if matches {
			return rule, true, nil
		}
	}
	return config.Rule{}, false, nil
}

func shardQuota(total int64, count, id int) int64 {
	if count <= 1 {
		return total
	}
	base, remainder := total/int64(count), total%int64(count)
	if int64(id) < remainder {
		return base + 1
	}
	return base
}

func (e *Engine) recordUsage(req Request, result Result, now time.Time) {
	key := req.ClientID + "\x00" + result.RuleID + "\x00" + req.Endpoint
	e.usageMu.Lock()
	e.usage[key] = Usage{
		ClientID: req.ClientID, Endpoint: req.Endpoint, RuleID: result.RuleID,
		Allowed: result.Allowed, Remaining: result.Remaining, Limit: result.Limit,
		ResetAt: result.ResetAt, LastChecked: now,
	}
	e.usageMu.Unlock()
}

func (e *Engine) UsageFor(clientID string) []Usage {
	e.usageMu.RLock()
	defer e.usageMu.RUnlock()
	var out []Usage
	for _, usage := range e.usage {
		if usage.ClientID == clientID {
			out = append(out, usage)
		}
	}
	return out
}
