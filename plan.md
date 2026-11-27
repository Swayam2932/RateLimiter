# Distributed Rate Limiter — Industry-Grade Implementation Plan

> **Goal:** Build a production-quality, distributed rate-limiting service from scratch that can sit at the edge of any API infrastructure, enforce configurable request quotas across horizontally scaled gateways, and demonstrate deep systems expertise on a resume.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Functional Requirements](#2-functional-requirements)
3. [Non-Functional Requirements](#3-non-functional-requirements)
4. [Core Entities & API Contract](#4-core-entities--api-contract)
5. [Algorithm Deep-Dive & Selection](#5-algorithm-deep-dive--selection)
6. [High-Level Architecture](#6-high-level-architecture)
7. [Detailed Component Design](#7-detailed-component-design)
8. [Data Model & Storage](#8-data-model--storage)
9. [Concurrency & Atomicity](#9-concurrency--atomicity)
10. [Distributed Systems Challenges](#10-distributed-systems-challenges)
11. [Project Structure & Tech Stack](#11-project-structure--tech-stack)
12. [Implementation Phases & Roadmap](#12-implementation-phases--roadmap)
13. [Testing Strategy](#13-testing-strategy)
14. [Observability & Monitoring](#14-observability--monitoring)
15. [CI/CD Pipeline](#15-cicd-pipeline)
16. [Deployment & Infrastructure](#16-deployment--infrastructure)
17. [Resume Bullet Points](#17-resume-bullet-points)

---

## 1. Project Overview

A **Distributed Rate Limiter** is a critical infrastructure component that sits at the edge of API architecture (typically inside or in front of an API Gateway) and enforces request quotas per client, per endpoint, or per API key across multiple horizontally scaled, stateless gateway instances.

### Why This Project Stands Out on a Resume

| Dimension | What it demonstrates |
|---|---|
| **Distributed Systems** | Consensus-free coordination, eventual consistency, partition tolerance |
| **Low-Latency Engineering** | Sub-millisecond hot-path, zero-allocation design, Lua scripting in Redis |
| **Concurrency** | Atomic read-modify-write, race condition elimination, lock-free local caches |
| **Algorithm Design** | Token Bucket, Sliding Window, Leaky Bucket — with tradeoff analysis |
| **Production Readiness** | Fail-open/fail-closed strategies, graceful degradation, observability |
| **Cloud-Native** | Docker, Kubernetes, Helm, Prometheus, Grafana, Redis Cluster |

---

## 2. Functional Requirements

### FR-1: Rate Limit Enforcement
- Limit the number of requests a client can make within a configurable time window (e.g., 100 requests per minute, 1000 per hour).
- Support **multiple granularity levels** simultaneously:
  - Per **IP address**
  - Per **User ID** (authenticated)
  - Per **API Key**
  - Per **endpoint path** (e.g., `/api/v1/payments` has stricter limits than `/api/v1/healthz`)
  - **Composite keys** (e.g., `user_123 + POST /api/orders`)

### FR-2: Clear Rejection Signaling
- Return HTTP **`429 Too Many Requests`** when a limit is exceeded.
- Include standardized response headers:
  ```
  X-RateLimit-Limit: 100
  X-RateLimit-Remaining: 0
  X-RateLimit-Reset: 1700000060
  Retry-After: 23
  ```

### FR-3: Configurable Rate Policies
- Rules are defined in a configuration store (YAML file, database, or admin API).
- Support **tiered policies** (Free tier: 100 req/min, Pro tier: 10,000 req/min).
- Hot-reload configuration without restarting the service.

### FR-4: Multi-Algorithm Support
- Pluggable algorithm backend: Token Bucket, Sliding Window Counter, Fixed Window Counter, Leaky Bucket.
- Configurable per-rule (some endpoints use Token Bucket for burst tolerance; others use Sliding Window for strict enforcement).

### FR-5: Admin & Management API
- CRUD operations for rate limit rules.
- Real-time dashboard showing current usage per client/key.
- Manual override: temporarily block or unblock a specific client.

---

## 3. Non-Functional Requirements

| Requirement | Target | Rationale |
|---|---|---|
| **Latency** | p50 < 1 ms, p99 < 5 ms | Rate check sits on the critical request path |
| **Throughput** | > 100,000 decisions/sec per node | Must handle high-traffic API gateways |
| **Availability** | 99.99% uptime | Rate limiter failure should not cascade |
| **Accuracy** | ≤ 1% over-admission under normal load | Acceptable for most API use cases |
| **Scalability** | Linear horizontal scaling | Add Redis shards and gateway nodes independently |
| **Fault Tolerance** | Configurable fail-open / fail-closed | Availability vs. security trade-off |
| **Clock Tolerance** | ≤ 50 ms drift between nodes | NTP-synced application servers |

---

## 4. Core Entities & API Contract

### 4.1 Domain Entities

```
┌──────────────────────────────────────────────────┐
│                  RateLimitRule                    │
├──────────────────────────────────────────────────┤
│ rule_id        : UUID                            │
│ name           : string                          │
│ key_type       : enum(IP, USER, API_KEY, CUSTOM) │
│ endpoint       : string (glob pattern)           │
│ algorithm      : enum(TOKEN_BUCKET, SLIDING_WIN) │
│ limit          : int                             │
│ window_seconds : int                             │
│ burst_capacity : int (token bucket only)         │
│ refill_rate    : float (token bucket only)       │
│ tier           : string (free, pro, enterprise)  │
│ priority       : int                             │
│ enabled        : bool                            │
│ created_at     : timestamp                       │
│ updated_at     : timestamp                       │
└──────────────────────────────────────────────────┘

┌──────────────────────────────────────────────┐
│              RateLimitDecision               │
├──────────────────────────────────────────────┤
│ allowed         : bool                       │
│ remaining_quota : int                        │
│ limit           : int                        │
│ reset_at        : unix_timestamp             │
│ retry_after_ms  : int (0 if allowed)         │
│ rule_id         : UUID                       │
│ algorithm_used  : string                     │
└──────────────────────────────────────────────┘
```

### 4.2 Service API (gRPC + HTTP)

#### gRPC Service Definition
```protobuf
syntax = "proto3";
package ratelimiter.v1;

service RateLimiterService {
  // Hot-path: Check if a request is allowed
  rpc CheckRateLimit(CheckRateLimitRequest) returns (CheckRateLimitResponse);

  // Batch check for multiple keys in one round-trip
  rpc CheckRateLimitBatch(CheckRateLimitBatchRequest) returns (CheckRateLimitBatchResponse);

  // Admin: CRUD for rate limit rules
  rpc CreateRule(CreateRuleRequest) returns (Rule);
  rpc UpdateRule(UpdateRuleRequest) returns (Rule);
  rpc DeleteRule(DeleteRuleRequest) returns (Empty);
  rpc ListRules(ListRulesRequest) returns (ListRulesResponse);

  // Admin: Get current usage stats
  rpc GetUsage(GetUsageRequest) returns (GetUsageResponse);
}

message CheckRateLimitRequest {
  string client_id = 1;       // IP, user_id, api_key
  string endpoint = 2;        // e.g., "POST /api/v1/orders"
  int32  cost = 3;            // tokens consumed (default: 1)
  map<string, string> metadata = 4;  // extra dimensions
}

message CheckRateLimitResponse {
  bool   allowed = 1;
  int64  remaining = 2;
  int64  limit = 3;
  int64  reset_at_unix = 4;
  int64  retry_after_ms = 5;
}
```

#### REST API (Gateway / Sidecar Mode)
| Method | Path | Description |
|---|---|---|
| `POST` | `/v1/check` | Check rate limit for a request |
| `POST` | `/v1/check/batch` | Batch check multiple keys |
| `GET` | `/v1/rules` | List all rate limit rules |
| `POST` | `/v1/rules` | Create a new rule |
| `PUT` | `/v1/rules/{id}` | Update a rule |
| `DELETE` | `/v1/rules/{id}` | Delete a rule |
| `GET` | `/v1/usage/{client_id}` | Get usage stats for a client |
| `GET` | `/healthz` | Health check |
| `GET` | `/readyz` | Readiness probe |
| `GET` | `/metrics` | Prometheus metrics endpoint |

---

## 5. Algorithm Deep-Dive & Selection

### 5.1 Algorithm Comparison Matrix

| Algorithm | Accuracy | Memory | Burst Handling | Complexity | Best For |
|---|---|---|---|---|---|
| **Fixed Window Counter** | Low (boundary spike) | Very Low | Poor | Trivial | Simple internal APIs |
| **Sliding Window Log** | Exact | Very High | Perfect | Moderate | Audit-critical endpoints |
| **Sliding Window Counter** | Good (~99%) | Low | Good | Moderate | General-purpose APIs |
| **Token Bucket** ★ | Good | Low | Excellent | Moderate | Public APIs, bursty traffic |
| **Leaky Bucket** | Good | Low | Smoothing | Moderate | Traffic shaping, queues |

### 5.2 Primary: Token Bucket (Recommended Default)

**How it works:**
1. A bucket holds up to `capacity` tokens.
2. Tokens are **lazily refilled** at `refill_rate` tokens/second (calculated at check time, not via background timers).
3. Each request consumes `cost` tokens (default 1).
4. If `tokens >= cost` → allow request, deduct tokens.
5. If `tokens < cost` → reject request, return `retry_after`.

**Why Token Bucket for the primary algorithm:**
- Allows controlled bursts (up to capacity) while enforcing average rate.
- Used in production at AWS, Stripe, and Cloudflare.
- Lazy refill means zero background overhead — scales to millions of keys.
- Single Redis hash per key → minimal memory.

### 5.3 Secondary: Sliding Window Counter

**How it works:**
1. Maintain counters for the **current** and **previous** time windows.
2. Estimate the weighted count: `estimated = prev_count × (1 - elapsed/window) + curr_count`
3. If `estimated >= limit` → reject.

**When to use:** Endpoints requiring strict rolling-window behavior without burst tolerance (e.g., login attempts, password resets).

### 5.4 Lua Script Implementation (Atomic Execution in Redis)

#### Token Bucket Lua Script
```lua
-- KEYS[1]: rate limit key (e.g., "rl:user:123:POST:/api/orders")
-- ARGV[1]: capacity (max tokens)
-- ARGV[2]: refill_rate (tokens per second)
-- ARGV[3]: requested (tokens to consume, usually 1)
-- ARGV[4]: now_ms (current Unix time in milliseconds from app server)

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])

local data = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(data[1])
local last_ts = tonumber(data[2])

-- First request ever: initialize bucket to full capacity
if tokens == nil then
    tokens = capacity
    last_ts = now_ms
else
    -- Lazily refill tokens based on elapsed time
    local elapsed_sec = math.max(0, (now_ms - last_ts) / 1000.0)
    tokens = math.min(capacity, tokens + (elapsed_sec * refill_rate))
    last_ts = now_ms
end

-- Decision
if tokens < requested then
    -- REJECTED: return wait time in ms
    local wait_ms = math.ceil(((requested - tokens) / refill_rate) * 1000)
    return {0, wait_ms, math.floor(tokens)}
else
    -- ALLOWED: consume tokens
    tokens = tokens - requested
    redis.call("HMSET", key, "tokens", tostring(tokens), "ts", tostring(last_ts))
    redis.call("EXPIRE", key, math.ceil(capacity / refill_rate * 2))
    return {1, 0, math.floor(tokens)}
end
```

#### Sliding Window Counter Lua Script
```lua
-- KEYS[1]: previous window key
-- KEYS[2]: current window key
-- ARGV[1]: limit
-- ARGV[2]: window size (seconds)
-- ARGV[3]: weight of previous window (0.0 to 1.0)

local prev_count = tonumber(redis.call("GET", KEYS[1]) or "0")
local curr_count = tonumber(redis.call("GET", KEYS[2]) or "0")
local limit = tonumber(ARGV[1])
local window_size = tonumber(ARGV[2])
local weight = tonumber(ARGV[3])

local estimated = math.floor(prev_count * weight + curr_count)

if estimated >= limit then
    return {0, estimated, limit}
else
    redis.call("INCR", KEYS[2])
    redis.call("EXPIRE", KEYS[2], window_size * 2)
    return {1, estimated + 1, limit}
end
```

---

## 6. High-Level Architecture

```
                            ┌─────────────────────────────────────────┐
                            │            CLIENT / USER                │
                            └───────────────┬─────────────────────────┘
                                            │
                                            ▼
                            ┌───────────────────────────────┐
                            │      LOAD BALANCER (L4/L7)    │
                            │      (Nginx / AWS ALB / GCP)  │
                            └───────────────┬───────────────┘
                                            │
                   ┌────────────────────────┼────────────────────────┐
                   ▼                        ▼                        ▼
        ┌──────────────────┐    ┌──────────────────┐    ┌──────────────────┐
        │  API Gateway #1  │    │  API Gateway #2  │    │  API Gateway #N  │
        │                  │    │                  │    │                  │
        │  ┌────────────┐  │    │  ┌────────────┐  │    │  ┌────────────┐  │
        │  │ L1 Cache   │  │    │  │ L1 Cache   │  │    │  │ L1 Cache   │  │
        │  │ (In-Memory)│  │    │  │ (In-Memory)│  │    │  │ (In-Memory)│  │
        │  └─────┬──────┘  │    │  └─────┬──────┘  │    │  └─────┬──────┘  │
        │        │         │    │        │         │    │        │         │
        │  ┌─────▼──────┐  │    │  ┌─────▼──────┐  │    │  ┌─────▼──────┐  │
        │  │Rate Limiter│  │    │  │Rate Limiter│  │    │  │Rate Limiter│  │
        │  │  Client    │  │    │  │  Client    │  │    │  │  Client    │  │
        │  └─────┬──────┘  │    │  └─────┬──────┘  │    │  └─────┬──────┘  │
        └────────┼─────────┘    └────────┼─────────┘    └────────┼─────────┘
                 │                       │                       │
                 └───────────────────────┼───────────────────────┘
                                         │
                                         ▼
                        ┌────────────────────────────────┐
                        │       RATE LIMITER SERVICE      │
                        │       (gRPC + HTTP Server)      │
                        │                                │
                        │  ┌──────────┐ ┌──────────────┐ │
                        │  │Algorithm │ │Rule Engine /  │ │
                        │  │ Engine   │ │Config Loader  │ │
                        │  └────┬─────┘ └──────┬───────┘ │
                        │       │              │         │
                        └───────┼──────────────┼─────────┘
                                │              │
                   ┌────────────┼──────────────┼────────────────┐
                   │            ▼              ▼                │
                   │  ┌──────────────┐  ┌──────────────┐        │
                   │  │ Redis Cluster │  │ Config Store │        │
                   │  │ (Counters /   │  │ (PostgreSQL  │        │
                   │  │  Token State) │  │  or YAML)    │        │
                   │  └──────────────┘  └──────────────┘        │
                   │                                            │
                   │  ┌──────────────┐  ┌──────────────┐        │
                   │  │ Prometheus   │  │  Grafana     │        │
                   │  │ (Metrics)    │  │ (Dashboards) │        │
                   │  └──────────────┘  └──────────────┘        │
                   │                                            │
                   │          DATA / OBSERVABILITY PLANE         │
                   └────────────────────────────────────────────┘
```

### Deployment Modes

| Mode | Description | Use Case |
|---|---|---|
| **Library / Middleware** | Embedded directly in the application as an HTTP middleware | Monoliths, single-service apps |
| **Sidecar** | Runs as a separate process alongside each service pod | Kubernetes service mesh pattern |
| **Centralized Service** | Standalone gRPC/HTTP microservice called by all gateways | Multi-service architectures |
| **API Gateway Plugin** | Integrated as a plugin for Envoy, Kong, or Nginx | Existing gateway infrastructure |

**This project implements all four modes**, with the Centralized Service as the primary deployment target.

---

## 7. Detailed Component Design

### 7.1 Component Breakdown

```
┌─────────────────────────────────────────────────────────────┐
│                     RATE LIMITER SERVICE                     │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────┐  ┌──────────────┐  ┌───────────────────┐  │
│  │  Transport   │  │  Middleware   │  │  Admin Handler    │  │
│  │  Layer       │  │  Chain       │  │  (REST + gRPC)    │  │
│  │ (gRPC/HTTP)  │  │ (Auth, Log)  │  │                   │  │
│  └──────┬──────┘  └──────┬───────┘  └────────┬──────────┘  │
│         │                │                    │             │
│         ▼                ▼                    ▼             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                 CORE ENGINE                         │    │
│  │                                                     │    │
│  │  ┌─────────────────┐  ┌──────────────────────────┐  │    │
│  │  │  Rule Resolver   │  │  Algorithm Strategy      │  │    │
│  │  │  - Match request │  │  - TokenBucketStrategy   │  │    │
│  │  │    to rules      │  │  - SlidingWindowStrategy │  │    │
│  │  │  - Priority sort │  │  - FixedWindowStrategy   │  │    │
│  │  │  - Cache rules   │  │  - LeakyBucketStrategy   │  │    │
│  │  └────────┬────────┘  └───────────┬──────────────┘  │    │
│  │           │                       │                 │    │
│  │           ▼                       ▼                 │    │
│  │  ┌────────────────────────────────────────────────┐ │    │
│  │  │            KEY BUILDER                         │ │    │
│  │  │  Builds Redis key from (client_id, endpoint,   │ │    │
│  │  │  key_type, tier) → "rl:v1:ip:1.2.3.4:GET:/"  │ │    │
│  │  └────────────────────────────────────────────────┘ │    │
│  └─────────────────────────┬───────────────────────────┘    │
│                            │                                │
│  ┌─────────────────────────▼───────────────────────────┐    │
│  │               STORAGE ADAPTER LAYER                 │    │
│  │                                                     │    │
│  │  ┌────────────┐  ┌────────────┐  ┌───────────────┐  │    │
│  │  │ Redis      │  │ In-Memory  │  │ DynamoDB      │  │    │
│  │  │ Adapter    │  │ Adapter    │  │ Adapter       │  │    │
│  │  │ (Prod)     │  │ (Test/Dev) │  │ (Alternative) │  │    │
│  │  └────────────┘  └────────────┘  └───────────────┘  │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │               OBSERVABILITY LAYER                   │    │
│  │  Prometheus Metrics │ Structured Logging │ Tracing  │    │
│  └─────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

### 7.2 Key Design Patterns

| Pattern | Application |
|---|---|
| **Strategy Pattern** | Pluggable algorithm implementations behind a common `RateLimiter` interface |
| **Adapter Pattern** | Storage backends (Redis, In-Memory, DynamoDB) behind a `StorageAdapter` interface |
| **Chain of Responsibility** | Middleware pipeline: Auth → Rate Limit → Logging → Handler |
| **Observer Pattern** | Metrics emission on every rate-limit decision |
| **Circuit Breaker** | Wraps Redis calls; trips to fail-open after N consecutive failures |
| **Builder Pattern** | Constructs composite rate-limit keys from request dimensions |

---

## 8. Data Model & Storage

### 8.1 Redis Data Layout

#### Token Bucket (per client-endpoint pair)
```
Key:    rl:v1:tb:{client_id}:{endpoint_hash}
Type:   Hash
Fields:
  tokens  → "87.5"       (remaining tokens, float stored as string)
  ts      → "1700000000" (last update timestamp in ms)
TTL:    capacity / refill_rate × 2 (auto-cleanup of stale keys)
```

#### Sliding Window Counter
```
Key:    rl:v1:sw:{client_id}:{endpoint_hash}:{window_id}
Type:   String (counter)
Value:  "42"
TTL:    window_size × 2
```

#### Rate Limit Rules (Config Store)
```sql
-- PostgreSQL table for persistent rule storage
CREATE TABLE rate_limit_rules (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        VARCHAR(255) NOT NULL UNIQUE,
    key_type    VARCHAR(50)  NOT NULL,  -- 'IP', 'USER', 'API_KEY', 'COMPOSITE'
    endpoint    VARCHAR(500) NOT NULL,  -- glob pattern: "/api/v1/*"
    algorithm   VARCHAR(50)  NOT NULL,  -- 'TOKEN_BUCKET', 'SLIDING_WINDOW'
    "limit"     INTEGER      NOT NULL,
    window_sec  INTEGER      NOT NULL,
    burst       INTEGER,                -- token bucket capacity
    refill_rate REAL,                   -- tokens/sec
    tier        VARCHAR(50)  DEFAULT 'default',
    priority    INTEGER      DEFAULT 0,
    enabled     BOOLEAN      DEFAULT true,
    created_at  TIMESTAMPTZ  DEFAULT now(),
    updated_at  TIMESTAMPTZ  DEFAULT now()
);

CREATE INDEX idx_rules_endpoint ON rate_limit_rules(endpoint);
CREATE INDEX idx_rules_tier     ON rate_limit_rules(tier);
```

### 8.2 Redis Cluster Topology

```
┌──────────────────────────────────────────────┐
│              Redis Cluster (6 nodes)         │
│                                              │
│  ┌────────┐  ┌────────┐  ┌────────┐         │
│  │Master 1│  │Master 2│  │Master 3│         │
│  │Slots   │  │Slots   │  │Slots   │         │
│  │0-5460  │  │5461-   │  │10923-  │         │
│  │        │  │10922   │  │16383   │         │
│  └───┬────┘  └───┬────┘  └───┬────┘         │
│      │           │           │               │
│  ┌───▼────┐  ┌───▼────┐  ┌───▼────┐         │
│  │Replica │  │Replica │  │Replica │         │
│  │   1    │  │   2    │  │   3    │         │
│  └────────┘  └────────┘  └────────┘         │
└──────────────────────────────────────────────┘
```

---

## 9. Concurrency & Atomicity

### 9.1 The Race Condition Problem

Without atomicity, two concurrent requests for the same client can both pass:

```
Time    Gateway A                   Redis                   Gateway B
 t1     GET tokens → 1              tokens = 1              
 t2                                                         GET tokens → 1
 t3     tokens >= 1 → ALLOW                                 tokens >= 1 → ALLOW
 t4     SET tokens = 0              tokens = 0              
 t5                                 tokens = 0              SET tokens = 0
                                    ↑ BOTH ALLOWED — LIMIT VIOLATED
```

### 9.2 Solution: Redis Lua Scripts

Lua scripts execute **atomically** on the Redis server — the entire read-check-write cycle happens in a single uninterruptible operation. No other command can run between the read and write.

```
Time    Gateway A                   Redis                   Gateway B
 t1     EVALSHA lua_script          
        → {allowed: true,           ATOMIC: read → check    
           remaining: 0}            → write (tokens=0)
 t2                                                         EVALSHA lua_script
                                                            → {allowed: false,
                                    ATOMIC: read → check       retry_after: 500}
                                    → reject (tokens=0)
                                    ↑ CORRECT: ONLY ONE ALLOWED
```

### 9.3 Additional Concurrency Techniques

| Technique | Purpose |
|---|---|
| **EVALSHA** (pre-cached script hash) | Avoid sending full Lua script text on every call; reduces network payload |
| **Pipeline batching** | Batch multiple key checks into a single Redis round-trip for multi-rule evaluation |
| **Connection pooling** | Maintain a pool of persistent Redis connections to avoid TCP handshake overhead |
| **Local L1 cache** | Short-TTL (100 ms–1 s) in-memory cache for already-denied keys; prevents Redis hot-key storms |

---

## 10. Distributed Systems Challenges

### 10.1 Hot Key / "Celebrity" Problem

**Problem:** A single viral user generates millions of requests, hammering one Redis shard.

**Solutions (layered):**
1. **L1 In-Memory Cache:** Each gateway caches denial decisions for 100 ms–1 s. If a client is already over the limit, reject locally without hitting Redis.
2. **Key Sharding:** Split a single client's counter across N sub-keys (`rl:user:123:shard:0`, ..., `rl:user:123:shard:3`). Each gateway hashes to a shard. Aggregate periodically.
3. **Probabilistic Early Denial:** When a client is at 90%+ of their limit, start rejecting a percentage of requests locally to reduce Redis pressure.

### 10.2 Multi-Region Deployment

**Problem:** Gateways in US, EU, and APAC routing to a single Redis adds 50–200 ms latency.

**Solutions:**
1. **Regional Redis Clusters** with per-region sub-quotas:
   ```
   Global limit: 1000 req/min
   US region:    500 req/min (local Redis US)
   EU region:    300 req/min (local Redis EU)
   APAC region:  200 req/min (local Redis APAC)
   ```
2. **Async Cross-Region Sync:** Periodically (every 5–10 s) broadcast local counters to a global aggregation service. If the global aggregate approaches the total limit, tighten regional sub-quotas dynamically.
3. **Eventual Consistency Acceptance:** Accept that multi-region rate limiting is inherently approximate; a 5–10% over-admission is acceptable.

### 10.3 Failure Modes

| Scenario | Strategy | Behavior |
|---|---|---|
| Redis unreachable | **Fail-Open** (default) | Allow all requests, emit alert metric |
| Redis high latency (> 10 ms) | **Circuit Breaker** | After 5 consecutive slow calls, trip circuit, fail-open for 30 s |
| Redis data loss (restart) | **Graceful re-init** | Buckets reinitialize to full capacity; short burst then normal |
| Config store unreachable | **Stale config cache** | Use last-known-good rules from local cache |
| Clock drift between nodes | **NTP enforcement** | Use app-server timestamp (not Redis `TIME`) passed to Lua script |

### 10.4 Fail-Open vs. Fail-Closed Decision Matrix

| Endpoint Category | Strategy | Reason |
|---|---|---|
| Public APIs, search, feeds | Fail-Open | Availability is king; brief over-admission is harmless |
| Login, password reset | Fail-Closed | Security-critical; must prevent brute-force even if availability suffers |
| Payment processing | Fail-Closed + local fallback | Financial integrity; use local in-memory counter as backup |
| Health checks, internal APIs | No rate limit | Never rate-limit infrastructure endpoints |

---

## 11. Project Structure & Tech Stack

### 11.1 Tech Stack

| Component | Technology | Justification |
|---|---|---|
| **Language** | **Go 1.22+** | High-performance, great concurrency, strong ecosystem for infrastructure tools |
| **API Framework** | gRPC (google.golang.org/grpc) + HTTP (chi router) | gRPC for internal service-to-service; HTTP for external/admin |
| **State Store** | Redis 7+ (Cluster mode) | Sub-ms latency, atomic Lua scripts, TTL support, battle-tested |
| **Config Store** | PostgreSQL 16 or YAML files | Persistent rule storage with admin API |
| **Serialization** | Protocol Buffers | Efficient, typed, language-agnostic |
| **Observability** | Prometheus + Grafana + OpenTelemetry | Industry-standard metrics/tracing stack |
| **Containerization** | Docker + Docker Compose | Local development; parity with production |
| **Orchestration** | Kubernetes + Helm | Production deployment |
| **CI/CD** | GitHub Actions | Automated testing, linting, building, releasing |
| **Load Testing** | k6, vegeta, or go-wrk | Validate latency and throughput targets |

### 11.2 Project Directory Structure

```
distributed-rate-limiter/
├── cmd/
│   ├── server/              # Main service entrypoint
│   │   └── main.go
│   ├── cli/                 # CLI tool for admin operations
│   │   └── main.go
│   └── gateway-plugin/      # API Gateway middleware plugin
│       └── main.go
│
├── api/
│   └── proto/
│       └── ratelimiter/
│           └── v1/
│               ├── ratelimiter.proto
│               └── admin.proto
│
├── internal/
│   ├── config/              # Configuration loading & hot-reload
│   │   ├── config.go
│   │   ├── loader.go
│   │   └── watcher.go
│   │
│   ├── engine/              # Core rate-limiting engine
│   │   ├── engine.go        # Orchestrator: resolve rule → build key → check
│   │   ├── key_builder.go   # Composite key construction
│   │   └── rule_resolver.go # Match request to applicable rules
│   │
│   ├── algorithm/           # Rate-limiting algorithm implementations
│   │   ├── interface.go     # RateLimiter interface (Strategy pattern)
│   │   ├── token_bucket.go
│   │   ├── sliding_window.go
│   │   ├── fixed_window.go
│   │   └── leaky_bucket.go
│   │
│   ├── storage/             # Storage adapters
│   │   ├── interface.go     # StorageAdapter interface
│   │   ├── redis/
│   │   │   ├── adapter.go
│   │   │   ├── pool.go
│   │   │   ├── circuit_breaker.go
│   │   │   └── scripts/     # Lua scripts
│   │   │       ├── token_bucket.lua
│   │   │       └── sliding_window.lua
│   │   ├── memory/
│   │   │   └── adapter.go   # In-memory adapter for testing
│   │   └── dynamodb/
│   │       └── adapter.go   # Alternative cloud-native storage
│   │
│   ├── middleware/           # HTTP/gRPC middleware
│   │   ├── ratelimit.go     # HTTP middleware (chi)
│   │   ├── grpc_interceptor.go
│   │   ├── auth.go
│   │   └── logging.go
│   │
│   ├── server/              # Server setup (gRPC + HTTP)
│   │   ├── grpc.go
│   │   ├── http.go
│   │   └── server.go
│   │
│   ├── admin/               # Admin API handlers
│   │   ├── handler.go
│   │   └── service.go
│   │
│   ├── cache/               # L1 in-memory cache layer
│   │   ├── l1_cache.go
│   │   └── l1_cache_test.go
│   │
│   └── metrics/             # Prometheus metrics
│       └── metrics.go
│
├── pkg/                     # Public SDK / client library
│   └── client/
│       ├── client.go        # Go client for the rate limiter service
│       ├── options.go
│       └── middleware.go    # Drop-in HTTP middleware using the client
│
├── scripts/                 # Lua scripts (embedded at build time)
│   ├── token_bucket.lua
│   └── sliding_window.lua
│
├── deployments/
│   ├── docker/
│   │   ├── Dockerfile
│   │   └── docker-compose.yml
│   ├── kubernetes/
│   │   ├── deployment.yaml
│   │   ├── service.yaml
│   │   ├── configmap.yaml
│   │   ├── hpa.yaml         # Horizontal Pod Autoscaler
│   │   └── redis-cluster/
│   └── helm/
│       └── rate-limiter/
│           ├── Chart.yaml
│           ├── values.yaml
│           └── templates/
│
├── configs/
│   ├── config.yaml          # Service configuration
│   ├── rules.yaml           # Rate limit rules (file-based)
│   └── config.example.yaml
│
├── test/
│   ├── unit/                # Unit tests (per package)
│   ├── integration/         # Integration tests (requires Redis)
│   │   ├── redis_test.go
│   │   └── api_test.go
│   ├── e2e/                 # End-to-end tests
│   │   └── e2e_test.go
│   ├── load/                # Load/stress tests
│   │   ├── k6/
│   │   │   └── rate_limit_test.js
│   │   └── vegeta/
│   │       └── attack.sh
│   └── chaos/               # Chaos engineering tests
│       └── redis_failure.sh
│
├── docs/
│   ├── architecture.md
│   ├── algorithms.md
│   ├── deployment.md
│   └── api-reference.md
│
├── Makefile
├── go.mod
├── go.sum
├── .github/
│   └── workflows/
│       ├── ci.yml
│       └── release.yml
├── .golangci.yml
├── .dockerignore
├── .gitignore
├── LICENSE
└── README.md
```

---

## 12. Implementation Phases & Roadmap

### Phase 1: Foundation (Week 1–2)

**Goal:** Working local rate limiter with one algorithm and in-memory storage.

| Task | Deliverable |
|---|---|
| Project scaffolding | Go module, directory structure, Makefile, linting config |
| Define interfaces | `RateLimiter`, `StorageAdapter` interfaces |
| Token Bucket algorithm | `algorithm/token_bucket.go` with unit tests |
| In-Memory storage adapter | `storage/memory/adapter.go` with concurrent map |
| Core engine | `engine/engine.go` — wire rule resolver + algorithm + storage |
| HTTP server | Basic `POST /v1/check` endpoint with chi router |
| Configuration | YAML-based rule loading |
| Unit tests | ≥ 90% coverage on engine and algorithm packages |

**Milestone:** `curl -X POST localhost:8080/v1/check -d '{"client_id":"user1","endpoint":"/api"}' → {"allowed":true,"remaining":99}"`

---

### Phase 2: Redis & Distributed State (Week 3–4)

**Goal:** Production-grade distributed rate limiting with Redis.

| Task | Deliverable |
|---|---|
| Redis storage adapter | `storage/redis/adapter.go` with connection pooling |
| Lua scripts | `token_bucket.lua`, `sliding_window.lua` — atomic operations |
| EVALSHA optimization | Pre-load and cache script SHAs at startup |
| Sliding Window algorithm | `algorithm/sliding_window.go` + Lua script |
| Connection pool tuning | Configurable pool size, timeouts, retry policy |
| Docker Compose | `docker-compose.yml` with Redis, PostgreSQL, service |
| Integration tests | Tests against real Redis (using testcontainers-go) |

**Milestone:** Rate limiting works correctly across 3 concurrent service instances sharing one Redis.

---

### Phase 3: gRPC, Admin API & Configuration (Week 5–6)

**Goal:** Full API surface with gRPC, admin management, and hot-reload.

| Task | Deliverable |
|---|---|
| Protobuf definitions | `.proto` files for check and admin services |
| gRPC server | `server/grpc.go` — CheckRateLimit, batch, admin RPCs |
| Admin REST API | CRUD endpoints for rules, usage queries |
| PostgreSQL rule store | Persistent rule storage with migrations |
| Config hot-reload | File watcher (fsnotify) or DB polling for rule changes |
| Client SDK | `pkg/client/` — Go client library with middleware helpers |
| gRPC interceptor | Rate-limiting interceptor for gRPC services |

**Milestone:** Admin can create/update rules via API; changes apply within 5 seconds without restart.

---

### Phase 4: Resilience & Performance (Week 7–8)

**Goal:** Production-hardened with failure handling and performance optimization.

| Task | Deliverable |
|---|---|
| Circuit breaker | Wraps Redis calls; configurable failure threshold and recovery window |
| Fail-open / fail-closed | Per-rule configurable failure strategy |
| L1 in-memory cache | Gateway-local cache for hot keys with TTL |
| Key sharding | Distribute hot keys across multiple Redis sub-keys |
| Batch pipeline | Pipeline multiple Redis calls in one round-trip |
| Benchmarks | Go benchmarks for core hot path; target < 1 μs for in-memory, < 500 μs for Redis |
| Load testing | k6 scripts validating 100K+ decisions/sec at p99 < 5 ms |

**Milestone:** System handles 100K req/sec with p99 < 5 ms; survives Redis failure without crashing.

---

### Phase 5: Observability & Monitoring (Week 9)

**Goal:** Full production observability.

| Task | Deliverable |
|---|---|
| Prometheus metrics | Counters: `ratelimit_decisions_total{result,algorithm,rule}` |
| | Histograms: `ratelimit_check_duration_seconds` |
| | Gauges: `ratelimit_redis_pool_active_connections` |
| Grafana dashboards | Pre-built dashboards (JSON provisioned) |
| Structured logging | JSON logs with request_id, client_id, decision, latency |
| OpenTelemetry tracing | Trace spans for check → rule_resolve → redis_call |
| Alerting rules | Prometheus alert rules for high rejection rates, Redis latency spikes |
| Health/readiness probes | `/healthz` and `/readyz` endpoints checking Redis connectivity |

**Milestone:** Grafana dashboard showing real-time rate-limit decisions, latencies, and error rates.

---

### Phase 6: Deployment & CI/CD (Week 10)

**Goal:** Production-ready containerized deployment.

| Task | Deliverable |
|---|---|
| Multi-stage Dockerfile | Minimal scratch-based production image (< 20 MB) |
| Helm chart | Parameterized Kubernetes deployment |
| HPA configuration | Autoscale on CPU and custom metrics (decisions/sec) |
| Redis Cluster manifests | 6-node Redis Cluster on Kubernetes |
| GitHub Actions CI | Lint → Unit Test → Integration Test → Build → Push Image |
| GitHub Actions CD | Auto-deploy to staging on merge to `main` |
| Semantic versioning | Automated releases with changelog generation |

**Milestone:** `git push` triggers full CI pipeline; successful merge auto-deploys to staging.

---

### Phase 7: Advanced Features (Week 11–12) — Stretch Goals

| Feature | Description |
|---|---|
| **Multi-region support** | Regional Redis clusters with quota partitioning and async sync |
| **Rate limit by cost** | Different endpoints consume different amounts of quota (e.g., search = 1, export = 10) |
| **Dynamic quotas** | ML-based adaptive rate limiting that adjusts limits based on traffic patterns |
| **Leaky Bucket algorithm** | Complete the algorithm suite for traffic shaping use cases |
| **WebSocket support** | Rate limit WebSocket connection establishment and message frequency |
| **SDK for Python/Node** | Client libraries for other languages |
| **Envoy WASM filter** | Rate limiter as an Envoy proxy WebAssembly filter |

---

## 13. Testing Strategy

### 13.1 Testing Pyramid

```
                    ┌──────────┐
                    │  E2E     │  ← 5-10 tests: Full Docker Compose stack
                    │  Tests   │
                   ─┤          ├─
                  / └──────────┘ \
                 /                \
                / ┌──────────────┐ \
               /  │ Integration  │  \  ← 30-50 tests: Real Redis, real DB
              /   │ Tests        │   \
             /    └──────────────┘    \
            /                          \
           /  ┌──────────────────────┐  \
          /   │    Unit Tests        │   \  ← 200+ tests: All logic, all edge cases
         /    │                      │    \
        /     └──────────────────────┘     \
       /                                    \
      /  ┌──────────────────────────────┐    \
     /   │  Benchmarks & Load Tests     │     \  ← Continuous: Performance regression
    /    └──────────────────────────────┘       \
   └────────────────────────────────────────────┘
```

### 13.2 Critical Test Scenarios

| Category | Test Case | Type |
|---|---|---|
| **Correctness** | Token bucket allows exactly `capacity` burst requests | Unit |
| **Correctness** | Sliding window rejects at boundary correctly | Unit |
| **Correctness** | Tokens refill at correct rate after idle period | Unit |
| **Concurrency** | 1000 goroutines hitting same key; total allowed ≤ limit | Integration |
| **Concurrency** | Multiple service instances enforce shared limit | Integration |
| **Failure** | Redis down → fail-open allows requests | Integration |
| **Failure** | Redis down → fail-closed blocks requests | Integration |
| **Failure** | Circuit breaker trips after 5 Redis failures | Unit |
| **Performance** | p99 latency < 5 ms under 50K req/sec | Load |
| **Performance** | No memory leaks under sustained 100K req/sec for 1 hour | Load |
| **Config** | Hot-reload picks up new rules within 5 seconds | Integration |
| **API** | 429 response includes correct headers | E2E |
| **API** | Batch check returns correct results for all keys | E2E |

---

## 14. Observability & Monitoring

### 14.1 Key Metrics

```go
// Prometheus metrics registered at startup
var (
    decisionsTotal = prometheus.NewCounterVec(
        prometheus.CounterOpts{
            Name: "ratelimit_decisions_total",
            Help: "Total rate limit decisions",
        },
        []string{"result", "algorithm", "rule_name", "client_type"},
        // result: "allowed" | "rejected"
    )

    checkDuration = prometheus.NewHistogramVec(
        prometheus.HistogramOpts{
            Name:    "ratelimit_check_duration_seconds",
            Help:    "Latency of rate limit checks",
            Buckets: []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05},
        },
        []string{"storage_backend"}, // "redis" | "memory" | "l1_cache"
    )

    redisErrors = prometheus.NewCounterVec(
        prometheus.CounterOpts{
            Name: "ratelimit_redis_errors_total",
            Help: "Redis operation errors",
        },
        []string{"operation", "error_type"},
    )

    circuitBreakerState = prometheus.NewGaugeVec(
        prometheus.GaugeOpts{
            Name: "ratelimit_circuit_breaker_state",
            Help: "Circuit breaker state (0=closed, 1=open, 2=half-open)",
        },
        []string{"backend"},
    )

    activeRules = prometheus.NewGauge(
        prometheus.GaugeOpts{
            Name: "ratelimit_active_rules",
            Help: "Number of active rate limit rules",
        },
    )
)
```

### 14.2 Grafana Dashboard Panels

| Panel | Visualization | Query |
|---|---|---|
| Decisions/sec | Time series | `rate(ratelimit_decisions_total[1m])` |
| Rejection rate % | Gauge | `rate(ratelimit_decisions_total{result="rejected"}[5m]) / rate(ratelimit_decisions_total[5m])` |
| p50/p95/p99 latency | Heatmap | `histogram_quantile(0.99, rate(ratelimit_check_duration_seconds_bucket[5m]))` |
| Redis errors | Time series | `rate(ratelimit_redis_errors_total[1m])` |
| Circuit breaker | State timeline | `ratelimit_circuit_breaker_state` |
| Top rejected clients | Table | Top 10 clients by rejection count |

### 14.3 Alerting Rules

```yaml
groups:
  - name: rate-limiter-alerts
    rules:
      - alert: HighRejectionRate
        expr: >
          rate(ratelimit_decisions_total{result="rejected"}[5m])
          / rate(ratelimit_decisions_total[5m]) > 0.5
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Rate limiter rejecting >50% of requests"

      - alert: RedisLatencyHigh
        expr: >
          histogram_quantile(0.99, rate(ratelimit_check_duration_seconds_bucket{storage_backend="redis"}[5m])) > 0.01
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Redis p99 latency exceeds 10ms"

      - alert: CircuitBreakerOpen
        expr: ratelimit_circuit_breaker_state > 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Rate limiter circuit breaker is OPEN — failing open"
```

---

## 15. CI/CD Pipeline

```
┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐
│   Push   │───▶│   Lint   │───▶│  Unit    │───▶│  Build   │───▶│Integration│
│  to PR   │    │golangci- │    │  Tests   │    │  Binary  │    │  Tests   │
│          │    │lint      │    │  + Cover │    │+ Docker  │    │(testcont)│
└──────────┘    └──────────┘    └──────────┘    └──────────┘    └────┬─────┘
                                                                     │
                ┌──────────┐    ┌──────────┐    ┌──────────┐         │
                │  Deploy  │◀───│  Push    │◀───│ Security │◀────────┘
                │  Staging │    │  Image   │    │  Scan    │
                │  (auto)  │    │  (GHCR)  │    │(trivy/   │
                └────┬─────┘    └──────────┘    │govulnchk)│
                     │                          └──────────┘
                     │
                ┌────▼─────┐    ┌──────────┐
                │  E2E     │───▶│  Deploy  │
                │  Tests   │    │   Prod   │
                │ (staging)│    │ (manual) │
                └──────────┘    └──────────┘
```

### GitHub Actions CI Workflow (Key Steps)

```yaml
name: CI
on: [push, pull_request]

jobs:
  lint:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: golangci/golangci-lint-action@v4

  test:
    runs-on: ubuntu-latest
    services:
      redis:
        image: redis:7-alpine
        ports: [6379:6379]
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with: { go-version: '1.22' }
      - run: go test -race -coverprofile=coverage.out ./...
      - run: go tool cover -func=coverage.out  # Enforce ≥ 85% coverage

  build:
    needs: [lint, test]
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: docker build -t rate-limiter:${{ github.sha }} .
      - run: docker push ghcr.io/${{ github.repository }}:${{ github.sha }}

  integration:
    needs: build
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: docker compose -f deployments/docker/docker-compose.test.yml up --abort-on-container-exit
```

---

## 16. Deployment & Infrastructure

### 16.1 Docker Compose (Local Development)

```yaml
version: "3.9"
services:
  rate-limiter:
    build:
      context: .
      dockerfile: deployments/docker/Dockerfile
    ports:
      - "8080:8080"   # HTTP
      - "9090:9090"   # gRPC
      - "2112:2112"   # Prometheus metrics
    environment:
      - REDIS_ADDR=redis:6379
      - CONFIG_PATH=/etc/ratelimiter/config.yaml
    depends_on:
      - redis
      - postgres
    volumes:
      - ./configs:/etc/ratelimiter

  redis:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    command: redis-server --maxmemory 256mb --maxmemory-policy allkeys-lru

  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_DB: ratelimiter
      POSTGRES_USER: ratelimiter
      POSTGRES_PASSWORD: dev-password
    ports:
      - "5432:5432"

  prometheus:
    image: prom/prometheus:latest
    volumes:
      - ./deployments/prometheus/prometheus.yml:/etc/prometheus/prometheus.yml
    ports:
      - "9091:9090"

  grafana:
    image: grafana/grafana:latest
    ports:
      - "3000:3000"
    volumes:
      - ./deployments/grafana/dashboards:/var/lib/grafana/dashboards
      - ./deployments/grafana/provisioning:/etc/grafana/provisioning
```

### 16.2 Kubernetes Production Architecture

```
┌──────────────────────── Kubernetes Cluster ────────────────────────┐
│                                                                    │
│  ┌─────────────────── Namespace: rate-limiter ──────────────────┐  │
│  │                                                              │  │
│  │  ┌────────────────────────────────────────────────────────┐  │  │
│  │  │  Deployment: rate-limiter (3 replicas, HPA: 3–20)     │  │  │
│  │  │  ┌──────────┐ ┌──────────┐ ┌──────────┐               │  │  │
│  │  │  │  Pod #1  │ │  Pod #2  │ │  Pod #3  │               │  │  │
│  │  │  │          │ │          │ │          │               │  │  │
│  │  │  │ :8080 ←──┤ │ :8080 ←──┤ │ :8080 ←──┤ ← Service   │  │  │
│  │  │  │ :9090    │ │ :9090    │ │ :9090    │   (ClusterIP) │  │  │
│  │  │  │ :2112    │ │ :2112    │ │ :2112    │               │  │  │
│  │  │  └──────────┘ └──────────┘ └──────────┘               │  │  │
│  │  └────────────────────────────────────────────────────────┘  │  │
│  │                                                              │  │
│  │  ┌────────────────────────────────────────────────────────┐  │  │
│  │  │  StatefulSet: redis-cluster (6 pods)                   │  │  │
│  │  │  3 masters + 3 replicas with PVCs                      │  │  │
│  │  └────────────────────────────────────────────────────────┘  │  │
│  │                                                              │  │
│  │  ┌────────────────────┐  ┌──────────────────────────────┐   │  │
│  │  │ ConfigMap:         │  │ ServiceMonitor:              │   │  │
│  │  │  config.yaml       │  │  Prometheus scrape config    │   │  │
│  │  │  rules.yaml        │  │  for :2112/metrics           │   │  │
│  │  └────────────────────┘  └──────────────────────────────┘   │  │
│  │                                                              │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                    │
│  ┌─────────────────── Namespace: monitoring ────────────────────┐  │
│  │  Prometheus │ Grafana │ AlertManager                         │  │
│  └──────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────────┘
```

### 16.3 Dockerfile (Multi-Stage)

```dockerfile
# ---- Build Stage ----
FROM golang:1.22-alpine AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -ldflags="-s -w -X main.version=$(git describe --tags)" \
    -o /bin/rate-limiter ./cmd/server

# ---- Production Stage ----
FROM scratch
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /bin/rate-limiter /bin/rate-limiter
COPY configs/config.yaml /etc/ratelimiter/config.yaml
EXPOSE 8080 9090 2112
ENTRYPOINT ["/bin/rate-limiter"]
```

---

## 17. Resume Bullet Points

> Use these as direct copy-paste resume bullets. Tailor based on the role you're applying for.

### Software Engineer / Backend Engineer
- **Designed and built a distributed rate-limiting service** in Go handling 100K+ decisions/sec at p99 < 5 ms, using Redis Lua scripts for atomic token bucket and sliding window enforcement across horizontally scaled API gateways.
- **Eliminated race conditions** in concurrent rate-limit checks by implementing atomic Redis Lua scripts, ensuring ≤ 1% over-admission under 50K concurrent connections.
- **Engineered a multi-layer resilience strategy** with circuit breakers, configurable fail-open/fail-closed policies, and L1 in-memory caching to maintain 99.99% availability during Redis outages.

### Infrastructure / Platform Engineer
- **Deployed a cloud-native rate-limiting microservice** on Kubernetes with Helm, including HPA autoscaling, Redis Cluster StatefulSets, and Prometheus ServiceMonitor integration.
- **Built a full CI/CD pipeline** with GitHub Actions: lint → unit test → integration test (testcontainers) → Docker build → security scan → staging deploy → E2E → production release.

### Systems Design / Architecture
- **Architected a pluggable rate-limiting engine** supporting four algorithms (Token Bucket, Sliding Window, Fixed Window, Leaky Bucket) with the Strategy pattern, configurable per-endpoint via hot-reloadable YAML or PostgreSQL-backed admin API.
- **Solved distributed coordination challenges** including hot-key sharding, multi-region quota partitioning with eventual consistency sync, and clock-drift tolerance via application-timestamp Lua scripts.

---

## Appendix A: Configuration Example

```yaml
# configs/config.yaml
server:
  http_port: 8080
  grpc_port: 9090
  metrics_port: 2112
  shutdown_timeout: 30s

redis:
  addrs:
    - "redis-0:6379"
    - "redis-1:6379"
    - "redis-2:6379"
  password: "${REDIS_PASSWORD}"
  pool_size: 100
  min_idle_conns: 20
  dial_timeout: 5s
  read_timeout: 3s
  write_timeout: 3s
  max_retries: 3

circuit_breaker:
  failure_threshold: 5
  recovery_timeout: 30s
  half_open_max_requests: 3

l1_cache:
  enabled: true
  ttl: 500ms
  max_size: 10000

failure_strategy: fail_open  # fail_open | fail_closed

rules:
  - name: "api-default"
    key_type: "API_KEY"
    endpoint: "/api/v1/*"
    algorithm: "TOKEN_BUCKET"
    limit: 100
    window_sec: 60
    burst: 120
    refill_rate: 1.67  # 100 tokens / 60 seconds
    tier: "free"
    enabled: true

  - name: "api-pro"
    key_type: "API_KEY"
    endpoint: "/api/v1/*"
    algorithm: "TOKEN_BUCKET"
    limit: 10000
    window_sec: 60
    burst: 12000
    refill_rate: 166.67
    tier: "pro"
    enabled: true

  - name: "login-strict"
    key_type: "IP"
    endpoint: "POST /auth/login"
    algorithm: "SLIDING_WINDOW"
    limit: 5
    window_sec: 300  # 5 attempts per 5 minutes
    failure_strategy: "fail_closed"
    enabled: true

  - name: "export-heavy"
    key_type: "USER"
    endpoint: "POST /api/v1/export"
    algorithm: "TOKEN_BUCKET"
    limit: 10
    window_sec: 3600  # 10 exports per hour
    burst: 3
    refill_rate: 0.00278
    cost: 10  # each export costs 10 tokens
    enabled: true
```

---

## Appendix B: Key Interface Definitions

```go
// algorithm/interface.go
package algorithm

import "context"

// Decision represents the outcome of a rate limit check.
type Decision struct {
    Allowed      bool
    Remaining    int64
    Limit        int64
    ResetAtUnix  int64
    RetryAfterMs int64
}

// RateLimiter is the strategy interface for rate limiting algorithms.
type RateLimiter interface {
    // Check evaluates whether the request identified by key should be allowed.
    Check(ctx context.Context, key string, cost int) (*Decision, error)

    // Name returns the algorithm name for metrics and logging.
    Name() string
}
```

```go
// storage/interface.go
package storage

import "context"

// Adapter abstracts the underlying storage for rate limit state.
type Adapter interface {
    // EvalScript executes an atomic Lua script with the given keys and args.
    EvalScript(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error)

    // Ping checks storage connectivity.
    Ping(ctx context.Context) error

    // Close releases all resources.
    Close() error
}
```

---

## Appendix C: Quick-Start Commands

```bash
# 1. Clone and setup
git clone https://github.com/<you>/distributed-rate-limiter.git
cd distributed-rate-limiter

# 2. Start local infrastructure
docker compose -f deployments/docker/docker-compose.yml up -d

# 3. Run the service
go run ./cmd/server --config configs/config.yaml

# 4. Test a rate limit check
curl -s -X POST http://localhost:8080/v1/check \
  -H "Content-Type: application/json" \
  -d '{"client_id": "user_123", "endpoint": "GET /api/v1/users", "cost": 1}' | jq .

# 5. Run all tests
make test          # unit tests
make test-int      # integration tests (requires Docker)
make test-load     # load tests with k6

# 6. View metrics
open http://localhost:3000  # Grafana dashboard
```

---

> [!IMPORTANT]
> **Start with Phase 1.** Get a working in-memory rate limiter with one algorithm, full unit tests, and a single HTTP endpoint before touching Redis or Kubernetes. Each phase builds on the last and is independently demonstrable in an interview.
