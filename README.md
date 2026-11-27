# Distributed Rate Limiter

A Go HTTP and gRPC service that enforces per-client quotas with token bucket,
sliding window, and leaky bucket algorithms. It supports concurrency-safe
in-memory state for development and Redis-backed atomic decisions for shared
quotas across service instances.

## Run locally

Requires Go 1.25 or newer.

```sh
go run ./cmd/server --config configs/rules.yaml
```

Check a request:

```sh
curl -i -X POST http://localhost:8080/v1/check \
  -H 'Content-Type: application/json' \
  -d '{"client_id":"user_123","endpoint":"/api/v1/users","cost":1}'
```

The service returns `200` when allowed, `429` when limited, JSON decision
details, and `X-RateLimit-*` plus `Retry-After` headers. `/healthz` returns
`204` while the HTTP process is running.

## Use Redis

Start Redis with Docker Compose, then select the Redis storage backend:

```sh
docker compose -f deployments/docker/docker-compose.yml up -d redis
go run ./cmd/server --config configs/rules.yaml --storage redis
```

Set `REDIS_ADDR` to use another Redis host (default `127.0.0.1:6379`), and
`REDIS_PASSWORD` when the Redis instance requires authentication. The
adapter loads its Lua scripts at startup and uses Redis `EVALSHA`
with automatic `EVAL` fallback if Redis has not cached the script.

## PostgreSQL rules, admin API, and gRPC

The Compose PostgreSQL service maps to host port `5433` by default because
`5432` is often already used by a local PostgreSQL installation. Start it and
run the service with persistent rules and both API transports:

```sh
docker compose -f deployments/docker/docker-compose.yml up -d postgres redis
ADMIN_API_KEY=replace-this-for-local-use \
DATABASE_URL='postgres://ratelimiter:dev-password@127.0.0.1:5433/ratelimiter?sslmode=disable' \
go run ./cmd/server --config configs/rules.yaml --storage redis --rules-store postgres
```

HTTP listens on `:8080`; gRPC listens on `:9090`. Admin REST routes under
`/v1/rules` and `/v1/usage/{client_id}` require `Authorization: Bearer ...`.
Rule changes reload immediately on the instance receiving the write and are
also polled from PostgreSQL every five seconds by other instances. Usage is a
per-instance snapshot of the latest decision for each client, rule, and
endpoint.

The protobuf source is `api/proto/ratelimiter/v1/ratelimiter.proto`. Regenerate
stubs with `make proto` after installing Buf and the Go protobuf plugins.

## Resilience and performance options

Rules accept `failure_strategy: FAIL_OPEN` or `FAIL_CLOSED`; the default is
closed. Redis errors trip a circuit breaker after five failures and the breaker
tries a half-open probe after 30 seconds. Override those settings with
`REDIS_BREAKER_THRESHOLD` and `REDIS_BREAKER_RECOVERY` (Go duration syntax).
`--l1-denial-ttl=250ms` caches only rejected decisions locally; set it to `0`
to disable that optimization.

Quota sharding is opt-in per rule with `shard_count`. Run each gateway with a
stable unique `--shard-id` from `0` to `shard_count-1`. The policy quota is
partitioned evenly across shards to keep aggregate admissions bounded; each
gateway reports its own shard quota. This trades quota utilization on uneven
traffic for lower contention on hot keys.

`make bench` runs the in-memory benchmarks. `make test-load` runs the k6 script;
set `BASE_URL`, `RATE`, and `DURATION` to select the target and load.

## Observability

`/metrics` exposes Prometheus counters, latency histograms, active rules, Redis
pool use, and breaker state. `/healthz` checks the process; `/readyz` also pings
the selected storage backend. Start the local monitoring UI with:

```sh
docker compose -f deployments/docker/docker-compose.yml up -d prometheus grafana
```

Prometheus is at `http://localhost:9091`; Grafana is at `http://localhost:3000`
(`admin` / `dev-admin-password` for this local Compose setup). The provisioned
dashboard is named **Rate Limiter Overview**. Set
`OTEL_EXPORTER_OTLP_ENDPOINT` to a reachable OTLP/HTTP collector URL to export
OpenTelemetry traces.

## Containers, Kubernetes, and CI/CD

Build the static, non-root production image or start the full local stack:

```sh
docker build -f deployments/docker/Dockerfile -t rate-limiter:local .
docker compose -f deployments/docker/docker-compose.yml up --build -d app
```

The Compose `app` service uses local Redis and PostgreSQL, with a development
admin key. Do not reuse that key outside local development. The app publishes
HTTP on host port `8081` (container port `8080`) and gRPC on host port `9092`
(container port `9090`). Override with `HTTP_PORT` or `GRPC_PORT` if needed.

The Helm chart is in `deployments/helm/rate-limiter`. It expects a Redis endpoint
list (comma separated by the service), PostgreSQL, and Kubernetes secret
`rate-limiter-secrets` with `DATABASE_URL` and `ADMIN_API_KEY`; Redis Cluster
also expects `redis-cluster-auth` with `REDIS_PASSWORD`. Update the addresses
and rule configuration for your environment before installing:

```sh
helm lint deployments/helm/rate-limiter
helm upgrade --install rate-limiter deployments/helm/rate-limiter \
  --namespace rate-limiter --create-namespace
```

`deployments/kubernetes/redis-cluster` contains a six-node Redis Cluster
StatefulSet and bootstrap Job. Create the secrets first, for example:

```sh
kubectl create namespace rate-limiter
kubectl create secret generic redis-cluster-auth --namespace rate-limiter \
  --from-literal=REDIS_PASSWORD='use-a-generated-password'
kubectl create secret generic rate-limiter-secrets --namespace rate-limiter \
  --from-literal=DATABASE_URL='postgres://user:password@postgres.example:5432/ratelimiter?sslmode=require' \
  --from-literal=ADMIN_API_KEY='use-a-separate-generated-key'
```

Apply the headless Service and StatefulSet, then apply the bootstrap Job:

```sh
kubectl apply --namespace rate-limiter -f deployments/kubernetes/redis-cluster/service.yaml
kubectl apply --namespace rate-limiter -f deployments/kubernetes/redis-cluster/statefulset.yaml
kubectl apply --namespace rate-limiter -f deployments/kubernetes/redis-cluster/bootstrap-job.yaml
```

The rate limiter uses go-redis cluster routing when `REDIS_ADDR` contains multiple
comma-separated node addresses. For non-Kubernetes databases, use an external
PostgreSQL service and keep its connection string in the Kubernetes Secret.
The optional decisions-per-second HPA metric requires a Prometheus Adapter rule
that exposes `ratelimit_decisions_total` as
`ratelimit_decisions_per_second`; CPU autoscaling works without that adapter.

`.github/workflows/ci-cd.yml` runs formatting, vet, race tests with Redis and
PostgreSQL service containers, builds the image, and publishes it to GHCR. A
push to `main` deploys the image to the GitHub `staging` environment using the
Helm chart. To enable that job, configure staging secret `KUBE_CONFIG_B64`
(base64 kubeconfig) and repository/environment variable `KUBE_NAMESPACE`.
Create the two application Redis/Postgres secrets above in that namespace, and
configure GHCR image pulls on the cluster if the package is private.
Set `imagePullSecrets` in Helm values to the name of that namespace's GHCR pull
secret when the package is private.
`release-please.yml` opens versioned release PRs and changelog entries from
Conventional Commits. No cluster credentials or staging target are stored in
this repository.

## Phase 7 extensions

Rules can price exact endpoints with server-side costs. For example:

```yaml
endpoint_costs:
  /search: 1
  /export: 10
```

These configured costs override a request's `cost` field, so clients cannot
lower the charge for a priced endpoint. Leaky bucket uses `burst_capacity` as
the maximum queued work and `refill_rate` as the drain rate.
The ready-to-run example in `configs/rules.phase7.yaml` includes priced
operations, WebSocket policies, and a leaky-bucket export route; run it with
`go run ./cmd/server --config configs/rules.phase7.yaml`.

`/v1/ws` checks the connection before upgrading, then checks every message
against a separate `{endpoint}/message` policy. The default handler echoes
messages; applications can provide `OnMessage`. Use an authenticated identity
when setting `X-Client-ID` or the `client_id` query parameter.

Minimal HTTP clients are in `sdk/python` and `sdk/node`. Run their local tests
with `python3 -m unittest -v` from `sdk/python`, and `node --test` from
`sdk/node`.

Adaptive policy integrations implement `internal/quota.Provider`; the local
expiring `quota.Overrides` implementation supports tests and embedded control
planes. Multi-region integrations implement `internal/region.Coordinator`,
and `PartitionQuota` deterministically divides a global cap by region weights.
Those interfaces leave model selection, cross-region transport, synchronization
interval, and the accepted consistency window to the deployment. The existing
HTTP/gRPC check API is the integration boundary for an Envoy filter; a WASM
runtime module requires the target Envoy SDK and filter ABI, which are not part
of this Go service.

## Tests

```sh
go test ./...       # unit tests; Redis integration test skips if Redis is down
go test -race ./... # concurrency checks
make test-int       # Redis atomicity test; requires Redis at REDIS_ADDR
```
