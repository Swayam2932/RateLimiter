# Remaining Work to Complete the Project

The core implementation for Phases 1–7 is in place and has been tested locally. This checklist covers the work that still depends on a real GitHub repository, staging cluster, production policies, or external integration choices. The plan's multi-region, ML, and Envoy items are stretch integrations; their extension points and contracts are present, but their external systems are not configured here.

## 1. Configure and verify staging deployment

- [ ] Choose the GitHub repository, GHCR package visibility, Kubernetes cluster/context, and staging namespace.
- [ ] Add GitHub environment `staging` secret `KUBE_CONFIG_B64` and variable `KUBE_NAMESPACE`.
- [ ] Provision PostgreSQL and the six-node Redis Cluster, or select managed equivalents. Set the final service addresses in Helm values.
- [ ] Create namespace secrets `rate-limiter-secrets` (`DATABASE_URL`, `ADMIN_API_KEY`) and `redis-cluster-auth` (`REDIS_PASSWORD`). Keep production values in a secret manager.
- [ ] If the GHCR image is private, create a namespace image-pull secret and set `imagePullSecrets` in Helm values.
- [ ] Apply the Redis Cluster headless Service and StatefulSet, run the bootstrap Job, then verify all six nodes joined and `cluster_state:ok` before deploying the app.
- [ ] Set production rules, resource requests/limits, replica bounds, storage addresses, and any OTLP endpoint in a reviewed values file.
- [ ] Push to `main` and verify the GitHub CI, image publish, and staging deploy jobs. Exercise `/healthz`, `/readyz`, `/v1/check`, gRPC checks, admin rule changes, and Redis-backed decisions in staging.
- [ ] Run a staging smoke/E2E suite and verify rollback by redeploying the prior image tag.

See [deployment instructions](README.md#containers-kubernetes-and-cicd) and the [CI/CD workflow](.github/workflows/ci-cd.yml).

## 2. Complete production integrations

- [ ] **Adaptive quotas:** choose the traffic signals, model/control service API, safe minimum/maximum quota bounds, update interval, and expiry policy. Implement a `quota.Provider` adapter and wire it into server startup; verify provider errors follow the intended fail-open/fail-closed policy.
- [ ] **Multi-region coordination:** choose regions, quota weights, a global usage transport/store, sync interval, stale-data behavior, and tolerated over-admission. Implement `region.Coordinator` and connect regional quota results to `quota.Provider`. The plan suggests syncing every 5–10 seconds and accepting roughly 5–10% over-admission; confirm those values for the product.
- [ ] **Envoy WASM:** select the Envoy distribution/version and proxy-WASM SDK/ABI, then implement the target-specific filter that maps trusted identity, canonical route, and cost into the check API and translates denials into 429 responses and rate-limit headers.
- [ ] **WebSocket application behavior:** connect an application `OnMessage` handler and derive `X-Client-ID` from authenticated identity. The included server route currently provides a rate-limited echo handler for demonstration.
- [ ] **Trace export:** deploy or select an OTLP/HTTP collector, set `OTEL_EXPORTER_OTLP_ENDPOINT`, and verify traces arrive with useful sampling and retention settings.
- [ ] **SDK distribution (if consumers need installable packages):** choose Python package and npm names/registries, add release/version automation, and publish the clients.

## 3. Close production-readiness and plan test gaps

- [ ] Add the planned Go linter and dependency/container vulnerability scanning to CI (for example, golangci-lint and Trivy or govulncheck).
- [ ] Add coverage reporting and decide whether to enforce the plan's 85% coverage target.
- [ ] Add full Docker Compose E2E tests and a Redis outage/chaos test. Verify readiness, circuit-breaker recovery, and fail-open/fail-closed behavior during a real backend outage.
- [ ] Verify shared quota behavior across three independent service instances and against the deployed Redis Cluster, including failover and resharding behavior.
- [ ] Run sustained load and capacity tests in staging with production-like CPU, network, Redis, and Postgres. The completed local k6 run was 10 seconds at 1,000 checks/second; it does not establish the plan's 100K requests/second target.
- [ ] If enabling HPA by decisions/second, install/configure a Prometheus Adapter mapping for `ratelimit_decisions_total` to `ratelimit_decisions_per_second`; otherwise keep CPU-only autoscaling.
- [ ] Configure alert routing, dashboard access, retention, and on-call ownership for Prometheus/Grafana.
- [ ] Decide whether production release is manual or automated, and complete the production approval, rollback, and release checklist.

## 4. Deployment details to supply when ready

To complete the environment-specific items, provide or configure:

- GitHub repository and staging cluster/context/namespace.
- GHCR visibility and image-pull credentials, if private.
- PostgreSQL endpoint and credentials, Redis Cluster endpoint list and password.
- Desired region names/weights and the global synchronization service/API.
- Adaptive quota model/control API and policy bounds.
- Envoy version and proxy-WASM SDK/ABI.
- OTLP collector endpoint and any production load-test target/limits.
