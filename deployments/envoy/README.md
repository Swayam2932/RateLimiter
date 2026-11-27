# Envoy integration boundary

The rate limiter exposes `POST /v1/check` and a gRPC `CheckRateLimit` method.
An Envoy host/WASM adapter can translate a trusted downstream identity, the
canonical route, and configured request cost into that check call. Continue the
request when `allowed` is true; otherwise return HTTP 429 and forward the
`Retry-After` and `X-RateLimit-*` decision headers.

The service does not ship an Envoy WASM binary. Envoy distributions use
different proxy-WASM SDKs and ABI versions, so the runtime-specific filter can
implement this contract without coupling the Go server to one Envoy build.
Extract identities only after the proxy has validated the corresponding
credential, and use server-side `endpoint_costs` for expensive routes.
