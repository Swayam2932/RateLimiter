.PHONY: run run-redis test test-race test-int test-load bench redis-up redis-down proto fmt docker-build compose-up helm-lint

run:
	go run ./cmd/server --config configs/rules.yaml

run-redis:
	go run ./cmd/server --config configs/rules.yaml --storage redis

test:
	go test ./...

test-race:
	go test -race ./...

test-int:
	go test -count=1 ./internal/storage/redis ./internal/configstore/postgres

bench:
	go test -bench . -benchmem ./internal/algorithm ./internal/engine

test-load:
	k6 run test/load/k6/rate_limit_test.js

redis-up:
	docker compose -f deployments/docker/docker-compose.yml up -d redis

redis-down:
	docker compose -f deployments/docker/docker-compose.yml down

proto:
	buf generate api/proto --template buf.gen.yaml

fmt:
	gofmt -w $$(find cmd internal -name '*.go')

docker-build:
	docker build -f deployments/docker/Dockerfile -t rate-limiter:local .

compose-up:
	docker compose -f deployments/docker/docker-compose.yml up --build -d app

helm-lint:
	helm lint deployments/helm/rate-limiter
