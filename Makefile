.PHONY: build test race vet fmt run run-backend tidy redis-up redis-down test-redis compose-up compose-down quotacheck-compose obs-up obs-down dashcheck-static dashcheck-live bench-tools bench bench-save bench-compare loadtest-up loadtest-down loadtest-smoke loadtest-calibrate loadtest-run loadtest-report

BINARY := bin/gateway
MOCK_BINARY := bin/mockbackend
HASHKEY_BINARY := bin/hashkey
QUOTACHECK_BINARY := bin/quotacheck
DASHCHECK_BINARY := bin/dashcheck
BENCHREPORT_BINARY := bin/benchreport

build:
	go build -o $(BINARY) ./cmd/gateway
	go build -o $(MOCK_BINARY) ./cmd/mockbackend
	go build -o $(HASHKEY_BINARY) ./cmd/hashkey
	go build -o $(QUOTACHECK_BINARY) ./cmd/quotacheck
	go build -o $(DASHCHECK_BINARY) ./cmd/dashcheck
	go build -o $(BENCHREPORT_BINARY) ./cmd/benchreport

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

vet:
	go vet ./...

fmt:
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "The following files are not formatted with gofmt:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi

run:
	go run ./cmd/gateway

run-backend:
	go run ./cmd/mockbackend

tidy:
	go mod tidy

redis-up:
	docker compose -f deployments/compose/docker-compose.redis.yml up -d --wait

redis-down:
	docker compose -f deployments/compose/docker-compose.redis.yml down

test-redis:
	GATEWAY_TEST_REDIS_ADDR=$${GATEWAY_TEST_REDIS_ADDR:-127.0.0.1:6379} go test -race -count=1 ./internal/ratelimit/redisstore/... ./internal/app/...

compose-up:
	docker compose -f deployments/compose/docker-compose.yml up -d --build --wait

compose-down:
	docker compose -f deployments/compose/docker-compose.yml down

quotacheck-compose:
	QUOTACHECK_API_KEY=$${QUOTACHECK_API_KEY:-compose-demo-key} go run ./cmd/quotacheck \
		-targets http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083 \
		-path /api/users -algo tb -burst 20 -rate 50 -per 1s -duration 5s -concurrency 12

obs-up:
	docker compose -f deployments/compose/docker-compose.yml -f deployments/compose/docker-compose.observability.yml up -d --build --wait

obs-down:
	docker compose -f deployments/compose/docker-compose.yml -f deployments/compose/docker-compose.observability.yml down

dashcheck-static:
	go run ./cmd/dashcheck

dashcheck-live:
	go run ./cmd/dashcheck -live $${PROMETHEUS_URL:-http://127.0.0.1:9090}

BENCHSTAT_PKG := golang.org/x/perf/cmd/benchstat@v0.0.0-20261117185222-4febdb082b2c

bench-tools:
	go install $(BENCHSTAT_PKG)

bench:
	go test -run=^$$ -bench=. -benchmem -count=10 ./test/bench/...

bench-save:
	mkdir -p docs/perf/baseline
	go test -run=^$$ -bench=. -benchmem -count=10 ./test/bench/... | tee docs/perf/baseline/bench.txt

bench-compare:
	benchstat docs/perf/baseline/bench.txt docs/perf/after.txt

loadtest-up:
	GRAFANA_ADMIN_PASSWORD=$${GRAFANA_ADMIN_PASSWORD:-changeme-dev-only} docker compose -f deployments/compose/docker-compose.yml -f deployments/compose/docker-compose.observability.yml -f deployments/compose/docker-compose.loadtest.yml up -d --build --wait

loadtest-down:
	GRAFANA_ADMIN_PASSWORD=$${GRAFANA_ADMIN_PASSWORD:-changeme-dev-only} docker compose -f deployments/compose/docker-compose.yml -f deployments/compose/docker-compose.observability.yml -f deployments/compose/docker-compose.loadtest.yml --profile k6 down

loadtest-smoke:
	./scripts/loadtest/smoke.sh

loadtest-calibrate:
	./scripts/loadtest/calibrate.sh

loadtest-run:
	./scripts/loadtest/run_matrix.sh

loadtest-report:
	go run ./cmd/benchreport -runs-dir docs/perf/loadtest -update-benchmarks docs/BENCHMARKS.md
