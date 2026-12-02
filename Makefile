.PHONY: build test race vet fmt run run-backend tidy redis-up redis-down test-redis

BINARY := bin/gateway
MOCK_BINARY := bin/mockbackend
HASHKEY_BINARY := bin/hashkey

build:
	go build -o $(BINARY) ./cmd/gateway
	go build -o $(MOCK_BINARY) ./cmd/mockbackend
	go build -o $(HASHKEY_BINARY) ./cmd/hashkey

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
