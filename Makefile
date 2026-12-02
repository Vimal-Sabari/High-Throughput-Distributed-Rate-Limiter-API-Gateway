.PHONY: build test race vet fmt run run-backend tidy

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
