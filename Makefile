.PHONY: build test race vet fmt run tidy

BINARY := bin/gateway

build:
	go build -o $(BINARY) ./cmd/gateway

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

tidy:
	go mod tidy
