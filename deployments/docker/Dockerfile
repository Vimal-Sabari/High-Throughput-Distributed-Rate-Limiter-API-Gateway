# Early development multi-stage Dockerfile for Module 10 testing.
# Production image hardening (distroless, pinned digests, SBOM/vuln scanning) is Module 18.
FROM golang:1.26-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /out/gateway ./cmd/gateway && \
    CGO_ENABLED=0 go build -o /out/mockbackend ./cmd/mockbackend

FROM alpine:3.21

RUN addgroup -S gateway && adduser -S -G gateway gateway
COPY --from=builder /out/gateway /usr/local/bin/gateway
COPY --from=builder /out/mockbackend /usr/local/bin/mockbackend

USER gateway
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/gateway"]
