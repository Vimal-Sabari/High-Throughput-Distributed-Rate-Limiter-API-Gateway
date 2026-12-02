// Package router compiles validated route configs into immutable snapshots
// and matches inbound HTTP requests onto upstream pools.
package router

import (
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

// Route is a compiled, immutable routing entry pointing to a validated Pool.
type Route struct {
	ID            string
	Host          string
	PathPrefix    string
	Pool          *upstream.Pool
	DefaultPolicy string
	Timeout       time.Duration
}

// Match holds the routing decision and snapshot policy registry for a single request.
type Match struct {
	RouteID       string
	Host          string
	PathPrefix    string
	Pool          *upstream.Pool
	DefaultPolicy string
	Timeout       time.Duration
	Registry      *policy.Registry
	CleanedPath   string
}
