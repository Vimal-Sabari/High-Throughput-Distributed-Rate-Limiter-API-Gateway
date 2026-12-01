//go:build windows

package main

import (
	"context"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
)

// startReloadListener is a no-op on Windows because Windows does not support POSIX SIGHUP.
func startReloadListener(_ context.Context, _ *app.App) func() {
	return func() {}
}
