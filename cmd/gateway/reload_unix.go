//go:build !windows

package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
)

// startReloadListener listens for SIGHUP signals and triggers atomic route reloads.
// The returned stop function unregisters the signal channel and waits for the listener goroutine to exit.
func startReloadListener(ctx context.Context, application *app.App) func() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGHUP)

	stopCh := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			case <-ch:
				_ = application.Reload(ctx)
			}
		}
	}()

	return func() {
		signal.Stop(ch)
		close(stopCh)
		<-done
	}
}
