package faultproxy_test

import (
	"bytes"
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/faultproxy"
)

func startEchoServer(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen echo: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()
	return ln.Addr().String(), func() {
		_ = ln.Close()
		<-done
	}
}

func TestFaultProxyModesAndCleanShutdown(t *testing.T) {
	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()

	runtime.Gosched()
	baseline := runtime.NumGoroutine()

	px, err := faultproxy.New(echoAddr)
	if err != nil {
		t.Fatalf("faultproxy.New: %v", err)
	}

	// 1. Pass forwards bytes cleanly.
	conn, err := net.DialTimeout("tcp", px.Addr(), time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatalf("Write pass: %v", err)
	}
	buf := make([]byte, 16)
	n, err := conn.Read(buf)
	if err != nil || !bytes.Equal(buf[:n], []byte("ping")) {
		t.Fatalf("Pass read = %q, err=%v", buf[:n], err)
	}

	// 2. Live connection switches to Blackhole -> read times out while socket stays open.
	px.SetMode(faultproxy.Blackhole)
	_ = conn.SetDeadline(time.Now().Add(80 * time.Millisecond))
	if _, err := conn.Write([]byte("hole")); err != nil {
		t.Fatalf("Write blackhole: %v", err)
	}
	_, err = conn.Read(buf)
	if ne, ok := err.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("expected timeout in Blackhole mode, got %v", err)
	}

	// 3. Refuse drops existing connection AND rejects new connections.
	px.SetMode(faultproxy.Refuse)
	time.Sleep(20 * time.Millisecond)
	_ = conn.SetDeadline(time.Now().Add(200 * time.Millisecond))
	_, err = conn.Read(buf)
	if err == nil {
		t.Fatal("expected error reading from connection closed by Refuse")
	}
	_ = conn.Close()

	connRefused, dialErr := net.DialTimeout("tcp", px.Addr(), 200*time.Millisecond)
	if dialErr == nil {
		_ = connRefused.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		_, rErr := connRefused.Read(buf)
		_ = connRefused.Close()
		if rErr == nil {
			t.Fatal("expected Refuse connection to fail immediately")
		}
	}

	// 4. Latency adds configured delay cleanly.
	px.SetMode(faultproxy.Latency(60 * time.Millisecond))
	connLat, err := net.DialTimeout("tcp", px.Addr(), time.Second)
	if err != nil {
		t.Fatalf("Dial latency: %v", err)
	}
	start := time.Now()
	_ = connLat.SetDeadline(time.Now().Add(time.Second))
	if _, err := connLat.Write([]byte("delay")); err != nil {
		t.Fatalf("Write latency: %v", err)
	}
	n, err = connLat.Read(buf)
	elapsed := time.Since(start)
	_ = connLat.Close()
	if err != nil || string(buf[:n]) != "delay" {
		t.Fatalf("Latency read = %q, err=%v", buf[:n], err)
	}
	if elapsed < 50*time.Millisecond {
		t.Fatalf("Latency mode returned too fast (%v < 50ms)", elapsed)
	}

	// 5. Close tears down everything cleanly with no leaked goroutines.
	if err := px.Close(); err != nil {
		t.Fatalf("px.Close(): %v", err)
	}
	if err := px.Close(); err != nil {
		t.Fatalf("second px.Close(): %v", err)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for runtime.NumGoroutine() > baseline+2 && time.Now().Before(deadline) {
		runtime.Gosched()
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseline+2 {
		t.Fatalf("goroutine leak after Close(): baseline=%d got=%d", baseline, got)
	}
}
