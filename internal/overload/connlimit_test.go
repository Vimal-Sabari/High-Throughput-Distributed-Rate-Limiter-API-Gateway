package overload_test

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
)

func TestConnLimiterDisabledWhenZero(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen error: %v", err)
	}
	defer ln.Close()

	wrapped := overload.WrapListener(ln, 0)
	if wrapped != ln {
		t.Fatal("expected WrapListener with maxConns=0 to return original listener unchanged")
	}
}

func TestConnLimiterEnforcesCapAndDoubleCloseAndUnblocksAccept(t *testing.T) {
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen error: %v", err)
	}
	ln := overload.WrapListener(rawLn, 3)
	cc, ok := ln.(overload.ConnCounter)
	if !ok || cc.Limit() != 3 || cc.Active() != 0 {
		t.Fatalf("expected ConnCounter limit=3 active=0, got ok=%v limit=%d active=%d", ok, cc.Limit(), cc.Active())
	}

	type acceptRes struct {
		conn net.Conn
		err  error
	}
	accepted := make(chan acceptRes, 10)
	var acceptWG sync.WaitGroup
	acceptOne := func() {
		acceptWG.Add(1)
		go func() {
			defer acceptWG.Done()
			c, err := ln.Accept()
			accepted <- acceptRes{conn: c, err: err}
		}()
	}

	// Open 3 connections -> all 3 accepted cleanly.
	var clientConns []net.Conn
	var serverConns []net.Conn
	for i := 0; i < 3; i++ {
		acceptOne()
		c, err := net.Dial("tcp", rawLn.Addr().String())
		if err != nil {
			t.Fatalf("Dial %d failed: %v", i, err)
		}
		clientConns = append(clientConns, c)
		res := <-accepted
		if res.err != nil {
			t.Fatalf("Accept %d failed: %v", i, res.err)
		}
		serverConns = append(serverConns, res.conn)
	}

	// Start 4th Accept & 4th Dial -> Accept must remain blocked while 3 slots are active.
	acceptOne()
	c4, err := net.Dial("tcp", rawLn.Addr().String())
	if err != nil {
		t.Fatalf("Dial 4 failed: %v", err)
	}
	defer c4.Close()

	select {
	case res := <-accepted:
		t.Fatalf("4th Accept returned early while limit 3 saturated: %+v", res)
	case <-time.After(80 * time.Millisecond):
	}

	// Double Close on conn[0] frees ONLY 1 slot -> 4th Accept immediately succeeds!
	if cc.Active() != 3 {
		t.Fatalf("ConnCounter.Active() = %d, want 3 while saturated", cc.Active())
	}
	_ = serverConns[0].Close()
	_ = serverConns[0].Close()

	var sc4 net.Conn
	select {
	case res := <-accepted:
		if res.err != nil {
			t.Fatalf("4th Accept failed after release: %v", res.err)
		}
		sc4 = res.conn
	case <-time.After(2 * time.Second):
		t.Fatal("4th Accept did not unblock after closing conn[0]")
	}

	// While all 3 slots are active again (serverConns[1], serverConns[2], sc4), start a 5th Accept
	// and close the listener -> Accept MUST unblock immediately without waiting for active conns to close.
	acceptOne()
	time.Sleep(20 * time.Millisecond)
	if err := ln.Close(); err != nil {
		t.Fatalf("ln.Close error: %v", err)
	}
	select {
	case res := <-accepted:
		if res.err == nil {
			t.Fatal("expected error when closing listener with blocked Accept")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Accept did not unblock on listener Close")
	}

	_ = sc4.Close()
	_ = serverConns[1].Close()
	_ = serverConns[2].Close()
	for _, c := range clientConns {
		_ = c.Close()
	}
	acceptWG.Wait()
}

type tempErrListener struct {
	net.Listener
	errToReturn error
}

func (l *tempErrListener) Accept() (net.Conn, error) {
	if l.errToReturn != nil {
		return nil, l.errToReturn
	}
	return l.Listener.Accept()
}

func TestConnLimiterTempAcceptErrorDoesNotLeakSlot(t *testing.T) {
	fakeErr := errors.New("temporary accept failure")
	raw := &tempErrListener{errToReturn: fakeErr}
	ln := overload.WrapListener(raw, 1)

	for i := 0; i < 10; i++ {
		if _, err := ln.Accept(); !errors.Is(err, fakeErr) {
			t.Fatalf("Accept %d got %v, want %v", i, err, fakeErr)
		}
	}

	// Now back with real listener: slot must still be free.
	tcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen error: %v", err)
	}
	defer ln.Close()
	raw.errToReturn = nil
	raw.Listener = tcpLn

	done := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		done <- c
	}()
	c, err := net.Dial("tcp", tcpLn.Addr().String())
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer c.Close()

	select {
	case sc := <-done:
		if sc == nil {
			t.Fatal("expected non-nil server conn")
		}
		_ = sc.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("Accept blocked after temporary errors (slot leaked)")
	}
}

func TestConnLimiterCyclesDoNotLeakSlots(t *testing.T) {
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen error: %v", err)
	}
	ln := overload.WrapListener(rawLn, 4)
	defer ln.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			sc, err := ln.Accept()
			if err != nil {
				return
			}
			_ = sc.Close()
		}
	}()

	for i := 0; i < 1000; i++ {
		c, err := net.Dial("tcp", rawLn.Addr().String())
		if err != nil {
			t.Fatalf("cycle %d Dial failed: %v", i, err)
		}
		_ = c.Close()
	}
	<-done

	// Verify all 4 slots are still free afterward.
	var cs []net.Conn
	for i := 0; i < 4; i++ {
		acc := make(chan net.Conn, 1)
		go func() {
			sc, _ := ln.Accept()
			acc <- sc
		}()
		c, err := net.Dial("tcp", rawLn.Addr().String())
		if err != nil {
			t.Fatalf("post-cycle Dial %d failed: %v", i, err)
		}
		defer c.Close()
		sc := <-acc
		cs = append(cs, sc)
	}
	for _, sc := range cs {
		_ = sc.Close()
	}
}
