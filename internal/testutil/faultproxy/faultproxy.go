// Package faultproxy provides a deterministic TCP fault-injection proxy for testing
// Redis timeouts, refused connections, and network latency without external tooling.
package faultproxy

import (
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

type modeKind int

const (
	kindPass modeKind = iota
	kindBlackhole
	kindRefuse
	kindLatency
)

// Mode selects the fault behavior applied to new and existing proxy connections.
type Mode struct {
	kind  modeKind
	delay time.Duration
}

var (
	// Pass forwards all TCP bytes normally without added delay.
	Pass = Mode{kind: kindPass}
	// Blackhole keeps existing and new connections open while stopping byte forwarding.
	Blackhole = Mode{kind: kindBlackhole}
	// Refuse immediately closes active connections and rejects new connections on accept.
	Refuse = Mode{kind: kindRefuse}
)

// Latency returns a Mode that forwards bytes normally after sleeping delay per chunk.
func Latency(d time.Duration) Mode {
	if d < 0 {
		d = 0
	}
	return Mode{kind: kindLatency, delay: d}
}

type connPair struct {
	client   net.Conn
	upstream net.Conn
}

// Proxy listens on a local loopback port and forwards TCP traffic to targetAddr
// according to the currently configured Mode.
type Proxy struct {
	targetAddr string
	ln         net.Listener

	mu     sync.Mutex
	mode   Mode
	notify chan struct{}
	closed bool
	conns  map[*connPair]struct{}
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// New starts a fault-injecting TCP proxy listening on 127.0.0.1:0 forwarding to targetAddr.
func New(targetAddr string) (*Proxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &Proxy{
		targetAddr: targetAddr,
		ln:         ln,
		mode:       Pass,
		notify:     make(chan struct{}),
		conns:      make(map[*connPair]struct{}),
		stopCh:     make(chan struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	return p, nil
}

// Addr returns the host:port address clients should connect to.
func (p *Proxy) Addr() string {
	return p.ln.Addr().String()
}

// SetMode changes the proxy's fault mode dynamically across new and existing connections.
func (p *Proxy) SetMode(mode Mode) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.mode = mode
	close(p.notify)
	p.notify = make(chan struct{})

	var toClose []*connPair
	if mode.kind == kindRefuse {
		for cp := range p.conns {
			toClose = append(toClose, cp)
		}
	}
	p.mu.Unlock()

	for _, cp := range toClose {
		_ = cp.client.Close()
		if cp.upstream != nil {
			_ = cp.upstream.Close()
		}
	}
}

// Close stops accepting connections, tears down all active connections, and waits for all
// proxy goroutines to exit cleanly. Safe to call multiple times.
func (p *Proxy) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		p.wg.Wait()
		return nil
	}
	p.closed = true
	close(p.stopCh)
	close(p.notify)
	var toClose []*connPair
	for cp := range p.conns {
		toClose = append(toClose, cp)
	}
	p.mu.Unlock()

	err := p.ln.Close()
	for _, cp := range toClose {
		_ = cp.client.Close()
		if cp.upstream != nil {
			_ = cp.upstream.Close()
		}
	}
	p.wg.Wait()
	return err
}

func (p *Proxy) currentMode() (Mode, <-chan struct{}) {
	p.mu.Lock()
	m := p.mode
	ch := p.notify
	p.mu.Unlock()
	return m, ch
}

func (p *Proxy) acceptLoop() {
	defer p.wg.Done()
	for {
		c, err := p.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			select {
			case <-p.stopCh:
				return
			default:
				continue
			}
		}

		mode, _ := p.currentMode()
		if mode.kind == kindRefuse {
			_ = c.Close()
			continue
		}

		p.wg.Add(1)
		go p.handleConn(c)
	}
}

func (p *Proxy) handleConn(client net.Conn) {
	defer p.wg.Done()

	mode, notifyCh := p.currentMode()
	if mode.kind == kindRefuse {
		_ = client.Close()
		return
	}

	// Register client immediately so Refuse/Close can abort even blackholed handshakes.
	cp := &connPair{client: client}
	if !p.trackConn(cp) {
		_ = client.Close()
		return
	}
	defer p.untrackConn(cp)

	// If opened during Blackhole, hold the TCP connection open without dialing/forwarding until mode changes.
	for mode.kind == kindBlackhole {
		select {
		case <-p.stopCh:
			_ = client.Close()
			return
		case <-notifyCh:
			mode, notifyCh = p.currentMode()
			if mode.kind == kindRefuse {
				_ = client.Close()
				return
			}
		}
	}

	upstream, err := (&net.Dialer{Timeout: 2 * time.Second}).Dial("tcp", p.targetAddr)
	if err != nil {
		_ = client.Close()
		return
	}

	p.mu.Lock()
	if p.closed || p.mode.kind == kindRefuse {
		p.mu.Unlock()
		_ = client.Close()
		_ = upstream.Close()
		return
	}
	cp.upstream = upstream
	p.mu.Unlock()

	var pairWG sync.WaitGroup
	pairWG.Add(2)
	go func() {
		defer pairWG.Done()
		p.forward(upstream, client)
		_ = upstream.Close()
		_ = client.Close()
	}()
	go func() {
		defer pairWG.Done()
		p.forward(client, upstream)
		_ = client.Close()
		_ = upstream.Close()
	}()
	pairWG.Wait()
}

func (p *Proxy) forward(dst, src net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if !p.writeWithFault(dst, buf[:n]) {
				return
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return
			}
			return
		}
	}
}

func (p *Proxy) writeWithFault(dst net.Conn, data []byte) bool {
	for {
		mode, notifyCh := p.currentMode()
		switch mode.kind {
		case kindRefuse:
			return false
		case kindBlackhole:
			// Hold bytes without forwarding until mode leaves Blackhole or proxy stops.
			select {
			case <-p.stopCh:
				return false
			case <-notifyCh:
				continue
			}
		case kindLatency:
			if mode.delay > 0 {
				t := time.NewTimer(mode.delay)
				select {
				case <-p.stopCh:
					t.Stop()
					return false
				case <-t.C:
				}
			}
			_, err := dst.Write(data)
			return err == nil
		default:
			_, err := dst.Write(data)
			return err == nil
		}
	}
}

func (p *Proxy) trackConn(cp *connPair) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.conns[cp] = struct{}{}
	return true
}

func (p *Proxy) untrackConn(cp *connPair) {
	p.mu.Lock()
	delete(p.conns, cp)
	p.mu.Unlock()
}
