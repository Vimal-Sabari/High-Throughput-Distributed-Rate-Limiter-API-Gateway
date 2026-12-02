package overload

import (
	"net"
	"sync"
)

// WrapListener wraps ln with an active-connection semaphore of size maxConns using stdlib primitives.
// If maxConns <= 0 or ln is nil, ln is returned unchanged.
//
// Accept acquires a semaphore slot BEFORE calling ln.Accept. When all maxConns slots are occupied,
// Accept blocks cleanly (leaving new TCP SYNs in the kernel listen backlog where clients queue or
// hit TCP connect timeouts) until an existing connection closes or the listener itself closes.
func WrapListener(ln net.Listener, maxConns int) net.Listener {
	if ln == nil || maxConns <= 0 {
		return ln
	}
	return &connLimitedListener{
		Listener: ln,
		sem:      make(chan struct{}, maxConns),
		done:     make(chan struct{}),
	}
}

type connLimitedListener struct {
	net.Listener
	sem       chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func (l *connLimitedListener) Accept() (net.Conn, error) {
	select {
	case <-l.done:
		return nil, net.ErrClosed
	case l.sem <- struct{}{}:
	}

	// Re-check closure in case Close raced with semaphore slot acquisition.
	select {
	case <-l.done:
		<-l.sem
		return nil, net.ErrClosed
	default:
	}

	conn, err := l.Listener.Accept()
	if err != nil {
		// Release the pre-acquired slot on temporary or permanent Accept errors.
		<-l.sem
		return nil, err
	}
	return &limitedConn{Conn: conn, sem: l.sem}, nil
}

func (l *connLimitedListener) Close() error {
	l.closeOnce.Do(func() {
		close(l.done)
	})
	return l.Listener.Close()
}

type limitedConn struct {
	net.Conn
	sem       chan struct{}
	closeOnce sync.Once
}

func (c *limitedConn) Close() error {
	err := c.Conn.Close()
	c.closeOnce.Do(func() {
		<-c.sem
	})
	return err
}
