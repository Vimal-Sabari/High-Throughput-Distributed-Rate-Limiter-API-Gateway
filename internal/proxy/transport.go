// Package proxy implements the single-upstream HTTP reverse proxy and connection pool.
package proxy

import (
	"net"
	"net/http"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
)

// NewTransport creates a single shared, long-lived *http.Transport cloned from
// http.DefaultTransport and tuned for high-concurrency upstream pooling.
func NewTransport(cfg config.ProxyConfig) *http.Transport {
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}

	dialer := &net.Dialer{
		Timeout:   cfg.DialTimeout,
		KeepAlive: 30 * time.Second,
	}

	tr.DialContext = dialer.DialContext
	tr.TLSHandshakeTimeout = cfg.TLSHandshakeTimeout
	tr.ResponseHeaderTimeout = cfg.ResponseHeaderTimeout
	tr.IdleConnTimeout = cfg.IdleConnTimeout
	tr.MaxIdleConns = cfg.MaxIdleConns

	// Go's http.DefaultTransport sets MaxIdleConnsPerHost to 2 (http.DefaultMaxIdleConnsPerHost).
	// For an API gateway talking to an upstream at high concurrency, keeping only 2 idle
	// connections causes constant TCP/TLS connection churn and ephemeral port exhaustion.
	tr.MaxIdleConnsPerHost = cfg.MaxIdleConnsPerHost

	return tr
}
