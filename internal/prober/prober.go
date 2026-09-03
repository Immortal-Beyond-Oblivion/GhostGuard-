// Package prober performs instrumented outbound HTTP probes, capturing DNS, TCP, TLS, and
// TTFB phase timings via net/http/httptrace. See implementation.md Phase 3 for design rationale.
package prober

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"time"

	"github.com/ImmortalBeyondOblivion/GhostGuard_v1/internal/domain"
)

// Result bundles the outbound response metadata with the phase timings for a single attempt.
type Result struct {
	Timing     domain.LatencyTiming
	StatusCode int
	Err        error
}

// Prober performs instrumented outbound HTTP calls. It owns ONE http.Client, deliberately
// configured with DisableKeepAlives so every probe establishes a fresh connection — a
// monitoring tool that silently reuses pooled connections would zero out its own DNS/TCP/TLS
// timings after the first probe to any given host. See implementation.md §3.2.
type Prober struct {
	client *http.Client
}

// New builds a Prober whose dedicated http.Client never reuses connections, so DNS/TCP/TLS
// timings are captured fresh on every single call.
func New(dialTimeout, tlsHandshakeTimeout, responseHeaderTimeout time.Duration) *Prober {
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   dialTimeout,
			KeepAlive: -1, // disable TCP keep-alive probing on idle conns we won't reuse anyway
		}).DialContext,
		TLSHandshakeTimeout:   tlsHandshakeTimeout,
		ResponseHeaderTimeout: responseHeaderTimeout,
		DisableKeepAlives:     true, // force a fresh connection (and fresh DNS/TCP/TLS timing) every call
		ForceAttemptHTTP2:     true,
	}
	return &Prober{
		client: &http.Client{Transport: transport},
	}
}

// Probe executes a single instrumented HTTP round trip against targetURL. The caller supplies
// a context already carrying the desired timeout — the retry loop (Phase 6) wraps each attempt
// in its own context.WithTimeout.
func (p *Prober) Probe(ctx context.Context, method, targetURL string) Result {
	var timing domain.LatencyTiming

	req, err := http.NewRequestWithContext(ctx, method, targetURL, nil)
	if err != nil {
		return Result{Err: fmt.Errorf("build request: %w", err)}
	}

	trace := &httptrace.ClientTrace{
		DNSStart: func(info httptrace.DNSStartInfo) {
			timing.DNSStart = time.Now()
		},
		DNSDone: func(info httptrace.DNSDoneInfo) {
			timing.DNSDone = time.Now()
			if !timing.DNSStart.IsZero() {
				timing.DNSDurationMS = ms(timing.DNSDone.Sub(timing.DNSStart))
			}
		},
		ConnectStart: func(network, addr string) {
			if timing.ConnectStart.IsZero() { // keep the FIRST dial attempt's start (Happy Eyeballs safe)
				timing.ConnectStart = time.Now()
			}
		},
		ConnectDone: func(network, addr string, err error) {
			timing.ConnectDone = time.Now() // keep the LAST dial attempt's completion
			if !timing.ConnectStart.IsZero() {
				timing.TCPDurationMS = ms(timing.ConnectDone.Sub(timing.ConnectStart))
			}
		},
		TLSHandshakeStart: func() {
			timing.TLSStart = time.Now()
		},
		TLSHandshakeDone: func(state tls.ConnectionState, err error) {
			timing.TLSDone = time.Now()
			if !timing.TLSStart.IsZero() {
				timing.TLSDurationMS = ms(timing.TLSDone.Sub(timing.TLSStart))
			}
		},
		GotConn: func(info httptrace.GotConnInfo) {
			timing.ConnReused = info.Reused
		},
		GotFirstResponseByte: func() {
			timing.FirstByteAt = time.Now()
			if !timing.RequestStart.IsZero() {
				timing.TTFBMS = ms(timing.FirstByteAt.Sub(timing.RequestStart))
			}
		},
	}

	timing.RequestStart = time.Now()
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))

	resp, err := p.client.Do(req)
	timing.TotalMS = ms(time.Since(timing.RequestStart))

	if err != nil {
		return Result{Timing: timing, Err: err}
	}
	defer resp.Body.Close()
	// Drain the body so the underlying connection resources are released cleanly. Even with
	// DisableKeepAlives (so we never reuse this connection), the transport still needs the
	// body fully read/closed to avoid leaking the goroutine reading off the socket.
	_, _ = io.Copy(io.Discard, resp.Body)

	return Result{Timing: timing, StatusCode: resp.StatusCode}
}

func ms(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}
