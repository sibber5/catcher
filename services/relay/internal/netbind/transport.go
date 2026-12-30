// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package netbind

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"strings"
	"time"
)

const (
	defaultKeepAlive = 30 * time.Second
	maxRedirects     = 10
)

var (
	// ErrPlainHTTPDisallowed is returned when a request uses a non-HTTPS scheme
	// outside the configured allowlist or uses an unsupported scheme.
	ErrPlainHTTPDisallowed = errors.New("netbind: plain HTTP disallowed")

	// ErrRedirectBlocked is returned when a redirect attempts a scheme downgrade,
	// violates host restrictions, exceeds the redirect limit, or occurs on a
	// downstream client where redirects are disabled.
	ErrRedirectBlocked = errors.New("netbind: redirect blocked")
)

// UpstreamConfig configures the HTTP client used to fetch upstream transit feeds.
type UpstreamConfig struct {
	BindIP                       string
	AllowPlainHTTP               bool
	AllowedPlainHTTPHosts        []string
	AllowCrossHostHTTPSRedirects bool
	RootCAs                      *x509.CertPool
	DialTimeout                  time.Duration
	TLSHandshakeTimeout          time.Duration
	ResponseHeaderTimeout        time.Duration
	IdleConnTimeout              time.Duration
}

// DownstreamConfig configures the HTTP client used to push snapshots downstream.
type DownstreamConfig struct {
	BindIP                    string
	AllowLoopbackHTTPForTests bool
	RootCAs                   *x509.CertPool
	DialTimeout               time.Duration
	TLSHandshakeTimeout       time.Duration
	ResponseHeaderTimeout     time.Duration
}

// NewUpstreamClient builds an HTTP client bound to cfg.BindIP with compression
// disabled and TLS 1.2+ enforced (auto-negotiating TLS 1.3 when supported).
// Plain HTTP is rejected unless cfg.AllowPlainHTTP is true and req.URL.Host
// matches an entry in cfg.AllowedPlainHTTPHosts case-insensitively.
func NewUpstreamClient(cfg UpstreamConfig) (*http.Client, error) {
	dialer, err := NewBoundDialer(cfg.BindIP, cfg.DialTimeout, defaultKeepAlive)
	if err != nil {
		return nil, err
	}

	allowedHosts := make(map[string]struct{}, len(cfg.AllowedPlainHTTPHosts))
	for _, host := range cfg.AllowedPlainHTTPHosts {
		normalized := strings.ToLower(strings.TrimSpace(host))
		if normalized != "" {
			allowedHosts[normalized] = struct{}{}
		}
	}

	transport := &http.Transport{
		DialContext:           dialer.DialContext,
		DisableCompression:    true,
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   cfg.TLSHandshakeTimeout,
		ResponseHeaderTimeout: cfg.ResponseHeaderTimeout,
		IdleConnTimeout:       cfg.IdleConnTimeout,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    cfg.RootCAs,
		},
	}

	guard := &guardedRoundTripper{
		base:                  transport,
		allowPlainHTTP:        cfg.AllowPlainHTTP,
		allowedPlainHTTPHosts: allowedHosts,
	}

	return &http.Client{
		Transport:     guard,
		CheckRedirect: upstreamCheckRedirect(cfg.AllowCrossHostHTTPSRedirects),
	}, nil
}

// NewDownstreamClient builds an HTTP client bound to cfg.BindIP with compression
// disabled, TLS 1.3 strictly enforced, and all redirects blocked so bearer
// credentials are never forwarded. Plain HTTP is rejected except for loopback
// IP literals when cfg.AllowLoopbackHTTPForTests is true.
func NewDownstreamClient(cfg DownstreamConfig) (*http.Client, error) {
	dialer, err := NewBoundDialer(cfg.BindIP, cfg.DialTimeout, defaultKeepAlive)
	if err != nil {
		return nil, err
	}

	transport := &http.Transport{
		DialContext:           dialer.DialContext,
		DisableCompression:    true,
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   cfg.TLSHandshakeTimeout,
		ResponseHeaderTimeout: cfg.ResponseHeaderTimeout,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS13,
			RootCAs:    cfg.RootCAs,
		},
	}

	guard := &guardedRoundTripper{
		base:              transport,
		allowLoopbackHTTP: cfg.AllowLoopbackHTTPForTests,
	}

	return &http.Client{
		Transport: guard,
		CheckRedirect: func(req *http.Request, _ []*http.Request) error {
			host := ""
			if req != nil && req.URL != nil {
				host = req.URL.Host
			}
			return fmt.Errorf("%w: downstream redirects disabled (target host %q)", ErrRedirectBlocked, host)
		},
	}, nil
}

type guardedRoundTripper struct {
	base                  http.RoundTripper
	allowPlainHTTP        bool
	allowedPlainHTTPHosts map[string]struct{}
	allowLoopbackHTTP     bool
}

var _ http.RoundTripper = (*guardedRoundTripper)(nil)

// CloseIdleConnections forwards idle-connection cleanup to the underlying transport.
func (g *guardedRoundTripper) CloseIdleConnections() {
	if g == nil || g.base == nil {
		return
	}
	if ci, ok := g.base.(interface{ CloseIdleConnections() }); ok {
		ci.CloseIdleConnections()
	}
}

func (g *guardedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("netbind: request URL is nil")
	}

	scheme := strings.ToLower(req.URL.Scheme)
	switch scheme {
	case "https":
		return g.base.RoundTrip(req)
	case "http":
		if g.allowPlainHTTP {
			hostKey := strings.ToLower(req.URL.Host)
			if _, ok := g.allowedPlainHTTPHosts[hostKey]; ok {
				return g.base.RoundTrip(req)
			}
		}
		if g.allowLoopbackHTTP && isLoopbackHost(req.URL.Hostname()) {
			return g.base.RoundTrip(req)
		}
		return nil, fmt.Errorf("%w: host %q", ErrPlainHTTPDisallowed, req.URL.Host)
	default:
		return nil, fmt.Errorf("%w: unsupported scheme %q", ErrPlainHTTPDisallowed, scheme)
	}
}

func isLoopbackHost(hostname string) bool {
	addr, err := netip.ParseAddr(hostname)
	if err != nil {
		return false
	}
	return addr.Unmap().IsLoopback()
}

func upstreamCheckRedirect(allowCrossHostHTTPS bool) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		if len(via) == 0 {
			return nil
		}
		if len(via) >= maxRedirects {
			return fmt.Errorf("%w: stopped after %d redirects", ErrRedirectBlocked, maxRedirects)
		}

		prev := via[len(via)-1]
		if prev == nil || prev.URL == nil || req == nil || req.URL == nil {
			return fmt.Errorf("%w: redirect URL is nil", ErrRedirectBlocked)
		}

		prevScheme := strings.ToLower(prev.URL.Scheme)
		nextScheme := strings.ToLower(req.URL.Scheme)
		if nextScheme != "https" && nextScheme != "http" {
			return fmt.Errorf("%w: unsupported redirect scheme %q", ErrRedirectBlocked, nextScheme)
		}
		if prevScheme == "https" && nextScheme == "http" {
			return fmt.Errorf("%w: HTTPS to HTTP downgrade to host %q", ErrRedirectBlocked, req.URL.Host)
		}

		sameHost := strings.EqualFold(prev.URL.Host, req.URL.Host)
		if !sameHost {
			if !allowCrossHostHTTPS {
				return fmt.Errorf("%w: cross-host redirect from %q to %q", ErrRedirectBlocked, prev.URL.Host, req.URL.Host)
			}
			if prevScheme != "https" || nextScheme != "https" {
				return fmt.Errorf("%w: cross-host redirect requires HTTPS (got %q to %q)", ErrRedirectBlocked, prevScheme, nextScheme)
			}
		}

		originHost := ""
		if via[0] != nil && via[0].URL != nil {
			originHost = via[0].URL.Host
		}
		leftOrigin := !sameHost || !strings.EqualFold(originHost, req.URL.Host)
		for _, hop := range via[1:] {
			if hop == nil || hop.URL == nil || !strings.EqualFold(originHost, hop.URL.Host) {
				leftOrigin = true
				break
			}
		}
		if leftOrigin {
			stripCrossHostAuthHeaders(req.Header)
		}

		return nil
	}
}

func stripCrossHostAuthHeaders(h http.Header) {
	for key := range h {
		lower := strings.ToLower(key)
		if strings.HasPrefix(lower, "x-") ||
			lower == "authorization" ||
			lower == "proxy-authorization" ||
			lower == "cookie" ||
			strings.Contains(lower, "auth") ||
			strings.Contains(lower, "token") ||
			strings.Contains(lower, "key") ||
			strings.Contains(lower, "secret") ||
			strings.Contains(lower, "credential") {
			h.Del(key)
		}
	}
}
