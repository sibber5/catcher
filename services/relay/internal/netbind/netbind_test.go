// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package netbind_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

func TestNewBoundDialer_ValidAndInvalidIPs(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		bindIP    string
		wantNil   bool
		wantIP    string
		want4Byte bool
		wantErr   error
	}{
		{
			name:    "empty leaves LocalAddr nil",
			bindIP:  "",
			wantNil: true,
		},
		{
			name:      "ipv4 loopback",
			bindIP:    "127.0.0.1",
			wantIP:    "127.0.0.1",
			want4Byte: true,
		},
		{
			name:      "ipv4-mapped ipv6 loopback unmapped to 4-byte ipv4",
			bindIP:    "::ffff:127.0.0.1",
			wantIP:    "127.0.0.1",
			want4Byte: true,
		},
		{
			name:   "ipv6 loopback",
			bindIP: "::1",
			wantIP: "::1",
		},
		{
			name:    "unspecified ipv4 rejected",
			bindIP:  "0.0.0.0",
			wantErr: netbind.ErrInvalidBindIP,
		},
		{
			name:    "unspecified ipv6 rejected",
			bindIP:  "::",
			wantErr: netbind.ErrInvalidBindIP,
		},
		{
			name:    "unspecified ipv4-mapped ipv6 rejected",
			bindIP:  "::ffff:0.0.0.0",
			wantErr: netbind.ErrInvalidBindIP,
		},
		{
			name:    "malformed literal rejected",
			bindIP:  "not-an-ip",
			wantErr: netbind.ErrInvalidBindIP,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dialer, err := netbind.NewBoundDialer(tc.bindIP, 5*time.Second, 30*time.Second)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("NewBoundDialer(%q) error = %v, want %v", tc.bindIP, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewBoundDialer(%q) unexpected error: %v", tc.bindIP, err)
			}
			if dialer == nil {
				t.Fatalf("NewBoundDialer(%q) returned nil dialer", tc.bindIP)
			}
			if tc.wantNil {
				if dialer.LocalAddr != nil {
					t.Fatalf("LocalAddr = %v, want nil", dialer.LocalAddr)
				}
				return
			}
			tcpAddr, ok := dialer.LocalAddr.(*net.TCPAddr)
			if !ok {
				t.Fatalf("LocalAddr type = %T, want *net.TCPAddr", dialer.LocalAddr)
			}
			if got := tcpAddr.IP.String(); got != tc.wantIP {
				t.Fatalf("LocalAddr.IP.String() = %q, want %q", got, tc.wantIP)
			}
			if tc.want4Byte && len(tcpAddr.IP) != net.IPv4len {
				t.Fatalf("len(LocalAddr.IP) = %d, want %d", len(tcpAddr.IP), net.IPv4len)
			}
		})
	}
}

func TestSafeError_RedactsQueryCredentialsOnTransportFailure(t *testing.T) {
	t.Parallel()

	t.Run("url error from refused dial redacts query secret", func(t *testing.T) {
		t.Parallel()

		client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			BindIP:                "127.0.0.1",
			AllowPlainHTTP:        true,
			AllowedPlainHTTPHosts: []string{"127.0.0.1:1"},
			DialTimeout:           2 * time.Second,
			ResponseHeaderTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewUpstreamClient() unexpected error: %v", err)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		rawURL := "http://127.0.0.1:1/2.8/json?Key=SUPER_SECRET_123&MonitoringRef=AllActiveTripsFilter"
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if reqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
		}

		resp, doErr := client.Do(req)
		if resp != nil && resp.Body != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
			}
		}
		if doErr == nil {
			t.Fatal("expected dial refusal error, got nil")
		}

		if _, ok := errors.AsType[*url.Error](doErr); !ok {
			t.Fatalf("expected *url.Error, got %T: %v", doErr, doErr)
		}

		msg := netbind.SafeError(doErr)
		if strings.Contains(msg, "SUPER_SECRET_123") {
			t.Fatalf("SafeError leaked secret: %q", msg)
		}
		if strings.Contains(msg, "AllActiveTripsFilter") {
			t.Fatalf("SafeError leaked query value: %q", msg)
		}
		if !strings.Contains(msg, "/2.8/json") {
			t.Fatalf("SafeError dropped path /2.8/json: %q", msg)
		}
		if !strings.Contains(msg, "REDACTED") {
			t.Fatalf("SafeError missing REDACTED marker: %q", msg)
		}
	})

	t.Run("RedactURL strips userinfo and replaces all query values", func(t *testing.T) {
		t.Parallel()

		cases := []struct {
			name    string
			raw     string
			wantNot []string
			want    []string
		}{
			{
				name:    "RequestorRef and multiple params",
				raw:     "https://siri.example/2.8/json?RequestorRef=MY_REF_99&Key=SECRET_KEY&MonitoringRef=All",
				wantNot: []string{"MY_REF_99", "SECRET_KEY", "=All"},
				want:    []string{"/2.8/json", "RequestorRef=REDACTED", "Key=REDACTED", "MonitoringRef=REDACTED"},
			},
			{ //nolint:gosec // G101: synthetic test URL verifying userinfo redaction.
				name:    "userinfo stripped",
				raw:     "https://alice:hunter2@feeds.example/data?token=tok123",
				wantNot: []string{"alice", "hunter2", "tok123"},
				want:    []string{"https://feeds.example/data", "token=REDACTED"},
			},
			{ //nolint:gosec // G101: synthetic test URL verifying fallback credential redaction.
				name:    "unparseable URL falls back to stripping query",
				raw:     "http://user:pw@example.com/path\x7f?Key=BAD_SECRET",
				wantNot: []string{"BAD_SECRET", "user", "pw"},
				want:    []string{"REDACTED"},
			},
			{
				name:    "unparseable URL redacts fragment containing question mark",
				raw:     "http://host/path\x7f#access_token=SECRET?foo=bar",
				wantNot: []string{"SECRET", "access_token", "foo=bar"},
				want:    []string{"#REDACTED"},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				got := netbind.RedactURL(tc.raw)
				for _, forbidden := range tc.wantNot {
					if strings.Contains(got, forbidden) {
						t.Errorf("RedactURL(%q) = %q, must not contain %q", tc.raw, got, forbidden)
					}
				}
				for _, required := range tc.want {
					if !strings.Contains(got, required) {
						t.Errorf("RedactURL(%q) = %q, want substring %q", tc.raw, got, required)
					}
				}
			})
		}
	})

	t.Run("RedactURLHostOnly strips path userinfo and query", func(t *testing.T) {
		t.Parallel()

		got := netbind.RedactURLHostOnly("https://hc-ping.com/secret-uuid-123?foo=bar")
		want := "https://hc-ping.com/REDACTED"
		if got != want {
			t.Fatalf("RedactURLHostOnly() = %q, want %q", got, want)
		}

		withUser := netbind.RedactURLHostOnly("https://u:p@hc-ping.com/secret-uuid-456?a=b")
		if withUser != want {
			t.Fatalf("RedactURLHostOnly(userinfo) = %q, want %q", withUser, want)
		}

		if invalid := netbind.RedactURLHostOnly("://bad-url"); invalid != "REDACTED" {
			t.Fatalf("RedactURLHostOnly(invalid) = %q, want %q", invalid, "REDACTED")
		}
	})

	t.Run("SafeError handles nil and embedded URLs in non-url errors", func(t *testing.T) {
		t.Parallel()

		if got := netbind.SafeError(nil); got != "" {
			t.Fatalf("SafeError(nil) = %q, want empty", got)
		}
		rawErr := errors.New("upstream failed calling https://u:p@api.example/v1?Key=LEAK_ME")
		got := netbind.SafeError(rawErr)
		if strings.Contains(got, "LEAK_ME") || strings.Contains(got, "u:p@") {
			t.Fatalf("SafeError(non-url error) leaked secret: %q", got)
		}
		if !strings.Contains(got, "REDACTED") {
			t.Fatalf("SafeError(non-url error) missing REDACTED: %q", got)
		}
	})
}

func TestUpstreamTransport_BlocksPlainHTTPAndCrossHostRedirect(t *testing.T) {
	t.Parallel()

	t.Run("AllowPlainHTTP false rejects plain http", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			AllowPlainHTTP: false,
		})
		if err != nil {
			t.Fatalf("NewUpstreamClient() unexpected error: %v", err)
		}

		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/2.8/json", nil)
		if reqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
		}

		resp, doErr := client.Do(req)
		if resp != nil && resp.Body != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
			}
		}
		if !errors.Is(doErr, netbind.ErrPlainHTTPDisallowed) {
			t.Fatalf("err = %v, want %v", doErr, netbind.ErrPlainHTTPDisallowed)
		}
	})

	t.Run("AllowPlainHTTP true rejects non-allowlisted host", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			AllowPlainHTTP:        true,
			AllowedPlainHTTPHosts: []string{"siri.motrealtime.co.il:8081"},
		})
		if err != nil {
			t.Fatalf("NewUpstreamClient() unexpected error: %v", err)
		}

		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/2.8/json", nil)
		if reqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
		}

		resp, doErr := client.Do(req)
		if resp != nil && resp.Body != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
			}
		}
		if !errors.Is(doErr, netbind.ErrPlainHTTPDisallowed) {
			t.Fatalf("err = %v, want %v", doErr, netbind.ErrPlainHTTPDisallowed)
		}
	})

	t.Run("multi-host allowlist permits match and preserves raw gzip bytes", func(t *testing.T) {
		t.Parallel()

		var gzipped bytes.Buffer
		gw := gzip.NewWriter(&gzipped)
		if _, err := gw.Write([]byte(`{"status":"ok"}`)); err != nil {
			t.Fatalf("gzip write failed: %v", err)
		}
		if err := gw.Close(); err != nil {
			t.Fatalf("gzip close failed: %v", err)
		}
		wantBytes := gzipped.Bytes()

		var gotAcceptEncoding string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAcceptEncoding = r.Header.Get("Accept-Encoding")
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write(wantBytes); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
		}))
		t.Cleanup(srv.Close)

		client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			AllowPlainHTTP: true,
			AllowedPlainHTTPHosts: []string{
				"SIRI.MOTREALTIME.CO.IL:8081",
				strings.ToUpper(srv.Listener.Addr().String()),
			},
			DialTimeout:           2 * time.Second,
			ResponseHeaderTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewUpstreamClient() unexpected error: %v", err)
		}

		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/2.8/json", nil)
		if reqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
		}

		resp, doErr := client.Do(req)
		if doErr != nil {
			t.Fatalf("client.Do() unexpected error: %v", doErr)
		}
		defer func() {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
			}
		}()

		if gotAcceptEncoding != "" {
			t.Errorf("server received Accept-Encoding=%q, want empty with DisableCompression: true", gotAcceptEncoding)
		}
		if got := resp.Header.Get("Content-Encoding"); got != "gzip" {
			t.Fatalf("Content-Encoding = %q, want gzip", got)
		}
		if resp.Uncompressed {
			t.Fatal("resp.Uncompressed = true, want false")
		}
		body, readErr := io.ReadAll(resp.Body)
		if readErr != nil {
			t.Fatalf("io.ReadAll() unexpected error: %v", readErr)
		}
		if !bytes.Equal(body, wantBytes) {
			t.Fatalf("response bytes len=%d != raw gzip len=%d", len(body), len(wantBytes))
		}
	})

	t.Run("TLS 1.2-only server succeeds on upstream client", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		srv.TLS = &tls.Config{ //nolint:gosec // G402: intentional TLS 1.2-only test server verifying upstream TLS 1.2 compatibility.
			MinVersion: tls.VersionTLS12,
			MaxVersion: tls.VersionTLS12,
		}
		srv.StartTLS()
		t.Cleanup(srv.Close)

		pool := x509.NewCertPool()
		pool.AddCert(srv.Certificate())

		client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			RootCAs:               pool,
			DialTimeout:           2 * time.Second,
			TLSHandshakeTimeout:   2 * time.Second,
			ResponseHeaderTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewUpstreamClient() unexpected error: %v", err)
		}

		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/feed", nil)
		if reqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
		}

		resp, doErr := client.Do(req)
		if doErr != nil {
			t.Fatalf("client.Do() unexpected error on TLS 1.2 server: %v", doErr)
		}
		defer func() {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
			}
		}()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
		if resp.TLS == nil || resp.TLS.Version != tls.VersionTLS12 {
			t.Fatalf("negotiated TLS version = %v, want TLS 1.2", resp.TLS)
		}
	})

	t.Run("blocks https-to-http downgrade and cross-host redirect when disabled", func(t *testing.T) {
		t.Parallel()

		var targetHit atomic.Bool
		targetSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			targetHit.Store(true)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(targetSrv.Close)

		cases := []struct {
			name     string
			location string
		}{
			{
				name:     "https to http downgrade",
				location: "http://evil.example/steal",
			},
			{
				name:     "cross-host https redirect",
				location: targetSrv.URL + "/x",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				redirectSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, tc.location, http.StatusFound)
				}))
				t.Cleanup(redirectSrv.Close)

				pool := x509.NewCertPool()
				pool.AddCert(redirectSrv.Certificate())
				pool.AddCert(targetSrv.Certificate())

				client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
					AllowCrossHostHTTPSRedirects: false,
					RootCAs:                      pool,
					DialTimeout:                  2 * time.Second,
					TLSHandshakeTimeout:          2 * time.Second,
					ResponseHeaderTimeout:        2 * time.Second,
				})
				if err != nil {
					t.Fatalf("NewUpstreamClient() unexpected error: %v", err)
				}

				req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, redirectSrv.URL+"/start", nil)
				if reqErr != nil {
					t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
				}

				resp, doErr := client.Do(req)
				if resp != nil && resp.Body != nil {
					if closeErr := resp.Body.Close(); closeErr != nil {
						t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
					}
				}
				if !errors.Is(doErr, netbind.ErrRedirectBlocked) {
					t.Fatalf("err = %v, want %v", doErr, netbind.ErrRedirectBlocked)
				}
				if targetHit.Load() {
					t.Fatal("redirect target server was dialed despite ErrRedirectBlocked")
				}
			})
		}
	})

	t.Run("AllowCrossHostHTTPSRedirects allows https-to-https stripping auth headers and blocks downgrade", func(t *testing.T) {
		t.Parallel()

		receivedHeaders := make(chan http.Header, 1)
		targetSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			receivedHeaders <- r.Header.Clone()
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(targetSrv.Close)

		redirectSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/https-hop":
				http.Redirect(w, r, targetSrv.URL+"/target", http.StatusFound)
			case "/downgrade":
				http.Redirect(w, r, "http://evil.example/steal", http.StatusFound)
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(redirectSrv.Close)

		pool := x509.NewCertPool()
		pool.AddCert(redirectSrv.Certificate())
		pool.AddCert(targetSrv.Certificate())

		client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			AllowCrossHostHTTPSRedirects: true,
			RootCAs:                      pool,
			DialTimeout:                  2 * time.Second,
			TLSHandshakeTimeout:          2 * time.Second,
			ResponseHeaderTimeout:        2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewUpstreamClient() unexpected error: %v", err)
		}

		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, redirectSrv.URL+"/https-hop", nil)
		if reqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
		}
		req.Header.Set("Authorization", "Bearer super-secret")
		req.Header.Set("Proxy-Authorization", "Basic secret")
		req.Header.Set("X-Api-Key", "api-secret")
		req.Header.Set("X-Custom-Auth", "custom-secret")
		req.Header.Set("Api-Key", "plain-key-secret")
		req.Header.Set("Accept", "application/octet-stream")

		resp, doErr := client.Do(req)
		if doErr != nil {
			t.Fatalf("client.Do(https-hop) unexpected error: %v", doErr)
		}
		if closeErr := resp.Body.Close(); closeErr != nil {
			t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}

		got := <-receivedHeaders
		for _, hdr := range []string{"Authorization", "Proxy-Authorization", "X-Api-Key", "X-Custom-Auth", "Api-Key"} {
			if val := got.Get(hdr); val != "" {
				t.Errorf("cross-host redirected request retained header %s=%q", hdr, val)
			}
		}
		if gotAccept := got.Get("Accept"); gotAccept != "application/octet-stream" {
			t.Errorf("Accept header = %q, want application/octet-stream", gotAccept)
		}

		downgradeReq, downgradeReqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, redirectSrv.URL+"/downgrade", nil)
		if downgradeReqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", downgradeReqErr)
		}
		downgradeResp, downgradeErr := client.Do(downgradeReq)
		if downgradeResp != nil && downgradeResp.Body != nil {
			if closeErr := downgradeResp.Body.Close(); closeErr != nil {
				t.Errorf("downgradeResp.Body.Close() unexpected error: %v", closeErr)
			}
		}
		if !errors.Is(downgradeErr, netbind.ErrRedirectBlocked) {
			t.Fatalf("downgrade err = %v, want %v", downgradeErr, netbind.ErrRedirectBlocked)
		}
	})

	t.Run("AllowCrossHostHTTPSRedirects rejects cross-host http-to-http redirect", func(t *testing.T) {
		t.Parallel()

		var targetHit atomic.Bool
		targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			targetHit.Store(true)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(targetSrv.Close)

		redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, targetSrv.URL+"/target", http.StatusFound)
		}))
		t.Cleanup(redirectSrv.Close)

		client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			AllowPlainHTTP: true,
			AllowedPlainHTTPHosts: []string{
				redirectSrv.Listener.Addr().String(),
				targetSrv.Listener.Addr().String(),
			},
			AllowCrossHostHTTPSRedirects: true,
			DialTimeout:                  2 * time.Second,
			ResponseHeaderTimeout:        2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewUpstreamClient() unexpected error: %v", err)
		}

		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, redirectSrv.URL+"/start", nil)
		if reqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
		}

		resp, doErr := client.Do(req)
		if resp != nil && resp.Body != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
			}
		}
		if !errors.Is(doErr, netbind.ErrRedirectBlocked) {
			t.Fatalf("err = %v, want %v", doErr, netbind.ErrRedirectBlocked)
		}
		if targetHit.Load() {
			t.Fatal("cross-host HTTP redirect target was dialed despite ErrRedirectBlocked")
		}
	})
}

func TestDownstreamClient_RejectsNonTLSAndInsecureRedirect(t *testing.T) {
	t.Parallel()

	t.Run("default rejects plain http loopback", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		client, err := netbind.NewDownstreamClient(netbind.DownstreamConfig{
			AllowLoopbackHTTPForTests: false,
		})
		if err != nil {
			t.Fatalf("NewDownstreamClient() unexpected error: %v", err)
		}

		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/ingest", nil)
		if reqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
		}

		resp, doErr := client.Do(req)
		if resp != nil && resp.Body != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
			}
		}
		if !errors.Is(doErr, netbind.ErrPlainHTTPDisallowed) {
			t.Fatalf("err = %v, want %v", doErr, netbind.ErrPlainHTTPDisallowed)
		}
	})

	t.Run("rejects TLS 1.2-only server", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		srv.TLS = &tls.Config{ //nolint:gosec // G402: intentional TLS 1.2-only test server verifying downstream TLS 1.3 enforcement.
			MinVersion: tls.VersionTLS12,
			MaxVersion: tls.VersionTLS12,
		}
		srv.StartTLS()
		t.Cleanup(srv.Close)

		pool := x509.NewCertPool()
		pool.AddCert(srv.Certificate())

		client, err := netbind.NewDownstreamClient(netbind.DownstreamConfig{
			RootCAs:               pool,
			DialTimeout:           2 * time.Second,
			TLSHandshakeTimeout:   2 * time.Second,
			ResponseHeaderTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewDownstreamClient() unexpected error: %v", err)
		}

		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/ingest", nil)
		if reqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
		}

		resp, doErr := client.Do(req)
		if resp != nil && resp.Body != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
			}
		}
		if doErr == nil {
			t.Fatal("expected TLS 1.3 handshake error against TLS 1.2-only server, got nil")
		}
	})

	t.Run("TLS 1.3 server returning 302 fails with ErrRedirectBlocked", func(t *testing.T) {
		t.Parallel()

		var targetHit atomic.Bool
		targetSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			targetHit.Store(true)
			w.WriteHeader(http.StatusOK)
		}))
		targetSrv.TLS = &tls.Config{
			MinVersion: tls.VersionTLS13,
			MaxVersion: tls.VersionTLS13,
		}
		targetSrv.StartTLS()
		t.Cleanup(targetSrv.Close)

		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, targetSrv.URL+"/redirected", http.StatusFound)
		}))
		srv.TLS = &tls.Config{
			MinVersion: tls.VersionTLS13,
			MaxVersion: tls.VersionTLS13,
		}
		srv.StartTLS()
		t.Cleanup(srv.Close)

		pool := x509.NewCertPool()
		pool.AddCert(srv.Certificate())
		pool.AddCert(targetSrv.Certificate())

		client, err := netbind.NewDownstreamClient(netbind.DownstreamConfig{
			RootCAs:               pool,
			DialTimeout:           2 * time.Second,
			TLSHandshakeTimeout:   2 * time.Second,
			ResponseHeaderTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewDownstreamClient() unexpected error: %v", err)
		}

		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/ingest", nil)
		if reqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", reqErr)
		}
		req.Header.Set("Authorization", "Bearer downstream-secret")

		resp, doErr := client.Do(req)
		if resp != nil && resp.Body != nil {
			if closeErr := resp.Body.Close(); closeErr != nil {
				t.Errorf("resp.Body.Close() unexpected error: %v", closeErr)
			}
		}
		if !errors.Is(doErr, netbind.ErrRedirectBlocked) {
			t.Fatalf("err = %v, want %v", doErr, netbind.ErrRedirectBlocked)
		}
		if targetHit.Load() {
			t.Fatal("downstream redirect target was dialed despite ErrRedirectBlocked")
		}
	})

	t.Run("AllowLoopbackHTTPForTests permits loopback and rejects non-loopback", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		client, err := netbind.NewDownstreamClient(netbind.DownstreamConfig{
			AllowLoopbackHTTPForTests: true,
			DialTimeout:               2 * time.Second,
			ResponseHeaderTimeout:     2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewDownstreamClient() unexpected error: %v", err)
		}

		loopbackReq, loopbackReqErr := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/ingest", nil)
		if loopbackReqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", loopbackReqErr)
		}
		loopbackResp, loopbackErr := client.Do(loopbackReq)
		if loopbackErr != nil {
			t.Fatalf("loopback request unexpected error: %v", loopbackErr)
		}
		if closeErr := loopbackResp.Body.Close(); closeErr != nil {
			t.Errorf("loopbackResp.Body.Close() unexpected error: %v", closeErr)
		}
		if loopbackResp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", loopbackResp.StatusCode)
		}

		remoteReq, remoteReqErr := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://example.com/ingest", nil)
		if remoteReqErr != nil {
			t.Fatalf("NewRequestWithContext() unexpected error: %v", remoteReqErr)
		}
		remoteResp, remoteErr := client.Do(remoteReq)
		if remoteResp != nil && remoteResp.Body != nil {
			if closeErr := remoteResp.Body.Close(); closeErr != nil {
				t.Errorf("remoteResp.Body.Close() unexpected error: %v", closeErr)
			}
		}
		if !errors.Is(remoteErr, netbind.ErrPlainHTTPDisallowed) {
			t.Fatalf("remote err = %v, want %v", remoteErr, netbind.ErrPlainHTTPDisallowed)
		}
	})
}
