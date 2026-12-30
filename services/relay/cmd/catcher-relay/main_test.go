// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
	"github.com/sibber5/catcher/services/relay/internal/relay"
	"github.com/sibber5/catcher/services/relay/internal/version"
)

func lookupMap(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		val, ok := env[key]
		return val, ok
	}
}

func TestMain_VersionFlagAndInvalidConfigExitCode(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run(t.Context(), []string{"--version"}, lookupMap(nil), &stdout, &stderr)
	if code != 0 {
		t.Fatalf("--version exit code = %d, want 0 (stderr=%s)", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), version.Info()) {
		t.Fatalf("--version stdout = %q, want to contain %q", stdout.String(), version.Info())
	}
	if stderr.Len() != 0 {
		t.Fatalf("--version stderr = %q, want empty", stderr.String())
	}

	// CLI --sink=discard overrides CATCHER_RELAY_SINK_MODE=https (even without ingest env vars).
	stdout.Reset()
	stderr.Reset()
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	overrideEnv := map[string]string{
		"CATCHER_RELAY_BIND_IP":          "127.0.0.1",
		"CATCHER_RELAY_SINK_MODE":        "https",
		"CATCHER_RELAY_GTFS_PRIMARY_URL": "",
	}
	code = run(canceledCtx, []string{"--sink=discard"}, lookupMap(overrideEnv), &stdout, &stderr)
	if code != 0 {
		t.Fatalf("--sink=discard override exit code = %d, want 0 (stderr=%s)", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), `"sink_mode":"discard"`) {
		t.Fatalf("expected stderr JSON config log with sink_mode=discard, got: %s", stderr.String())
	}

	// Missing required env vars exits non-zero and redacts secrets in stderr.
	stdout.Reset()
	stderr.Reset()
	const (
		secretToken = "secret-bearer-must-not-leak"
		hbUUID      = "deadbeef-dead-beef-dead-beefdeadbeef"
	)
	invalidEnv := map[string]string{
		"CATCHER_RELAY_INGEST_BEARER_TOKEN":    secretToken,
		"CATCHER_RELAY_WATCHDOG_HEARTBEAT_URL": "https://hc-ping.com/" + hbUUID,
	}
	code = run(t.Context(), nil, lookupMap(invalidEnv), &stdout, &stderr)
	if code == 0 {
		t.Fatalf("invalid config exit code = 0, want non-zero")
	}
	errOut := stderr.String()
	if errOut == "" {
		t.Fatal("expected diagnostic message on stderr for invalid config")
	}
	if strings.Contains(errOut, secretToken) || strings.Contains(errOut, hbUUID) {
		t.Fatalf("stderr leaked secrets: %s", errOut)
	}
}

func TestBuildDependencies_WatchdogClientDisallowsPlainHTTP(t *testing.T) {
	cfg := relay.Config{
		RegionID:              "il",
		BindIP:                "127.0.0.1",
		AllowPlainHTTP:        true,
		AllowedPlainHTTPHosts: []string{"hc-ping.com"},
		SinkMode:              relay.SinkModeDiscard,
		WatchdogHeartbeatURL:  "http://hc-ping.com/550e8400-e29b-41d4-a716-446655440000",
	}

	deps, cleanup, err := buildDependencies(cfg)
	if err != nil {
		t.Fatalf("buildDependencies failed: %v", err)
	}
	defer cleanup()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, cfg.WatchdogHeartbeatURL, nil)
	if err != nil {
		t.Fatalf("build request failed: %v", err)
	}
	resp, doErr := deps.WatchdogClient.Do(req)
	if resp != nil {
		_, drainErr := io.Copy(io.Discard, resp.Body)
		closeErr := resp.Body.Close()
		if drainErr != nil || closeErr != nil {
			t.Errorf("close unexpected response body: drain=%v close=%v", drainErr, closeErr)
		}
	}
	if !errors.Is(doErr, netbind.ErrPlainHTTPDisallowed) {
		t.Fatalf("watchdogClient.Do(plain HTTP) err = %v, want ErrPlainHTTPDisallowed", doErr)
	}
}

func TestBuildDependencies_GTFSClientDisallowsPlainHTTP(t *testing.T) {
	cfg := relay.Config{
		RegionID:              "il",
		BindIP:                "127.0.0.1",
		AllowPlainHTTP:        true,
		AllowedPlainHTTPHosts: []string{"gtfs.example.test"},
		GTFSPrimaryURL:        "http://gtfs.example.test/israel-public-transportation.zip",
		SinkMode:              relay.SinkModeDiscard,
	}

	deps, cleanup, err := buildDependencies(cfg)
	if err != nil {
		t.Fatalf("buildDependencies failed: %v", err)
	}
	defer cleanup()

	res, fetchErr := deps.GTFSFetcher.Fetch(t.Context(), "", "")
	if res.Body != nil {
		if closeErr := res.Body.Close(); closeErr != nil {
			t.Errorf("close unexpected response body: %v", closeErr)
		}
	}
	if fetchErr == nil || !strings.Contains(fetchErr.Error(), netbind.ErrPlainHTTPDisallowed.Error()) {
		t.Fatalf("gtfsClient Fetch(plain HTTP) err = %v, want to contain %q", fetchErr, netbind.ErrPlainHTTPDisallowed.Error())
	}
}

func TestDownstreamClientConfig_UsesFloorForResponseHeaderTimeout(t *testing.T) {
	cfg := relay.Config{
		BindIP:          "127.0.0.1",
		SiriPushTimeout: defaultDownstreamHeaderTimeout / 2,
	}

	got := downstreamClientConfig(cfg)
	if got.TLSHandshakeTimeout != cfg.SiriPushTimeout {
		t.Fatalf("TLSHandshakeTimeout = %s, want %s", got.TLSHandshakeTimeout, cfg.SiriPushTimeout)
	}
	if got.ResponseHeaderTimeout != defaultDownstreamHeaderTimeout {
		t.Fatalf("ResponseHeaderTimeout = %s, want %s", got.ResponseHeaderTimeout, defaultDownstreamHeaderTimeout)
	}
	if got.BindIP != cfg.BindIP {
		t.Fatalf("BindIP = %q, want %q", got.BindIP, cfg.BindIP)
	}

	cfgLarge := relay.Config{
		BindIP:          "127.0.0.1",
		SiriPushTimeout: defaultDownstreamHeaderTimeout + 30*time.Second,
	}
	gotLarge := downstreamClientConfig(cfgLarge)
	if gotLarge.TLSHandshakeTimeout != cfgLarge.SiriPushTimeout {
		t.Fatalf("TLSHandshakeTimeout = %s, want %s", gotLarge.TLSHandshakeTimeout, cfgLarge.SiriPushTimeout)
	}
	if gotLarge.ResponseHeaderTimeout != cfgLarge.SiriPushTimeout {
		t.Fatalf("ResponseHeaderTimeout = %s, want %s", gotLarge.ResponseHeaderTimeout, cfgLarge.SiriPushTimeout)
	}
}

func TestMain_RejectsUnexpectedPositionalArgs(t *testing.T) {
	t.Parallel()

	for _, args := range [][]string{
		{"unexpected"},
		{"--sink=discard", "extra-arg"},
		{"--version", "extra"},
	} {
		var stdout, stderr bytes.Buffer
		code := run(t.Context(), args, lookupMap(nil), &stdout, &stderr)
		if code != 2 {
			t.Errorf("run(%v) exit code = %d, want 2 (stderr=%q)", args, code, stderr.String())
		}
		if stdout.Len() != 0 {
			t.Errorf("run(%v) stdout = %q, want empty", args, stdout.String())
		}
		if !strings.Contains(stderr.String(), "unexpected positional arguments") {
			t.Errorf("run(%v) stderr = %q, want positional argument diagnostic", args, stderr.String())
		}
	}
}

func TestBuildDependencies_WiresSiriDetailLevelParam(t *testing.T) {
	t.Parallel()

	var sawDetailParam atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("StopMonitoringDetailLevel") == "normal" && !r.URL.Query().Has("StopVisitDetailLevel") {
			sawDetailParam.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":[]}}}`)); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}

	cfg := relay.Config{
		RegionID:              "il",
		BindIP:                "127.0.0.1",
		SiriMode:              relay.SiriModeJSONGet,
		SiriDetailLevelParam:  "StopMonitoringDetailLevel",
		SiriURL:               srv.URL,
		SiriKey:               "test-siri-key",
		AllowPlainHTTP:        true,
		AllowedPlainHTTPHosts: []string{u.Host},
		SinkMode:              relay.SinkModeDiscard,
	}

	deps, cleanup, err := buildDependencies(cfg)
	if err != nil {
		t.Fatalf("buildDependencies failed: %v", err)
	}
	defer cleanup()

	resp, fetchErr := deps.SiriTransport.FetchAllActiveTrips(t.Context())
	if fetchErr != nil {
		t.Fatalf("FetchAllActiveTrips failed: %v", fetchErr)
	}
	_, drainErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()
	if drainErr != nil || closeErr != nil {
		t.Fatalf("close response body: drain=%v close=%v", drainErr, closeErr)
	}
	if !sawDetailParam.Load() {
		t.Fatal("expected StopMonitoringDetailLevel=normal query param from buildDependencies")
	}
}
