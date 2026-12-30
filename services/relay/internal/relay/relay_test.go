// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package relay_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"

	"github.com/sibber5/catcher/services/relay/internal/alerts"
	"github.com/sibber5/catcher/services/relay/internal/gtfs"
	"github.com/sibber5/catcher/services/relay/internal/relay"
	"github.com/sibber5/catcher/services/relay/internal/sink"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func mapLookup(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		val, ok := env[key]
		return val, ok
	}
}

func copyEnv(base, overrides map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(overrides))
	maps.Copy(out, base)
	for k, v := range overrides {
		if v == "\x00DELETE" {
			delete(out, k)
			continue
		}
		out[k] = v
	}
	return out
}

func baseValidEnv() map[string]string {
	return map[string]string{
		"CATCHER_RELAY_BIND_IP":             "203.0.113.10",
		"CATCHER_RELAY_SIRI_MODE":           "json_get",
		"CATCHER_RELAY_SIRI_URL":            "https://siri.example.test",
		"CATCHER_RELAY_SIRI_KEY":            "super-secret-siri-key",
		"CATCHER_RELAY_SINK_MODE":           "https",
		"CATCHER_RELAY_INGEST_BASE_URL":     "https://ingest.example.test",
		"CATCHER_RELAY_INGEST_BEARER_TOKEN": "super-secret-bearer-token",
	}
}

func TestLoadConfigFromEnv_ValidationAndSecretRedaction(t *testing.T) {
	stopsFile := filepath.Join(t.TempDir(), "rail_stops.txt")
	if err := os.WriteFile(stopsFile, []byte("# comment\n1001\n\n1002\n1001\n"), 0o600); err != nil {
		t.Fatalf("write rail stops file: %v", err)
	}

	const (
		siriSecret       = "secret-siri-key-9911"
		bearerSecret     = "secret-bearer-token-8822"
		alertsSecret     = "secret-alerts-header-7733"
		alertsPathSecret = "secret-alerts-path-6644"
		hbUUID           = "550e8400-e29b-41d4-a716-446655440000"
	)

	validFull := copyEnv(baseValidEnv(), map[string]string{
		"CATCHER_RELAY_SIRI_KEY":                 siriSecret,
		"CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM":  "StopMonitoringDetailLevel",
		"CATCHER_RELAY_INGEST_BEARER_TOKEN":      bearerSecret,
		"CATCHER_RELAY_ALERTS_URL":               "https://alerts.example.test/" + alertsPathSecret + "/feed",
		"CATCHER_RELAY_ALERTS_AUTH_HEADER_NAME":  "X-API-Key",
		"CATCHER_RELAY_ALERTS_AUTH_HEADER_VALUE": alertsSecret,
		"CATCHER_RELAY_GTFS_FALLBACK_URL":        "https://fallback.example.test/gtfs.zip",
		"CATCHER_RELAY_WATCHDOG_HEARTBEAT_URL":   "https://hc-ping.com/" + hbUUID,
		"CATCHER_RELAY_ENABLE_RAIL_POLL":         "true",
		"CATCHER_RELAY_RAIL_STOPS_FILE":          stopsFile,
		"CATCHER_RELAY_RAIL_WINDOW":              "10s",
		"CATCHER_RELAY_HEALTHZ_ADDR":             "127.0.0.1:9091",
	})

	cfg, err := relay.LoadConfigFromEnv(mapLookup(validFull))
	if err != nil {
		t.Fatalf("LoadConfigFromEnv(validFull) unexpected error: %v", err)
	}
	if len(cfg.RailStopCodes) != 2 {
		t.Fatalf("len(RailStopCodes) = %d, want 2", len(cfg.RailStopCodes))
	}
	if cfg.SiriDetailLevelParam != "StopMonitoringDetailLevel" {
		t.Fatalf("SiriDetailLevelParam = %q, want StopMonitoringDetailLevel", cfg.SiriDetailLevelParam)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	logger.Info("config loaded", slog.Any("cfg_val", cfg), slog.Any("cfg_ptr", &cfg))
	logged := logBuf.String()
	for _, secret := range []string{siriSecret, bearerSecret, alertsSecret, alertsPathSecret, hbUUID} {
		if strings.Contains(logged, secret) {
			t.Fatalf("logged Config leaked secret %q: %s", secret, logged)
		}
	}
	if !strings.Contains(logged, `"siri_detail_level_param":"StopMonitoringDetailLevel"`) {
		t.Fatalf("logged Config missing siri_detail_level_param: %s", logged)
	}
	if !strings.Contains(logged, "https://alerts.example.test/REDACTED") {
		t.Fatalf("logged Config missing host-only redacted alerts URL: %s", logged)
	}
	if !strings.Contains(logged, "https://hc-ping.com/REDACTED") {
		t.Fatalf("logged Config missing host-only redacted heartbeat URL: %s", logged)
	}

	invalidCases := []struct {
		name      string
		overrides map[string]string
	}{
		{
			name:      "siri interval below 15s",
			overrides: map[string]string{"CATCHER_RELAY_SIRI_INTERVAL": "14s"},
		},
		{
			name: "missing bind IP in https mode",
			overrides: map[string]string{
				"CATCHER_RELAY_BIND_IP":   "\x00DELETE",
				"CATCHER_RELAY_SINK_MODE": "https",
			},
		},
		{
			name: "missing bind IP in discard mode",
			overrides: map[string]string{
				"CATCHER_RELAY_BIND_IP":   "\x00DELETE",
				"CATCHER_RELAY_SINK_MODE": "discard",
			},
		},
		{
			name: "missing bind IP in dir mode",
			overrides: map[string]string{
				"CATCHER_RELAY_BIND_IP":   "\x00DELETE",
				"CATCHER_RELAY_SINK_MODE": "dir",
				"CATCHER_RELAY_SINK_DIR":  t.TempDir(),
			},
		},
		{
			name: "https mode missing ingest base URL",
			overrides: map[string]string{
				"CATCHER_RELAY_SINK_MODE":       "https",
				"CATCHER_RELAY_INGEST_BASE_URL": "\x00DELETE",
			},
		},
		{
			name: "https mode missing ingest bearer token",
			overrides: map[string]string{
				"CATCHER_RELAY_SINK_MODE":           "https",
				"CATCHER_RELAY_INGEST_BEARER_TOKEN": "\x00DELETE",
			},
		},
		{
			name:      "non-loopback healthz addr",
			overrides: map[string]string{"CATCHER_RELAY_HEALTHZ_ADDR": "0.0.0.0:9091"},
		},
		{
			name: "rail poll enabled with no stops",
			overrides: map[string]string{
				"CATCHER_RELAY_ENABLE_RAIL_POLL": "true",
			},
		},
		{
			name: "rail window exceeding 1.2 req/s",
			overrides: map[string]string{
				"CATCHER_RELAY_ENABLE_RAIL_POLL": "true",
				"CATCHER_RELAY_RAIL_STOP_CODES":  "1,2,3,4,5,6,7,8,9,10,11,12,13",
				"CATCHER_RELAY_RAIL_WINDOW":      "10s",
			},
		},
		{
			name: "dir mode missing sink dir",
			overrides: map[string]string{
				"CATCHER_RELAY_SINK_MODE": "dir",
				"CATCHER_RELAY_SINK_DIR":  "\x00DELETE",
			},
		},
		{
			name: "allow plain http without host allowlist",
			overrides: map[string]string{
				"CATCHER_RELAY_ALLOW_PLAIN_HTTP": "true",
			},
		},
		{
			name: "alerts auth header name without value",
			overrides: map[string]string{
				"CATCHER_RELAY_ALERTS_URL":              "https://alerts.example.test/feed",
				"CATCHER_RELAY_ALERTS_AUTH_HEADER_NAME": "Authorization",
			},
		},
		{
			name: "invalid siri mode",
			overrides: map[string]string{
				"CATCHER_RELAY_SIRI_MODE": "xml_post",
			},
		},
		{
			name: "reserved siri detail level param",
			overrides: map[string]string{
				"CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM": "LineRef",
			},
		},
		{
			name: "invalid syntax siri detail level param",
			overrides: map[string]string{
				"CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM": "Bad-Param",
			},
		},
		{
			name: "invalid sink mode",
			overrides: map[string]string{
				"CATCHER_RELAY_SINK_MODE": "stdout",
			},
		},
		{
			name: "http gtfs primary url rejected",
			overrides: map[string]string{
				"CATCHER_RELAY_GTFS_PRIMARY_URL": "http://gtfs.example.test/israel-public-transportation.zip",
			},
		},
		{
			name: "http gtfs fallback url rejected",
			overrides: map[string]string{
				"CATCHER_RELAY_GTFS_FALLBACK_URL": "http://fallback.example.test/gtfs.zip",
			},
		},
		{
			name: "http watchdog heartbeat url rejected",
			overrides: map[string]string{
				"CATCHER_RELAY_WATCHDOG_HEARTBEAT_URL": "http://hc-ping.com/" + hbUUID,
			},
		},
		{
			name: "http ingest base url rejected",
			overrides: map[string]string{
				"CATCHER_RELAY_INGEST_BASE_URL": "http://127.0.0.1:9443",
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			env := copyEnv(baseValidEnv(), tc.overrides)
			_, loadErr := relay.LoadConfigFromEnv(mapLookup(env))
			if loadErr == nil {
				t.Fatalf("LoadConfigFromEnv(%s) = nil error, want error", tc.name)
			}
			if strings.Contains(loadErr.Error(), hbUUID) {
				t.Fatalf("LoadConfigFromEnv(%s) leaked heartbeat UUID: %s", tc.name, loadErr.Error())
			}
		})
	}

	allowAnyEnv := copyEnv(baseValidEnv(), map[string]string{
		"CATCHER_RELAY_BIND_IP":        "\x00DELETE",
		"CATCHER_RELAY_ALLOW_ANY_BIND": "true",
		"CATCHER_RELAY_SINK_MODE":      "discard",
	})
	allowAnyCfg, err := relay.LoadConfigFromEnv(mapLookup(allowAnyEnv))
	if err != nil {
		t.Fatalf("LoadConfigFromEnv(allowAnyBind=true) unexpected error: %v", err)
	}
	if allowAnyCfg.SiriDetailLevelParam != siri.DefaultDetailLevelParam {
		t.Fatalf("default SiriDetailLevelParam = %q, want %q", allowAnyCfg.SiriDetailLevelParam, siri.DefaultDetailLevelParam)
	}
}

func TestLoadConfigFromEnv_RailStopsFileStripsUTF8BOM(t *testing.T) {
	t.Parallel()

	t.Run("BOM before comment line", func(t *testing.T) {
		t.Parallel()
		stopsFile := filepath.Join(t.TempDir(), "bom_comment_stops.txt")
		if err := os.WriteFile(stopsFile, []byte("\xef\xbb\xbf# Israel Railways stations\n3700\n680\n"), 0o600); err != nil {
			t.Fatalf("write BOM rail stops file: %v", err)
		}
		env := copyEnv(baseValidEnv(), map[string]string{
			"CATCHER_RELAY_ENABLE_RAIL_POLL": "true",
			"CATCHER_RELAY_RAIL_STOPS_FILE":  stopsFile,
			"CATCHER_RELAY_RAIL_WINDOW":      "10s",
		})
		cfg, err := relay.LoadConfigFromEnv(mapLookup(env))
		if err != nil {
			t.Fatalf("LoadConfigFromEnv() error = %v", err)
		}
		if len(cfg.RailStopCodes) != 2 || cfg.RailStopCodes[0] != "3700" || cfg.RailStopCodes[1] != "680" {
			t.Fatalf("RailStopCodes = %q, want [3700 680]", cfg.RailStopCodes)
		}
	})

	t.Run("BOM directly before first stop code", func(t *testing.T) {
		t.Parallel()
		stopsFile := filepath.Join(t.TempDir(), "bom_code_stops.txt")
		if err := os.WriteFile(stopsFile, []byte("\xef\xbb\xbf3700\n# comment\n680\n"), 0o600); err != nil {
			t.Fatalf("write BOM rail stops file: %v", err)
		}
		env := copyEnv(baseValidEnv(), map[string]string{
			"CATCHER_RELAY_ENABLE_RAIL_POLL": "true",
			"CATCHER_RELAY_RAIL_STOPS_FILE":  stopsFile,
			"CATCHER_RELAY_RAIL_WINDOW":      "10s",
		})
		cfg, err := relay.LoadConfigFromEnv(mapLookup(env))
		if err != nil {
			t.Fatalf("LoadConfigFromEnv() error = %v", err)
		}
		if len(cfg.RailStopCodes) != 2 || cfg.RailStopCodes[0] != "3700" || cfg.RailStopCodes[1] != "680" {
			t.Fatalf("RailStopCodes = %q, want [3700 680] without BOM prefix", cfg.RailStopCodes)
		}
	})
}

func TestLatestSlot_DropsOlderAndStaleOver30s(t *testing.T) {
	var slot relay.LatestSlot[string]
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	if dropped := slot.Put("A", t0); dropped {
		t.Fatal("first Put returned droppedOld=true, want false")
	}
	if dropped := slot.Put("B", t0.Add(time.Second)); !dropped {
		t.Fatal("second Put returned droppedOld=false, want true")
	}

	item, ok, droppedStale := slot.TakeFresh(t0.Add(31*time.Second), 30*time.Second)
	if !ok || droppedStale || item != "B" {
		t.Fatalf("TakeFresh at boundary (30s age) = (%q, %v, %v), want (\"B\", true, false)", item, ok, droppedStale)
	}

	if dropped := slot.Put("C", t0); dropped {
		t.Fatal("Put after empty returned droppedOld=true, want false")
	}
	item, ok, droppedStale = slot.TakeFresh(t0.Add(31*time.Second), 30*time.Second)
	if ok || !droppedStale || item != "" {
		t.Fatalf("TakeFresh at 31s age = (%q, %v, %v), want (\"\", false, true)", item, ok, droppedStale)
	}
}

type fakeSiriTransport struct {
	fetchAll  func(ctx context.Context) (siri.StreamResponse, error)
	fetchStop func(ctx context.Context, stopCode string) (siri.StreamResponse, error)
}

func (f *fakeSiriTransport) Name() string { return "fake_siri" }

func (f *fakeSiriTransport) FetchAllActiveTrips(ctx context.Context) (siri.StreamResponse, error) {
	return f.fetchAll(ctx)
}

func (f *fakeSiriTransport) FetchStopMonitoring(ctx context.Context, stopCode string) (siri.StreamResponse, error) {
	return f.fetchStop(ctx, stopCode)
}

type fakeSink struct {
	push func(ctx context.Context, p sink.Payload) error
}

func (f *fakeSink) Name() string { return "fake_sink" }

func (f *fakeSink) Push(ctx context.Context, p sink.Payload) error {
	return f.push(ctx, p)
}

type roundTripFunc func(req *http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func readAllGzip(data []byte) ([]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("gzip.NewReader: %w", err)
	}
	out, readErr := io.ReadAll(gz)
	closeErr := gz.Close()
	if err = errors.Join(readErr, closeErr); err != nil {
		return nil, err
	}
	return out, nil
}

func TestRunner_SlowHetznerDropsStaleSiriWithoutOverlappingPollsOrLeaks(t *testing.T) {
	synctest.Test(t, func(st *testing.T) {
		// Phase A: eviction under Hetzner outage (PushTimeout 25s, MaxAge 30s, Interval 15s).
		var (
			inFlight     atomic.Int64
			maxInFlight  atomic.Int64
			fetchSeq     atomic.Int64
			sinkBlocking atomic.Bool
			pushedMu     sync.Mutex
			pushedBodies []string
			pushedMeta   []sink.Payload
		)
		sinkBlocking.Store(true)

		transportA := &fakeSiriTransport{
			fetchAll: func(_ context.Context) (siri.StreamResponse, error) {
				cur := inFlight.Add(1)
				defer inFlight.Add(-1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				seq := fetchSeq.Add(1)
				body := fmt.Sprintf("snap-%d", seq)
				return siri.StreamResponse{
					Body:        io.NopCloser(strings.NewReader(body)),
					ContentType: "",
					StatusCode:  http.StatusOK,
					FetchedAt:   time.Now().UTC(),
				}, nil
			},
		}

		sinkA := &fakeSink{
			push: func(ctx context.Context, p sink.Payload) error {
				if sinkBlocking.Load() {
					<-ctx.Done()
					return ctx.Err()
				}
				raw, err := io.ReadAll(p.Body)
				if err != nil {
					return err
				}
				plain, gzErr := readAllGzip(raw)
				if gzErr != nil {
					return gzErr
				}
				pushedMu.Lock()
				pushedBodies = append(pushedBodies, string(plain))
				pushedMeta = append(pushedMeta, p)
				pushedMu.Unlock()
				return nil
			},
		}

		cfgA := relay.Config{
			RegionID:        "il",
			SiriMode:        relay.SiriModeJSONGet,
			SiriURL:         "https://siri.example.test",
			SiriKey:         "key",
			SiriInterval:    15 * time.Second,
			SiriPushTimeout: 25 * time.Second,
			SiriMaxAge:      30 * time.Second,
		}
		runnerA, err := relay.NewRunner(cfgA, relay.Dependencies{
			SiriTransport: transportA,
			Sink:          sinkA,
		}, slog.New(slog.DiscardHandler))
		if err != nil {
			st.Fatalf("NewRunner(A) failed: %v", err)
		}

		ctxA, cancelA := context.WithCancel(st.Context())
		doneA := make(chan error, 1)
		go func() {
			doneA <- runnerA.Run(ctxA)
		}()

		// Advance past 3 full 15s ticks during push outage (>45s).
		time.Sleep(52 * time.Second)
		synctest.Wait()

		stA := runnerA.Status(time.Now().UTC())
		if maxInFlight.Load() != 1 {
			st.Fatalf("Phase A maxInFlight = %d, want 1", maxInFlight.Load())
		}
		if stA.DroppedReplacedSiri < 1 {
			st.Fatalf("Phase A DroppedReplacedSiri = %d, want >= 1", stA.DroppedReplacedSiri)
		}

		// Phase C: recover sink and verify clean delivery and shutdown.
		sinkBlocking.Store(false)
		time.Sleep(30 * time.Second)
		synctest.Wait()

		pushedMu.Lock()
		gotDelivered := len(pushedBodies)
		var lastMeta sink.Payload
		if gotDelivered > 0 {
			lastMeta = pushedMeta[gotDelivered-1]
		}
		pushedMu.Unlock()
		if gotDelivered < 1 {
			st.Fatalf("Phase C delivered %d snapshots after recovery, want >= 1", gotDelivered)
		}
		if lastMeta.ContentEncoding != "gzip" || lastMeta.SHA256 == "" || lastMeta.ContentType != "application/json" {
			st.Fatalf("Phase C unexpected payload metadata: encoding=%q sha256=%q content_type=%q",
				lastMeta.ContentEncoding, lastMeta.SHA256, lastMeta.ContentType)
		}

		cancelA()
		synctest.Wait()
		if runErr := <-doneA; runErr != nil {
			st.Fatalf("Phase C runnerA.Run returned error: %v", runErr)
		}

		// Phase B: age-expiry drop (SiriPushTimeout 35s, SiriMaxAge 30s).
		// Fetch #1 takes 11s so Push #1 starts at t=11s and blocks until t=46s.
		// Fetch #2 succeeds at t=15s (fetchedAt=15s); subsequent fetches fail.
		// At t=46s, Push #1 finishes and TakeFresh discards Fetch #2 (age 31s > 30s).
		var (
			fetchBSeq atomic.Int64
			pushBOK   atomic.Int64
		)
		transportB := &fakeSiriTransport{
			fetchAll: func(ctx context.Context) (siri.StreamResponse, error) {
				seq := fetchBSeq.Add(1)
				switch seq {
				case 1:
					timer := time.NewTimer(11 * time.Second)
					defer timer.Stop()
					select {
					case <-ctx.Done():
						return siri.StreamResponse{}, ctx.Err()
					case <-timer.C:
					}
					return siri.StreamResponse{
						Body:        io.NopCloser(strings.NewReader("first")),
						ContentType: "application/json",
						StatusCode:  http.StatusOK,
						FetchedAt:   time.Now().UTC(),
					}, nil
				case 2:
					return siri.StreamResponse{
						Body:        io.NopCloser(strings.NewReader("stale-queued")),
						ContentType: "application/json",
						StatusCode:  http.StatusOK,
						FetchedAt:   time.Now().UTC(),
					}, nil
				default:
					return siri.StreamResponse{}, errors.New("upstream paused")
				}
			},
		}
		sinkB := &fakeSink{
			push: func(ctx context.Context, p sink.Payload) error {
				raw, readErr := io.ReadAll(p.Body)
				if readErr != nil {
					return readErr
				}
				plainBytes, gzErr := readAllGzip(raw)
				if gzErr != nil {
					return gzErr
				}
				if string(plainBytes) == "first" {
					<-ctx.Done()
					return ctx.Err()
				}
				pushBOK.Add(1)
				return nil
			},
		}

		cfgB := relay.Config{
			RegionID:        "il",
			SiriMode:        relay.SiriModeJSONGet,
			SiriURL:         "https://siri.example.test",
			SiriKey:         "key",
			SiriInterval:    15 * time.Second,
			SiriPushTimeout: 35 * time.Second,
			SiriMaxAge:      30 * time.Second,
		}
		runnerB, err := relay.NewRunner(cfgB, relay.Dependencies{
			SiriTransport: transportB,
			Sink:          sinkB,
		}, slog.New(slog.DiscardHandler))
		if err != nil {
			st.Fatalf("NewRunner(B) failed: %v", err)
		}

		ctxB, cancelB := context.WithCancel(st.Context())
		doneB := make(chan error, 1)
		go func() {
			doneB <- runnerB.Run(ctxB)
		}()

		time.Sleep(50 * time.Second)
		synctest.Wait()

		stB := runnerB.Status(time.Now().UTC())
		if stB.DroppedStaleSiri < 1 {
			st.Fatalf("Phase B DroppedStaleSiri = %d, want >= 1", stB.DroppedStaleSiri)
		}
		if pushBOK.Load() != 0 {
			st.Fatalf("Phase B delivered %d stale snapshots, want 0", pushBOK.Load())
		}

		cancelB()
		synctest.Wait()
		if runErr := <-doneB; runErr != nil {
			st.Fatalf("Phase B runnerB.Run returned error: %v", runErr)
		}
	})
}

func TestRunner_AlertsLoopRetriesWithBoundedBackoff(t *testing.T) {
	synctest.Test(t, func(st *testing.T) {
		start := time.Now()
		var (
			mu         sync.Mutex
			fetchTimes []time.Duration
			fetchCount int
			pushCount  int
			delivered  []string
			meta       sink.Payload
		)

		alertsClient := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				mu.Lock()
				fetchTimes = append(fetchTimes, time.Since(start))
				fetchCount++
				n := fetchCount
				mu.Unlock()

				if n <= 3 || n == 5 || n == 6 || n == 7 {
					return nil, errors.New("upstream alerts failure")
				}
				body := "old-alerts-payload"
				if n >= 8 {
					body = "fresh-alerts-payload"
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{},
					Body:       io.NopCloser(strings.NewReader(body)),
					Request:    req,
				}, nil
			}),
		}
		alertsFetcher, err := alerts.NewFetcher(alertsClient, "https://alerts.example.test/pb", "", "")
		if err != nil {
			st.Fatalf("alerts.NewFetcher failed: %v", err)
		}

		fakeS := &fakeSink{
			push: func(_ context.Context, p sink.Payload) error {
				raw, readErr := io.ReadAll(p.Body)
				if readErr != nil {
					return readErr
				}
				plainBytes, gzErr := readAllGzip(raw)
				if gzErr != nil {
					return gzErr
				}
				plain := string(plainBytes)
				mu.Lock()
				pushCount++
				n := pushCount
				if n == 1 {
					mu.Unlock()
					return errors.New("downstream alerts push failure")
				}
				delivered = append(delivered, plain)
				meta = p
				mu.Unlock()
				return nil
			},
		}

		cfg := relay.Config{
			RegionID:       "il",
			AlertsURL:      "https://alerts.example.test/pb",
			AlertsInterval: 5 * time.Minute,
		}
		runner, err := relay.NewRunner(cfg, relay.Dependencies{
			AlertsFetcher: alertsFetcher,
			Sink:          fakeS,
		}, slog.New(slog.DiscardHandler))
		if err != nil {
			st.Fatalf("NewRunner failed: %v", err)
		}

		ctx, cancel := context.WithCancel(st.Context())
		done := make(chan error, 1)
		go func() {
			done <- runner.Run(ctx)
		}()

		// Backoff sequence: 0s (fail1), +15s (fail2), +30s (fail3), +1m (fail4 push),
		// +2m (fail5), +4m (fail6 -> capped at 5m, not 8m), +5m (fail7 -> capped at 5m), +5m (success8).
		time.Sleep(18 * time.Minute)
		synctest.Wait()

		cancel()
		synctest.Wait()
		if runErr := <-done; runErr != nil {
			st.Fatalf("runner.Run returned error: %v", runErr)
		}

		mu.Lock()
		defer mu.Unlock()

		if len(fetchTimes) != 8 {
			st.Fatalf("len(fetchTimes) = %d, want 8 (all=%v)", len(fetchTimes), fetchTimes)
		}
		if fetchTimes[0] != 0 {
			st.Fatalf("fetchTimes[0] = %v, want 0 (all=%v)", fetchTimes[0], fetchTimes)
		}
		var prevGap time.Duration
		var strictIncreases, cappedRetries int
		for i := 1; i < len(fetchTimes); i++ {
			gap := fetchTimes[i] - fetchTimes[i-1]
			if gap <= 0 || gap > cfg.AlertsInterval {
				st.Fatalf("retry gap[%d] = %v, want in (0, %v] (all=%v)", i, gap, cfg.AlertsInterval, fetchTimes)
			}
			if i > 1 && gap < prevGap {
				st.Fatalf("retry gap[%d] = %v decreased below previous gap %v (all=%v)", i, gap, prevGap, fetchTimes)
			}
			if i > 1 && gap > prevGap {
				strictIncreases++
			}
			if gap == cfg.AlertsInterval {
				cappedRetries++
			}
			prevGap = gap
		}
		if strictIncreases < 2 {
			st.Fatalf("expected backoff to increase across retries, got %d strict increases (all=%v)", strictIncreases, fetchTimes)
		}
		if cappedRetries < 2 {
			st.Fatalf("expected at least 2 retries capped at %v, got %d (all=%v)", cfg.AlertsInterval, cappedRetries, fetchTimes)
		}
		if len(delivered) != 1 || delivered[0] != "fresh-alerts-payload" {
			st.Fatalf("delivered = %v, want [fresh-alerts-payload]", delivered)
		}
		if meta.FeedType != sink.FeedGTFSRTAlerts || meta.ContentEncoding != "gzip" || meta.SHA256 == "" || meta.ContentType != "application/x-protobuf" {
			st.Fatalf("unexpected alerts payload metadata: %+v", meta)
		}
	})
}

func TestRunner_GTFSRetryBackoffETagCommitAndFailureIsolation(t *testing.T) {
	t.Run("primary fallback backoff and etag reset", func(t *testing.T) {
		synctest.Test(t, func(st *testing.T) {
			start := time.Now()
			var (
				mu             sync.Mutex
				primaryTimes   []time.Duration
				primaryIfNone  []string
				primaryCalls   int
				fallbackCalls  int
				pushedNotMod   int
				pushedModified int
			)

			gtfsClient := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					mu.Lock()
					defer mu.Unlock()

					if strings.Contains(req.URL.Host, "fallback") {
						fallbackCalls++
						return &http.Response{
							StatusCode:    http.StatusOK,
							Header:        http.Header{"Etag": []string{`"fb-etag"`}},
							ContentLength: int64(len("fb-zip")),
							Body:          io.NopCloser(strings.NewReader("fb-zip")),
							Request:       req,
						}, nil
					}

					primaryTimes = append(primaryTimes, time.Since(start))
					primaryIfNone = append(primaryIfNone, req.Header.Get("If-None-Match"))
					primaryCalls++
					switch primaryCalls {
					case 1:
						return &http.Response{
							StatusCode:    http.StatusOK,
							Header:        http.Header{"Etag": []string{`"v1"`}, "Last-Modified": []string{"Mon, 01 Dec 2026 00:00:00 GMT"}},
							ContentLength: int64(len("zip-v1")),
							Body:          io.NopCloser(strings.NewReader("zip-v1")),
							Request:       req,
						}, nil
					case 2, 3, 4:
						return &http.Response{
							StatusCode: http.StatusInternalServerError,
							Header:     http.Header{},
							Body:       io.NopCloser(strings.NewReader("boom")),
							Request:    req,
						}, nil
					default:
						return &http.Response{
							StatusCode: http.StatusOK,
							Header:     http.Header{"Etag": []string{`"v2"`}},
							Body:       io.NopCloser(strings.NewReader("zip-v2")),
							Request:    req,
						}, nil
					}
				}),
			}

			fetcher, err := gtfs.NewFetcher(gtfsClient, "https://primary.example.test/gtfs.zip", "https://fallback.example.test/gtfs.zip", 3)
			if err != nil {
				st.Fatalf("gtfs.NewFetcher failed: %v", err)
			}
			fakeS := &fakeSink{
				push: func(_ context.Context, p sink.Payload) error {
					_, drainErr := io.Copy(io.Discard, p.Body)
					if drainErr != nil {
						return drainErr
					}
					mu.Lock()
					if p.ExtraHeaders["X-Catcher-Not-Modified"] == "true" {
						pushedNotMod++
					} else {
						pushedModified++
					}
					mu.Unlock()
					return nil
				},
			}

			cfg := relay.Config{
				RegionID:       "il",
				GTFSPrimaryURL: "https://primary.example.test/gtfs.zip",
				GTFSInterval:   24 * time.Hour,
			}
			runner, err := relay.NewRunner(cfg, relay.Dependencies{
				GTFSFetcher: fetcher,
				Sink:        fakeS,
			}, slog.New(slog.DiscardHandler))
			if err != nil {
				st.Fatalf("NewRunner failed: %v", err)
			}

			ctx, cancel := context.WithCancel(st.Context())
			done := make(chan error, 1)
			go func() {
				done <- runner.Run(ctx)
			}()

			// Cycle 1 at t=0 succeeds (primary v1).
			// Cycle 2 at t=24h fails primary #1 -> retries at 24h+5m (fail #2) -> retries at 24h+20m (fail #3 -> fallback succeeds!).
			// Cycle 3 at t=48h+20m calls primary with cleared If-None-Match.
			time.Sleep(48*time.Hour + 25*time.Minute)
			synctest.Wait()

			cancel()
			synctest.Wait()
			if runErr := <-done; runErr != nil {
				st.Fatalf("runner.Run returned error: %v", runErr)
			}

			mu.Lock()
			defer mu.Unlock()
			if len(primaryTimes) != 5 {
				st.Fatalf("len(primaryTimes) = %d, want 5 (all=%v)", len(primaryTimes), primaryTimes)
			}
			if primaryTimes[0] != 0 {
				st.Fatalf("primaryTimes[0] = %v, want 0 (all=%v)", primaryTimes[0], primaryTimes)
			}
			if primaryTimes[1] != 24*time.Hour {
				st.Fatalf("primaryTimes[1] = %v, want 24h (all=%v)", primaryTimes[1], primaryTimes)
			}
			d1 := primaryTimes[2] - primaryTimes[1]
			d2 := primaryTimes[3] - primaryTimes[2]
			if d1 <= 0 || d2 <= d1 || d2 >= time.Hour {
				st.Fatalf("expected increasing sub-hour retry backoff, got d1=%v d2=%v (all=%v)", d1, d2, primaryTimes)
			}
			if got := primaryTimes[4] - primaryTimes[3]; got != 24*time.Hour {
				st.Fatalf("next cycle gap = %v, want 24h (all=%v)", got, primaryTimes)
			}
			if fallbackCalls != 1 {
				st.Fatalf("fallbackCalls = %d, want 1", fallbackCalls)
			}
			// Call 2, 3, 4 must carry "v1"; call 5 (after fallback cleared ETag) must carry "".
			if primaryIfNone[1] != `"v1"` || primaryIfNone[2] != `"v1"` || primaryIfNone[3] != `"v1"` {
				st.Fatalf("expected primary retries to send If-None-Match \"v1\", got %v", primaryIfNone)
			}
			if primaryIfNone[4] != "" {
				st.Fatalf("expected primary recovery after fallback to clear If-None-Match, got %q", primaryIfNone[4])
			}
			if pushedModified != 3 || pushedNotMod != 0 {
				st.Fatalf("pushedModified=%d pushedNotMod=%d, want 3 and 0", pushedModified, pushedNotMod)
			}
		})
	})

	t.Run("sink failure isolated from primary counter and etag commit", func(t *testing.T) {
		synctest.Test(t, func(st *testing.T) {
			var (
				mu            sync.Mutex
				primaryIfNone []string
				pushAttempts  int
				closedCount   atomic.Int64
			)

			gtfsClient := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					mu.Lock()
					primaryIfNone = append(primaryIfNone, req.Header.Get("If-None-Match"))
					mu.Unlock()
					body := &trackingReadCloser{
						Reader:  strings.NewReader("zip-bytes"),
						onClose: func() { closedCount.Add(1) },
					}
					return &http.Response{
						StatusCode:    http.StatusOK,
						Header:        http.Header{"Etag": []string{`"etag-new"`}},
						ContentLength: int64(len("zip-bytes")),
						Body:          body,
						Request:       req,
					}, nil
				}),
			}
			fetcher, err := gtfs.NewFetcher(gtfsClient, "https://primary.example.test/gtfs.zip", "", 3)
			if err != nil {
				st.Fatalf("gtfs.NewFetcher failed: %v", err)
			}
			fakeS := &fakeSink{
				push: func(_ context.Context, p sink.Payload) error {
					mu.Lock()
					pushAttempts++
					attempt := pushAttempts
					mu.Unlock()
					if attempt == 1 {
						return errors.New("sink unavailable")
					}
					_, drainErr := io.Copy(io.Discard, p.Body)
					return drainErr
				},
			}

			cfg := relay.Config{
				RegionID:       "il",
				GTFSPrimaryURL: "https://primary.example.test/gtfs.zip",
				GTFSInterval:   24 * time.Hour,
			}
			runner, err := relay.NewRunner(cfg, relay.Dependencies{
				GTFSFetcher: fetcher,
				Sink:        fakeS,
			}, slog.New(slog.DiscardHandler))
			if err != nil {
				st.Fatalf("NewRunner failed: %v", err)
			}

			ctx, cancel := context.WithCancel(st.Context())
			done := make(chan error, 1)
			go func() {
				done <- runner.Run(ctx)
			}()

			// First attempt fails Sink.Push -> retries at 5m, succeeds, commits etag-new.
			time.Sleep(6 * time.Minute)
			synctest.Wait()

			status := runner.Status(time.Now().UTC())
			if status.ConsecutiveGTFSFailures != 0 {
				st.Fatalf("ConsecutiveGTFSFailures = %d, want 0 (sink failure isolated)", status.ConsecutiveGTFSFailures)
			}
			if closedCount.Load() != 2 {
				st.Fatalf("closedCount = %d, want 2", closedCount.Load())
			}

			// Next scheduled 24h cycle must now send If-None-Match: "etag-new".
			time.Sleep(24 * time.Hour)
			synctest.Wait()

			cancel()
			synctest.Wait()
			if runErr := <-done; runErr != nil {
				st.Fatalf("runner.Run returned error: %v", runErr)
			}

			mu.Lock()
			defer mu.Unlock()
			wantIfNone := []string{"", "", `"etag-new"`}
			if len(primaryIfNone) != len(wantIfNone) {
				st.Fatalf("primaryIfNone = %v, want %v", primaryIfNone, wantIfNone)
			}
			for i, want := range wantIfNone {
				if primaryIfNone[i] != want {
					st.Fatalf("primaryIfNone[%d] = %q, want %q", i, primaryIfNone[i], want)
				}
			}
		})
	})

	t.Run("http 304 pushes zero-byte freshness signal and updates LastGTFSOK", func(t *testing.T) {
		synctest.Test(t, func(st *testing.T) {
			var (
				mu           sync.Mutex
				calls        int
				gotPayloads  []sink.Payload
				gotBodyBytes [][]byte
			)

			gtfsClient := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					mu.Lock()
					calls++
					n := calls
					mu.Unlock()
					if n == 1 {
						return &http.Response{
							StatusCode:    http.StatusOK,
							Header:        http.Header{"Etag": []string{`"etag-304"`}},
							ContentLength: int64(len("zip")),
							Body:          io.NopCloser(strings.NewReader("zip")),
							Request:       req,
						}, nil
					}
					return &http.Response{
						StatusCode: http.StatusNotModified,
						Header:     http.Header{},
						Body:       io.NopCloser(strings.NewReader("")),
						Request:    req,
					}, nil
				}),
			}
			fetcher, err := gtfs.NewFetcher(gtfsClient, "https://primary.example.test/gtfs.zip", "", 3)
			if err != nil {
				st.Fatalf("gtfs.NewFetcher failed: %v", err)
			}
			fakeS := &fakeSink{
				push: func(_ context.Context, p sink.Payload) error {
					raw, readErr := io.ReadAll(p.Body)
					if readErr != nil {
						return readErr
					}
					mu.Lock()
					gotPayloads = append(gotPayloads, p)
					gotBodyBytes = append(gotBodyBytes, raw)
					mu.Unlock()
					return nil
				},
			}

			cfg := relay.Config{
				RegionID:       "il",
				GTFSPrimaryURL: "https://primary.example.test/gtfs.zip",
				GTFSInterval:   24 * time.Hour,
			}
			runner, err := relay.NewRunner(cfg, relay.Dependencies{
				GTFSFetcher: fetcher,
				Sink:        fakeS,
			}, slog.New(slog.DiscardHandler))
			if err != nil {
				st.Fatalf("NewRunner failed: %v", err)
			}

			ctx, cancel := context.WithCancel(st.Context())
			done := make(chan error, 1)
			go func() {
				done <- runner.Run(ctx)
			}()

			time.Sleep(1 * time.Second)
			synctest.Wait()
			firstOK := runner.Status(time.Now().UTC()).LastGTFSOK

			time.Sleep(24 * time.Hour)
			synctest.Wait()
			secondOK := runner.Status(time.Now().UTC()).LastGTFSOK

			cancel()
			synctest.Wait()
			if runErr := <-done; runErr != nil {
				st.Fatalf("runner.Run returned error: %v", runErr)
			}

			if !secondOK.After(firstOK) {
				st.Fatalf("expected LastGTFSOK to advance on 304 push: first=%v second=%v", firstOK, secondOK)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(gotPayloads) != 2 {
				st.Fatalf("len(gotPayloads) = %d, want 2", len(gotPayloads))
			}
			p304 := gotPayloads[1]
			if p304.FeedType != sink.FeedGTFSStatic || p304.ContentLength != 0 || p304.Body != http.NoBody || p304.ExtraHeaders["X-Catcher-Not-Modified"] != "true" {
				st.Fatalf("unexpected 304 payload: %+v", p304)
			}
			if len(gotBodyBytes[1]) != 0 {
				st.Fatalf("304 body length = %d, want 0", len(gotBodyBytes[1]))
			}
		})
	})

	t.Run("http 304 sink failure retries without incrementing counter or losing validators", func(t *testing.T) {
		synctest.Test(t, func(st *testing.T) {
			start := time.Now()
			var (
				mu             sync.Mutex
				fetchTimes     []time.Duration
				seenIfNone     []string
				seenIfModSince []string
				calls          int
				pushCalls      int
			)
			const (
				etag = `"etag-keep"`
				lm   = "Mon, 01 Dec 2026 00:00:00 GMT"
			)

			gtfsClient := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					mu.Lock()
					fetchTimes = append(fetchTimes, time.Since(start))
					seenIfNone = append(seenIfNone, req.Header.Get("If-None-Match"))
					seenIfModSince = append(seenIfModSince, req.Header.Get("If-Modified-Since"))
					calls++
					n := calls
					mu.Unlock()
					if n == 1 {
						return &http.Response{
							StatusCode:    http.StatusOK,
							Header:        http.Header{"Etag": []string{etag}, "Last-Modified": []string{lm}},
							ContentLength: int64(len("zip")),
							Body:          io.NopCloser(strings.NewReader("zip")),
							Request:       req,
						}, nil
					}
					return &http.Response{
						StatusCode: http.StatusNotModified,
						Header:     http.Header{},
						Body:       io.NopCloser(strings.NewReader("")),
						Request:    req,
					}, nil
				}),
			}
			fetcher, err := gtfs.NewFetcher(gtfsClient, "https://primary.example.test/gtfs.zip", "", 3)
			if err != nil {
				st.Fatalf("gtfs.NewFetcher failed: %v", err)
			}
			fakeS := &fakeSink{
				push: func(_ context.Context, p sink.Payload) error {
					if _, drainErr := io.Copy(io.Discard, p.Body); drainErr != nil {
						return drainErr
					}
					mu.Lock()
					pushCalls++
					n := pushCalls
					mu.Unlock()
					if n == 2 {
						return errors.New("sink down on 304")
					}
					return nil
				},
			}

			cfg := relay.Config{
				RegionID:       "il",
				GTFSPrimaryURL: "https://primary.example.test/gtfs.zip",
				GTFSInterval:   24 * time.Hour,
			}
			runner, err := relay.NewRunner(cfg, relay.Dependencies{
				GTFSFetcher: fetcher,
				Sink:        fakeS,
			}, slog.New(slog.DiscardHandler))
			if err != nil {
				st.Fatalf("NewRunner failed: %v", err)
			}

			ctx, cancel := context.WithCancel(st.Context())
			done := make(chan error, 1)
			go func() {
				done <- runner.Run(ctx)
			}()

			time.Sleep(1 * time.Second)
			synctest.Wait()
			firstOK := runner.Status(time.Now().UTC()).LastGTFSOK

			// At 24h, 304 push fails -> retries at 24h+5m without advancing LastGTFSOK or ConsecutiveGTFSFailures.
			time.Sleep(24 * time.Hour)
			synctest.Wait()
			stFailed304 := runner.Status(time.Now().UTC())
			if stFailed304.ConsecutiveGTFSFailures != 0 {
				st.Fatalf("ConsecutiveGTFSFailures = %d after 304 sink failure, want 0", stFailed304.ConsecutiveGTFSFailures)
			}
			if !stFailed304.LastGTFSOK.Equal(firstOK) {
				st.Fatalf("LastGTFSOK advanced on failed 304 push: first=%v got=%v", firstOK, stFailed304.LastGTFSOK)
			}

			// At 24h+5m retry succeeds; next scheduled call is at 48h+5m.
			time.Sleep(24*time.Hour + 6*time.Minute)
			synctest.Wait()
			afterRetryOK := runner.Status(time.Now().UTC()).LastGTFSOK

			cancel()
			synctest.Wait()
			if runErr := <-done; runErr != nil {
				st.Fatalf("runner.Run returned error: %v", runErr)
			}

			if !afterRetryOK.After(firstOK) {
				st.Fatalf("expected LastGTFSOK to advance after successful 304 retry: first=%v after=%v", firstOK, afterRetryOK)
			}

			mu.Lock()
			defer mu.Unlock()
			if len(fetchTimes) != 4 {
				st.Fatalf("len(fetchTimes) = %d, want 4 (all=%v)", len(fetchTimes), fetchTimes)
			}
			if fetchTimes[0] != 0 {
				st.Fatalf("fetchTimes[0] = %v, want 0 (all=%v)", fetchTimes[0], fetchTimes)
			}
			if fetchTimes[1] != 24*time.Hour {
				st.Fatalf("fetchTimes[1] = %v, want 24h (all=%v)", fetchTimes[1], fetchTimes)
			}
			if retryGap := fetchTimes[2] - fetchTimes[1]; retryGap <= 0 || retryGap >= time.Hour {
				st.Fatalf("retry gap = %v, want in (0, 1h) (all=%v)", retryGap, fetchTimes)
			}
			if nextCycleGap := fetchTimes[3] - fetchTimes[2]; nextCycleGap != 24*time.Hour {
				st.Fatalf("next cycle gap = %v, want 24h (all=%v)", nextCycleGap, fetchTimes)
			}
			for i := 1; i < len(seenIfNone); i++ {
				if seenIfNone[i] != etag || seenIfModSince[i] != lm {
					st.Fatalf("call %d validators = (%q, %q), want (%q, %q)", i, seenIfNone[i], seenIfModSince[i], etag, lm)
				}
			}
		})
	})
}

type trackingReadCloser struct {
	io.Reader
	onClose func()
}

func (tr *trackingReadCloser) Close() error {
	if tr.onClose != nil {
		tr.onClose()
	}
	return nil
}

func TestRunner_WatchdogFlagsThresholdsStartupGraceAndHeartbeat(t *testing.T) {
	t.Run("staleness thresholds startup grace and disabled feeds", func(t *testing.T) {
		cfgDisabled := relay.Config{RegionID: "il"}
		rDisabled, err := relay.NewRunner(cfgDisabled, relay.Dependencies{
			Sink: sink.NewDiscardSink(),
		}, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatalf("NewRunner(disabled) failed: %v", err)
		}
		st0 := rDisabled.Status(time.Now().UTC().Add(48 * time.Hour))
		if st0.SiriStale || st0.AlertsStale || st0.GTFSStale {
			t.Fatalf("disabled feeds must never be stale: %+v", st0)
		}

		alertsFetcher, err := alerts.NewFetcher(&http.Client{}, "https://alerts.example.test/pb", "", "")
		if err != nil {
			t.Fatalf("alerts.NewFetcher failed: %v", err)
		}
		gtfsFetcher, err := gtfs.NewFetcher(&http.Client{}, "https://primary.example.test/gtfs.zip", "", 3)
		if err != nil {
			t.Fatalf("gtfs.NewFetcher failed: %v", err)
		}

		cfg := relay.Config{
			RegionID:       "il",
			SiriMode:       relay.SiriModeJSONGet,
			SiriURL:        "https://siri.example.test",
			SiriKey:        "key",
			AlertsURL:      "https://alerts.example.test/pb",
			GTFSPrimaryURL: "https://primary.example.test/gtfs.zip",
		}
		runner, err := relay.NewRunner(cfg, relay.Dependencies{
			SiriTransport: &fakeSiriTransport{
				fetchAll: func(context.Context) (siri.StreamResponse, error) {
					return siri.StreamResponse{}, errors.New("unused")
				},
			},
			AlertsFetcher: alertsFetcher,
			GTFSFetcher:   gtfsFetcher,
			Sink:          sink.NewDiscardSink(),
		}, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatalf("NewRunner(all) failed: %v", err)
		}

		started := runner.Status(time.Time{}).StartedAt
		stInit := runner.Status(started)
		if !stInit.SiriStale {
			t.Fatal("expected SiriStale=true when SiriURL != \"\" and LastSiriOK is zero")
		}
		if stInit.AlertsStale || stInit.GTFSStale {
			t.Fatalf("expected Alerts/GTFS startup grace at StartedAt: %+v", stInit)
		}

		st20m := runner.Status(started.Add(20 * time.Minute))
		if st20m.AlertsStale {
			t.Fatalf("at +20m boundary want AlertsStale=false, got %+v", st20m)
		}
		st21m := runner.Status(started.Add(21 * time.Minute))
		if !st21m.AlertsStale || st21m.GTFSStale {
			t.Fatalf("at +21m want AlertsStale=true GTFSStale=false, got %+v", st21m)
		}

		st30h := runner.Status(started.Add(30 * time.Hour))
		if st30h.GTFSStale {
			t.Fatalf("at +30h boundary want GTFSStale=false, got %+v", st30h)
		}
		st31h := runner.Status(started.Add(31 * time.Hour))
		if !st31h.GTFSStale {
			t.Fatalf("at +31h want GTFSStale=true, got %+v", st31h)
		}
	})

	t.Run("heartbeat sent only when healthy and redacts UUID on error", func(t *testing.T) {
		synctest.Test(t, func(st *testing.T) {
			const hbUUID = "11111111-2222-3333-4444-555555555555"
			hbURL := "https://hc-ping.com/" + hbUUID

			var (
				siriOK   atomic.Bool
				hbCalls  atomic.Int64
				failHB   atomic.Bool
				logBytes bytes.Buffer
				logMu    sync.Mutex
			)
			siriOK.Store(false)

			lw := &lockedBuffer{buf: &logBytes, mu: &logMu}
			logger := slog.New(slog.NewJSONHandler(lw, nil))

			hbClient := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					hbCalls.Add(1)
					if failHB.Load() {
						return nil, errors.New("dial failed for " + req.URL.String())
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{},
						Body:       io.NopCloser(strings.NewReader("OK")),
						Request:    req,
					}, nil
				}),
			}

			transport := &fakeSiriTransport{
				fetchAll: func(context.Context) (siri.StreamResponse, error) {
					if !siriOK.Load() {
						return siri.StreamResponse{}, errors.New("initial outage")
					}
					return siri.StreamResponse{
						Body:        io.NopCloser(strings.NewReader("ok")),
						ContentType: "application/json",
						StatusCode:  http.StatusOK,
						FetchedAt:   time.Now().UTC(),
					}, nil
				},
			}

			cfg := relay.Config{
				RegionID:             "il",
				SiriMode:             relay.SiriModeJSONGet,
				SiriURL:              "https://siri.example.test",
				SiriKey:              "key",
				SiriInterval:         15 * time.Second,
				WatchdogHeartbeatURL: hbURL,
				WatchdogInterval:     30 * time.Second,
			}
			runner, err := relay.NewRunner(cfg, relay.Dependencies{
				SiriTransport:  transport,
				Sink:           sink.NewDiscardSink(),
				WatchdogClient: hbClient,
			}, logger)
			if err != nil {
				st.Fatalf("NewRunner failed: %v", err)
			}

			ctx, cancel := context.WithCancel(st.Context())
			done := make(chan error, 1)
			go func() {
				done <- runner.Run(ctx)
			}()
			cleaned := false
			defer func() {
				if !cleaned {
					cancel()
					synctest.Wait()
					if runErr := <-done; runErr != nil {
						st.Errorf("runner.Run returned error: %v", runErr)
					}
				}
			}()

			// At t=35s, SIRI has never succeeded => SiriStale=true => heartbeat withheld with warn.
			time.Sleep(35 * time.Second)
			synctest.Wait()
			if hbCalls.Load() != 0 {
				st.Fatalf("hbCalls = %d while SiriStale, want 0", hbCalls.Load())
			}

			// Recover SIRI at t=35s..45s; at t=60s heartbeat fires once.
			siriOK.Store(true)
			time.Sleep(30 * time.Second)
			synctest.Wait()
			if hbCalls.Load() != 1 {
				st.Fatalf("hbCalls = %d after SIRI recovery, want 1", hbCalls.Load())
			}

			// Verify exact 60s vs 61s SIRI staleness boundary against LastSiriOK.
			lastOK := runner.Status(time.Now().UTC()).LastSiriOK
			if runner.Status(lastOK.Add(60 * time.Second)).SiriStale {
				st.Fatal("expected SiriStale=false at exact 60s boundary")
			}
			if !runner.Status(lastOK.Add(61 * time.Second)).SiriStale {
				st.Fatal("expected SiriStale=true at 61s")
			}

			// Trigger heartbeat failure at t=90s; check UUID redaction.
			failHB.Store(true)
			time.Sleep(30 * time.Second)
			synctest.Wait()
			if hbCalls.Load() != 2 {
				st.Fatalf("hbCalls = %d after HB error tick, want 2", hbCalls.Load())
			}

			// Stop SIRI updates at t=95s (last OK at t=90s). Advance past 60s threshold (t=165s).
			siriOK.Store(false)
			time.Sleep(70 * time.Second)
			synctest.Wait()
			stAfter := runner.Status(time.Now().UTC())
			if !stAfter.SiriStale {
				st.Fatalf("expected SiriStale=true after >60s without success: %+v", stAfter)
			}

			// Verify subsequent watchdog ticks (t=180s, t=210s) strictly withhold heartbeat pings.
			staleBefore := hbCalls.Load()
			time.Sleep(65 * time.Second)
			synctest.Wait()
			if hbCalls.Load() != staleBefore {
				st.Fatalf("expected zero heartbeats while SiriStale; before=%d after=%d", staleBefore, hbCalls.Load())
			}

			cleaned = true
			cancel()
			synctest.Wait()
			if runErr := <-done; runErr != nil {
				st.Fatalf("runner.Run returned error: %v", runErr)
			}

			logMu.Lock()
			logs := logBytes.String()
			logMu.Unlock()
			if strings.Contains(logs, hbUUID) {
				st.Fatalf("logs leaked watchdog heartbeat UUID %q: %s", hbUUID, logs)
			}
			if !strings.Contains(logs, "https://hc-ping.com/REDACTED") {
				st.Fatalf("logs missing redacted heartbeat URL https://hc-ping.com/REDACTED: %s", logs)
			}
			if !strings.Contains(logs, "siri") {
				st.Fatalf("expected stale feed warning naming siri in logs: %s", logs)
			}
		})
	})

	t.Run("healthz serves 503 when stale and shuts down cleanly", func(t *testing.T) {
		lc := net.ListenConfig{}
		ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("allocate loopback port: %v", err)
		}
		addr := ln.Addr().String()
		if closeErr := ln.Close(); closeErr != nil {
			t.Fatalf("close temp listener: %v", closeErr)
		}

		cfg := relay.Config{
			RegionID:    "il",
			SiriMode:    relay.SiriModeJSONGet,
			SiriURL:     "https://siri.example.test",
			SiriKey:     "key",
			HealthzAddr: addr,
		}
		runner, err := relay.NewRunner(cfg, relay.Dependencies{
			SiriTransport: &fakeSiriTransport{
				fetchAll: func(context.Context) (siri.StreamResponse, error) {
					return siri.StreamResponse{}, errors.New("not ready")
				},
			},
			Sink: sink.NewDiscardSink(),
		}, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatalf("NewRunner failed: %v", err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- runner.Run(ctx)
		}()

		client := &http.Client{Timeout: 2 * time.Second}
		defer client.CloseIdleConnections()

		var resp *http.Response
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/healthz", nil)
			if reqErr != nil {
				t.Fatalf("build healthz request: %v", reqErr)
			}
			var doErr error
			resp, doErr = client.Do(req)
			if doErr == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if resp == nil {
			cancel()
			t.Fatal("failed to reach /healthz before deadline")
		}
		_, drainErr := io.Copy(io.Discard, resp.Body)
		closeErr := resp.Body.Close()
		if drainErr != nil || closeErr != nil {
			t.Fatalf("close healthz body: drain=%v close=%v", drainErr, closeErr)
		}
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("/healthz status = %d, want 503 when SiriStale", resp.StatusCode)
		}

		cancel()
		if runErr := <-done; runErr != nil {
			t.Fatalf("runner.Run returned error: %v", runErr)
		}
	})
}

type lockedBuffer struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (lb *lockedBuffer) Write(p []byte) (int, error) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	return lb.buf.Write(p)
}

func TestRunner_RailPollerEnforcesStaggeredRateLimit(t *testing.T) {
	synctest.Test(t, func(st *testing.T) {
		start := time.Now()
		var (
			mu       sync.Mutex
			reqTimes []time.Duration
			reqCodes []string
			pushes   []sink.Payload
		)

		stops := []string{"1001", "1002", "1003", "1004", "1005", "1006", "1007", "1008", "1009", "1010"}
		transport := &fakeSiriTransport{
			fetchAll: func(context.Context) (siri.StreamResponse, error) {
				return siri.StreamResponse{}, errors.New("not tested")
			},
			fetchStop: func(_ context.Context, stopCode string) (siri.StreamResponse, error) {
				mu.Lock()
				reqTimes = append(reqTimes, time.Since(start))
				reqCodes = append(reqCodes, stopCode)
				mu.Unlock()
				return siri.StreamResponse{
					Body:        io.NopCloser(strings.NewReader("stop-" + stopCode)),
					ContentType: "",
					StatusCode:  http.StatusOK,
					FetchedAt:   time.Now().UTC(),
				}, nil
			},
		}
		fakeS := &fakeSink{
			push: func(_ context.Context, p sink.Payload) error {
				raw, readErr := io.ReadAll(p.Body)
				if readErr != nil {
					return readErr
				}
				if _, gzErr := readAllGzip(raw); gzErr != nil {
					return gzErr
				}
				mu.Lock()
				pushes = append(pushes, p)
				mu.Unlock()
				return nil
			},
		}

		cfg := relay.Config{
			RegionID:       "il",
			SiriMode:       relay.SiriModeSOAP,
			EnableRailPoll: true,
			RailStopCodes:  stops,
			RailWindow:     10 * time.Second,
		}
		// Keep SiriURL empty so only the rail poller runs? Wait: EnableRailPoll requires SiriURL != "".
		cfg.SiriURL = "https://siri.example.test"
		cfg.SiriKey = "key"
		cfg.SiriInterval = 15 * time.Second

		runner, err := relay.NewRunner(cfg, relay.Dependencies{
			SiriTransport: transport,
			Sink:          fakeS,
		}, slog.New(slog.DiscardHandler))
		if err != nil {
			st.Fatalf("NewRunner failed: %v", err)
		}

		ctx, cancel := context.WithCancel(st.Context())
		done := make(chan error, 1)
		go func() {
			done <- runner.Run(ctx)
		}()

		// 10 stations over 10s => requests at 0s, 1s, ..., 9s.
		time.Sleep(9500 * time.Millisecond)
		synctest.Wait()

		cancel()
		synctest.Wait()
		if runErr := <-done; runErr != nil {
			st.Fatalf("runner.Run returned error: %v", runErr)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(reqTimes) != 10 {
			st.Fatalf("got %d rail requests, want 10 (times=%v)", len(reqTimes), reqTimes)
		}
		for i, ts := range reqTimes {
			want := time.Duration(i) * time.Second
			if ts != want {
				st.Fatalf("reqTimes[%d] = %v, want %v", i, ts, want)
			}
			if reqCodes[i] != stops[i] {
				st.Fatalf("reqCodes[%d] = %q, want %q", i, reqCodes[i], stops[i])
			}
		}
		if len(pushes) != 10 {
			st.Fatalf("got %d rail pushes, want 10", len(pushes))
		}
		for i, p := range pushes {
			if p.FeedType != sink.FeedRailStopMonitoring {
				st.Fatalf("pushes[%d].FeedType = %q, want %q", i, p.FeedType, sink.FeedRailStopMonitoring)
			}
			if p.ContentEncoding != "gzip" || p.SHA256 == "" {
				st.Fatalf("pushes[%d] missing gzip/sha256: %+v", i, p)
			}
			if p.ContentType != "text/xml" {
				st.Fatalf("pushes[%d].ContentType = %q, want text/xml", i, p.ContentType)
			}
			if p.ExtraHeaders["X-Catcher-Stop-Code"] != stops[i] {
				st.Fatalf("pushes[%d].ExtraHeaders[X-Catcher-Stop-Code] = %q, want %q",
					i, p.ExtraHeaders["X-Catcher-Stop-Code"], stops[i])
			}
		}
	})
}

func TestNewRunner_RejectsNegativeDurations(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*relay.Config)
	}{
		{name: "negative AlertsInterval", mutate: func(c *relay.Config) { c.AlertsInterval = -time.Second }},
		{name: "negative GTFSInterval", mutate: func(c *relay.Config) { c.GTFSInterval = -time.Minute }},
		{name: "negative WatchdogInterval", mutate: func(c *relay.Config) { c.WatchdogInterval = -time.Second }},
		{name: "negative RailWindow", mutate: func(c *relay.Config) { c.RailWindow = -time.Second }},
		{name: "negative SiriInterval", mutate: func(c *relay.Config) { c.SiriInterval = -time.Second }},
		{name: "negative SiriPushTimeout", mutate: func(c *relay.Config) { c.SiriPushTimeout = -time.Second }},
		{name: "negative SiriMaxAge", mutate: func(c *relay.Config) { c.SiriMaxAge = -time.Second }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := relay.Config{RegionID: "il"}
			tc.mutate(&cfg)
			_, err := relay.NewRunner(cfg, relay.Dependencies{
				Sink: sink.NewDiscardSink(),
			}, slog.New(slog.DiscardHandler))
			if err == nil {
				t.Fatalf("NewRunner(%s) = nil error, want error", tc.name)
			}
		})
	}
}
