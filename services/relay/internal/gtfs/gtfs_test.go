// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package gtfs_test

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/gtfs"
	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

func buildSyntheticGTFSZip(t *testing.T, files map[string]string) []byte {
	t.Helper()

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, name := range names {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("zw.Create(%q) error = %v", name, err)
		}
		if _, writeErr := io.WriteString(w, files[name]); writeErr != nil {
			t.Fatalf("io.WriteString(%q) error = %v", name, writeErr)
		}
	}

	if closeErr := zw.Close(); closeErr != nil {
		t.Fatalf("zw.Close() error = %v", closeErr)
	}
	return buf.Bytes()
}

func newTestUpstreamClient(t *testing.T, servers ...*httptest.Server) *http.Client {
	t.Helper()

	pool := x509.NewCertPool()
	for _, srv := range servers {
		if srv != nil && srv.Certificate() != nil {
			pool.AddCert(srv.Certificate())
		}
	}

	client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
		AllowCrossHostHTTPSRedirects: true,
		RootCAs:                      pool,
		DialTimeout:                  5 * time.Second,
		TLSHandshakeTimeout:          5 * time.Second,
		ResponseHeaderTimeout:        5 * time.Second,
	})
	if err != nil {
		t.Fatalf("netbind.NewUpstreamClient() error = %v", err)
	}
	return client
}

func readAllAndClose(t *testing.T, body io.ReadCloser) []byte {
	t.Helper()
	if body == nil {
		t.Fatal("expected non-nil body")
	}
	data, err := io.ReadAll(body)
	if closeErr := body.Close(); closeErr != nil {
		t.Fatalf("body.Close() error = %v", closeErr)
	}
	if err != nil {
		t.Fatalf("io.ReadAll(body) error = %v", err)
	}
	return data
}

func TestFetcher_FallbackTriggersOnlyAfterThreeConsecutivePrimaryFailures(t *testing.T) {
	t.Parallel()

	primaryZip := buildSyntheticGTFSZip(t, map[string]string{"marker.txt": "primary"})
	fallbackZip := buildSyntheticGTFSZip(t, map[string]string{"marker.txt": "fallback"})

	var primaryCalls atomic.Int32
	var fallbackCalls atomic.Int32

	primarySrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempt := primaryCalls.Add(1)
		switch attempt {
		case 1:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 2:
			w.WriteHeader(http.StatusBadGateway)
		case 3:
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.Header().Set("ETag", `"v2"`)
			w.Header().Set("Last-Modified", "Mon, 28 Dec 2026 20:00:00 GMT")
			w.WriteHeader(http.StatusOK)
			if _, writeErr := w.Write(primaryZip); writeErr != nil {
				t.Errorf("primary w.Write() error = %v", writeErr)
			}
		}
	}))
	defer primarySrv.Close()

	fallbackSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fallbackCalls.Add(1)
		w.Header().Set("ETag", `"mdb-1"`)
		w.WriteHeader(http.StatusOK)
		if _, writeErr := w.Write(fallbackZip); writeErr != nil {
			t.Errorf("fallback w.Write() error = %v", writeErr)
		}
	}))
	defer fallbackSrv.Close()

	client := newTestUpstreamClient(t, primarySrv, fallbackSrv)
	fetcher, err := gtfs.NewFetcher(client, primarySrv.URL+"/gtfs.zip", fallbackSrv.URL+"/mdb.zip", gtfs.DefaultFallbackFailureThreshold)
	if err != nil {
		t.Fatalf("NewFetcher() error = %v", err)
	}

	// Attempt 1: primary fails (503), no fallback.
	_, err = fetcher.Fetch(t.Context(), "", "")
	if err == nil {
		t.Fatal("attempt 1: expected error, got nil")
	}
	var statusErr *gtfs.HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusServiceUnavailable || statusErr.Source != gtfs.SourcePrimary {
		t.Fatalf("attempt 1: error = %v, want HTTPStatusError{503, primary}", err)
	}
	if got := fallbackCalls.Load(); got != 0 {
		t.Fatalf("attempt 1: fallbackCalls = %d, want 0", got)
	}
	if got := fetcher.ConsecutivePrimaryFailures(); got != 1 {
		t.Fatalf("attempt 1: ConsecutivePrimaryFailures = %d, want 1", got)
	}

	// Attempt 2: primary fails (502), no fallback.
	_, err = fetcher.Fetch(t.Context(), "", "")
	if err == nil {
		t.Fatal("attempt 2: expected error, got nil")
	}
	statusErr = nil
	if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusBadGateway || statusErr.Source != gtfs.SourcePrimary {
		t.Fatalf("attempt 2: error = %v, want HTTPStatusError{502, primary}", err)
	}
	if got := fallbackCalls.Load(); got != 0 {
		t.Fatalf("attempt 2: fallbackCalls = %d, want 0", got)
	}
	if got := fetcher.ConsecutivePrimaryFailures(); got != 2 {
		t.Fatalf("attempt 2: ConsecutivePrimaryFailures = %d, want 2", got)
	}

	// Attempt 3: primary fails (500) -> triggers fallback and streams fallback zip.
	res, err := fetcher.Fetch(t.Context(), `"stale"`, "Sun, 27 Dec 2026 00:00:00 GMT")
	if err != nil {
		t.Fatalf("attempt 3: unexpected error = %v", err)
	}
	bodyBytes := readAllAndClose(t, res.Body)
	if res.Source != gtfs.SourceMobilityDatabase {
		t.Errorf("attempt 3: Source = %q, want %q", res.Source, gtfs.SourceMobilityDatabase)
	}
	if res.StatusCode != http.StatusOK {
		t.Errorf("attempt 3: StatusCode = %d, want 200", res.StatusCode)
	}
	if res.NotModified {
		t.Error("attempt 3: NotModified = true, want false")
	}
	if !bytes.Equal(bodyBytes, fallbackZip) {
		t.Fatalf("attempt 3: fallback body mismatch (%d bytes vs %d bytes)", len(bodyBytes), len(fallbackZip))
	}
	if got := fallbackCalls.Load(); got != 1 {
		t.Fatalf("attempt 3: fallbackCalls = %d, want 1", got)
	}
	if got := fetcher.ConsecutivePrimaryFailures(); got != 3 {
		t.Fatalf("attempt 3: ConsecutivePrimaryFailures = %d, want 3", got)
	}

	// Attempt 4: primary recovers -> streams primary zip and resets failure counter.
	res, err = fetcher.Fetch(t.Context(), "", "")
	if err != nil {
		t.Fatalf("attempt 4: unexpected error = %v", err)
	}
	bodyBytes = readAllAndClose(t, res.Body)
	if res.Source != gtfs.SourcePrimary {
		t.Errorf("attempt 4: Source = %q, want %q", res.Source, gtfs.SourcePrimary)
	}
	if res.ETag != `"v2"` {
		t.Errorf("attempt 4: ETag = %q, want %q", res.ETag, `"v2"`)
	}
	if res.LastModified != "Mon, 28 Dec 2026 20:00:00 GMT" {
		t.Errorf("attempt 4: LastModified = %q", res.LastModified)
	}
	if !bytes.Equal(bodyBytes, primaryZip) {
		t.Fatalf("attempt 4: primary body mismatch")
	}
	if got := fetcher.ConsecutivePrimaryFailures(); got != 0 {
		t.Fatalf("attempt 4: ConsecutivePrimaryFailures = %d, want 0", got)
	}
}

func TestFetcher_ConditionalNotModified(t *testing.T) {
	t.Parallel()

	var gotIfNoneMatch string
	var gotIfModifiedSince string
	var failFirst atomic.Bool
	failFirst.Store(true)

	primarySrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failFirst.Swap(false) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		gotIfNoneMatch = r.Header.Get("If-None-Match")
		gotIfModifiedSince = r.Header.Get("If-Modified-Since")
		w.Header().Set("ETag", `"etag-123"`)
		w.Header().Set("Last-Modified", "Mon, 28 Dec 2026 12:00:00 GMT")
		w.WriteHeader(http.StatusNotModified)
	}))
	defer primarySrv.Close()

	var fallbackCalled atomic.Bool
	fallbackSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fallbackCalled.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer fallbackSrv.Close()

	client := newTestUpstreamClient(t, primarySrv, fallbackSrv)
	fetcher, err := gtfs.NewFetcher(client, primarySrv.URL+"/gtfs.zip", fallbackSrv.URL+"/mdb.zip", 3)
	if err != nil {
		t.Fatalf("NewFetcher() error = %v", err)
	}

	if _, firstErr := fetcher.Fetch(t.Context(), "", ""); firstErr == nil {
		t.Fatal("expected initial 503 failure")
	}
	if got := fetcher.ConsecutivePrimaryFailures(); got != 1 {
		t.Fatalf("ConsecutivePrimaryFailures = %d, want 1", got)
	}

	res, err := fetcher.Fetch(t.Context(), `"etag-123"`, "Mon, 28 Dec 2026 12:00:00 GMT")
	if err != nil {
		t.Fatalf("Fetch(304) error = %v", err)
	}
	if !res.NotModified {
		t.Error("NotModified = false, want true")
	}
	if res.StatusCode != http.StatusNotModified {
		t.Errorf("StatusCode = %d, want 304", res.StatusCode)
	}
	if res.Body != nil {
		if closeErr := res.Body.Close(); closeErr != nil {
			t.Errorf("res.Body.Close() error = %v", closeErr)
		}
		t.Error("Body != nil on 304 Not Modified, want nil")
	}
	if res.Source != gtfs.SourcePrimary {
		t.Errorf("Source = %q, want %q", res.Source, gtfs.SourcePrimary)
	}
	if gotIfNoneMatch != `"etag-123"` {
		t.Errorf("If-None-Match = %q, want %q", gotIfNoneMatch, `"etag-123"`)
	}
	if gotIfModifiedSince != "Mon, 28 Dec 2026 12:00:00 GMT" {
		t.Errorf("If-Modified-Since = %q", gotIfModifiedSince)
	}
	if fallbackCalled.Load() {
		t.Error("fallback should not be called on 304")
	}
	if got := fetcher.ConsecutivePrimaryFailures(); got != 0 {
		t.Errorf("ConsecutivePrimaryFailures = %d, want 0 after 304", got)
	}
}

func TestFetcher_BothFailAndRedactsSecretQueryParams(t *testing.T) {
	t.Parallel()

	primarySrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer primarySrv.Close()

	fallbackSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))

	client := newTestUpstreamClient(t, primarySrv, fallbackSrv)
	fetcher, err := gtfs.NewFetcher(
		client,
		primarySrv.URL+"/gtfs.zip?token=supersecret1",
		fallbackSrv.URL+"/mdb.zip?api_key=supersecret2",
		1,
	)
	if err != nil {
		t.Fatalf("NewFetcher() error = %v", err)
	}

	// Both return HTTP errors.
	_, err = fetcher.Fetch(t.Context(), "", "")
	if err == nil {
		t.Fatal("expected error when both primary and fallback return HTTP errors")
	}
	if _, ok := errors.AsType[*gtfs.HTTPStatusError](err); !ok {
		t.Fatalf("expected *gtfs.HTTPStatusError in error chain, got %T: %v", err, err)
	}

	// Close fallback server to trigger transport/network error containing URL.
	fallbackSrv.Close()
	_, err = fetcher.Fetch(t.Context(), "", "")
	if err == nil {
		t.Fatal("expected error when fallback transport fails")
	}
	if strings.Contains(err.Error(), "supersecret1") || strings.Contains(err.Error(), "supersecret2") {
		t.Fatalf("secret leaked in error message: %s", err.Error())
	}
}

func TestFetcher_NoFallbackAndContextErrors(t *testing.T) {
	t.Parallel()

	primarySrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer primarySrv.Close()

	client := newTestUpstreamClient(t, primarySrv)
	fetcher, err := gtfs.NewFetcher(client, primarySrv.URL+"/gtfs.zip", "", 1)
	if err != nil {
		t.Fatalf("NewFetcher() error = %v", err)
	}

	// Without fallback URL, threshold reached still returns primary error cleanly.
	_, err = fetcher.Fetch(t.Context(), "", "")
	if err == nil {
		t.Fatal("expected primary error")
	}
	if got := fetcher.ConsecutivePrimaryFailures(); got != 1 {
		t.Fatalf("ConsecutivePrimaryFailures = %d, want 1", got)
	}

	// Pre-canceled context should preserve context.Canceled and not increment failures.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = fetcher.Fetch(canceledCtx, "", "")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if got := fetcher.ConsecutivePrimaryFailures(); got != 1 {
		t.Fatalf("canceled request incremented failures to %d, want 1", got)
	}
}

func TestFetcher_ExpiredDeadlineSkipsFallbackButCountsPrimaryFailure(t *testing.T) {
	t.Parallel()

	primarySrv := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer primarySrv.Close()

	var fallbackCalls atomic.Int32
	fallbackSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fallbackCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer fallbackSrv.Close()

	client := newTestUpstreamClient(t, primarySrv, fallbackSrv)
	fetcher, err := gtfs.NewFetcher(client, primarySrv.URL+"/gtfs.zip", fallbackSrv.URL+"/mdb.zip", 1)
	if err != nil {
		t.Fatalf("NewFetcher() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	_, err = fetcher.Fetch(ctx, "", "")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if got := fetcher.ConsecutivePrimaryFailures(); got != 1 {
		t.Fatalf("ConsecutivePrimaryFailures = %d, want 1", got)
	}
	if got := fallbackCalls.Load(); got != 0 {
		t.Fatalf("fallbackCalls = %d, want 0 when context deadline already exceeded", got)
	}

	// Subsequent fetch with a fresh context must route directly to Mobility
	// Database fallback instead of hanging on primary again.
	res, err := fetcher.Fetch(t.Context(), "", "")
	if err != nil {
		t.Fatalf("subsequent Fetch() after deadline threshold error = %v", err)
	}
	_ = readAllAndClose(t, res.Body)
	if res.Source != gtfs.SourceMobilityDatabase {
		t.Fatalf("subsequent Fetch() Source = %q, want %q", res.Source, gtfs.SourceMobilityDatabase)
	}
	if got := fallbackCalls.Load(); got != 1 {
		t.Fatalf("subsequent Fetch() fallbackCalls = %d, want 1", got)
	}
}

func TestFetcher_CrossHostRedirectSupported(t *testing.T) {
	t.Parallel()

	expectedZip := buildSyntheticGTFSZip(t, map[string]string{"ok.txt": "redirected"})
	cdnSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		if _, writeErr := w.Write(expectedZip); writeErr != nil {
			t.Errorf("cdn w.Write() error = %v", writeErr)
		}
	}))
	defer cdnSrv.Close()

	originSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, cdnSrv.URL+"/cdn/gtfs.zip", http.StatusFound)
	}))
	defer originSrv.Close()

	client := newTestUpstreamClient(t, originSrv, cdnSrv)
	fetcher, err := gtfs.NewFetcher(client, originSrv.URL+"/gtfs.zip", "", 3)
	if err != nil {
		t.Fatalf("NewFetcher() error = %v", err)
	}

	res, err := fetcher.Fetch(t.Context(), "", "")
	if err != nil {
		t.Fatalf("Fetch() with cross-host HTTPS redirect error = %v", err)
	}
	got := readAllAndClose(t, res.Body)
	if !bytes.Equal(got, expectedZip) {
		t.Fatalf("redirected body mismatch")
	}
}

func TestFetcher_NewFetcherValidation(t *testing.T) {
	t.Parallel()

	client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{})
	if err != nil {
		t.Fatalf("NewUpstreamClient() error = %v", err)
	}

	cases := []struct {
		name        string
		client      *http.Client
		primaryURL  string
		fallbackURL string
		threshold   int
	}{
		{name: "nil client", client: nil, primaryURL: gtfs.DefaultPrimaryURL, threshold: 3},
		{name: "empty primaryURL", client: client, primaryURL: "   ", threshold: 3},
		{name: "ftp primaryURL", client: client, primaryURL: "ftp://example.com/a.zip", threshold: 3},
		{name: "port-only primaryURL", client: client, primaryURL: "https://:443/gtfs.zip", threshold: 3},
		{name: "invalid fallbackURL", client: client, primaryURL: gtfs.DefaultPrimaryURL, fallbackURL: "not-a-url", threshold: 3},
		{name: "port-only fallbackURL", client: client, primaryURL: gtfs.DefaultPrimaryURL, fallbackURL: "https://:8443/mdb.zip", threshold: 3},
		{name: "negative threshold", client: client, primaryURL: gtfs.DefaultPrimaryURL, threshold: -1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, newErr := gtfs.NewFetcher(tc.client, tc.primaryURL, tc.fallbackURL, tc.threshold); newErr == nil {
				t.Fatalf("NewFetcher(%s) expected error, got nil", tc.name)
			}
		})
	}
}

func TestExtractRailStops_HandlesBOMHebrewQuotesAndExtraColumns(t *testing.T) {
	t.Parallel()

	const bom = "\xef\xbb\xbf"

	zipBytes := buildSyntheticGTFSZip(t, map[string]string{
		"routes.txt": bom + strings.Join([]string{
			"mot_extra_col,route_type,route_id,route_short_name,agency_id",
			"extra1,3,BUS_1,1,5",
			"extra2,2,RAIL_1,R1,2",
			"extra3,2,RAIL_2,R2,2",
		}, "\n"),
		"trips.txt": bom + strings.Join([]string{
			"trip_id,route_id,service_id,mot_extra_col",
			"BUS_TRIP_1,BUS_1,S1,x",
			"RAIL_TRIP_1,RAIL_1,S1",
			"RAIL_TRIP_2,RAIL_2,S2,y",
		}, "\n"),
		"stop_times.txt": bom + strings.Join([]string{
			"stop_id,trip_id,arrival_time,mot_extra_col",
			"STOP_BUS_ONLY,BUS_TRIP_1,08:00:00,b",
			"STOP_TA,RAIL_TRIP_1,08:10:00,r1",
			"STOP_HOSPITAL,RAIL_TRIP_1,08:25:00,r2",
			"STOP_NO_CODE,RAIL_TRIP_2,09:00:00",
			"STOP_TA,RAIL_TRIP_2,09:15:00,r3",
		}, "\n"),
		"stops.txt": bom + strings.Join([]string{
			"mot_extra_col,stop_lon,stop_lat,stop_name,stop_code,stop_id",
			"e1,34.7700,32.0600,תחנת אוטובוס בת\"א,99999,STOP_BUS_ONLY",
			`e2,34.7981,32.0833,תחנת ת"א סבידור מרכז,36000,STOP_TA`,
			`e3,34.8421,32.0462,"תחנת בי"ח תל השומר",21000,STOP_HOSPITAL`,
			"e4,35.0012,32.8156,תחנת חיפה מרכז השמונה,,STOP_NO_CODE",
		}, "\n"),
	})

	stations, err := gtfs.ExtractRailStopsFromReader(bytes.NewReader(zipBytes), int64(len(zipBytes)))
	if err != nil {
		t.Fatalf("ExtractRailStopsFromReader() error = %v", err)
	}

	want := []gtfs.RailStation{
		{
			StopID:   "STOP_HOSPITAL",
			StopCode: "21000",
			StopName: `תחנת בי"ח תל השומר`,
			Lat:      32.0462,
			Lon:      34.8421,
		},
		{
			StopID:   "STOP_TA",
			StopCode: "36000",
			StopName: `תחנת ת"א סבידור מרכז`,
			Lat:      32.0833,
			Lon:      34.7981,
		},
		{
			StopID:   "STOP_NO_CODE",
			StopCode: "",
			StopName: "תחנת חיפה מרכז השמונה",
			Lat:      32.8156,
			Lon:      35.0012,
		},
	}

	if !slices.Equal(stations, want) {
		t.Fatalf("ExtractRailStopsFromReader() mismatch:\ngot:  %+v\nwant: %+v", stations, want)
	}
}

func TestExtractRailStops_FilePathAndErrors(t *testing.T) {
	t.Parallel()

	zipBytes := buildSyntheticGTFSZip(t, map[string]string{
		"routes.txt":     "route_id,route_type\nR1,2\n",
		"trips.txt":      "route_id,trip_id\nR1,T1\n",
		"stop_times.txt": "trip_id,stop_id\nT1,S1\n",
		"stops.txt":      "stop_id,stop_code,stop_name,stop_lat,stop_lon\nS1,37000,Tel Aviv HaShalom,32.0736,34.7931\n",
	})

	zipPath := filepath.Join(t.TempDir(), "israel-public-transportation.zip")
	if writeErr := os.WriteFile(zipPath, zipBytes, 0o600); writeErr != nil {
		t.Fatalf("os.WriteFile() error = %v", writeErr)
	}

	stations, err := gtfs.ExtractRailStops("  " + zipPath + "  ")
	if err != nil {
		t.Fatalf("ExtractRailStops(whitespace-padded) error = %v", err)
	}
	if len(stations) != 1 || stations[0].StopCode != "37000" {
		t.Fatalf("ExtractRailStops() = %+v, want 1 station with StopCode 37000", stations)
	}

	// Missing stops.txt returns error.
	badZip := buildSyntheticGTFSZip(t, map[string]string{
		"routes.txt":     "route_id,route_type\nR1,2\n",
		"trips.txt":      "route_id,trip_id\nR1,T1\n",
		"stop_times.txt": "trip_id,stop_id\nT1,S1\n",
	})
	if _, badErr := gtfs.ExtractRailStopsFromReader(bytes.NewReader(badZip), int64(len(badZip))); badErr == nil {
		t.Fatal("expected error when stops.txt is missing")
	}

	// Bus-only feed returns empty slice with no error.
	busOnlyZip := buildSyntheticGTFSZip(t, map[string]string{
		"routes.txt":     "route_id,route_type\nB1,3\n",
		"trips.txt":      "route_id,trip_id\nB1,T1\n",
		"stop_times.txt": "trip_id,stop_id\nT1,S1\n",
		"stops.txt":      "stop_id,stop_code,stop_name,stop_lat,stop_lon\nS1,12345,Bus Stop,32.0,34.7\n",
	})
	busStations, busErr := gtfs.ExtractRailStopsFromReader(bytes.NewReader(busOnlyZip), int64(len(busOnlyZip)))
	if busErr != nil {
		t.Fatalf("bus-only ExtractRailStopsFromReader() error = %v", busErr)
	}
	if len(busStations) != 0 {
		t.Fatalf("expected 0 rail stations, got %+v", busStations)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

type scriptedBody struct {
	payload []byte
	readErr error
	sent    bool
	closed  atomic.Bool
}

func (b *scriptedBody) Read(p []byte) (int, error) {
	if !b.sent && len(b.payload) > 0 {
		b.sent = true
		n := copy(p, b.payload)
		return n, nil
	}
	if b.readErr != nil {
		return 0, b.readErr
	}
	return 0, io.EOF
}

func (b *scriptedBody) Close() error {
	b.closed.Store(true)
	return nil
}

func TestFetcher_PrimaryBodyTracking(t *testing.T) {
	t.Parallel()

	t.Run("mid-stream read errors increment failures and trigger fallback on next attempt", func(t *testing.T) {
		t.Parallel()

		var fetchAttempt atomic.Int32
		var primaryCalls atomic.Int32
		var fallbackCalls atomic.Int32
		client := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if strings.Contains(req.URL.Host, "fallback") {
					fallbackCalls.Add(1)
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{},
						Body:       io.NopCloser(strings.NewReader("fallback-zip")),
						Request:    req,
					}, nil
				}
				primaryCalls.Add(1)
				if fetchAttempt.Load() <= 4 {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{},
						Body: &scriptedBody{
							payload: []byte("partial"),
							readErr: io.ErrUnexpectedEOF,
						},
						Request: req,
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{},
					Body:       &scriptedBody{payload: []byte("recovered-zip")},
					Request:    req,
				}, nil
			}),
		}

		fetcher, err := gtfs.NewFetcher(client, "https://primary.example.test/gtfs.zip", "https://fallback.example.test/gtfs.zip", 3)
		if err != nil {
			t.Fatalf("NewFetcher() error = %v", err)
		}

		for want := 1; want <= 3; want++ {
			fetchAttempt.Add(1)
			res, fetchErr := fetcher.Fetch(t.Context(), "", "")
			if fetchErr != nil {
				t.Fatalf("attempt %d: unexpected Fetch() error = %v", want, fetchErr)
			}
			// Before reading, HTTP 200 headers must NOT reset or increment failures.
			if got := fetcher.ConsecutivePrimaryFailures(); got != want-1 {
				t.Fatalf("attempt %d: failures before Read = %d, want %d", want, got, want-1)
			}
			_, readErr := io.ReadAll(res.Body)
			if !errors.Is(readErr, io.ErrUnexpectedEOF) {
				t.Fatalf("attempt %d: ReadAll() error = %v, want io.ErrUnexpectedEOF", want, readErr)
			}
			if closeErr := res.Body.Close(); closeErr != nil {
				t.Fatalf("attempt %d: Body.Close() error = %v", want, closeErr)
			}
			if got := fetcher.ConsecutivePrimaryFailures(); got != want {
				t.Fatalf("attempt %d: failures after mid-stream drop = %d, want %d", want, got, want)
			}
		}
		if got := fallbackCalls.Load(); got != 0 {
			t.Fatalf("after attempt 3: fallbackCalls = %d, want 0", got)
		}

		// Attempt 4 routes directly to fallback without hitting primary (even though
		// primary is still returning HTTP 200 + mid-stream io.ErrUnexpectedEOF).
		fetchAttempt.Add(1)
		res, err := fetcher.Fetch(t.Context(), "", "")
		if err != nil {
			t.Fatalf("attempt 4: unexpected fallback Fetch() error = %v", err)
		}
		gotBody := readAllAndClose(t, res.Body)
		if res.Source != gtfs.SourceMobilityDatabase {
			t.Fatalf("attempt 4: Source = %q, want %q", res.Source, gtfs.SourceMobilityDatabase)
		}
		if string(gotBody) != "fallback-zip" {
			t.Fatalf("attempt 4: body = %q, want fallback-zip", string(gotBody))
		}
		if got := primaryCalls.Load(); got != 3 {
			t.Fatalf("attempt 4: primaryCalls = %d, want 3 (must bypass primary)", got)
		}
		if got := fallbackCalls.Load(); got != 1 {
			t.Fatalf("attempt 4: fallbackCalls = %d, want 1", got)
		}

		// Attempt 5 probes primary once for recovery and resets consecutive failures on EOF.
		fetchAttempt.Add(1)
		recoverRes, err := fetcher.Fetch(t.Context(), "", "")
		if err != nil {
			t.Fatalf("attempt 5: unexpected recovery Fetch() error = %v", err)
		}
		recoveredBody := readAllAndClose(t, recoverRes.Body)
		if recoverRes.Source != gtfs.SourcePrimary {
			t.Fatalf("attempt 5: Source = %q, want %q", recoverRes.Source, gtfs.SourcePrimary)
		}
		if string(recoveredBody) != "recovered-zip" {
			t.Fatalf("attempt 5: body = %q, want recovered-zip", string(recoveredBody))
		}
		if got := primaryCalls.Load(); got != 4 {
			t.Fatalf("attempt 5: primaryCalls = %d, want 4", got)
		}
		if got := fallbackCalls.Load(); got != 1 {
			t.Fatalf("attempt 5: fallbackCalls = %d, want 1", got)
		}
		if got := fetcher.ConsecutivePrimaryFailures(); got != 0 {
			t.Fatalf("attempt 5: failures after recovery EOF = %d, want 0", got)
		}
	})

	t.Run("clean EOF resets failures and early Close or cancel leaves count unchanged", func(t *testing.T) {
		t.Parallel()

		var primaryCalls atomic.Int32
		client := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				switch primaryCalls.Add(1) {
				case 1:
					return &http.Response{
						StatusCode: http.StatusServiceUnavailable,
						Header:     http.Header{},
						Body:       io.NopCloser(strings.NewReader("fail")),
						Request:    req,
					}, nil
				case 2:
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{},
						Body:       &scriptedBody{payload: []byte("partial-only")},
						Request:    req,
					}, nil
				case 3:
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{},
						Body: &scriptedBody{
							payload: []byte("canceled-partial"),
							readErr: context.Canceled,
						},
						Request: req,
					}, nil
				default:
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{},
						Body:       &scriptedBody{payload: []byte("complete-zip")},
						Request:    req,
					}, nil
				}
			}),
		}

		fetcher, err := gtfs.NewFetcher(client, "https://primary.example.test/gtfs.zip", "", 3)
		if err != nil {
			t.Fatalf("NewFetcher() error = %v", err)
		}

		// Seed consecutiveFailures = 1 via HTTP 503.
		if _, firstErr := fetcher.Fetch(t.Context(), "", ""); firstErr == nil {
			t.Fatal("attempt 1: expected 503 error")
		}
		if got := fetcher.ConsecutivePrimaryFailures(); got != 1 {
			t.Fatalf("after 503: failures = %d, want 1", got)
		}

		// Early Close without EOF or Read error leaves count unchanged at 1.
		earlyRes, err := fetcher.Fetch(t.Context(), "", "")
		if err != nil {
			t.Fatalf("attempt 2: unexpected Fetch() error = %v", err)
		}
		buf := make([]byte, 4)
		if _, readErr := earlyRes.Body.Read(buf); readErr != nil {
			t.Fatalf("attempt 2: partial Read() error = %v", readErr)
		}
		if closeErr := earlyRes.Body.Close(); closeErr != nil {
			t.Fatalf("attempt 2: Close() error = %v", closeErr)
		}
		if got := fetcher.ConsecutivePrimaryFailures(); got != 1 {
			t.Fatalf("after early Close: failures = %d, want 1", got)
		}

		// Mid-stream context.Canceled leaves count unchanged at 1.
		canceledRes, err := fetcher.Fetch(t.Context(), "", "")
		if err != nil {
			t.Fatalf("attempt 3: unexpected Fetch() error = %v", err)
		}
		_, readErr := io.ReadAll(canceledRes.Body)
		if !errors.Is(readErr, context.Canceled) {
			t.Fatalf("attempt 3: ReadAll() error = %v, want context.Canceled", readErr)
		}
		if closeErr := canceledRes.Body.Close(); closeErr != nil {
			t.Fatalf("attempt 3: Close() error = %v", closeErr)
		}
		if got := fetcher.ConsecutivePrimaryFailures(); got != 1 {
			t.Fatalf("after mid-stream cancel: failures = %d, want 1", got)
		}

		// Clean read to io.EOF resets failures to 0.
		okRes, err := fetcher.Fetch(t.Context(), "", "")
		if err != nil {
			t.Fatalf("attempt 4: unexpected Fetch() error = %v", err)
		}
		gotBody := readAllAndClose(t, okRes.Body)
		if string(gotBody) != "complete-zip" {
			t.Fatalf("attempt 4: body = %q, want complete-zip", string(gotBody))
		}
		if got := fetcher.ConsecutivePrimaryFailures(); got != 0 {
			t.Fatalf("after clean EOF: failures = %d, want 0", got)
		}
	})
}

func TestExtractRailStops_RejectsNonFiniteCoordinates(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		lat  string
		lon  string
	}{
		{name: "NaN lat", lat: "NaN", lon: "34.7931"},
		{name: "Inf lat", lat: "+Inf", lon: "34.7931"},
		{name: "NaN lon", lat: "32.0736", lon: "NaN"},
		{name: "-Inf lon", lat: "32.0736", lon: "-Inf"},
		{name: "lat > 90", lat: "90.1", lon: "34.7931"},
		{name: "lat < -90", lat: "-91.0", lon: "34.7931"},
		{name: "lon > 180", lat: "32.0736", lon: "180.1"},
		{name: "lon < -180", lat: "32.0736", lon: "-181.0"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			zipBytes := buildSyntheticGTFSZip(t, map[string]string{
				"routes.txt":     "route_id,route_type\nR1,2\n",
				"trips.txt":      "route_id,trip_id\nR1,T1\n",
				"stop_times.txt": "trip_id,stop_id\nT1,S1\n",
				"stops.txt":      "stop_id,stop_code,stop_name,stop_lat,stop_lon\nS1,37000,Tel Aviv," + tc.lat + "," + tc.lon + "\n",
			})
			if _, err := gtfs.ExtractRailStopsFromReader(bytes.NewReader(zipBytes), int64(len(zipBytes))); err == nil {
				t.Fatalf("ExtractRailStopsFromReader(%s) = nil, want error", tc.name)
			}
		})
	}
}

func TestFetcher_ConcurrentFetchAndBodyTrackingRaceSafe(t *testing.T) {
	t.Parallel()

	var seq atomic.Int32
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if strings.Contains(req.URL.Host, "fallback") {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{},
					Body:       io.NopCloser(strings.NewReader("fallback-body")),
					Request:    req,
				}, nil
			}
			switch seq.Add(1) % 4 {
			case 0:
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{},
					Body:       &scriptedBody{payload: []byte("ok-body")},
					Request:    req,
				}, nil
			case 1:
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{},
					Body: &scriptedBody{
						payload: []byte("partial"),
						readErr: io.ErrUnexpectedEOF,
					},
					Request: req,
				}, nil
			case 2:
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header:     http.Header{},
					Body:       io.NopCloser(strings.NewReader("503")),
					Request:    req,
				}, nil
			default:
				return &http.Response{
					StatusCode: http.StatusNotModified,
					Header:     http.Header{},
					Body:       io.NopCloser(strings.NewReader("")),
					Request:    req,
				}, nil
			}
		}),
	}

	fetcher, err := gtfs.NewFetcher(client, "https://primary.example.test/gtfs.zip", "https://fallback.example.test/mdb.zip", 2)
	if err != nil {
		t.Fatalf("NewFetcher() error = %v", err)
	}

	const workers = 8
	const iters = 15
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				_ = fetcher.ConsecutivePrimaryFailures()
				res, fetchErr := fetcher.Fetch(t.Context(), `"etag"`, "")
				if fetchErr != nil {
					continue
				}
				if res.Body != nil {
					if (id+i)%5 == 0 {
						// Early close before EOF.
						var one [1]byte
						if _, readErr := res.Body.Read(one[:]); readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
							t.Errorf("early Read() unexpected error = %v", readErr)
						}
						if closeErr := res.Body.Close(); closeErr != nil {
							t.Errorf("early Close() error = %v", closeErr)
						}
					} else {
						if _, readErr := io.ReadAll(res.Body); readErr != nil && !errors.Is(readErr, io.ErrUnexpectedEOF) {
							t.Errorf("ReadAll() unexpected error = %v", readErr)
						}
						if closeErr := res.Body.Close(); closeErr != nil {
							t.Errorf("Close() error = %v", closeErr)
						}
					}
				}
			}
		}(w)
	}
	wg.Wait()

	if failures := fetcher.ConsecutivePrimaryFailures(); failures < 0 {
		t.Fatalf("ConsecutivePrimaryFailures() = %d, want >= 0", failures)
	}
}

func TestFetcher_NilReceiverGuard(t *testing.T) {
	t.Parallel()

	var f *gtfs.Fetcher
	if got := f.ConsecutivePrimaryFailures(); got != 0 {
		t.Fatalf("(*Fetcher)(nil).ConsecutivePrimaryFailures() = %d, want 0", got)
	}
	if _, err := f.Fetch(t.Context(), "", ""); err == nil {
		t.Fatal("(*Fetcher)(nil).Fetch() = nil, want error")
	}

	var zero gtfs.Fetcher
	if _, err := zero.Fetch(t.Context(), "", ""); err == nil {
		t.Fatal("(&Fetcher{}).Fetch() = nil, want error")
	}
	if got := zero.ConsecutivePrimaryFailures(); got != 0 {
		t.Fatalf("(&Fetcher{}).ConsecutivePrimaryFailures() = %d, want 0", got)
	}
}
