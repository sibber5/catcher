// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package sink_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
	"github.com/sibber5/catcher/services/relay/internal/sink"
)

type capturedRequest struct {
	method        string
	path          string
	headers       http.Header
	contentLength int64
	body          []byte
}

func newTLS13DownstreamServer(t *testing.T, handler http.Handler) (*httptest.Server, *http.Client) {
	t.Helper()

	srv := httptest.NewUnstartedServer(handler)
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS13,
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
		t.Fatalf("netbind.NewDownstreamClient() unexpected error: %v", err)
	}

	return srv, client
}

func TestHTTPSSink_StreamsPayloadWithBearerAndMetadataHeaders(t *testing.T) {
	t.Parallel()

	var (
		mu          sync.Mutex
		requests    []capturedRequest
		statusCode  atomic.Int32
		firstChunk  = make(chan struct{}, 1)
		streamCheck atomic.Bool
	)
	statusCode.Store(http.StatusOK)

	srv, client := newTLS13DownstreamServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var bodyBuf bytes.Buffer
		if streamCheck.Load() {
			buf := make([]byte, 32)
			n, readErr := r.Body.Read(buf)
			if n > 0 {
				bodyBuf.Write(buf[:n])
				select {
				case firstChunk <- struct{}{}:
				default:
				}
			}
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				http.Error(w, "read error", http.StatusInternalServerError)
				return
			}
		}

		if _, copyErr := io.Copy(&bodyBuf, r.Body); copyErr != nil {
			http.Error(w, "copy error", http.StatusInternalServerError)
			return
		}

		mu.Lock()
		requests = append(requests, capturedRequest{
			method:        r.Method,
			path:          r.URL.Path,
			headers:       r.Header.Clone(),
			contentLength: r.ContentLength,
			body:          bodyBuf.Bytes(),
		})
		mu.Unlock()

		w.WriteHeader(int(statusCode.Load()))
	}))

	s, err := sink.NewHTTPSSink(client, srv.URL, "tok-123")
	if err != nil {
		t.Fatalf("NewHTTPSSink() unexpected error: %v", err)
	}
	if s.Name() != "https" {
		t.Fatalf("Name() = %q, want %q", s.Name(), "https")
	}

	// 1. Stream FeedSiriSnapshot via io.Pipe without pre-buffering.
	streamCheck.Store(true)
	pr, pw := io.Pipe()
	chunk1 := []byte("compressed-siri-part-1-")
	chunk2 := []byte("compressed-siri-part-2")
	wantBody := slices.Concat(chunk1, chunk2)

	writeErrCh := make(chan error, 1)
	go func() {
		if _, wErr := pw.Write(chunk1); wErr != nil {
			writeErrCh <- wErr
			return
		}
		select {
		case <-firstChunk:
		case <-time.After(3 * time.Second):
			if closeErr := pw.CloseWithError(errors.New("server did not receive first chunk before pipe closed")); closeErr != nil {
				writeErrCh <- closeErr
				return
			}
			writeErrCh <- errors.New("server did not stream first chunk")
			return
		}
		if _, wErr := pw.Write(chunk2); wErr != nil {
			writeErrCh <- wErr
			return
		}
		writeErrCh <- pw.Close()
	}()

	fetchedAt := time.Date(2026, 12, 28, 20, 0, 0, 123456789, time.UTC)
	pushErr := s.Push(t.Context(), sink.Payload{
		FeedType:        sink.FeedSiriSnapshot,
		RegionID:        "il",
		FetchedAt:       fetchedAt,
		ContentType:     "application/json",
		ContentEncoding: "gzip",
		SHA256:          "abc123def456",
		Body:            pr,
		ContentLength:   -1,
	})
	if pushErr != nil {
		t.Fatalf("Push(FeedSiriSnapshot) unexpected error: %v", pushErr)
	}
	if wErr := <-writeErrCh; wErr != nil {
		t.Fatalf("pipe writer unexpected error: %v", wErr)
	}
	streamCheck.Store(false)

	// 2. Push FeedRailStopMonitoring with X-Catcher-Stop-Code extra header.
	railBody := []byte(`{"stop":"37350"}`)
	if railErr := s.Push(t.Context(), sink.Payload{
		FeedType:      sink.FeedRailStopMonitoring,
		RegionID:      "il",
		FetchedAt:     fetchedAt,
		ContentType:   "application/json",
		Body:          bytes.NewReader(railBody),
		ContentLength: int64(len(railBody)),
		ExtraHeaders: map[string]string{
			"X-Catcher-Stop-Code": "37350",
		},
	}); railErr != nil {
		t.Fatalf("Push(FeedRailStopMonitoring) unexpected error: %v", railErr)
	}

	// 3. Push unbuffered FeedGTFSStatic with empty SHA256 and ContentEncoding.
	gtfsBody := []byte("PK\x03\x04static-gtfs-zip")
	if gtfsErr := s.Push(t.Context(), sink.Payload{
		FeedType:      sink.FeedGTFSStatic,
		RegionID:      "il",
		FetchedAt:     fetchedAt,
		ContentType:   "application/zip",
		Body:          bytes.NewReader(gtfsBody),
		ContentLength: -1,
	}); gtfsErr != nil {
		t.Fatalf("Push(FeedGTFSStatic) unexpected error: %v", gtfsErr)
	}

	// 4. Push 304 Not Modified FeedGTFSStatic freshness signal.
	if notModErr := s.Push(t.Context(), sink.Payload{
		FeedType:      sink.FeedGTFSStatic,
		RegionID:      "il",
		FetchedAt:     fetchedAt,
		Body:          http.NoBody,
		ContentLength: 0,
		ExtraHeaders: map[string]string{
			"X-Catcher-Not-Modified": "true",
		},
	}); notModErr != nil {
		t.Fatalf("Push(FeedGTFSStatic 304) unexpected error: %v", notModErr)
	}

	mu.Lock()
	gotReqs := slices.Clone(requests)
	mu.Unlock()

	if len(gotReqs) != 4 {
		t.Fatalf("received %d requests, want 4", len(gotReqs))
	}

	// Verify request 1: SIRI streaming snapshot.
	r1 := gotReqs[0]
	if r1.method != http.MethodPost || r1.path != "/internal/ingest/siri_snapshot" {
		t.Errorf("req1 method/path = %s %s, want POST /internal/ingest/siri_snapshot", r1.method, r1.path)
	}
	if got := r1.headers.Get("Authorization"); got != "Bearer tok-123" {
		t.Errorf("req1 Authorization = %q, want %q", got, "Bearer tok-123")
	}
	if got := r1.headers.Get("X-Catcher-Region"); got != "il" {
		t.Errorf("req1 X-Catcher-Region = %q, want %q", got, "il")
	}
	if got := r1.headers.Get("X-Catcher-Fetched-At"); got != fetchedAt.Format(time.RFC3339Nano) {
		t.Errorf("req1 X-Catcher-Fetched-At = %q, want %q", got, fetchedAt.Format(time.RFC3339Nano))
	}
	if got := r1.headers.Get("X-Catcher-Sha256"); got != "abc123def456" {
		t.Errorf("req1 X-Catcher-Sha256 = %q, want %q", got, "abc123def456")
	}
	if got := r1.headers.Get("Content-Encoding"); got != "gzip" {
		t.Errorf("req1 Content-Encoding = %q, want %q", got, "gzip")
	}
	if got := r1.headers.Get("Content-Type"); got != "application/json" {
		t.Errorf("req1 Content-Type = %q, want %q", got, "application/json")
	}
	if !bytes.Equal(r1.body, wantBody) {
		t.Errorf("req1 body = %q, want %q", r1.body, wantBody)
	}

	// Verify request 2: Rail StopMonitoring with extra header.
	r2 := gotReqs[1]
	if r2.method != http.MethodPost || r2.path != "/internal/ingest/rail_stop_monitoring" {
		t.Errorf("req2 method/path = %s %s, want POST /internal/ingest/rail_stop_monitoring", r2.method, r2.path)
	}
	if got := r2.headers.Get("X-Catcher-Stop-Code"); got != "37350" {
		t.Errorf("req2 X-Catcher-Stop-Code = %q, want %q", got, "37350")
	}
	if !bytes.Equal(r2.body, railBody) {
		t.Errorf("req2 body = %q, want %q", r2.body, railBody)
	}

	// Verify request 3: Unbuffered GTFS static omits X-Catcher-Sha256 and Content-Encoding.
	r3 := gotReqs[2]
	if r3.method != http.MethodPost || r3.path != "/internal/ingest/gtfs_static" {
		t.Errorf("req3 method/path = %s %s, want POST /internal/ingest/gtfs_static", r3.method, r3.path)
	}
	if _, ok := r3.headers["X-Catcher-Sha256"]; ok {
		t.Errorf("req3 unexpectedly sent X-Catcher-Sha256: %v", r3.headers["X-Catcher-Sha256"])
	}
	if _, ok := r3.headers["Content-Encoding"]; ok {
		t.Errorf("req3 unexpectedly sent Content-Encoding: %v", r3.headers["Content-Encoding"])
	}
	if got := r3.headers.Get("Content-Type"); got != "application/zip" {
		t.Errorf("req3 Content-Type = %q, want %q", got, "application/zip")
	}
	if !bytes.Equal(r3.body, gtfsBody) {
		t.Errorf("req3 body = %q, want %q", r3.body, gtfsBody)
	}

	// Verify request 4: 304 Not Modified signal.
	r4 := gotReqs[3]
	if r4.method != http.MethodPost || r4.path != "/internal/ingest/gtfs_static" {
		t.Errorf("req4 method/path = %s %s, want POST /internal/ingest/gtfs_static", r4.method, r4.path)
	}
	if r4.contentLength != 0 {
		t.Errorf("req4 ContentLength = %d, want 0", r4.contentLength)
	}
	if got := r4.headers.Get("X-Catcher-Not-Modified"); got != "true" {
		t.Errorf("req4 X-Catcher-Not-Modified = %q, want %q", got, "true")
	}
	for _, omitted := range []string{"Content-Encoding", "Content-Type", "X-Catcher-Sha256"} {
		if _, ok := r4.headers[omitted]; ok {
			t.Errorf("req4 unexpectedly sent %s: %v", omitted, r4.headers[omitted])
		}
	}
	if len(r4.body) != 0 {
		t.Errorf("req4 body len = %d, want 0", len(r4.body))
	}

	// 5. Verify HTTP 503 returns an error that does not contain tok-123.
	statusCode.Store(http.StatusServiceUnavailable)
	err503 := s.Push(t.Context(), sink.Payload{
		FeedType:      sink.FeedGTFSRTAlerts,
		RegionID:      "il",
		FetchedAt:     fetchedAt,
		ContentType:   "application/x-protobuf",
		Body:          bytes.NewReader([]byte("alert-bytes")),
		ContentLength: 11,
	})
	if err503 == nil {
		t.Fatal("Push(503) expected error, got nil")
	}
	if strings.Contains(err503.Error(), "tok-123") {
		t.Fatalf("Push(503) error leaked bearer token: %v", err503)
	}
}

func TestHTTPSSink_ValidationAndContextCancellation(t *testing.T) {
	t.Parallel()

	client, err := netbind.NewDownstreamClient(netbind.DownstreamConfig{
		AllowLoopbackHTTPForTests: false,
	})
	if err != nil {
		t.Fatalf("NewDownstreamClient() unexpected error: %v", err)
	}

	t.Run("rejects invalid construction arguments", func(t *testing.T) {
		t.Parallel()

		if _, cErr := sink.NewHTTPSSink(nil, "https://example.com", "tok"); cErr == nil {
			t.Error("expected error for nil client")
		}
		if _, cErr := sink.NewHTTPSSink(client, "https://example.com", "   "); cErr == nil {
			t.Error("expected error for empty bearer token")
		}
		if _, cErr := sink.NewHTTPSSink(client, "http://example.com", "tok"); cErr == nil {
			t.Error("expected error for non-loopback plain HTTP URL")
		}
		if _, cErr := sink.NewHTTPSSink(client, "", "tok"); cErr == nil {
			t.Error("expected error for empty baseURL")
		}
	})

	t.Run("delegates loopback HTTP policy to netbind client", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(srv.Close)

		s, sErr := sink.NewHTTPSSink(client, srv.URL, "secret-token-xyz")
		if sErr != nil {
			t.Fatalf("NewHTTPSSink(loopback) unexpected error: %v", sErr)
		}

		pushErr := s.Push(t.Context(), sink.Payload{
			FeedType:      sink.FeedSiriSnapshot,
			RegionID:      "il",
			FetchedAt:     time.Now().UTC(),
			Body:          http.NoBody,
			ContentLength: 0,
		})
		if !errors.Is(pushErr, netbind.ErrPlainHTTPDisallowed) {
			t.Fatalf("Push(loopback with AllowLoopbackHTTPForTests=false) err = %v, want %v", pushErr, netbind.ErrPlainHTTPDisallowed)
		}
		if strings.Contains(pushErr.Error(), "secret-token-xyz") {
			t.Fatalf("error leaked bearer token: %v", pushErr)
		}
	})

	t.Run("preserves context.Canceled and scrubs token", func(t *testing.T) {
		t.Parallel()

		srv, tlsClient := newTLS13DownstreamServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))

		s, sErr := sink.NewHTTPSSink(tlsClient, srv.URL, "secret-token-cancel")
		if sErr != nil {
			t.Fatalf("NewHTTPSSink() unexpected error: %v", sErr)
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		pushErr := s.Push(ctx, sink.Payload{
			FeedType:      sink.FeedSiriSnapshot,
			RegionID:      "il",
			FetchedAt:     time.Now().UTC(),
			Body:          http.NoBody,
			ContentLength: 0,
		})
		if !errors.Is(pushErr, context.Canceled) {
			t.Fatalf("Push(canceled) err = %v, want %v", pushErr, context.Canceled)
		}
		if strings.Contains(pushErr.Error(), "secret-token-cancel") {
			t.Fatalf("error leaked bearer token: %v", pushErr)
		}
	})
}

func TestDiscardSink_DrainsStreamAndTracksStats(t *testing.T) {
	t.Parallel()

	s := sink.NewDiscardSink()
	if s.Name() != "discard" {
		t.Fatalf("Name() = %q, want %q", s.Name(), "discard")
	}
	if !s.LastPushAt().IsZero() {
		t.Fatalf("initial LastPushAt() = %v, want zero", s.LastPushAt())
	}

	payloads := [][]byte{
		[]byte("payload-one"),
		[]byte("payload-two-longer"),
		[]byte("3"),
	}
	var wantBytes int64
	for _, data := range payloads {
		wantBytes += int64(len(data))
		if err := s.Push(t.Context(), sink.Payload{
			FeedType:      sink.FeedSiriSnapshot,
			RegionID:      "il",
			FetchedAt:     time.Now().UTC(),
			Body:          bytes.NewReader(data),
			ContentLength: int64(len(data)),
		}); err != nil {
			t.Fatalf("Push() unexpected error: %v", err)
		}
	}

	if got := s.Count(); got != 3 {
		t.Errorf("Count() = %d, want 3", got)
	}
	if got := s.TotalBytes(); got != wantBytes {
		t.Errorf("TotalBytes() = %d, want %d", got, wantBytes)
	}
	if s.LastPushAt().IsZero() {
		t.Error("LastPushAt() is zero after pushes")
	}

	// Nil body should be safely ignored while counting the push.
	if err := s.Push(t.Context(), sink.Payload{
		FeedType: sink.FeedGTFSStatic,
		Body:     nil,
	}); err != nil {
		t.Fatalf("Push(nil body) unexpected error: %v", err)
	}
	if got := s.Count(); got != 4 {
		t.Errorf("Count() after nil body = %d, want 4", got)
	}
}

func TestDirSink_AtomicWriteAndBoundedRetention(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s, err := sink.NewDirSink(dir, 2)
	if err != nil {
		t.Fatalf("NewDirSink() unexpected error: %v", err)
	}
	if s.Name() != "dir" {
		t.Fatalf("Name() = %q, want %q", s.Name(), "dir")
	}

	inputs := [][]byte{
		[]byte("snapshot-1"),
		[]byte("snapshot-2"),
		[]byte("snapshot-3"),
		[]byte("snapshot-4"),
	}
	for _, data := range inputs {
		if pushErr := s.Push(t.Context(), sink.Payload{
			FeedType:      sink.FeedSiriSnapshot,
			RegionID:      "il",
			FetchedAt:     time.Now().UTC(),
			Body:          bytes.NewReader(data),
			ContentLength: int64(len(data)),
		}); pushErr != nil {
			t.Fatalf("Push(FeedSiriSnapshot) unexpected error: %v", pushErr)
		}
	}

	// Push a FeedRailStopMonitoring payload; FeedSiriSnapshot files must remain untouched.
	railData := []byte("rail-1")
	if railErr := s.Push(t.Context(), sink.Payload{
		FeedType:      sink.FeedRailStopMonitoring,
		RegionID:      "il",
		FetchedAt:     time.Now().UTC(),
		Body:          bytes.NewReader(railData),
		ContentLength: int64(len(railData)),
	}); railErr != nil {
		t.Fatalf("Push(FeedRailStopMonitoring) unexpected error: %v", railErr)
	}

	// Push 304 Not Modified signal; must NOT create a 0-byte file.
	if notModErr := s.Push(t.Context(), sink.Payload{
		FeedType:      sink.FeedGTFSStatic,
		RegionID:      "il",
		FetchedAt:     time.Now().UTC(),
		Body:          http.NoBody,
		ContentLength: 0,
		ExtraHeaders: map[string]string{
			"X-Catcher-Not-Modified": "true",
		},
	}); notModErr != nil {
		t.Fatalf("Push(304) unexpected error: %v", notModErr)
	}

	entries, readErr := os.ReadDir(dir)
	if readErr != nil {
		t.Fatalf("os.ReadDir(%q) unexpected error: %v", dir, readErr)
	}

	siriNames := make([]string, 0, len(entries))
	railNames := make([]string, 0, 1)
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			t.Fatalf("found leftover temp file: %s", name)
		}
		if strings.HasPrefix(name, string(sink.FeedGTFSStatic)+"_") {
			t.Fatalf("unexpectedly wrote file for 304 Not Modified signal: %s", name)
		}
		switch {
		case strings.HasPrefix(name, string(sink.FeedSiriSnapshot)+"_"):
			siriNames = append(siriNames, name)
		case strings.HasPrefix(name, string(sink.FeedRailStopMonitoring)+"_"):
			railNames = append(railNames, name)
		default:
			t.Fatalf("unexpected file in dir: %s", name)
		}
	}

	slices.Sort(siriNames)
	if len(siriNames) != 2 {
		t.Fatalf("siri file count = %d (%v), want 2", len(siriNames), siriNames)
	}
	if len(railNames) != 1 {
		t.Fatalf("rail file count = %d (%v), want 1", len(railNames), railNames)
	}

	root, rootErr := os.OpenRoot(dir)
	if rootErr != nil {
		t.Fatalf("os.OpenRoot(%q) unexpected error: %v", dir, rootErr)
	}
	t.Cleanup(func() {
		if closeErr := root.Close(); closeErr != nil {
			t.Errorf("root.Close() unexpected error: %v", closeErr)
		}
	})

	wantContents := [][]byte{inputs[2], inputs[3]}
	for i, name := range siriNames {
		data, fileErr := root.ReadFile(name)
		if fileErr != nil {
			t.Fatalf("root.ReadFile(%q) unexpected error: %v", name, fileErr)
		}
		if !bytes.Equal(data, wantContents[i]) {
			t.Errorf("file %s content = %q, want %q", name, data, wantContents[i])
		}
	}
}
