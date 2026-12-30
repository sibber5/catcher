// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

// Package gtfs provides a conditional static GTFS stream fetcher with
// consecutive-failure fallback to Mobility Database and an Israel Railways
// station extractor for MOT GTFS zip archives.
package gtfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

const (
	// DefaultPrimaryURL is the public MOT Israel static GTFS zip endpoint.
	DefaultPrimaryURL = "https://gtfs.mot.gov.il/gtfsfiles/israel-public-transportation.zip"

	// DefaultFallbackFailureThreshold is the number of consecutive primary
	// fetch failures required before automatically falling back to Mobility Database.
	DefaultFallbackFailureThreshold = 3

	maxErrorBodyDrain = 4 << 10
)

// FetchSource identifies which upstream endpoint served a GTFS response or failed.
type FetchSource string

const (
	// SourcePrimary indicates the primary MOT GTFS endpoint.
	SourcePrimary FetchSource = "primary"

	// SourceMobilityDatabase indicates the Mobility Database fallback endpoint.
	SourceMobilityDatabase FetchSource = "mobility_database"
)

// FetchResult describes a successful HTTP 200 stream or 304 Not Modified
// response from Fetcher.Fetch. Callers must close Body when non-nil.
type FetchResult struct {
	Body          io.ReadCloser
	StatusCode    int
	Source        FetchSource
	NotModified   bool
	ETag          string
	LastModified  string
	ContentLength int64
	FetchedAt     time.Time
}

// HTTPStatusError is returned when an upstream GTFS endpoint responds with an
// unexpected HTTP status code.
type HTTPStatusError struct {
	StatusCode int
	Source     FetchSource
}

// Error returns a formatted description of the unexpected HTTP status code.
func (e *HTTPStatusError) Error() string {
	if e == nil {
		return "gtfs: unexpected HTTP status"
	}
	return fmt.Sprintf("gtfs %s: unexpected HTTP status %d", e.Source, e.StatusCode)
}

// Fetcher downloads static GTFS streams from a primary endpoint using
// conditional headers and falls back to a secondary URL after a configured
// number of consecutive primary failures.
type Fetcher struct {
	client      *http.Client
	primaryURL  string
	fallbackURL string
	threshold   int

	mu                  sync.Mutex
	consecutiveFailures int
	preferFallbackNext  bool
}

// NewFetcher validates configuration and constructs a GTFS Fetcher. When
// threshold is 0, DefaultFallbackFailureThreshold is used. An empty fallbackURL
// disables Mobility Database fallback.
func NewFetcher(client *http.Client, primaryURL, fallbackURL string, threshold int) (*Fetcher, error) {
	if client == nil {
		return nil, errors.New("gtfs: http client must not be nil")
	}
	primary, err := validateHTTPURL(primaryURL, "primaryURL")
	if err != nil {
		return nil, err
	}

	var fallback string
	if trimmed := strings.TrimSpace(fallbackURL); trimmed != "" {
		fbURL, fbErr := validateHTTPURL(trimmed, "fallbackURL")
		if fbErr != nil {
			return nil, fbErr
		}
		fallback = fbURL.String()
	}

	if threshold < 0 {
		return nil, errors.New("gtfs: threshold must not be negative")
	}
	if threshold == 0 {
		threshold = DefaultFallbackFailureThreshold
	}

	return &Fetcher{
		client:      client,
		primaryURL:  primary.String(),
		fallbackURL: fallback,
		threshold:   threshold,
	}, nil
}

// ConsecutivePrimaryFailures returns the current count of consecutive primary
// fetch failures observed since the last primary success.
func (f *Fetcher) ConsecutivePrimaryFailures() int {
	if f == nil {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.consecutiveFailures
}

// Fetch requests the static GTFS stream from primaryURL with optional
// conditional headers. After threshold consecutive primary failures, it
// immediately executes a fallback GET against fallbackURL when configured.
// When primary reached threshold via mid-stream body drops or expired request
// deadlines, the next Fetch routes directly to fallbackURL before probing
// primary again for recovery.
func (f *Fetcher) Fetch(ctx context.Context, lastETag, lastModified string) (FetchResult, error) {
	if f == nil {
		return FetchResult{}, errors.New("gtfs: fetcher must not be nil")
	}
	if f.client == nil {
		return FetchResult{}, errors.New("gtfs: http client must not be nil")
	}
	if strings.TrimSpace(f.primaryURL) == "" {
		return FetchResult{}, errors.New("gtfs: primaryURL must not be empty")
	}
	if ctx == nil {
		return FetchResult{}, errors.New("gtfs: context must not be nil")
	}

	f.mu.Lock()
	useFallback := f.preferFallbackNext && f.fallbackURL != "" && f.consecutiveFailures >= f.threshold
	f.mu.Unlock()

	if useFallback {
		fallbackRes, fallbackErr := f.doFetch(ctx, f.fallbackURL, SourceMobilityDatabase, "", "")
		var failures int
		f.mu.Lock()
		if !errors.Is(ctx.Err(), context.Canceled) {
			f.preferFallbackNext = false
		}
		failures = f.consecutiveFailures
		f.mu.Unlock()
		if fallbackErr == nil {
			return fallbackRes, nil
		}
		return FetchResult{}, fmt.Errorf("gtfs: primary skipped after %d consecutive failures; fallback failed (%w)", failures, fallbackErr)
	}

	primaryRes, primaryErr := f.doFetch(ctx, f.primaryURL, SourcePrimary, lastETag, lastModified)
	if primaryErr == nil {
		if primaryRes.NotModified || primaryRes.Body == nil {
			f.mu.Lock()
			f.consecutiveFailures = 0
			f.preferFallbackNext = false
			f.mu.Unlock()
		} else {
			// Defer resetting consecutiveFailures until the primary body reads cleanly
			// to io.EOF so mid-stream TCP drops count toward Mobility Database fallback.
			primaryRes.Body = &primaryBodyTracker{
				body: primaryRes.Body,
				ctxCanceled: func() bool {
					return errors.Is(ctx.Err(), context.Canceled)
				},
				fetcher: f,
			}
		}
		return primaryRes, nil
	}

	// Caller-initiated cancellation must not poison primary failure counters or
	// trigger a fallback request.
	if errors.Is(ctx.Err(), context.Canceled) {
		return FetchResult{}, primaryErr
	}

	f.mu.Lock()
	f.consecutiveFailures++
	failures := f.consecutiveFailures
	if errors.Is(ctx.Err(), context.DeadlineExceeded) && f.fallbackURL != "" && failures >= f.threshold {
		f.preferFallbackNext = true
	}
	f.mu.Unlock()

	if ctx.Err() != nil {
		return FetchResult{}, primaryErr
	}

	if failures < f.threshold || f.fallbackURL == "" {
		return FetchResult{}, primaryErr
	}

	fallbackRes, fallbackErr := f.doFetch(ctx, f.fallbackURL, SourceMobilityDatabase, "", "")
	if fallbackErr == nil {
		return fallbackRes, nil
	}

	return FetchResult{}, fmt.Errorf("gtfs: primary failed (%w); fallback failed (%w)", primaryErr, fallbackErr)
}

func (f *Fetcher) doFetch(ctx context.Context, rawURL string, source FetchSource, lastETag, lastModified string) (FetchResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return FetchResult{}, fmt.Errorf("gtfs %s: build request: %s", source, netbind.SafeError(err))
	}

	if source == SourcePrimary {
		if etag := strings.TrimSpace(lastETag); etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		if lm := strings.TrimSpace(lastModified); lm != "" {
			req.Header.Set("If-Modified-Since", lm)
		}
	}

	resp, doErr := f.client.Do(req)
	if doErr != nil {
		return FetchResult{}, wrapRequestError(source, doErr)
	}
	fetchedAt := time.Now().UTC()

	if resp.StatusCode == http.StatusOK {
		return FetchResult{
			Body:          resp.Body,
			StatusCode:    resp.StatusCode,
			Source:        source,
			NotModified:   false,
			ETag:          resp.Header.Get("ETag"),
			LastModified:  resp.Header.Get("Last-Modified"),
			ContentLength: resp.ContentLength,
			FetchedAt:     fetchedAt,
		}, nil
	}

	if source == SourcePrimary && resp.StatusCode == http.StatusNotModified {
		drainErr := drainBody(resp.Body)
		closeErr := resp.Body.Close()
		if cleanupErr := errors.Join(drainErr, closeErr); cleanupErr != nil {
			return FetchResult{}, fmt.Errorf("gtfs %s: close 304 response body: %s", source, netbind.SafeError(cleanupErr))
		}
		return FetchResult{
			Body:          nil,
			StatusCode:    resp.StatusCode,
			Source:        source,
			NotModified:   true,
			ETag:          resp.Header.Get("ETag"),
			LastModified:  resp.Header.Get("Last-Modified"),
			ContentLength: resp.ContentLength,
			FetchedAt:     fetchedAt,
		}, nil
	}

	statusErr := &HTTPStatusError{
		StatusCode: resp.StatusCode,
		Source:     source,
	}
	drainErr := drainBody(resp.Body)
	closeErr := resp.Body.Close()
	if cleanupErr := errors.Join(drainErr, closeErr); cleanupErr != nil {
		return FetchResult{}, fmt.Errorf("%w (cleanup: %s)", statusErr, netbind.SafeError(cleanupErr))
	}
	return FetchResult{}, statusErr
}

func drainBody(body io.Reader) error {
	if body == nil {
		return nil
	}
	_, err := io.Copy(io.Discard, io.LimitReader(body, maxErrorBodyDrain))
	return err
}

func validateHTTPURL(rawURL, label string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, fmt.Errorf("gtfs: %s must not be empty", label)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("gtfs: invalid %s: %s", label, netbind.SafeError(err))
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" || u.Hostname() == "" {
		return nil, fmt.Errorf("gtfs: invalid %s: must be an http or https URL with host", label)
	}
	return u, nil
}

type primaryBodyTracker struct {
	body        io.ReadCloser
	ctxCanceled func() bool
	fetcher     *Fetcher
	once        sync.Once
}

func (t *primaryBodyTracker) Read(p []byte) (int, error) {
	n, err := t.body.Read(p)
	if err == nil {
		return n, nil
	}
	if errors.Is(err, io.EOF) {
		t.once.Do(func() {
			t.fetcher.mu.Lock()
			t.fetcher.consecutiveFailures = 0
			t.fetcher.preferFallbackNext = false
			t.fetcher.mu.Unlock()
		})
		return n, err
	}
	if !errors.Is(err, context.Canceled) && (t.ctxCanceled == nil || !t.ctxCanceled()) {
		t.once.Do(func() {
			t.fetcher.mu.Lock()
			t.fetcher.consecutiveFailures++
			if t.fetcher.fallbackURL != "" && t.fetcher.consecutiveFailures >= t.fetcher.threshold {
				t.fetcher.preferFallbackNext = true
			}
			t.fetcher.mu.Unlock()
		})
	}
	return n, err
}

func (t *primaryBodyTracker) Close() error {
	// Closing before EOF or read error (for example, downstream sink failure)
	// leaves consecutiveFailures unchanged and prevents later Read errors from
	// mutating the counter.
	t.once.Do(func() {})
	return t.body.Close()
}

func wrapRequestError(source FetchSource, err error) error {
	safeMsg := netbind.SafeError(err)
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("gtfs %s: request failed: %w (%s)", source, context.Canceled, safeMsg)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("gtfs %s: request failed: %w (%s)", source, context.DeadlineExceeded, safeMsg)
	default:
		return fmt.Errorf("gtfs %s: request failed: %s", source, safeMsg)
	}
}
