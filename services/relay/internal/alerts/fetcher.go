// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

// Package alerts provides an MOT GTFS-RT Service Alerts stream fetcher and
// an informed_entity completeness auditor with PII scrubbing.
package alerts

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

const (
	maxErrorBodyDrain = 4 << 10
	redactedToken     = "REDACTED"
)

// FetchResult holds the raw HTTP 200 GTFS-RT Service Alerts response stream and
// response metadata without buffering the payload into memory. Callers must
// close Body.
type FetchResult struct {
	Body            io.ReadCloser
	ContentEncoding string
	ContentType     string
	FetchedAt       time.Time
	ContentLength   int64
}

// Fetcher downloads MOT GTFS-RT Service Alerts protobuf streams over an
// externally constructed *http.Client without logging or leaking auth secrets.
type Fetcher struct {
	client          *http.Client
	alertsURL       string
	authHeaderName  string
	authHeaderValue string
}

// NewFetcher validates upstream configuration and constructs a GTFS-RT Service
// Alerts Fetcher. Custom auth headers are optional, but if either
// authHeaderName or authHeaderValue is provided, both must be non-empty.
func NewFetcher(client *http.Client, alertsURL, authHeaderName, authHeaderValue string) (*Fetcher, error) {
	if client == nil {
		return nil, errors.New("alerts: http client must not be nil")
	}

	if hasHeaderCTL(authHeaderName) {
		return nil, errors.New("alerts: authHeaderName contains invalid control characters")
	}
	if hasHeaderCTL(authHeaderValue) {
		return nil, errors.New("alerts: authHeaderValue contains invalid control characters")
	}

	headerName := strings.TrimSpace(authHeaderName)
	headerValue := strings.TrimSpace(authHeaderValue)
	if (headerName == "") != (headerValue == "") {
		return nil, errors.New("alerts: authHeaderName and authHeaderValue must both be set or both be empty")
	}
	if headerName != "" && !isValidHeaderToken(headerName) {
		return nil, errors.New("alerts: authHeaderName must be a valid HTTP header token")
	}

	parsedURL, err := validateHTTPURL(alertsURL, headerValue)
	if err != nil {
		return nil, err
	}

	return &Fetcher{
		client:          client,
		alertsURL:       parsedURL.String(),
		authHeaderName:  headerName,
		authHeaderValue: headerValue,
	}, nil
}

// Fetch executes an HTTP GET for the GTFS-RT Service Alerts feed with
// Accept-Encoding: gzip and returns the raw response body stream on HTTP 200.
func (f *Fetcher) Fetch(ctx context.Context) (FetchResult, error) {
	if f == nil {
		return FetchResult{}, errors.New("alerts: fetcher must not be nil")
	}
	if f.client == nil {
		return FetchResult{}, errors.New("alerts: http client must not be nil")
	}
	if strings.TrimSpace(f.alertsURL) == "" {
		return FetchResult{}, errors.New("alerts: alertsURL must not be empty")
	}
	if ctx == nil {
		return FetchResult{}, errors.New("alerts: context must not be nil")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.alertsURL, nil)
	if err != nil {
		return FetchResult{}, fmt.Errorf("alerts: build request: %s", redactSecret(netbind.SafeError(err), f.authHeaderValue))
	}
	req.Header.Set("Accept-Encoding", "gzip")
	if f.authHeaderName != "" {
		req.Header.Set(f.authHeaderName, f.authHeaderValue)
	}

	resp, err := f.client.Do(req)
	if err != nil {
		return FetchResult{}, wrapRequestError("request failed", err, f.authHeaderValue)
	}
	fetchedAt := time.Now().UTC()

	if resp.StatusCode != http.StatusOK {
		drainErr := drainErrorBody(resp.Body)
		closeErr := resp.Body.Close()
		return FetchResult{}, formatNonOKError(resp.StatusCode, drainErr, closeErr, f.authHeaderValue)
	}

	return FetchResult{
		Body:            resp.Body,
		ContentEncoding: resp.Header.Get("Content-Encoding"),
		ContentType:     resp.Header.Get("Content-Type"),
		FetchedAt:       fetchedAt,
		ContentLength:   resp.ContentLength,
	}, nil
}

func validateHTTPURL(rawURL, secret string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, errors.New("alerts: alertsURL must not be empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("alerts: invalid alertsURL: %s", redactSecret(netbind.SafeError(err), secret))
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" || u.Hostname() == "" {
		return nil, errors.New("alerts: invalid alertsURL: must be an http or https URL with host")
	}
	return u, nil
}

func redactSecret(msg, secret string) string {
	if secret == "" {
		return msg
	}
	return strings.ReplaceAll(msg, secret, redactedToken)
}

func drainErrorBody(r io.Reader) error {
	if r == nil {
		return nil
	}
	_, err := io.Copy(io.Discard, io.LimitReader(r, maxErrorBodyDrain))
	return err
}

func formatNonOKError(statusCode int, drainErr, closeErr error, secret string) error {
	baseErr := fmt.Errorf("alerts: unexpected HTTP status %d", statusCode)
	cleanupErr := errors.Join(drainErr, closeErr)
	if cleanupErr != nil {
		return fmt.Errorf("%w (cleanup: %s)", baseErr, redactSecret(netbind.SafeError(cleanupErr), secret))
	}
	return baseErr
}

func wrapRequestError(action string, err error, secret string) error {
	safeMsg := redactSecret(netbind.SafeError(err), secret)
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("alerts: %s: %w (%s)", action, context.Canceled, safeMsg)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("alerts: %s: %w (%s)", action, context.DeadlineExceeded, safeMsg)
	default:
		return fmt.Errorf("alerts: %s: %s", action, safeMsg)
	}
}

func isValidHeaderToken(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if !isHeaderTokenByte(s[i]) {
			return false
		}
	}
	return true
}

func isHeaderTokenByte(b byte) bool {
	if (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') {
		return true
	}
	switch b {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	default:
		return false
	}
}

func hasHeaderCTL(s string) bool {
	for i := range len(s) {
		b := s[i]
		if (b < 0x20 && b != '\t') || b == 0x7f {
			return true
		}
	}
	return false
}
