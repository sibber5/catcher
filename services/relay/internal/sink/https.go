// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package sink

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

const (
	maxResponseBodyDrain = 64 << 10
	maxErrorBodyDrain    = 4 << 10
	redactedToken        = "REDACTED"
)

var _ Sink = (*HTTPSSink)(nil)

// HTTPSSink pushes transit feed payloads to a downstream Catcher ingest endpoint
// over an externally constructed TLS 1.3 *http.Client with bearer authentication.
type HTTPSSink struct {
	client      *http.Client
	baseURL     *url.URL
	bearerToken string
}

// NewHTTPSSink validates configuration and constructs an HTTPSSink targeting
// baseURL. Plain HTTP is rejected except for loopback hosts (127.0.0.1, ::1,
// localhost) so the injected netbind.NewDownstreamClient remains the single
// authoritative enforcer of AllowLoopbackHTTPForTests.
func NewHTTPSSink(client *http.Client, baseURL, bearerToken string) (*HTTPSSink, error) {
	if client == nil {
		return nil, errors.New("sink: http client must not be nil")
	}

	trimmedToken := strings.TrimSpace(bearerToken)
	if trimmedToken == "" {
		return nil, errors.New("sink: bearer token must not be empty")
	}
	if strings.ContainsAny(trimmedToken, "\r\n") {
		return nil, errors.New("sink: bearer token contains invalid control characters")
	}

	parsedURL, err := validateBaseURL(baseURL, trimmedToken)
	if err != nil {
		return nil, err
	}

	return &HTTPSSink{
		client:      client,
		baseURL:     parsedURL,
		bearerToken: trimmedToken,
	}, nil
}

// Name returns the sink identifier "https".
func (s *HTTPSSink) Name() string {
	return "https"
}

// Push streams p to <baseURL>/internal/ingest/<feedType> with bearer auth and
// metadata headers. Content-Type, Content-Encoding, and X-Catcher-Sha256 are
// omitted when empty.
func (s *HTTPSSink) Push(ctx context.Context, p Payload) error {
	if s == nil {
		return errors.New("sink https: sink must not be nil")
	}
	if ctx == nil {
		return errors.New("sink https: context must not be nil")
	}
	if !isValidFeedType(p.FeedType) {
		return fmt.Errorf("sink https: unsupported feed type %q", p.FeedType)
	}

	endpoint := s.baseURL.JoinPath("internal", "ingest", url.PathEscape(string(p.FeedType))).String()
	req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, p.Body)
	if reqErr != nil {
		return wrapRequestError("build request", reqErr, s.bearerToken)
	}

	if p.ContentLength >= 0 {
		req.ContentLength = p.ContentLength
	}

	for key, val := range p.ExtraHeaders {
		trimmedKey := strings.TrimSpace(key)
		if trimmedKey == "" || strings.EqualFold(trimmedKey, "Authorization") {
			continue
		}
		req.Header.Set(trimmedKey, val)
	}

	req.Header.Set("Authorization", "Bearer "+s.bearerToken)
	if p.RegionID != "" {
		req.Header.Set("X-Catcher-Region", p.RegionID)
	}

	fetchedAt := p.FetchedAt
	if fetchedAt.IsZero() {
		fetchedAt = time.Now()
	}
	req.Header.Set("X-Catcher-Fetched-At", fetchedAt.UTC().Format(time.RFC3339Nano))

	if p.ContentType != "" {
		req.Header.Set("Content-Type", p.ContentType)
	}
	if p.ContentEncoding != "" {
		req.Header.Set("Content-Encoding", p.ContentEncoding)
	}
	if p.SHA256 != "" {
		req.Header.Set("X-Catcher-Sha256", p.SHA256)
	}

	resp, doErr := s.client.Do(req)
	if doErr != nil {
		return wrapRequestError("push failed", doErr, s.bearerToken)
	}

	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		_, drainErr := io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBodyDrain))
		closeErr := resp.Body.Close()
		if cleanupErr := errors.Join(drainErr, closeErr); cleanupErr != nil {
			return wrapRequestError("close response body", cleanupErr, s.bearerToken)
		}
		return nil
	}

	_, drainErr := io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyDrain))
	closeErr := resp.Body.Close()
	return formatNonOKError(resp.StatusCode, drainErr, closeErr, s.bearerToken)
}

func validateBaseURL(rawURL, secret string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, errors.New("sink: baseURL must not be empty")
	}

	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("sink: invalid baseURL: %s", redactSecret(netbind.SafeError(err), secret))
	}
	if u.Host == "" {
		return nil, errors.New("sink: invalid baseURL: host must not be empty")
	}

	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "https":
	case "http":
		if !isLoopbackHost(u.Hostname()) {
			return nil, errors.New("sink: invalid baseURL: plain HTTP is only allowed for loopback hosts")
		}
	default:
		return nil, errors.New("sink: invalid baseURL: scheme must be https")
	}

	u.Path = strings.TrimRight(u.Path, "/")
	return u, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return addr.Unmap().IsLoopback()
}

func redactSecret(msg, secret string) string {
	if secret == "" {
		return msg
	}
	return strings.ReplaceAll(msg, secret, redactedToken)
}

func formatNonOKError(statusCode int, drainErr, closeErr error, secret string) error {
	baseErr := fmt.Errorf("sink https: unexpected HTTP status %d", statusCode)
	if cleanupErr := errors.Join(drainErr, closeErr); cleanupErr != nil {
		return fmt.Errorf("%w (cleanup: %s)", baseErr, redactSecret(netbind.SafeError(cleanupErr), secret))
	}
	return baseErr
}

func wrapRequestError(action string, err error, secret string) error {
	safeMsg := redactSecret(netbind.SafeError(err), secret)
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("sink https: %s: %w (%s)", action, context.Canceled, safeMsg)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("sink https: %s: %w (%s)", action, context.DeadlineExceeded, safeMsg)
	case errors.Is(err, netbind.ErrPlainHTTPDisallowed):
		return fmt.Errorf("sink https: %s: %w (%s)", action, netbind.ErrPlainHTTPDisallowed, safeMsg)
	case errors.Is(err, netbind.ErrRedirectBlocked):
		return fmt.Errorf("sink https: %s: %w (%s)", action, netbind.ErrRedirectBlocked, safeMsg)
	default:
		return fmt.Errorf("sink https: %s: %s", action, safeMsg)
	}
}
