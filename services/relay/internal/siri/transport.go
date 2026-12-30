// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

// Package siri provides MOT Israel SIRI-SM v2.8 transports, bounded streaming
// gzip pass-through/compression helpers, and inspection visit parsers.
package siri

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

const (
	allActiveTripsFilter  = "AllActiveTripsFilter"
	stopVisitDetailNormal = "normal"
	maxErrorBodyDrain     = 8 << 10
	redactedToken         = "REDACTED"
)

// StreamResponse wraps a raw HTTP 200 response stream from an upstream SIRI
// endpoint without decompressing or buffering the body.
type StreamResponse struct {
	Body            io.ReadCloser
	ContentEncoding string
	ContentType     string
	StatusCode      int
	FetchedAt       time.Time
	ContentLength   int64
}

// Transport fetches raw SIRI-SM response streams from an MOT endpoint.
type Transport interface {
	Name() string
	FetchAllActiveTrips(ctx context.Context) (StreamResponse, error)
	FetchStopMonitoring(ctx context.Context, stopCode string) (StreamResponse, error)
}

// SecretRedactor scrubs transport-scoped credentials from error text.
type SecretRedactor interface {
	RedactSecrets(msg string) string
}

func validateHTTPURL(rawURL, label string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, fmt.Errorf("siri: %s must not be empty", label)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("siri: invalid %s: %s", label, netbind.SafeError(err))
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" || u.Hostname() == "" {
		return nil, fmt.Errorf("siri: invalid %s: must be an http or https URL with host", label)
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
	_, err := io.Copy(io.Discard, io.LimitReader(r, maxErrorBodyDrain))
	return err
}

// HTTPStatusError is returned when an upstream SIRI endpoint responds with an
// unexpected HTTP status code.
type HTTPStatusError struct {
	Transport  string
	StatusCode int
	Detail     string
}

// Error returns a formatted description of the unexpected HTTP status code.
func (e *HTTPStatusError) Error() string {
	if e == nil {
		return "siri: unexpected HTTP status"
	}
	if detail := strings.TrimSpace(e.Detail); detail != "" {
		return fmt.Sprintf("siri %s: unexpected HTTP status %d: %s", e.Transport, e.StatusCode, detail)
	}
	return fmt.Sprintf("siri %s: unexpected HTTP status %d", e.Transport, e.StatusCode)
}

func formatNonOKError(transportName string, statusCode int, detail string, drainErr, closeErr error, redact func(string) string) error {
	statusErr := &HTTPStatusError{
		Transport:  transportName,
		StatusCode: statusCode,
		Detail:     detail,
	}
	cleanupErr := errors.Join(drainErr, closeErr)
	if cleanupErr != nil {
		msg := netbind.SafeError(cleanupErr)
		if redact != nil {
			msg = redact(msg)
		}
		return fmt.Errorf("%w (cleanup: %s)", statusErr, msg)
	}
	return statusErr
}

func wrapRequestError(transportName, action string, err error, redact func(string) string) error {
	safeMsg := netbind.SafeError(err)
	if redact != nil {
		safeMsg = redact(safeMsg)
	}
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("siri %s: %s: %w (%s)", transportName, action, context.Canceled, safeMsg)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("siri %s: %s: %w (%s)", transportName, action, context.DeadlineExceeded, safeMsg)
	default:
		return fmt.Errorf("siri %s: %s: %s", transportName, action, safeMsg)
	}
}
