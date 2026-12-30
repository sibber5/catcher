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
	maxErrorBodyDrain     = 4 << 10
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

// SiriTransport fetches raw SIRI-SM response streams from an MOT endpoint.
type SiriTransport interface {
	Name() string
	FetchAllActiveTrips(ctx context.Context) (StreamResponse, error)
	FetchStopMonitoring(ctx context.Context, stopCode string) (StreamResponse, error)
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
	if (scheme != "http" && scheme != "https") || u.Host == "" {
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

func formatNonOKError(transportName string, statusCode int, drainErr, closeErr error, secret string) error {
	baseErr := fmt.Errorf("siri %s: unexpected HTTP status %d", transportName, statusCode)
	cleanupErr := errors.Join(drainErr, closeErr)
	if cleanupErr != nil {
		return fmt.Errorf("%w (cleanup: %s)", baseErr, redactSecret(netbind.SafeError(cleanupErr), secret))
	}
	return baseErr
}

func wrapRequestError(transportName, action string, err error, secret string) error {
	safeMsg := redactSecret(netbind.SafeError(err), secret)
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("siri %s: %s: %w (%s)", transportName, action, context.Canceled, safeMsg)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("siri %s: %s: %w (%s)", transportName, action, context.DeadlineExceeded, safeMsg)
	default:
		return fmt.Errorf("siri %s: %s: %s", transportName, action, safeMsg)
	}
}
