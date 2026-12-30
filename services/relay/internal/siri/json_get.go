// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package siri

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

const (
	jsonGetTransportName = "json_get"
	jsonAPIPathSuffix    = "/2.8/json"

	// DefaultDetailLevelParam is the default query parameter name used for
	// SIRI-SM JSON GET detail level ("normal").
	DefaultDetailLevelParam = "StopVisitDetailLevel"
)

// JSONGetConfig configures a MOT SIRI-SM v2.8 HTTPS GET JSON transport.
type JSONGetConfig struct {
	Client           *http.Client
	BaseURL          string
	APIKey           string
	DetailLevelParam string
}

// JSONGetTransport fetches MOT SIRI-SM v2.8 responses via HTTPS GET JSON.
type JSONGetTransport struct {
	client           *http.Client
	endpoint         *url.URL
	apiKey           string
	detailLevelParam string
}

var (
	_ Transport      = (*JSONGetTransport)(nil)
	_ SecretRedactor = (*JSONGetTransport)(nil)
)

// NewJSONGetTransport normalizes baseURL to end with /2.8/json and returns a
// transport using the caller-supplied HTTP client and DefaultDetailLevelParam.
func NewJSONGetTransport(client *http.Client, baseURL, apiKey string) (*JSONGetTransport, error) {
	return NewJSONGetTransportWithConfig(JSONGetConfig{
		Client:  client,
		BaseURL: baseURL,
		APIKey:  apiKey,
	})
}

// NewJSONGetTransportWithConfig normalizes cfg.BaseURL to end with /2.8/json
// and returns a transport configured with cfg.DetailLevelParam (defaulting to
// DefaultDetailLevelParam when empty).
func NewJSONGetTransportWithConfig(cfg JSONGetConfig) (*JSONGetTransport, error) {
	if cfg.Client == nil {
		return nil, errors.New("siri json_get: http client must not be nil")
	}
	u, err := validateHTTPURL(cfg.BaseURL, "baseURL")
	if err != nil {
		return nil, err
	}
	key := strings.TrimSpace(cfg.APIKey)
	if key == "" {
		return nil, errors.New("siri json_get: apiKey must not be empty")
	}

	detailParam := strings.TrimSpace(cfg.DetailLevelParam)
	if detailParam == "" {
		detailParam = DefaultDetailLevelParam
	}
	if err := ValidateDetailLevelParam(detailParam); err != nil {
		return nil, err
	}

	trimmedPath := strings.TrimRight(u.Path, "/")
	if !strings.HasSuffix(trimmedPath, jsonAPIPathSuffix) {
		trimmedPath += jsonAPIPathSuffix
	}
	u.Path = trimmedPath
	u.RawPath = ""
	u.RawQuery = ""
	u.Fragment = ""
	u.RawFragment = ""

	return &JSONGetTransport{
		client:           cfg.Client,
		endpoint:         u,
		apiKey:           key,
		detailLevelParam: detailParam,
	}, nil
}

func isASCIIIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		isAlpha := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isAlpha {
				return false
			}
			continue
		}
		if !isAlpha && !isDigit && c != '_' {
			return false
		}
	}
	return true
}

// ValidateDetailLevelParam validates a SIRI-SM JSON GET detail-level query
// parameter name, rejecting non-ASCII identifiers and reserved or forbidden
// SIRI narrowing parameters.
func ValidateDetailLevelParam(param string) error {
	if !isASCIIIdentifier(param) {
		return fmt.Errorf("siri json_get: invalid DetailLevelParam %q: must be an ASCII identifier matching ^[A-Za-z][A-Za-z0-9_]*$", param)
	}
	switch strings.ToLower(param) {
	case "key",
		"monitoringref",
		"lineref",
		"operatorref",
		"directionref",
		"destinationref",
		"previewinterval",
		"starttime",
		"maximumstopvisits",
		"maximumstopvisitsperline",
		"minimumstopvisitsperline":
		return fmt.Errorf("siri json_get: invalid DetailLevelParam %q: conflicts with reserved or forbidden SIRI query parameter", param)
	}
	return nil
}

// Name returns the transport identifier.
func (t *JSONGetTransport) Name() string {
	return jsonGetTransportName
}

// RedactSecrets replaces the transport API key (both raw and query-escaped
// forms) in msg with REDACTED.
func (t *JSONGetTransport) RedactSecrets(msg string) string {
	if t == nil {
		return msg
	}
	cleaned := msg
	if escaped := url.QueryEscape(t.apiKey); escaped != "" && escaped != t.apiKey {
		cleaned = strings.ReplaceAll(cleaned, escaped, redactedToken)
	}
	return redactSecret(cleaned, t.apiKey)
}

// FetchAllActiveTrips fetches the full active-trips snapshot using
// MonitoringRef=AllActiveTripsFilter without forbidden narrowing parameters.
func (t *JSONGetTransport) FetchAllActiveTrips(ctx context.Context) (StreamResponse, error) {
	return t.fetch(ctx, allActiveTripsFilter)
}

// FetchStopMonitoring fetches SIRI-SM data for a single stop code.
func (t *JSONGetTransport) FetchStopMonitoring(ctx context.Context, stopCode string) (StreamResponse, error) {
	code := strings.TrimSpace(stopCode)
	if code == "" {
		return StreamResponse{}, errors.New("siri json_get: stopCode must not be empty")
	}
	return t.fetch(ctx, code)
}

func (t *JSONGetTransport) fetch(ctx context.Context, monitoringRef string) (StreamResponse, error) {
	if t == nil {
		return StreamResponse{}, errors.New("siri json_get: transport must not be nil")
	}
	if t.client == nil {
		return StreamResponse{}, errors.New("siri json_get: http client must not be nil")
	}
	if t.endpoint == nil {
		return StreamResponse{}, errors.New("siri json_get: endpoint must not be nil")
	}
	if ctx == nil {
		return StreamResponse{}, errors.New("siri json_get: context must not be nil")
	}

	u := *t.endpoint
	q := url.Values{}
	q.Set("Key", t.apiKey)
	q.Set("MonitoringRef", monitoringRef)
	q.Set(t.detailLevelParam, stopVisitDetailNormal)
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return StreamResponse{}, fmt.Errorf("siri json_get: build request: %s", t.RedactSecrets(netbind.SafeError(err)))
	}
	req.Header.Set("Accept-Encoding", "gzip")

	resp, err := t.client.Do(req)
	if err != nil {
		return StreamResponse{}, wrapRequestError(jsonGetTransportName, "request failed", err, t.RedactSecrets)
	}
	fetchedAt := time.Now().UTC()

	if resp.StatusCode != http.StatusOK {
		drainErr := drainErrorBody(resp.Body)
		closeErr := resp.Body.Close()
		return StreamResponse{}, formatNonOKError(jsonGetTransportName, resp.StatusCode, "", drainErr, closeErr, t.RedactSecrets)
	}

	return StreamResponse{
		Body:            resp.Body,
		ContentEncoding: resp.Header.Get("Content-Encoding"),
		ContentType:     resp.Header.Get("Content-Type"),
		StatusCode:      resp.StatusCode,
		FetchedAt:       fetchedAt,
		ContentLength:   resp.ContentLength,
	}, nil
}
