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
)

// JSONGetTransport fetches MOT SIRI-SM v2.8 responses via HTTPS GET JSON.
type JSONGetTransport struct {
	client   *http.Client
	endpoint *url.URL
	apiKey   string
}

var _ SiriTransport = (*JSONGetTransport)(nil)

// NewJSONGetTransport normalizes baseURL to end with /2.8/json and returns a
// transport using the caller-supplied HTTP client.
func NewJSONGetTransport(client *http.Client, baseURL, apiKey string) (*JSONGetTransport, error) {
	if client == nil {
		return nil, errors.New("siri json_get: http client must not be nil")
	}
	u, err := validateHTTPURL(baseURL, "baseURL")
	if err != nil {
		return nil, err
	}
	key := strings.TrimSpace(apiKey)
	if key == "" {
		return nil, errors.New("siri json_get: apiKey must not be empty")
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
		client:   client,
		endpoint: u,
		apiKey:   key,
	}, nil
}

// Name returns the transport identifier.
func (t *JSONGetTransport) Name() string {
	return jsonGetTransportName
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
	u := *t.endpoint
	q := url.Values{}
	q.Set("Key", t.apiKey)
	q.Set("MonitoringRef", monitoringRef)
	q.Set("StopVisitDetailLevel", stopVisitDetailNormal)
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return StreamResponse{}, fmt.Errorf("siri json_get: build request: %s", redactSecret(netbind.SafeError(err), t.apiKey))
	}
	req.Header.Set("Accept-Encoding", "gzip")

	resp, err := t.client.Do(req)
	if err != nil {
		return StreamResponse{}, wrapRequestError(jsonGetTransportName, "request failed", err, t.apiKey)
	}
	fetchedAt := time.Now().UTC()

	if resp.StatusCode != http.StatusOK {
		drainErr := drainErrorBody(resp.Body)
		closeErr := resp.Body.Close()
		return StreamResponse{}, formatNonOKError(jsonGetTransportName, resp.StatusCode, drainErr, closeErr, t.apiKey)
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
