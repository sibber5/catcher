// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package siri

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

const (
	soapTransportName = "soap"
	soapEnvNamespace  = "http://schemas.xmlsoap.org/soap/envelope/"
	siriNamespace     = "http://www.siri.org.uk/siri"
	siriVersion       = "2.8"
	soapContentType   = "text/xml; charset=utf-8"
)

// SOAPTransport fetches MOT SIRI-SM v2.8 responses via SOAP 1.1 POST.
type SOAPTransport struct {
	client       *http.Client
	endpointURL  string
	requestorRef string
	soapAction   string
}

var _ SiriTransport = (*SOAPTransport)(nil)

type soapRequestEnvelope struct {
	XMLName xml.Name        `xml:"soapenv:Envelope"`
	SoapEnv string          `xml:"xmlns:soapenv,attr"`
	Body    soapRequestBody `xml:"soapenv:Body"`
}

type soapRequestBody struct {
	GetStopMonitoring soapGetStopMonitoring `xml:"GetStopMonitoring"`
}

type soapGetStopMonitoring struct {
	XMLNS              string                 `xml:"xmlns,attr"`
	ServiceRequestInfo soapServiceRequestInfo `xml:"ServiceRequestInfo"`
	Request            soapStopMonRequest     `xml:"Request"`
}

type soapServiceRequestInfo struct {
	RequestTimestamp string `xml:"RequestTimestamp"`
	RequestorRef     string `xml:"RequestorRef"`
}

type soapStopMonRequest struct {
	Version                   string `xml:"version,attr"`
	RequestTimestamp          string `xml:"RequestTimestamp"`
	MonitoringRef             string `xml:"MonitoringRef"`
	StopMonitoringDetailLevel string `xml:"StopMonitoringDetailLevel"`
}

// NewSOAPTransport returns a SOAP 1.1 transport using the caller-supplied HTTP
// client. soapAction is optional; when non-empty it is sent as the SOAPAction
// header.
func NewSOAPTransport(client *http.Client, endpointURL, requestorRef, soapAction string) (*SOAPTransport, error) {
	if client == nil {
		return nil, errors.New("siri soap: http client must not be nil")
	}
	u, err := validateHTTPURL(endpointURL, "endpointURL")
	if err != nil {
		return nil, err
	}
	ref := strings.TrimSpace(requestorRef)
	if ref == "" {
		return nil, errors.New("siri soap: requestorRef must not be empty")
	}
	return &SOAPTransport{
		client:       client,
		endpointURL:  u.String(),
		requestorRef: ref,
		soapAction:   strings.TrimSpace(soapAction),
	}, nil
}

// Name returns the transport identifier.
func (t *SOAPTransport) Name() string {
	return soapTransportName
}

// FetchAllActiveTrips fetches the full active-trips snapshot using
// MonitoringRef=AllActiveTripsFilter without forbidden snapshot elements.
func (t *SOAPTransport) FetchAllActiveTrips(ctx context.Context) (StreamResponse, error) {
	return t.fetch(ctx, allActiveTripsFilter)
}

// FetchStopMonitoring fetches SIRI-SM data for a single stop code.
func (t *SOAPTransport) FetchStopMonitoring(ctx context.Context, stopCode string) (StreamResponse, error) {
	code := strings.TrimSpace(stopCode)
	if code == "" {
		return StreamResponse{}, errors.New("siri soap: stopCode must not be empty")
	}
	return t.fetch(ctx, code)
}

func (t *SOAPTransport) buildRequestBody(monitoringRef string, now time.Time) ([]byte, error) {
	ts := now.UTC().Format(time.RFC3339)
	env := soapRequestEnvelope{
		SoapEnv: soapEnvNamespace,
		Body: soapRequestBody{
			GetStopMonitoring: soapGetStopMonitoring{
				XMLNS: siriNamespace,
				ServiceRequestInfo: soapServiceRequestInfo{
					RequestTimestamp: ts,
					RequestorRef:     t.requestorRef,
				},
				Request: soapStopMonRequest{
					Version:                   siriVersion,
					RequestTimestamp:          ts,
					MonitoringRef:             monitoringRef,
					StopMonitoringDetailLevel: stopVisitDetailNormal,
				},
			},
		},
	}

	raw, err := xml.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("siri soap: marshal request: %s", redactSecret(err.Error(), t.requestorRef))
	}
	payload := make([]byte, 0, len(xml.Header)+len(raw))
	payload = append(payload, xml.Header...)
	payload = append(payload, raw...)
	return payload, nil
}

func (t *SOAPTransport) fetch(ctx context.Context, monitoringRef string) (StreamResponse, error) {
	payload, err := t.buildRequestBody(monitoringRef, time.Now())
	if err != nil {
		return StreamResponse{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpointURL, bytes.NewReader(payload))
	if err != nil {
		return StreamResponse{}, fmt.Errorf("siri soap: build request: %s", redactSecret(netbind.SafeError(err), t.requestorRef))
	}
	req.Header.Set("Content-Type", soapContentType)
	req.Header.Set("Accept-Encoding", "gzip")
	if t.soapAction != "" {
		req.Header.Set("Soapaction", t.soapAction)
	}

	resp, err := t.client.Do(req)
	if err != nil {
		return StreamResponse{}, wrapRequestError(soapTransportName, "request failed", err, t.requestorRef)
	}
	fetchedAt := time.Now().UTC()

	if resp.StatusCode != http.StatusOK {
		drainErr := drainErrorBody(resp.Body)
		closeErr := resp.Body.Close()
		return StreamResponse{}, formatNonOKError(soapTransportName, resp.StatusCode, drainErr, closeErr, t.requestorRef)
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
