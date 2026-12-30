// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package siri

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

const (
	soapTransportName = "soap"
	soapEnvNamespace  = "http://schemas.xmlsoap.org/soap/envelope/"
	siriWSNamespace   = "http://new.webservice.namespace"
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

var _ Transport = (*SOAPTransport)(nil)

type soapRequestEnvelope struct {
	XMLName xml.Name        `xml:"soapenv:Envelope"`
	SoapEnv string          `xml:"xmlns:soapenv,attr"`
	Body    soapRequestBody `xml:"soapenv:Body"`
}

type soapRequestBody struct {
	GetStopMonitoringService soapGetStopMonitoringService `xml:"siriWS:GetStopMonitoringService"`
}

type soapGetStopMonitoringService struct {
	SiriWS  string                 `xml:"xmlns:siriWS,attr"`
	Siri    string                 `xml:"xmlns:siri,attr"`
	Request soapServiceRequestBody `xml:"Request"`
}

type soapServiceRequestBody struct {
	RequestTimestamp      string             `xml:"siri:RequestTimestamp"`
	RequestorRef          string             `xml:"siri:RequestorRef"`
	MessageIdentifier     string             `xml:"siri:MessageIdentifier"`
	StopMonitoringRequest soapStopMonRequest `xml:"siri:StopMonitoringRequest"`
}

type soapStopMonRequest struct {
	Version                   string `xml:"version,attr"`
	RequestTimestamp          string `xml:"siri:RequestTimestamp"`
	MessageIdentifier         string `xml:"siri:MessageIdentifier"`
	MonitoringRef             string `xml:"siri:MonitoringRef"`
	StopMonitoringDetailLevel string `xml:"siri:StopMonitoringDetailLevel"`
}

// NewSOAPTransport returns a SOAP 1.1 transport using the caller-supplied HTTP
// client. soapAction is optional; when empty, SOAPAction is sent as `""` per
// SOAP 1.1 specification.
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
	if strings.ContainsAny(soapAction, "\r\n") {
		return nil, errors.New("siri soap: soapAction must not contain CR or LF")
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
	utcNow := now.UTC()
	ts := utcNow.Format(time.RFC3339)
	msgID := fmt.Sprintf("catcher-%d", utcNow.UnixNano())
	env := soapRequestEnvelope{
		SoapEnv: soapEnvNamespace,
		Body: soapRequestBody{
			GetStopMonitoringService: soapGetStopMonitoringService{
				SiriWS: siriWSNamespace,
				Siri:   siriNamespace,
				Request: soapServiceRequestBody{
					RequestTimestamp:  ts,
					RequestorRef:      t.requestorRef,
					MessageIdentifier: msgID,
					StopMonitoringRequest: soapStopMonRequest{
						Version:                   siriVersion,
						RequestTimestamp:          ts,
						MessageIdentifier:         msgID,
						MonitoringRef:             monitoringRef,
						StopMonitoringDetailLevel: stopVisitDetailNormal,
					},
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
	// Assign directly so Go preserves exact SOAP 1.1 "SOAPAction" wire casing.
	req.Header["SOAPAction"] = []string{formatSOAPActionHeader(t.soapAction)}

	resp, err := t.client.Do(req)
	if err != nil {
		return StreamResponse{}, wrapRequestError(soapTransportName, "request failed", err, t.requestorRef)
	}
	fetchedAt := time.Now().UTC()

	if resp.StatusCode != http.StatusOK {
		detail, drainErr := readSOAPErrorDetail(resp.Body, resp.Header.Get("Content-Encoding"), t.requestorRef)
		closeErr := resp.Body.Close()
		return StreamResponse{}, formatNonOKError(soapTransportName, resp.StatusCode, detail, drainErr, closeErr, t.requestorRef)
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

func formatSOAPActionHeader(raw string) string {
	if raw == "" {
		return `""`
	}
	if len(raw) >= 2 && strings.HasPrefix(raw, `"`) && strings.HasSuffix(raw, `"`) {
		return raw
	}
	return `"` + raw + `"`
}

func readSOAPErrorDetail(body io.Reader, contentEncoding, secret string) (string, error) {
	if body == nil {
		return "", nil
	}
	raw, drainErr := io.ReadAll(io.LimitReader(body, maxErrorBodyDrain))
	if len(raw) == 0 {
		return "", drainErr
	}

	payload := raw
	if enc := strings.ToLower(strings.TrimSpace(contentEncoding)); enc == "gzip" || enc == "x-gzip" {
		rc, openErr := OpenDecodedBody(bytes.NewReader(raw), enc, maxErrorBodyDrain)
		if openErr != nil {
			return "", drainErr
		}
		decoded, readErr := io.ReadAll(rc)
		closeErr := rc.Close()
		if len(decoded) > 0 && (readErr == nil || errors.Is(readErr, ErrPayloadTooLarge) || errors.Is(readErr, io.ErrUnexpectedEOF)) {
			payload = decoded
		} else if readErr != nil || closeErr != nil {
			return "", drainErr
		}
	}

	extracted := extractSOAPErrorDetail(payload)
	if extracted == "" {
		return "", drainErr
	}
	return sanitizeSIRIErrorText(extracted, secret), drainErr
}
