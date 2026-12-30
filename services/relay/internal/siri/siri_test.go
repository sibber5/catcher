// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package siri_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type errCloseReadCloser struct {
	io.Reader
	closeErr error
}

func (e errCloseReadCloser) Close() error {
	return e.closeErr
}

func newTestUpstreamClient(t *testing.T, srv *httptest.Server) *http.Client {
	t.Helper()
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
		RootCAs: pool,
	})
	if err != nil {
		t.Fatalf("NewUpstreamClient() error = %v", err)
	}
	return client
}

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(data); err != nil {
		t.Fatalf("gz.Write() error = %v", err)
	}
	if closeErr := gz.Close(); closeErr != nil {
		t.Fatalf("gz.Close() error = %v", closeErr)
	}
	return buf.Bytes()
}

func gunzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("gzip.NewReader() error = %v", err)
	}
	out, err := io.ReadAll(gz)
	if err != nil {
		if closeErr := gz.Close(); closeErr != nil {
			t.Fatalf("io.ReadAll() error = %v (close error = %v)", err, closeErr)
		}
		t.Fatalf("io.ReadAll() error = %v", err)
	}
	if closeErr := gz.Close(); closeErr != nil {
		t.Fatalf("gz.Close() error = %v", closeErr)
	}
	return out
}

func mustSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func closeBody(t *testing.T, body io.Closer) {
	t.Helper()
	if body == nil {
		return
	}
	if err := body.Close(); err != nil {
		t.Fatalf("body.Close() error = %v", err)
	}
}

func TestJSONGetTransport_AllActiveTripsQueryCompliance(t *testing.T) {
	t.Parallel()

	forbiddenParams := []string{
		"LineRef",
		"PreviewInterval",
		"StartTime",
		"MaximumStopVisits",
		"MaximumStopVisitsPerLine",
	}

	cases := []struct {
		name   string
		suffix string
	}{
		{name: "bare host", suffix: ""},
		{name: "bare host trailing slash", suffix: "/"},
		{name: "already includes versioned json path", suffix: "/2.8/json"},
		{name: "versioned json path trailing slash", suffix: "/2.8/json/"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			const apiKey = "super-secret-mot-key-123"
			gzEmpty := gzipBytes(t, []byte(`{}`))
			var gotPath string
			var gotAcceptEncoding string
			var gotMethod string
			var gotQueryKeys map[string]string

			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotMethod = r.Method
				gotPath = r.URL.Path
				gotAcceptEncoding = r.Header.Get("Accept-Encoding")
				q := r.URL.Query()
				gotQueryKeys = make(map[string]string, len(q))
				for k := range q {
					gotQueryKeys[k] = q.Get(k)
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Encoding", "gzip")
				if _, err := w.Write(gzEmpty); err != nil {
					t.Errorf("w.Write() error = %v", err)
				}
			}))
			t.Cleanup(srv.Close)

			client := newTestUpstreamClient(t, srv)
			tr, err := siri.NewJSONGetTransport(client, srv.URL+tc.suffix, apiKey)
			if err != nil {
				t.Fatalf("NewJSONGetTransport() error = %v", err)
			}

			resp, err := tr.FetchAllActiveTrips(t.Context())
			if err != nil {
				t.Fatalf("FetchAllActiveTrips() error = %v", err)
			}
			t.Cleanup(func() { closeBody(t, resp.Body) })

			if tr.Name() == "" {
				t.Fatalf("Name() returned empty string")
			}
			if gotMethod != http.MethodGet {
				t.Fatalf("method = %q, want %q", gotMethod, http.MethodGet)
			}
			if gotPath != "/2.8/json" {
				t.Fatalf("path = %q, want %q", gotPath, "/2.8/json")
			}
			if gotAcceptEncoding != "gzip" {
				t.Fatalf("Accept-Encoding = %q, want %q", gotAcceptEncoding, "gzip")
			}
			if gotQueryKeys["Key"] != apiKey {
				t.Fatalf("Key = %q, want %q", gotQueryKeys["Key"], apiKey)
			}
			if gotQueryKeys["MonitoringRef"] != "AllActiveTripsFilter" {
				t.Fatalf("MonitoringRef = %q, want %q", gotQueryKeys["MonitoringRef"], "AllActiveTripsFilter")
			}
			if gotQueryKeys["StopVisitDetailLevel"] != "normal" {
				t.Fatalf("StopVisitDetailLevel = %q, want %q", gotQueryKeys["StopVisitDetailLevel"], "normal")
			}
			for _, forbidden := range forbiddenParams {
				if _, ok := gotQueryKeys[forbidden]; ok {
					t.Fatalf("forbidden query param %q was sent", forbidden)
				}
			}
			if len(gotQueryKeys) != 3 {
				t.Fatalf("query param count = %d (%v), want exactly 3", len(gotQueryKeys), gotQueryKeys)
			}
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("StatusCode = %d, want 200", resp.StatusCode)
			}
			if resp.ContentEncoding != "gzip" {
				t.Fatalf("ContentEncoding = %q, want %q", resp.ContentEncoding, "gzip")
			}
			if resp.ContentType != "application/json" {
				t.Fatalf("ContentType = %q, want %q", resp.ContentType, "application/json")
			}
			if resp.FetchedAt.IsZero() {
				t.Fatalf("FetchedAt is zero")
			}
		})
	}
}

func TestJSONGetTransport_StopMonitoringSingleStop(t *testing.T) {
	t.Parallel()

	const apiKey = "secret-stop-key-456"
	var gotMonitoringRef string
	var gotPath string

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotMonitoringRef = r.URL.Query().Get("MonitoringRef")
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(`{}`)); err != nil {
			t.Errorf("w.Write() error = %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	client := newTestUpstreamClient(t, srv)
	tr, err := siri.NewJSONGetTransport(client, srv.URL, apiKey)
	if err != nil {
		t.Fatalf("NewJSONGetTransport() error = %v", err)
	}

	resp, err := tr.FetchStopMonitoring(t.Context(), "37350")
	if err != nil {
		t.Fatalf("FetchStopMonitoring() error = %v", err)
	}
	closeBody(t, resp.Body)

	if gotPath != "/2.8/json" {
		t.Fatalf("path = %q, want /2.8/json", gotPath)
	}
	if gotMonitoringRef != "37350" {
		t.Fatalf("MonitoringRef = %q, want 37350", gotMonitoringRef)
	}

	for _, bad := range []string{"", "   "} {
		emptyResp, emptyErr := tr.FetchStopMonitoring(t.Context(), bad)
		closeBody(t, emptyResp.Body)
		if emptyErr == nil {
			t.Fatalf("FetchStopMonitoring(%q) succeeded, want error", bad)
		}
	}
}

func TestJSONGetTransport_RedactsAPIKeyOnErrors(t *testing.T) {
	t.Parallel()

	const apiKey = "json-api-secret-xyz-999"

	t.Run("non-200 status", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			if _, err := w.Write([]byte("upstream error echoing " + apiKey)); err != nil {
				t.Errorf("w.Write() error = %v", err)
			}
		}))
		t.Cleanup(srv.Close)

		tr, err := siri.NewJSONGetTransport(newTestUpstreamClient(t, srv), srv.URL, apiKey)
		if err != nil {
			t.Fatalf("NewJSONGetTransport() error = %v", err)
		}

		resp, err := tr.FetchAllActiveTrips(t.Context())
		closeBody(t, resp.Body)
		if err == nil {
			t.Fatalf("expected error on HTTP 500")
		}
		if strings.Contains(err.Error(), apiKey) {
			t.Fatalf("error leaked apiKey: %q", err.Error())
		}
	})

	t.Run("transport failure", func(t *testing.T) {
		t.Parallel()
		client := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return nil, errors.New("dial failed for " + req.URL.String())
			}),
		}
		tr, err := siri.NewJSONGetTransport(client, "https://mot.example", apiKey)
		if err != nil {
			t.Fatalf("NewJSONGetTransport() error = %v", err)
		}

		resp, err := tr.FetchAllActiveTrips(t.Context())
		closeBody(t, resp.Body)
		if err == nil {
			t.Fatalf("expected transport error")
		}
		if strings.Contains(err.Error(), apiKey) {
			t.Fatalf("error leaked apiKey: %q", err.Error())
		}
	})

	t.Run("context sentinels preserved and apiKey redacted", func(t *testing.T) {
		t.Parallel()
		for _, sentinel := range []error{context.Canceled, context.DeadlineExceeded} {
			client := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					return nil, &url.Error{Op: "Get", URL: req.URL.String(), Err: sentinel}
				}),
			}
			tr, err := siri.NewJSONGetTransport(client, "https://mot.example", apiKey)
			if err != nil {
				t.Fatalf("NewJSONGetTransport() error = %v", err)
			}

			resp, err := tr.FetchAllActiveTrips(t.Context())
			closeBody(t, resp.Body)
			if !errors.Is(err, sentinel) {
				t.Fatalf("errors.Is(%v, %v) = false, want true", err, sentinel)
			}
			if strings.Contains(err.Error(), apiKey) {
				t.Fatalf("error leaked apiKey: %q", err.Error())
			}
		}
	})

	t.Run("url-encoded apiKey redacted outside URL", func(t *testing.T) {
		t.Parallel()

		const specialKey = "sec+ret/key=42"
		encodedKey := url.QueryEscape(specialKey)
		if encodedKey == specialKey {
			t.Fatalf("test setup error: expected %q to differ from QueryEscape %q", specialKey, encodedKey)
		}

		// 1. Transport error echoing percent-encoded key outside any URL.
		failClient := &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return nil, errors.New("upstream proxy rejected token " + encodedKey + " before forwarding")
			}),
		}
		tr, err := siri.NewJSONGetTransport(failClient, "https://mot.example", specialKey)
		if err != nil {
			t.Fatalf("NewJSONGetTransport() error = %v", err)
		}

		resp, fetchErr := tr.FetchAllActiveTrips(t.Context())
		closeBody(t, resp.Body)
		if fetchErr == nil {
			t.Fatal("expected transport error")
		}
		if strings.Contains(fetchErr.Error(), encodedKey) || strings.Contains(fetchErr.Error(), specialKey) {
			t.Fatalf("transport error leaked percent-encoded or raw apiKey: %q", fetchErr.Error())
		}
		if !strings.Contains(fetchErr.Error(), "REDACTED") {
			t.Fatalf("transport error missing REDACTED marker: %q", fetchErr.Error())
		}

		// 2. Non-200 cleanup error echoing percent-encoded key outside any URL.
		nonOKClient := &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusBadGateway,
					Body: errCloseReadCloser{
						Reader:   strings.NewReader(""),
						closeErr: errors.New("stream reset for " + encodedKey),
					},
				}, nil
			}),
		}
		trNonOK, err := siri.NewJSONGetTransport(nonOKClient, "https://mot.example", specialKey)
		if err != nil {
			t.Fatalf("NewJSONGetTransport() error = %v", err)
		}
		nonOKResp, nonOKErr := trNonOK.FetchAllActiveTrips(t.Context())
		closeBody(t, nonOKResp.Body)
		if nonOKErr == nil {
			t.Fatal("expected HTTP 502 error")
		}
		if strings.Contains(nonOKErr.Error(), encodedKey) || strings.Contains(nonOKErr.Error(), specialKey) {
			t.Fatalf("non-200 error leaked percent-encoded or raw apiKey: %q", nonOKErr.Error())
		}
		if !strings.Contains(nonOKErr.Error(), "REDACTED") {
			t.Fatalf("non-200 error missing REDACTED marker: %q", nonOKErr.Error())
		}

		// 3. Direct RedactSecrets / ParseJSONVisitsWithRedactor scrubs percent-encoded key.
		errJSON := `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":{"ErrorCondition":{"AccessNotAllowedError":{"ErrorText":"invalid token ` + encodedKey + ` and raw ` + specialKey + `"}}}}}}`
		_, parseErr := siri.ParseJSONVisitsWithRedactor(strings.NewReader(errJSON), tr.RedactSecrets)
		if parseErr == nil {
			t.Fatal("expected JSON ErrorCondition error")
		}
		if strings.Contains(parseErr.Error(), encodedKey) || strings.Contains(parseErr.Error(), specialKey) {
			t.Fatalf("parse error leaked percent-encoded or raw apiKey: %q", parseErr.Error())
		}
		if !strings.Contains(parseErr.Error(), "REDACTED") {
			t.Fatalf("parse error missing REDACTED marker: %q", parseErr.Error())
		}
	})
}

func TestSOAPTransport_AllActiveTripsAndStopMonitoring(t *testing.T) {
	t.Parallel()

	const requestorRef = "mot-soap-secret-req-ref-789"
	const soapAction = "GetStopMonitoring"
	forbiddenElements := []string{
		"LineRef",
		"PreviewInterval",
		"StartTime",
		"MaximumStopVisits",
		"MaximumStopVisitsPerLine",
	}

	type parsedSOAPRequest struct {
		RequestTimestamp          string
		RequestorRef              string
		MonitoringRef             string
		StopMonitoringDetailLevel string
		ElementNames              map[string]bool
	}

	parseRequestXML := func(t *testing.T, body []byte) parsedSOAPRequest {
		t.Helper()
		dec := xml.NewDecoder(bytes.NewReader(body))
		parsed := parsedSOAPRequest{ElementNames: make(map[string]bool)}
		var current string
		for {
			tok, err := dec.Token()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("invalid SOAP request XML: %v\nbody:\n%s", err, string(body))
			}
			switch elem := tok.(type) {
			case xml.StartElement:
				current = elem.Name.Local
				parsed.ElementNames[current] = true
			case xml.CharData:
				text := strings.TrimSpace(string(elem))
				if text == "" {
					continue
				}
				switch current {
				case "RequestTimestamp":
					parsed.RequestTimestamp = text
				case "RequestorRef":
					parsed.RequestorRef = text
				case "MonitoringRef":
					parsed.MonitoringRef = text
				case "StopMonitoringDetailLevel":
					parsed.StopMonitoringDetailLevel = text
				}
			case xml.EndElement:
				current = ""
			}
		}
		return parsed
	}

	t.Run("all active trips with SOAPAction", func(t *testing.T) {
		t.Parallel()

		var gotMethod, gotContentType, gotSOAPAction, gotAcceptEncoding string
		var gotBody []byte

		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotMethod = r.Method
			gotContentType = r.Header.Get("Content-Type")
			gotSOAPAction = r.Header.Get("SoapAction")
			gotAcceptEncoding = r.Header.Get("Accept-Encoding")
			var err error
			gotBody, err = io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("io.ReadAll(r.Body) error = %v", err)
			}
			w.Header().Set("Content-Type", "text/xml; charset=utf-8")
			if _, writeErr := w.Write([]byte(`<ok/>`)); writeErr != nil {
				t.Errorf("w.Write() error = %v", writeErr)
			}
		}))
		t.Cleanup(srv.Close)

		tr, err := siri.NewSOAPTransport(newTestUpstreamClient(t, srv), srv.URL+"/soap", requestorRef, soapAction)
		if err != nil {
			t.Fatalf("NewSOAPTransport() error = %v", err)
		}

		resp, err := tr.FetchAllActiveTrips(t.Context())
		if err != nil {
			t.Fatalf("FetchAllActiveTrips() error = %v", err)
		}
		t.Cleanup(func() { closeBody(t, resp.Body) })

		if tr.Name() == "" {
			t.Fatalf("Name() returned empty string")
		}
		if gotMethod != http.MethodPost {
			t.Fatalf("method = %q, want POST", gotMethod)
		}
		if gotContentType != "text/xml; charset=utf-8" {
			t.Fatalf("Content-Type = %q, want %q", gotContentType, "text/xml; charset=utf-8")
		}
		if gotSOAPAction != `"`+soapAction+`"` {
			t.Fatalf("SOAPAction = %q, want %q", gotSOAPAction, `"`+soapAction+`"`)
		}
		if gotAcceptEncoding != "gzip" {
			t.Fatalf("Accept-Encoding = %q, want gzip", gotAcceptEncoding)
		}

		bodyStr := string(gotBody)
		for _, tag := range []string{
			"<siriWS:GetStopMonitoringService",
			`xmlns:siriWS="http://new.webservice.namespace"`,
			`xmlns:siri="http://www.siri.org.uk/siri"`,
			"<Request>",
			"<siri:RequestTimestamp>",
			"<siri:RequestorRef>",
			"<siri:MessageIdentifier>",
			`<siri:StopMonitoringRequest version="2.8">`,
			"<siri:MonitoringRef>",
			"<siri:StopMonitoringDetailLevel>normal</siri:StopMonitoringDetailLevel>",
		} {
			if !strings.Contains(bodyStr, tag) {
				t.Fatalf("SOAP body missing %q:\n%s", tag, bodyStr)
			}
		}

		parsed := parseRequestXML(t, gotBody)
		if _, parseErr := time.Parse(time.RFC3339, parsed.RequestTimestamp); parseErr != nil {
			t.Fatalf("RequestTimestamp %q is not valid RFC3339: %v", parsed.RequestTimestamp, parseErr)
		}
		if parsed.RequestorRef != requestorRef {
			t.Fatalf("RequestorRef = %q, want %q", parsed.RequestorRef, requestorRef)
		}
		if parsed.MonitoringRef != "AllActiveTripsFilter" {
			t.Fatalf("MonitoringRef = %q, want AllActiveTripsFilter", parsed.MonitoringRef)
		}
		if parsed.StopMonitoringDetailLevel != "normal" {
			t.Fatalf("StopMonitoringDetailLevel = %q, want normal", parsed.StopMonitoringDetailLevel)
		}
		for _, forbidden := range forbiddenElements {
			if parsed.ElementNames[forbidden] {
				t.Fatalf("forbidden element %q present in AllActiveTripsFilter SOAP request", forbidden)
			}
		}
	})

	t.Run("stop monitoring with empty SOAPAction sends quoted empty SOAPAction and escapes xml", func(t *testing.T) {
		t.Parallel()

		var gotSOAPAction string
		var gotBody []byte

		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotSOAPAction = r.Header.Get("SoapAction")
			var err error
			gotBody, err = io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("io.ReadAll(r.Body) error = %v", err)
			}
			w.Header().Set("Content-Type", "text/xml; charset=utf-8")
			if _, writeErr := w.Write([]byte(`<ok/>`)); writeErr != nil {
				t.Errorf("w.Write() error = %v", writeErr)
			}
		}))
		t.Cleanup(srv.Close)

		tr, err := siri.NewSOAPTransport(newTestUpstreamClient(t, srv), srv.URL, requestorRef, "")
		if err != nil {
			t.Fatalf("NewSOAPTransport() error = %v", err)
		}

		resp, err := tr.FetchStopMonitoring(t.Context(), "37350")
		if err != nil {
			t.Fatalf("FetchStopMonitoring() error = %v", err)
		}
		closeBody(t, resp.Body)

		if gotSOAPAction != `""` {
			t.Fatalf("SOAPAction = %q, want %q per SOAP 1.1 spec", gotSOAPAction, `""`)
		}
		parsed := parseRequestXML(t, gotBody)
		if parsed.MonitoringRef != "37350" {
			t.Fatalf("MonitoringRef = %q, want 37350", parsed.MonitoringRef)
		}

		specialStop := `37350<Injected/>&"`
		resp2, err := tr.FetchStopMonitoring(t.Context(), specialStop)
		if err != nil {
			t.Fatalf("FetchStopMonitoring(special) error = %v", err)
		}
		closeBody(t, resp2.Body)
		parsed2 := parseRequestXML(t, gotBody)
		if parsed2.MonitoringRef != specialStop {
			t.Fatalf("MonitoringRef = %q, want %q", parsed2.MonitoringRef, specialStop)
		}
		if parsed2.ElementNames["Injected"] {
			t.Fatalf("XML injection occurred in stopCode")
		}

		emptyResp, emptyErr := tr.FetchStopMonitoring(t.Context(), "  ")
		closeBody(t, emptyResp.Body)
		if emptyErr == nil {
			t.Fatalf("FetchStopMonitoring(whitespace) succeeded, want error")
		}
	})

	t.Run("http 500 and transport failure redact requestorRef", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			if _, err := w.Write([]byte("SOAP fault echoing " + requestorRef)); err != nil {
				t.Errorf("w.Write() error = %v", err)
			}
		}))
		t.Cleanup(srv.Close)

		tr, err := siri.NewSOAPTransport(newTestUpstreamClient(t, srv), srv.URL, requestorRef, "")
		if err != nil {
			t.Fatalf("NewSOAPTransport() error = %v", err)
		}

		resp, err := tr.FetchAllActiveTrips(t.Context())
		closeBody(t, resp.Body)
		if err == nil {
			t.Fatalf("expected error on HTTP 500")
		}
		if strings.Contains(err.Error(), requestorRef) {
			t.Fatalf("HTTP 500 error leaked requestorRef: %q", err.Error())
		}

		failClient := &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return nil, errors.New("connection reset for requestor " + requestorRef)
			}),
		}
		trFail, err := siri.NewSOAPTransport(failClient, "https://mot.example:8081/siri", requestorRef, "")
		if err != nil {
			t.Fatalf("NewSOAPTransport() error = %v", err)
		}

		resp2, err := trFail.FetchAllActiveTrips(t.Context())
		closeBody(t, resp2.Body)
		if err == nil {
			t.Fatalf("expected transport error")
		}
		if strings.Contains(err.Error(), requestorRef) {
			t.Fatalf("transport error leaked requestorRef: %q", err.Error())
		}
	})

	t.Run("context sentinels preserved and requestorRef redacted", func(t *testing.T) {
		t.Parallel()
		for _, sentinel := range []error{context.Canceled, context.DeadlineExceeded} {
			client := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					return nil, &url.Error{
						Op:  "Post",
						URL: req.URL.String(),
						Err: errors.Join(errors.New("requestor "+requestorRef), sentinel),
					}
				}),
			}
			tr, err := siri.NewSOAPTransport(client, "https://mot.example:8081/siri", requestorRef, "")
			if err != nil {
				t.Fatalf("NewSOAPTransport() error = %v", err)
			}

			resp, err := tr.FetchAllActiveTrips(t.Context())
			closeBody(t, resp.Body)
			if !errors.Is(err, sentinel) {
				t.Fatalf("errors.Is(%v, %v) = false, want true", err, sentinel)
			}
			if strings.Contains(err.Error(), requestorRef) {
				t.Fatalf("error leaked requestorRef: %q", err.Error())
			}
		}
	})
}

func TestStreamPassThroughOrGzip_ZeroCopyGzipAndCompressPlain(t *testing.T) {
	t.Parallel()

	plain := bytes.Repeat([]byte(`{"LineRef":"240","StopPointRef":"37350"}`), 512)
	preGzipped := gzipBytes(t, plain)

	for _, enc := range []string{"gzip", " GZIP ", "x-gzip"} {
		t.Run("passthrough_"+strings.TrimSpace(enc), func(t *testing.T) {
			t.Parallel()
			var dst bytes.Buffer
			stats, err := siri.StreamPassThroughOrGzip(
				t.Context(),
				bytes.NewReader(preGzipped),
				enc,
				&dst,
				1<<20,
				1<<20,
			)
			if err != nil {
				t.Fatalf("StreamPassThroughOrGzip() error = %v", err)
			}
			if !stats.PassedThrough {
				t.Fatalf("PassedThrough = false, want true")
			}
			if stats.ContentEncoding != "gzip" {
				t.Fatalf("ContentEncoding = %q, want gzip", stats.ContentEncoding)
			}
			if !bytes.Equal(dst.Bytes(), preGzipped) {
				t.Fatalf("dst bytes differ from pre-gzipped input")
			}
			if stats.BytesIn != int64(len(preGzipped)) {
				t.Fatalf("BytesIn = %d, want %d", stats.BytesIn, len(preGzipped))
			}
			if stats.BytesOut != int64(len(preGzipped)) {
				t.Fatalf("BytesOut = %d, want %d", stats.BytesOut, len(preGzipped))
			}
			if want := mustSHA256Hex(preGzipped); stats.SHA256 != want {
				t.Fatalf("SHA256 = %q, want %q", stats.SHA256, want)
			}
		})
	}

	for _, enc := range []string{"", "identity", " IDENTITY "} {
		t.Run("compress_"+strings.TrimSpace(enc), func(t *testing.T) {
			t.Parallel()
			var dst bytes.Buffer
			stats, err := siri.StreamPassThroughOrGzip(
				t.Context(),
				bytes.NewReader(plain),
				enc,
				&dst,
				1<<20,
				1<<20,
			)
			if err != nil {
				t.Fatalf("StreamPassThroughOrGzip() error = %v", err)
			}
			if stats.PassedThrough {
				t.Fatalf("PassedThrough = true, want false")
			}
			if stats.ContentEncoding != "gzip" {
				t.Fatalf("ContentEncoding = %q, want gzip", stats.ContentEncoding)
			}
			if stats.BytesIn != int64(len(plain)) {
				t.Fatalf("BytesIn = %d, want %d", stats.BytesIn, len(plain))
			}
			if stats.BytesOut != int64(dst.Len()) {
				t.Fatalf("BytesOut = %d, want %d", stats.BytesOut, dst.Len())
			}
			if want := mustSHA256Hex(dst.Bytes()); stats.SHA256 != want {
				t.Fatalf("SHA256 = %q, want %q (gz.Close must complete before hashing)", stats.SHA256, want)
			}
			if got := gunzipBytes(t, dst.Bytes()); !bytes.Equal(got, plain) {
				t.Fatalf("gunzipped output mismatch: got %d bytes, want %d bytes", len(got), len(plain))
			}
		})
	}

	t.Run("unsupported encoding br", func(t *testing.T) {
		t.Parallel()
		var dst bytes.Buffer
		_, err := siri.StreamPassThroughOrGzip(t.Context(), bytes.NewReader(plain), "br", &dst, 1<<20, 1<<20)
		if !errors.Is(err, siri.ErrUnsupportedEncoding) {
			t.Fatalf("err = %v, want ErrUnsupportedEncoding", err)
		}
	})

	t.Run("canceled context", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		var dst bytes.Buffer
		_, err := siri.StreamPassThroughOrGzip(ctx, bytes.NewReader(plain), "", &dst, 1<<20, 1<<20)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})
}

func TestStreamPassThroughOrGzip_EnforcesMaxPayloadBytes(t *testing.T) {
	t.Parallel()

	t.Run("uncompressed exceeds maxInputBytes", func(t *testing.T) {
		t.Parallel()
		const maxInput = int64(4096)
		input := bytes.Repeat([]byte("A"), int(maxInput)+1024)
		var dst bytes.Buffer

		stats, err := siri.StreamPassThroughOrGzip(
			t.Context(),
			bytes.NewReader(input),
			"",
			&dst,
			maxInput,
			1<<20,
		)
		if !errors.Is(err, siri.ErrPayloadTooLarge) {
			t.Fatalf("err = %v, want ErrPayloadTooLarge", err)
		}
		if stats.BytesIn > maxInput+1 {
			t.Fatalf("BytesIn = %d, want <= %d", stats.BytesIn, maxInput+1)
		}
	})

	t.Run("incompressible random exceeds maxCompressedBytes", func(t *testing.T) {
		t.Parallel()
		const maxCompressed = int64(8192)
		randomData := make([]byte, 128<<10)
		if _, err := rand.Read(randomData); err != nil {
			t.Fatalf("rand.Read() error = %v", err)
		}
		var dst bytes.Buffer

		stats, err := siri.StreamPassThroughOrGzip(
			t.Context(),
			bytes.NewReader(randomData),
			"identity",
			&dst,
			1<<20,
			maxCompressed,
		)
		if !errors.Is(err, siri.ErrPayloadTooLarge) {
			t.Fatalf("err = %v, want ErrPayloadTooLarge", err)
		}
		if stats.BytesOut > maxCompressed+1 {
			t.Fatalf("BytesOut = %d, want <= %d", stats.BytesOut, maxCompressed+1)
		}
	})

	t.Run("pre-gzipped exceeds maxCompressedBytes", func(t *testing.T) {
		t.Parallel()
		const maxCompressed = int64(4096)
		randomData := make([]byte, 64<<10)
		if _, err := rand.Read(randomData); err != nil {
			t.Fatalf("rand.Read() error = %v", err)
		}
		preGzipped := gzipBytes(t, randomData)
		var dst bytes.Buffer

		stats, err := siri.StreamPassThroughOrGzip(
			t.Context(),
			bytes.NewReader(preGzipped),
			"gzip",
			&dst,
			1<<20,
			maxCompressed,
		)
		if !errors.Is(err, siri.ErrPayloadTooLarge) {
			t.Fatalf("err = %v, want ErrPayloadTooLarge", err)
		}
		if stats.BytesOut > maxCompressed+1 {
			t.Fatalf("BytesOut = %d, want <= %d", stats.BytesOut, maxCompressed+1)
		}
	})

	t.Run("exact maxInputBytes succeeds", func(t *testing.T) {
		t.Parallel()
		const maxInput = int64(4096)
		input := bytes.Repeat([]byte("B"), int(maxInput))
		var dst bytes.Buffer

		stats, err := siri.StreamPassThroughOrGzip(
			t.Context(),
			bytes.NewReader(input),
			"",
			&dst,
			maxInput,
			1<<20,
		)
		if err != nil {
			t.Fatalf("StreamPassThroughOrGzip() unexpected error = %v", err)
		}
		if stats.BytesIn != maxInput {
			t.Fatalf("BytesIn = %d, want %d", stats.BytesIn, maxInput)
		}
	})
}

func assertSampleVisits(t *testing.T, visits []siri.Visit) {
	t.Helper()
	if len(visits) != 2 {
		t.Fatalf("len(visits) = %d, want 2", len(visits))
	}

	bus := visits[0]
	if bus.LineRef != "240" ||
		bus.OperatorRef != "5" ||
		bus.VehicleRef != "9876543" ||
		bus.DataFrameRef != "2026-12-28" ||
		bus.DatedVehicleJourneyRef != "12345678" ||
		bus.OriginAimedDepartureTime != "2026-12-28T19:30:00+02:00" ||
		bus.RecordedAtTime != "2026-12-28T20:09:45+02:00" ||
		bus.StopPointRef != "37350" ||
		bus.AimedArrivalTime != "2026-12-28T20:15:00+02:00" ||
		bus.ExpectedArrivalTime != "2026-12-28T20:16:30+02:00" ||
		!bus.HasLocation ||
		bus.Lat != 32.0853 ||
		bus.Lon != 34.7818 ||
		!bus.HasBearing ||
		bus.Bearing != 182.5 ||
		!bus.HasVelocity ||
		bus.Velocity != 42 {
		t.Fatalf("unexpected bus visit: %+v", bus)
	}

	rail := visits[1]
	if rail.LineRef != "9001" ||
		rail.OperatorRef != "2" ||
		rail.VehicleRef != "RAIL-104" ||
		rail.DataFrameRef != "2026-12-28" ||
		rail.DatedVehicleJourneyRef != "87654321" ||
		rail.OriginAimedDepartureTime != "2026-12-28T19:45:00+02:00" ||
		rail.RecordedAtTime != "2026-12-28T20:09:50+02:00" ||
		rail.StopPointRef != "37000" ||
		rail.AimedArrivalTime != "2026-12-28T20:20:00+02:00" ||
		rail.ExpectedArrivalTime != "2026-12-28T20:21:15+02:00" ||
		rail.HasLocation ||
		rail.HasBearing ||
		rail.HasVelocity {
		t.Fatalf("unexpected rail visit: %+v", rail)
	}
}

func readTestFixture(t *testing.T, name string) []byte {
	t.Helper()
	root, err := os.OpenRoot("testdata")
	if err != nil {
		t.Fatalf("os.OpenRoot(testdata) error = %v", err)
	}
	t.Cleanup(func() {
		if closeErr := root.Close(); closeErr != nil {
			t.Errorf("root.Close() error = %v", closeErr)
		}
	})
	data, err := root.ReadFile(name)
	if err != nil {
		t.Fatalf("root.ReadFile(%s) error = %v", name, err)
	}
	return data
}

func TestOpenDecodedBody_GzipAndLimits(t *testing.T) {
	t.Parallel()

	jsonRaw := readTestFixture(t, "siri_sample.json")
	soapRaw := readTestFixture(t, "siri_soap_sample.xml")

	t.Run("gzipped json sample", func(t *testing.T) {
		t.Parallel()
		rc, err := siri.OpenDecodedBody(bytes.NewReader(gzipBytes(t, jsonRaw)), " GZIP ", 1<<20)
		if err != nil {
			t.Fatalf("OpenDecodedBody() error = %v", err)
		}
		t.Cleanup(func() { closeBody(t, rc) })
		visits, err := siri.ParseJSONVisits(rc)
		if err != nil {
			t.Fatalf("ParseJSONVisits() error = %v", err)
		}
		assertSampleVisits(t, visits)
	})

	t.Run("x-gzip soap sample", func(t *testing.T) {
		t.Parallel()
		rc, err := siri.OpenDecodedBody(bytes.NewReader(gzipBytes(t, soapRaw)), "x-gzip", 1<<20)
		if err != nil {
			t.Fatalf("OpenDecodedBody() error = %v", err)
		}
		t.Cleanup(func() { closeBody(t, rc) })
		visits, err := siri.ParseSOAPVisits(rc)
		if err != nil {
			t.Fatalf("ParseSOAPVisits() error = %v", err)
		}
		assertSampleVisits(t, visits)
	})

	t.Run("unsupported encoding br", func(t *testing.T) {
		t.Parallel()
		_, err := siri.OpenDecodedBody(bytes.NewReader(jsonRaw), "br", 1<<20)
		if !errors.Is(err, siri.ErrUnsupportedEncoding) {
			t.Fatalf("err = %v, want ErrUnsupportedEncoding", err)
		}
	})

	t.Run("gzip bomb rejected", func(t *testing.T) {
		t.Parallel()
		bomb := gzipBytes(t, bytes.Repeat([]byte("0"), 256<<10))
		rc, err := siri.OpenDecodedBody(bytes.NewReader(bomb), "gzip", 4096)
		if err != nil {
			t.Fatalf("OpenDecodedBody() error = %v", err)
		}
		t.Cleanup(func() { closeBody(t, rc) })
		_, err = io.ReadAll(rc)
		if !errors.Is(err, siri.ErrPayloadTooLarge) {
			t.Fatalf("err = %v, want ErrPayloadTooLarge", err)
		}
	})

	t.Run("exact decompressed limit succeeds", func(t *testing.T) {
		t.Parallel()
		payload := gzipBytes(t, jsonRaw)
		rc, err := siri.OpenDecodedBody(bytes.NewReader(payload), "gzip", int64(len(jsonRaw)))
		if err != nil {
			t.Fatalf("OpenDecodedBody() error = %v", err)
		}
		t.Cleanup(func() { closeBody(t, rc) })
		got, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("io.ReadAll() error = %v", err)
		}
		if !bytes.Equal(got, jsonRaw) {
			t.Fatalf("decoded bytes mismatch")
		}
	})

	t.Run("oversized FCOMMENT header without NUL rejected with bounded reads", func(t *testing.T) {
		t.Parallel()
		const maxDecompressed = int64(64)
		const maxCompressed = maxDecompressed + maxDecompressed/100 + 256

		// Standard 10-byte gzip header with FCOMMENT flag (0x10) followed by endless non-NUL bytes.
		header := []byte{0x1f, 0x8b, 0x08, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff}
		src := &repeatingCountReader{prefix: header, pattern: []byte("AAAAAAAA")}

		rc, err := siri.OpenDecodedBody(src, "gzip", maxDecompressed)
		if rc != nil {
			closeBody(t, rc)
		}
		if !errors.Is(err, siri.ErrPayloadTooLarge) {
			t.Fatalf("OpenDecodedBody(FCOMMENT) err = %v, want ErrPayloadTooLarge", err)
		}
		if src.read > maxCompressed+1 {
			t.Fatalf("compressed bytes read = %d, want <= %d", src.read, maxCompressed+1)
		}
	})

	t.Run("oversized FEXTRA header rejected with bounded reads", func(t *testing.T) {
		t.Parallel()
		const maxDecompressed = int64(4096)
		const maxCompressed = maxDecompressed + maxDecompressed/100 + 256

		// Standard 10-byte gzip header with FEXTRA flag (0x04) and XLEN = 65535.
		header := []byte{0x1f, 0x8b, 0x08, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0xff, 0xff}
		src := &repeatingCountReader{prefix: header, pattern: []byte("BBBBBBBB")}

		rc, err := siri.OpenDecodedBody(src, "gzip", maxDecompressed)
		if rc != nil {
			closeBody(t, rc)
		}
		if !errors.Is(err, siri.ErrPayloadTooLarge) {
			t.Fatalf("OpenDecodedBody(FEXTRA) err = %v, want ErrPayloadTooLarge", err)
		}
		if src.read > maxCompressed+1 {
			t.Fatalf("compressed bytes read = %d, want <= %d", src.read, maxCompressed+1)
		}
	})

	t.Run("repeated empty deflate stored blocks rejected with bounded reads", func(t *testing.T) {
		t.Parallel()
		const maxDecompressed = int64(4096)
		const maxCompressed = maxDecompressed + maxDecompressed/100 + 256

		// Valid 10-byte gzip header followed by repeated 0-byte non-final stored deflate blocks (0x00 0x00 0x00 0xff 0xff).
		header := []byte{0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff}
		emptyStoredBlock := []byte{0x00, 0x00, 0x00, 0xff, 0xff}
		src := &repeatingCountReader{prefix: header, pattern: emptyStoredBlock}

		rc, err := siri.OpenDecodedBody(src, "gzip", maxDecompressed)
		if err != nil {
			t.Fatalf("OpenDecodedBody(empty stored blocks) unexpected open error = %v", err)
		}
		t.Cleanup(func() {
			if closeErr := rc.Close(); closeErr != nil && !errors.Is(closeErr, siri.ErrPayloadTooLarge) {
				t.Errorf("rc.Close() unexpected error = %v", closeErr)
			}
		})

		_, readErr := io.ReadAll(rc)
		if !errors.Is(readErr, siri.ErrPayloadTooLarge) {
			t.Fatalf("io.ReadAll(empty stored blocks) err = %v, want ErrPayloadTooLarge", readErr)
		}
		if src.read > maxCompressed+1 {
			t.Fatalf("compressed bytes read = %d, want <= %d", src.read, maxCompressed+1)
		}
	})

	t.Run("MaxInt64 decompressed limit does not overflow compressed bound", func(t *testing.T) {
		t.Parallel()
		payload := gzipBytes(t, []byte(`{}`))
		rc, err := siri.OpenDecodedBody(bytes.NewReader(payload), "gzip", math.MaxInt64)
		if err != nil {
			t.Fatalf("OpenDecodedBody(MaxInt64) error = %v", err)
		}
		t.Cleanup(func() { closeBody(t, rc) })
		got, readErr := io.ReadAll(rc)
		if readErr != nil {
			t.Fatalf("io.ReadAll() error = %v", readErr)
		}
		if string(got) != `{}` {
			t.Fatalf("got %q, want {}", string(got))
		}
	})
}

type repeatingCountReader struct {
	prefix  []byte
	pattern []byte
	pos     int
	read    int64
}

func (r *repeatingCountReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	n := 0
	if r.pos < len(r.prefix) {
		copied := copy(p, r.prefix[r.pos:])
		r.pos += copied
		n += copied
	}
	for n < len(p) {
		patOff := (r.pos - len(r.prefix)) % len(r.pattern)
		copied := copy(p[n:], r.pattern[patOff:])
		r.pos += copied
		n += copied
	}
	r.read += int64(n)
	return n, nil
}

func TestParseJSONVisits_AndParseSOAPVisits(t *testing.T) {
	t.Parallel()

	t.Run("json", func(t *testing.T) {
		t.Parallel()
		f, err := os.Open("testdata/siri_sample.json")
		if err != nil {
			t.Fatalf("os.Open() error = %v", err)
		}
		t.Cleanup(func() { closeBody(t, f) })

		visits, err := siri.ParseJSONVisits(f)
		if err != nil {
			t.Fatalf("ParseJSONVisits() error = %v", err)
		}
		assertSampleVisits(t, visits)
	})

	t.Run("soap", func(t *testing.T) {
		t.Parallel()
		f, err := os.Open("testdata/siri_soap_sample.xml")
		if err != nil {
			t.Fatalf("os.Open() error = %v", err)
		}
		t.Cleanup(func() { closeBody(t, f) })

		visits, err := siri.ParseSOAPVisits(f)
		if err != nil {
			t.Fatalf("ParseSOAPVisits() error = %v", err)
		}
		assertSampleVisits(t, visits)
	})
}

func TestParseSOAPVisits_RejectsFaultsAndErrorConditions(t *testing.T) {
	t.Parallel()

	const secretURL = "https://mot.example.test/siri?Key=super-secret-soap-key" //nolint:gosec // G101: synthetic test URL verifying SOAP fault secret redaction.
	cases := []struct {
		name    string
		xmlBody string
		wantSub string
	}{
		{
			name: "soap 1.1 fault with url secret",
			xmlBody: `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultcode>soap:Client</faultcode>
      <faultstring>AllActiveTripsFilter failed for ` + secretURL + `</faultstring>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>`,
			wantSub: "",
		},
		{
			name: "soap 1.2 fault",
			xmlBody: `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://www.w3.org/2003/05/soap-envelope">
  <S:Body>
    <S:Fault>
      <S:Reason><S:Text xml:lang="en">Service temporarily unavailable</S:Text></S:Reason>
    </S:Fault>
  </S:Body>
</S:Envelope>`,
			wantSub: "Service temporarily unavailable",
		},
		{
			name: "delivery error condition",
			xmlBody: `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <ns2:GetStopMonitoringResponse xmlns:ns2="http://new.webservice.namespace" xmlns="http://www.siri.org.uk/siri">
      <Answer>
        <StopMonitoringDelivery version="2.8">
          <Status>false</Status>
          <ErrorCondition>
            <Description>Invalid stop code for ` + secretURL + `</Description>
          </ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </ns2:GetStopMonitoringResponse>
  </S:Body>
</S:Envelope>`,
			wantSub: "Invalid stop code",
		},
		{
			name: "delivery status false without error condition",
			xmlBody: `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <ns2:GetStopMonitoringResponse xmlns:ns2="http://new.webservice.namespace" xmlns="http://www.siri.org.uk/siri">
      <Answer>
        <StopMonitoringDelivery version="2.8">
          <Status>false</Status>
        </StopMonitoringDelivery>
      </Answer>
    </ns2:GetStopMonitoringResponse>
  </S:Body>
</S:Envelope>`,
			wantSub: "",
		},
		{
			name: "answer status false",
			xmlBody: `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <ns2:GetStopMonitoringResponse xmlns:ns2="http://new.webservice.namespace" xmlns="http://www.siri.org.uk/siri">
      <Answer>
        <Status>false</Status>
      </Answer>
    </ns2:GetStopMonitoringResponse>
  </S:Body>
</S:Envelope>`,
			wantSub: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			visits, err := siri.ParseSOAPVisits(strings.NewReader(tc.xmlBody))
			if err == nil {
				t.Fatalf("ParseSOAPVisits(%s) succeeded with %+v, want error", tc.name, visits)
			}
			if tc.wantSub != "" && !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantSub)
			}
			if strings.Contains(err.Error(), "super-secret-soap-key") {
				t.Errorf("error leaked secret: %q", err.Error())
			}
		})
	}
}

func TestParseSOAPVisits_VariantsUnrecognizedBodyAndCoordinates(t *testing.T) {
	t.Parallel()

	t.Run("standard GetStopMonitoringResponse with nested Siri ServiceDelivery and departures", func(t *testing.T) {
		t.Parallel()
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <ns2:GetStopMonitoringResponse xmlns:ns2="http://new.webservice.namespace" xmlns="http://www.siri.org.uk/siri">
      <Answer>
        <Siri>
          <ServiceDelivery>
            <StopMonitoringDelivery version="2.8">
              <Status>true</Status>
              <MonitoredStopVisit>
                <RecordedAtTime>2026-12-28T20:09:45+02:00</RecordedAtTime>
                <MonitoredVehicleJourney>
                  <LineRef>9001</LineRef>
                  <OperatorRef>2</OperatorRef>
                  <VehicleLocation><Latitude>0</Latitude><Longitude>0</Longitude></VehicleLocation>
                  <MonitoredCall>
                    <StopPointRef>37000</StopPointRef>
                    <AimedDepartureTime>2026-12-28T20:10:00+02:00</AimedDepartureTime>
                    <ExpectedDepartureTime>2026-12-28T20:11:00+02:00</ExpectedDepartureTime>
                  </MonitoredCall>
                </MonitoredVehicleJourney>
              </MonitoredStopVisit>
            </StopMonitoringDelivery>
          </ServiceDelivery>
        </Siri>
      </Answer>
    </ns2:GetStopMonitoringResponse>
  </S:Body>
</S:Envelope>`

		visits, err := siri.ParseSOAPVisits(strings.NewReader(xmlBody))
		if err != nil {
			t.Fatalf("ParseSOAPVisits() error = %v", err)
		}
		if len(visits) != 1 {
			t.Fatalf("len(visits) = %d, want 1", len(visits))
		}
		v := visits[0]
		if v.HasLocation {
			t.Errorf("null-island (0,0) should not set HasLocation=true")
		}
		if v.AimedDepartureTime != "2026-12-28T20:10:00+02:00" || v.ExpectedDepartureTime != "2026-12-28T20:11:00+02:00" {
			t.Errorf("unexpected departure times: aimed=%q expected=%q", v.AimedDepartureTime, v.ExpectedDepartureTime)
		}
		if v.RecordedAtTime != "2026-12-28T20:09:45+02:00" {
			t.Errorf("RecordedAtTime = %q", v.RecordedAtTime)
		}
	})

	t.Run("unrecognized Body element returns error", func(t *testing.T) {
		t.Parallel()
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body><UnexpectedElement/></S:Body>
</S:Envelope>`
		if _, err := siri.ParseSOAPVisits(strings.NewReader(xmlBody)); err == nil {
			t.Fatal("expected error for unrecognized SOAP Body element")
		}
	})

	t.Run("NaN bearing rejected in SOAP", func(t *testing.T) {
		t.Parallel()
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <MonitoredStopVisit>
            <MonitoredVehicleJourney><Bearing>NaN</Bearing></MonitoredVehicleJourney>
          </MonitoredStopVisit>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </S:Body>
</S:Envelope>`
		if _, err := siri.ParseSOAPVisits(strings.NewReader(xmlBody)); err == nil {
			t.Fatal("expected error for NaN Bearing in SOAP")
		}
	})
}

func TestParseJSONVisits_ObjectFormFlexTypesErrorsAndCoordValidation(t *testing.T) {
	t.Parallel()

	t.Run("single-object delivery and visit with numeric refs and departures", func(t *testing.T) {
		t.Parallel()
		payload := `{
  "Siri": {
    "ServiceDelivery": {
      "Status": true,
      "StopMonitoringDelivery": {
        "Status": "true",
        "MonitoringRef": 37350,
        "MonitoredStopVisit": {
          "RecordedAtTime": "2026-12-28T20:09:45+02:00",
          "MonitoredVehicleJourney": {
            "LineRef": 240,
            "PublishedLineName": 240,
            "OperatorRef": 5,
            "OriginRef": 10001,
            "DestinationRef": 20002,
            "VehicleRef": 9876543,
            "FramedVehicleJourneyRef": {
              "DataFrameRef": 20261228,
              "DatedVehicleJourneyRef": 12345678
            },
            "VehicleLocation": {"Latitude": 32.0853, "Longitude": 34.7818},
            "Bearing": 0,
            "Velocity": "0",
            "MonitoredCall": {
              "StopPointRef": 37350,
              "AimedDepartureTime": "2026-12-28T20:10:00+02:00",
              "ExpectedDepartureTime": "2026-12-28T20:11:30+02:00"
            }
          }
        }
      }
    }
  }
}`
		visits, err := siri.ParseJSONVisits(strings.NewReader(payload))
		if err != nil {
			t.Fatalf("ParseJSONVisits() error = %v", err)
		}
		if len(visits) != 1 {
			t.Fatalf("len(visits) = %d, want 1", len(visits))
		}
		v := visits[0]
		if v.LineRef != "240" || v.OperatorRef != "5" || v.VehicleRef != "9876543" ||
			v.DataFrameRef != "20261228" || v.DatedVehicleJourneyRef != "12345678" ||
			v.StopPointRef != "37350" || v.RecordedAtTime != "2026-12-28T20:09:45+02:00" ||
			v.AimedDepartureTime != "2026-12-28T20:10:00+02:00" ||
			v.ExpectedDepartureTime != "2026-12-28T20:11:30+02:00" ||
			!v.HasLocation || !v.HasBearing || !v.HasVelocity {
			t.Fatalf("unexpected visit: %+v", v)
		}
	})

	t.Run("ignores non-scalar unused PublishedLineName OriginRef DestinationRef and MonitoringRef", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name    string
			payload string
		}{
			{
				name: "array PublishedLineName and object refs",
				payload: `{
  "Siri": {
    "ServiceDelivery": {
      "StopMonitoringDelivery": [{
        "MonitoringRef": {"value": "37350"},
        "MonitoredStopVisit": [{
          "MonitoringRef": ["37350"],
          "RecordedAtTime": "2026-12-28T20:09:45+02:00",
          "MonitoredVehicleJourney": {
            "LineRef": "240",
            "PublishedLineName": ["240"],
            "OperatorRef": "5",
            "OriginRef": {"value": "10001"},
            "DestinationRef": {"value": "20002"},
            "MonitoredCall": {"StopPointRef": "37350"}
          }
        }]
      }]
    }
  }
}`,
			},
			{
				name: "localized object PublishedLineName and array refs",
				payload: `{
  "Siri": {
    "ServiceDelivery": {
      "StopMonitoringDelivery": [{
        "MonitoredStopVisit": [{
          "RecordedAtTime": "2026-12-28T20:09:45+02:00",
          "MonitoredVehicleJourney": {
            "LineRef": "240",
            "PublishedLineName": {"value": "240", "lang": "he"},
            "OperatorRef": "5",
            "OriginRef": ["10001"],
            "DestinationRef": {"value": "20002", "lang": "he"},
            "MonitoredCall": {"StopPointRef": "37350"}
          }
        }]
      }]
    }
  }
}`,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				visits, err := siri.ParseJSONVisits(strings.NewReader(tc.payload))
				if err != nil {
					t.Fatalf("ParseJSONVisits() error = %v", err)
				}
				if len(visits) != 1 || visits[0].LineRef != "240" || visits[0].OperatorRef != "5" || visits[0].StopPointRef != "37350" {
					t.Fatalf("unexpected visits: %+v", visits)
				}
			})
		}
	})

	t.Run("rejects invalid coordinates from HasLocation and non-finite floats", func(t *testing.T) {
		t.Parallel()
		payload := `{
  "Siri": {
    "ServiceDelivery": {
      "StopMonitoringDelivery": [{
        "MonitoredStopVisit": [
          {"MonitoredVehicleJourney": {"LineRef": "1", "VehicleLocation": {"Latitude": 0, "Longitude": 0}}},
          {"MonitoredVehicleJourney": {"LineRef": "2", "VehicleLocation": {"Latitude": 91.5, "Longitude": 34.8}}},
          {"MonitoredVehicleJourney": {"LineRef": "3", "VehicleLocation": {"Latitude": 32.1, "Longitude": -181.0}}}
        ]
      }]
    }
  }
}`
		visits, err := siri.ParseJSONVisits(strings.NewReader(payload))
		if err != nil {
			t.Fatalf("ParseJSONVisits() error = %v", err)
		}
		if len(visits) != 3 {
			t.Fatalf("len(visits) = %d, want 3", len(visits))
		}
		for i, v := range visits {
			if v.HasLocation {
				t.Errorf("visit[%d] (%+v) should have HasLocation=false", i, v)
			}
		}

		for _, badFloat := range []string{"NaN", "Inf", "-Inf"} {
			badJSON := `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":[{"MonitoredStopVisit":[{"MonitoredVehicleJourney":{"Bearing":"` + badFloat + `"}}]}]}}}`
			if _, parseErr := siri.ParseJSONVisits(strings.NewReader(badJSON)); parseErr == nil {
				t.Errorf("expected error for %s float in JSON", badFloat)
			}
		}
	})

	t.Run("rejects Status false and ErrorCondition with secret redaction", func(t *testing.T) {
		t.Parallel()
		const secretURL = "https://mot.example.test/2.8/json?Key=super-secret-json-key" //nolint:gosec // G101: synthetic test URL verifying JSON error secret redaction.
		cases := []struct {
			name string
			body string
			want string
		}{
			{
				name: "service delivery status bool false",
				body: `{"Siri":{"ServiceDelivery":{"Status":false}}}`,
			},
			{
				name: "delivery status string false",
				body: `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":{"Status":"false"}}}}`,
			},
			{
				name: "delivery ErrorCondition Description redacts URL",
				body: `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":{"Status":false,"ErrorCondition":{"Description":"Denied for ` + secretURL + `"}}}}}`,
				want: "Denied for",
			},
			{
				name: "service delivery ErrorCondition OtherError Description",
				body: `{"Siri":{"ServiceDelivery":{"ErrorCondition":{"OtherError":{"Description":"Rate limit exceeded"}}}}}`,
				want: "Rate limit exceeded",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				_, err := siri.ParseJSONVisits(strings.NewReader(tc.body))
				if err == nil {
					t.Fatalf("expected error for %s", tc.name)
				}
				if tc.want != "" && !strings.Contains(err.Error(), tc.want) {
					t.Errorf("err = %q, want substring %q", err.Error(), tc.want)
				}
				if strings.Contains(err.Error(), "super-secret-json-key") {
					t.Errorf("err leaked secret: %q", err.Error())
				}
			})
		}
	})
}

func TestJSONGetTransportWithConfig_DetailLevelParamAndHTTPStatusError(t *testing.T) {
	t.Parallel()

	var gotQuery url.Values
	var return429 bool
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query()
		if return429 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(`{}`)); err != nil {
			t.Errorf("w.Write() error = %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	client := newTestUpstreamClient(t, srv)

	// Reject forbidden DetailLevelParam names.
	if _, err := siri.NewJSONGetTransportWithConfig(siri.JSONGetConfig{
		Client:           client,
		BaseURL:          srv.URL,
		APIKey:           "k",
		DetailLevelParam: "LineRef",
	}); err == nil {
		t.Fatal("expected error for forbidden DetailLevelParam LineRef")
	}

	tr, err := siri.NewJSONGetTransportWithConfig(siri.JSONGetConfig{
		Client:           client,
		BaseURL:          srv.URL,
		APIKey:           "k",
		DetailLevelParam: "StopMonitoringDetailLevel",
	})
	if err != nil {
		t.Fatalf("NewJSONGetTransportWithConfig() error = %v", err)
	}

	resp, err := tr.FetchAllActiveTrips(t.Context())
	if err != nil {
		t.Fatalf("FetchAllActiveTrips() error = %v", err)
	}
	closeBody(t, resp.Body)

	if gotQuery.Get("StopMonitoringDetailLevel") != "normal" {
		t.Fatalf("StopMonitoringDetailLevel = %q, want normal", gotQuery.Get("StopMonitoringDetailLevel"))
	}
	if gotQuery.Has("StopVisitDetailLevel") {
		t.Fatalf("StopVisitDetailLevel should not be sent when overridden")
	}

	return429 = true
	resp429, err429 := tr.FetchStopMonitoring(t.Context(), "37000")
	closeBody(t, resp429.Body)
	statusErr, ok := errors.AsType[*siri.HTTPStatusError](err429)
	if !ok || statusErr.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("err = %v, want *siri.HTTPStatusError with 429", err429)
	}
}

func TestSOAPTransport_SOAPActionQuotingAndCRLFRejection(t *testing.T) {
	t.Parallel()

	var gotAction string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAction = r.Header.Get("SoapAction")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte(`<ok/>`)); err != nil {
			t.Errorf("w.Write() error = %v", err)
		}
	}))
	t.Cleanup(srv.Close)

	client := newTestUpstreamClient(t, srv)

	for _, bad := range []string{"Foo\r\nX-Injected: 1", "Foo\nBar", "Foo\rBar", "Foo\r\n"} {
		if _, err := siri.NewSOAPTransport(client, srv.URL, "ref", bad); err == nil {
			t.Errorf("NewSOAPTransport(soapAction=%q) succeeded, want CR/LF error", bad)
		}
	}

	// Already-quoted SOAPAction must not be double-quoted.
	tr, err := siri.NewSOAPTransport(client, srv.URL, "ref", `"http://example.org/GetStopMonitoring"`)
	if err != nil {
		t.Fatalf("NewSOAPTransport(quoted) error = %v", err)
	}
	resp, err := tr.FetchAllActiveTrips(t.Context())
	if err != nil {
		t.Fatalf("FetchAllActiveTrips() error = %v", err)
	}
	closeBody(t, resp.Body)
	if gotAction != `"http://example.org/GetStopMonitoring"` {
		t.Fatalf("SOAPAction = %q, want %q", gotAction, `"http://example.org/GetStopMonitoring"`)
	}
}

func TestSOAPTransport_HTTP500PreservesSanitizedFaultAndErrorCondition(t *testing.T) {
	t.Parallel()

	const requestorRef = "soap-secret-ref-500"
	const secretURL = "https://mot.example.test/soap?Key=top-secret-url-key" //nolint:gosec // G101: synthetic test URL verifying SOAP HTTP 500 secret redaction.

	cases := []struct {
		name       string
		gzipBody   bool
		body       string
		wantDetail string
	}{
		{
			name: "plain SOAP 1.1 fault with secret and URL",
			body: `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultcode>soap:Client</faultcode>
      <faultstring>Denied for ` + requestorRef + ` at ` + secretURL + `</faultstring>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>`,
			wantDetail: "soap:Client: Denied for REDACTED",
		},
		{
			name:     "gzipped SOAP 1.1 fault",
			gzipBody: true,
			body: `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultcode>soap:Server</faultcode>
      <faultstring>AllActiveTripsFilter unsupported</faultstring>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>`,
			wantDetail: "soap:Server: AllActiveTripsFilter unsupported",
		},
		{
			name: "SOAP 1.2 fault Reason Text",
			body: `<?xml version="1.0" encoding="UTF-8"?>
<env:Envelope xmlns:env="http://www.w3.org/2003/05/soap-envelope">
  <env:Body>
    <env:Fault>
      <env:Code><env:Value>env:Sender</env:Value></env:Code>
      <env:Reason><env:Text xml:lang="en">Invalid RequestorRef</env:Text></env:Reason>
    </env:Fault>
  </env:Body>
</env:Envelope>`,
			wantDetail: "env:Sender: Invalid RequestorRef",
		},
		{
			name: "SOAP 500 with typed SIRI ErrorCondition",
			body: `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <ErrorCondition>
            <AccessNotAllowedError><ErrorText>Blocked ` + requestorRef + `</ErrorText></AccessNotAllowedError>
          </ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </soap:Body>
</soap:Envelope>`,
			wantDetail: "AccessNotAllowedError: Blocked REDACTED",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/xml; charset=utf-8")
				payload := []byte(tc.body)
				if tc.gzipBody {
					w.Header().Set("Content-Encoding", "gzip")
					payload = gzipBytes(t, payload)
				}
				w.WriteHeader(http.StatusInternalServerError)
				if _, err := w.Write(payload); err != nil {
					t.Errorf("w.Write() error = %v", err)
				}
			}))
			t.Cleanup(srv.Close)

			tr, err := siri.NewSOAPTransport(newTestUpstreamClient(t, srv), srv.URL, requestorRef, "")
			if err != nil {
				t.Fatalf("NewSOAPTransport() error = %v", err)
			}
			resp, err := tr.FetchAllActiveTrips(t.Context())
			closeBody(t, resp.Body)
			statusErr, ok := errors.AsType[*siri.HTTPStatusError](err)
			if !ok {
				t.Fatalf("err = %v, want *siri.HTTPStatusError", err)
			}
			if statusErr.StatusCode != http.StatusInternalServerError {
				t.Fatalf("StatusCode = %d, want 500", statusErr.StatusCode)
			}
			if !strings.Contains(statusErr.Detail, tc.wantDetail) {
				t.Errorf("Detail = %q, want substring %q", statusErr.Detail, tc.wantDetail)
			}
			if !strings.Contains(err.Error(), tc.wantDetail) {
				t.Errorf("Error() = %q, want substring %q", err.Error(), tc.wantDetail)
			}
			if strings.Contains(err.Error(), requestorRef) || strings.Contains(err.Error(), "top-secret-url-key") {
				t.Errorf("Error() leaked secret: %q", err.Error())
			}
		})
	}
}

func TestParseJSONVisits_RejectsMissingSiriServiceDelivery(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		body string
	}{
		{name: "null", body: `null`},
		{name: "empty object", body: `{}`},
		{name: "siri null", body: `{"Siri":null}`},
		{name: "siri empty", body: `{"Siri":{}}`},
		{name: "service delivery null", body: `{"Siri":{"ServiceDelivery":null}}`},
		{name: "gateway error json", body: `{"error":"gateway timeout","code":504}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			visits, err := siri.ParseJSONVisits(strings.NewReader(tc.body))
			if err == nil {
				t.Fatalf("ParseJSONVisits(%s) succeeded with %+v, want error", tc.name, visits)
			}
		})
	}
}

func TestParseVisits_TypedSIRIErrorConditionsJSONAndSOAP(t *testing.T) {
	t.Parallel()

	const secretURL = "https://mot.example.test/api?Key=typed-err-secret-777" //nolint:gosec // G101: synthetic test URL verifying secret redaction.
	typedErrors := []string{
		"CapabilityNotSupportedError",
		"AccessNotAllowedError",
		"AllowedResourceUsageExceededError",
		"ServiceNotAvailableError",
		"NoInfoForTopicError",
		"InvalidDataReferencesError",
		"BeyondDataHorizon",
		"UnknownParticipantError",
		"OtherError",
	}

	for _, errName := range typedErrors {
		t.Run("json_with_text_"+errName, func(t *testing.T) {
			t.Parallel()
			body := `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":{"ErrorCondition":{"` + errName + `":{"ErrorText":"Failed at ` + secretURL + `"}}}}}}`
			_, err := siri.ParseJSONVisits(strings.NewReader(body))
			if err == nil {
				t.Fatalf("expected error for JSON %s", errName)
			}
			if !strings.Contains(err.Error(), errName+": Failed at") {
				t.Errorf("err = %q, want %q", err.Error(), errName+": Failed at")
			}
			if strings.Contains(err.Error(), "typed-err-secret-777") {
				t.Errorf("err leaked secret: %q", err.Error())
			}
		})

		t.Run("json_empty_"+errName, func(t *testing.T) {
			t.Parallel()
			body := `{"Siri":{"ServiceDelivery":{"ErrorCondition":{"` + errName + `":{}}}}}`
			_, err := siri.ParseJSONVisits(strings.NewReader(body))
			if err == nil {
				t.Fatalf("expected error for empty JSON %s", errName)
			}
			if !strings.HasSuffix(err.Error(), errName) {
				t.Errorf("err = %q, want suffix %q", err.Error(), errName)
			}
		})

		t.Run("soap_with_text_"+errName, func(t *testing.T) {
			t.Parallel()
			body := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <GetStopMonitoringResponse>
      <Answer>
        <StopMonitoringDelivery>
          <ErrorCondition>
            <` + errName + `><ErrorText>Denied at ` + secretURL + `</ErrorText></` + errName + `>
          </ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringResponse>
  </S:Body>
</S:Envelope>`
			_, err := siri.ParseSOAPVisits(strings.NewReader(body))
			if err == nil {
				t.Fatalf("expected error for SOAP %s", errName)
			}
			if !strings.Contains(err.Error(), errName+": Denied at") {
				t.Errorf("err = %q, want %q", err.Error(), errName+": Denied at")
			}
			if strings.Contains(err.Error(), "typed-err-secret-777") {
				t.Errorf("err leaked secret: %q", err.Error())
			}
		})

		t.Run("soap_empty_"+errName, func(t *testing.T) {
			t.Parallel()
			body := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <GetStopMonitoringResponse>
      <Answer>
        <StopMonitoringDelivery>
          <ErrorCondition><` + errName + `/></ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringResponse>
  </S:Body>
</S:Envelope>`
			_, err := siri.ParseSOAPVisits(strings.NewReader(body))
			if err == nil {
				t.Fatalf("expected error for empty SOAP %s", errName)
			}
			if !strings.HasSuffix(err.Error(), errName) {
				t.Errorf("err = %q, want suffix %q", err.Error(), errName)
			}
		})
	}
}

func TestJSONGetTransportWithConfig_ValidatesDetailLevelParamSyntaxAndReservedNames(t *testing.T) {
	t.Parallel()

	client := &http.Client{}
	rejected := []string{
		"OperatorRef",
		"operatorref",
		"DirectionRef",
		"DestinationRef",
		"MinimumStopVisitsPerLine",
		"1InvalidStart",
		"Bad-Hyphen",
		"Bad Space",
		"Bad&Injected=1",
		"קו",
	}
	for _, param := range rejected {
		if _, err := siri.NewJSONGetTransportWithConfig(siri.JSONGetConfig{
			Client:           client,
			BaseURL:          "https://mot.example",
			APIKey:           "k",
			DetailLevelParam: param,
		}); err == nil {
			t.Errorf("DetailLevelParam %q succeeded, want error", param)
		}
	}

	if _, err := siri.NewJSONGetTransportWithConfig(siri.JSONGetConfig{
		Client:           client,
		BaseURL:          "https://mot.example",
		APIKey:           "k",
		DetailLevelParam: "Custom_Detail2",
	}); err != nil {
		t.Fatalf("valid ASCII identifier DetailLevelParam failed: %v", err)
	}

	// Reject port-only URLs without a hostname on both JSON and SOAP transports.
	if _, err := siri.NewJSONGetTransport(client, "https://:8080/2.8/json", "k"); err == nil {
		t.Fatal("NewJSONGetTransport accepted port-only URL without hostname")
	}
	if _, err := siri.NewSOAPTransport(client, "http://:8081/siri", "ref", ""); err == nil {
		t.Fatal("NewSOAPTransport accepted port-only URL without hostname")
	}
}

func TestParseVisits_FlexFloatNullResetTopLevelBodyErrorAndWhitespaceCollapse(t *testing.T) {
	t.Parallel()

	t.Run("flexFloat resets value and set flag on subsequent null", func(t *testing.T) {
		t.Parallel()
		payload := `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":[{"MonitoredStopVisit":[{"MonitoredVehicleJourney":{"LineRef":"1","Bearing":180.5,"Bearing":null,"Velocity":"42.5","Velocity":null}}]}]}}}`
		visits, err := siri.ParseJSONVisits(strings.NewReader(payload))
		if err != nil {
			t.Fatalf("ParseJSONVisits() error = %v", err)
		}
		if len(visits) != 1 {
			t.Fatalf("len(visits) = %d, want 1", len(visits))
		}
		v := visits[0]
		if v.HasBearing || v.Bearing != 0 || v.HasVelocity || v.Velocity != 0 {
			t.Fatalf("expected null to reset Bearing and Velocity, got %+v", v)
		}
	})

	t.Run("ParseSOAPVisits surfaces top-level Body.ErrorCondition with redaction and collapsed whitespace", func(t *testing.T) {
		t.Parallel()
		const secretURL = "https://mot.example.test/soap?Key=body-ec-secret-999" //nolint:gosec // G101: synthetic test URL verifying secret redaction.
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <ErrorCondition>
      <AccessNotAllowedError>
        <ErrorText>Line one
	line two for ` + secretURL + `</ErrorText>
      </AccessNotAllowedError>
    </ErrorCondition>
  </S:Body>
</S:Envelope>`
		_, err := siri.ParseSOAPVisits(strings.NewReader(xmlBody))
		if err == nil {
			t.Fatal("expected error for top-level SOAP Body.ErrorCondition")
		}
		msg := err.Error()
		if !strings.Contains(msg, "AccessNotAllowedError: Line one line two for") {
			t.Errorf("err = %q, want collapsed AccessNotAllowedError text", msg)
		}
		if strings.ContainsAny(msg, "\r\n\t") {
			t.Errorf("err contains uncollapsed whitespace: %q", msg)
		}
		if strings.Contains(msg, "body-ec-secret-999") {
			t.Errorf("err leaked secret: %q", msg)
		}
	})

	t.Run("multi-line SOAP fault collapses newlines and tabs", func(t *testing.T) {
		t.Parallel()
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <S:Fault>
      <faultcode>S:Server</faultcode>
      <faultstring>Upstream error
	details   on next line</faultstring>
    </S:Fault>
  </S:Body>
</S:Envelope>`
		_, err := siri.ParseSOAPVisits(strings.NewReader(xmlBody))
		if err == nil {
			t.Fatal("expected error for SOAP Fault")
		}
		msg := err.Error()
		if !strings.Contains(msg, "S:Server: Upstream error details on next line") {
			t.Errorf("err = %q, want collapsed single-line fault", msg)
		}
		if strings.ContainsAny(msg, "\r\n\t") {
			t.Errorf("err contains uncollapsed whitespace: %q", msg)
		}
	})
}

func TestValidateDetailLevelParam_AndSOAPBodyServiceDelivery(t *testing.T) {
	t.Parallel()

	t.Run("ValidateDetailLevelParam accepts valid and rejects forbidden or non-ASCII", func(t *testing.T) {
		t.Parallel()
		for _, valid := range []string{siri.DefaultDetailLevelParam, "StopMonitoringDetailLevel", "Detail_2"} {
			if err := siri.ValidateDetailLevelParam(valid); err != nil {
				t.Errorf("ValidateDetailLevelParam(%q) unexpected error: %v", valid, err)
			}
		}
		for _, bad := range []string{"", "Key", "MonitoringRef", "LineRef", "Bad-Name", "1Bad"} {
			if err := siri.ValidateDetailLevelParam(bad); err == nil {
				t.Errorf("ValidateDetailLevelParam(%q) = nil, want error", bad)
			}
		}
	})

	t.Run("ParseSOAPVisits parses direct Body.ServiceDelivery visits", func(t *testing.T) {
		t.Parallel()
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <ServiceDelivery xmlns="http://www.siri.org.uk/siri">
      <Status>true</Status>
      <StopMonitoringDelivery>
        <Status>true</Status>
        <MonitoredStopVisit>
          <MonitoredVehicleJourney>
            <LineRef>480</LineRef>
            <OperatorRef>3</OperatorRef>
            <VehicleLocation><Latitude>32.0853</Latitude><Longitude>34.7818</Longitude></VehicleLocation>
            <MonitoredCall><StopPointRef>30001</StopPointRef></MonitoredCall>
          </MonitoredVehicleJourney>
        </MonitoredStopVisit>
      </StopMonitoringDelivery>
    </ServiceDelivery>
  </S:Body>
</S:Envelope>`
		visits, err := siri.ParseSOAPVisits(strings.NewReader(xmlBody))
		if err != nil {
			t.Fatalf("ParseSOAPVisits(Body.ServiceDelivery) error = %v", err)
		}
		if len(visits) != 1 || visits[0].LineRef != "480" || !visits[0].HasLocation {
			t.Fatalf("unexpected visits: %+v", visits)
		}
	})

	t.Run("ParseSOAPVisits rejects Body.ServiceDelivery Status=false and multi-chunk ErrorCondition", func(t *testing.T) {
		t.Parallel()
		statusFalseXML := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <ServiceDelivery><Status>false</Status></ServiceDelivery>
  </S:Body>
</S:Envelope>`
		if _, err := siri.ParseSOAPVisits(strings.NewReader(statusFalseXML)); err == nil {
			t.Fatal("expected error for Body.ServiceDelivery Status=false")
		}

		multiChunkXML := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <ServiceDelivery>
      <ErrorCondition>
        <AccessNotAllowedError><ErrorText>Invalid API key</ErrorText></AccessNotAllowedError>
        <Description>Contact MOT support</Description>
      </ErrorCondition>
    </ServiceDelivery>
  </S:Body>
</S:Envelope>`
		_, err := siri.ParseSOAPVisits(strings.NewReader(multiChunkXML))
		if err == nil {
			t.Fatal("expected error for Body.ServiceDelivery ErrorCondition")
		}
		if !strings.Contains(err.Error(), "AccessNotAllowedError: Invalid API key: Contact MOT support") {
			t.Errorf("err = %q, want typed error name and both text chunks", err.Error())
		}
	})
}

func TestSOAPTransport_RedactsSecretStraddling256ByteBoundaryBeforeTruncation(t *testing.T) {
	t.Parallel()

	const requestorRef = "zqx9-secret-token-7741"
	const secretPrefix = "zqx9"

	// Place requestorRef across bytes 250..272 of the extracted error string so any
	// truncation at 256 bytes prior to redaction would slice and leak its prefix.
	ecPad := strings.Repeat("a", 250-len("AccessNotAllowedError: "))
	faultPad := strings.Repeat("b", 250-len("soap:Client: "))

	cases := []struct {
		name string
		body string
	}{
		{
			name: "long SOAP ErrorCondition straddling 256-byte cap",
			body: `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <ErrorCondition>
            <AccessNotAllowedError><ErrorText>` + ecPad + requestorRef + ` trailing detail</ErrorText></AccessNotAllowedError>
          </ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </soap:Body>
</soap:Envelope>`,
		},
		{
			name: "long SOAP Fault straddling 256-byte cap",
			body: `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultcode>soap:Client</faultcode>
      <faultstring>` + faultPad + requestorRef + ` trailing detail</faultstring>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/xml; charset=utf-8")
				w.WriteHeader(http.StatusInternalServerError)
				if _, err := w.Write([]byte(tc.body)); err != nil {
					t.Errorf("w.Write() error = %v", err)
				}
			}))
			t.Cleanup(srv.Close)

			tr, err := siri.NewSOAPTransport(newTestUpstreamClient(t, srv), srv.URL, requestorRef, "")
			if err != nil {
				t.Fatalf("NewSOAPTransport() error = %v", err)
			}

			resp, err := tr.FetchAllActiveTrips(t.Context())
			closeBody(t, resp.Body)
			statusErr, ok := errors.AsType[*siri.HTTPStatusError](err)
			if !ok {
				t.Fatalf("err = %v, want *siri.HTTPStatusError", err)
			}
			if statusErr.StatusCode != http.StatusInternalServerError {
				t.Fatalf("StatusCode = %d, want 500", statusErr.StatusCode)
			}
			if strings.Contains(statusErr.Detail, secretPrefix) || strings.Contains(err.Error(), secretPrefix) {
				t.Fatalf("leaked requestorRef prefix %q in error: %q", secretPrefix, err.Error())
			}
			if !strings.Contains(statusErr.Detail, "REDACT") {
				t.Fatalf("expected REDACTED marker in Detail %q", statusErr.Detail)
			}
		})
	}
}

func TestSecretRedactorAndParseVisitsWithRedactor_ScrubsBeforeTruncation(t *testing.T) {
	t.Parallel()

	const (
		jsonVal      = "jxk8-test-val-4421"
		apiKeyPrefix = "jxk8"
		reqRef       = "zqx9-test-ref-7741"
		reqRefPrefix = "zqx9"
	)

	// Nil receivers must be safe and return input unchanged.
	var nilJSON *siri.JSONGetTransport
	if got := nilJSON.RedactSecrets("plain"); got != "plain" {
		t.Fatalf("nil JSONGetTransport.RedactSecrets = %q, want plain", got)
	}
	var nilSOAP *siri.SOAPTransport
	if got := nilSOAP.RedactSecrets("plain"); got != "plain" {
		t.Fatalf("nil SOAPTransport.RedactSecrets = %q, want plain", got)
	}

	jsonTr, err := siri.NewJSONGetTransport(&http.Client{}, "https://mot.example", jsonVal)
	if err != nil {
		t.Fatalf("NewJSONGetTransport() error = %v", err)
	}
	soapTr, err := siri.NewSOAPTransport(&http.Client{}, "https://mot.example/soap", reqRef, "")
	if err != nil {
		t.Fatalf("NewSOAPTransport() error = %v", err)
	}

	t.Run("JSON ErrorCondition straddling 256-byte inner cap redacts before truncation", func(t *testing.T) {
		t.Parallel()
		for _, offset := range []int{248, 250} {
			pad := strings.Repeat("a", offset-len("AccessNotAllowedError: "))
			body := `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":{"ErrorCondition":{"AccessNotAllowedError":{"ErrorText":"` + pad + jsonVal + ` tail"}}}}}}`
			_, parseErr := siri.ParseJSONVisitsWithRedactor(strings.NewReader(body), jsonTr.RedactSecrets)
			if parseErr == nil {
				t.Fatalf("offset=%d: expected JSON ErrorCondition error", offset)
			}
			msg := parseErr.Error()
			if strings.Contains(msg, apiKeyPrefix) {
				t.Fatalf("offset=%d: leaked apiKey prefix %q in %q", offset, apiKeyPrefix, msg)
			}
			wantMarker := "REDACT"
			if offset == 248 {
				wantMarker = "REDACTED"
			}
			if !strings.Contains(msg, wantMarker) {
				t.Fatalf("offset=%d: expected %q in %q", offset, wantMarker, msg)
			}
		}
	})

	t.Run("JSON flexString decode error straddling 256-byte cap redacts before truncation", func(t *testing.T) {
		t.Parallel()
		pad := strings.Repeat("f", 215)
		body := `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":[{"MonitoredStopVisit":[{"MonitoredVehicleJourney":{"LineRef":{"bad":"` + pad + jsonVal + `"}}}]}]}}}`
		_, parseErr := siri.ParseJSONVisitsWithRedactor(strings.NewReader(body), jsonTr.RedactSecrets)
		if parseErr == nil {
			t.Fatal("expected JSON flexString decode error")
		}
		if strings.Contains(parseErr.Error(), apiKeyPrefix) {
			t.Fatalf("leaked apiKey prefix %q in flexString error: %q", apiKeyPrefix, parseErr.Error())
		}
	})

	t.Run("SOAP Fault and ErrorCondition straddling 256-byte inner cap redact before truncation", func(t *testing.T) {
		t.Parallel()
		for _, offset := range []int{248, 250} {
			ecPad := strings.Repeat("a", offset-len("AccessNotAllowedError: "))
			ecBody := `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <ErrorCondition>
            <AccessNotAllowedError><ErrorText>` + ecPad + reqRef + ` tail</ErrorText></AccessNotAllowedError>
          </ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </soap:Body>
</soap:Envelope>`
			_, ecErr := siri.ParseSOAPVisitsWithRedactor(strings.NewReader(ecBody), soapTr.RedactSecrets)
			if ecErr == nil {
				t.Fatalf("offset=%d: expected SOAP ErrorCondition error", offset)
			}
			if strings.Contains(ecErr.Error(), reqRefPrefix) {
				t.Fatalf("offset=%d: SOAP ErrorCondition leaked prefix %q: %q", offset, reqRefPrefix, ecErr.Error())
			}
			wantMarker := "REDACT"
			if offset == 248 {
				wantMarker = "REDACTED"
			}
			if !strings.Contains(ecErr.Error(), wantMarker) {
				t.Fatalf("offset=%d: SOAP ErrorCondition missing %q: %q", offset, wantMarker, ecErr.Error())
			}

			faultPad := strings.Repeat("b", offset-len("soap:Client: "))
			faultBody := `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultcode>soap:Client</faultcode>
      <faultstring>` + faultPad + reqRef + ` tail</faultstring>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>`
			_, faultErr := siri.ParseSOAPVisitsWithRedactor(strings.NewReader(faultBody), soapTr.RedactSecrets)
			if faultErr == nil {
				t.Fatalf("offset=%d: expected SOAP Fault error", offset)
			}
			if strings.Contains(faultErr.Error(), reqRefPrefix) {
				t.Fatalf("offset=%d: SOAP Fault leaked prefix %q: %q", offset, reqRefPrefix, faultErr.Error())
			}
			if !strings.Contains(faultErr.Error(), wantMarker) {
				t.Fatalf("offset=%d: SOAP Fault missing %q: %q", offset, wantMarker, faultErr.Error())
			}
		}
	})

	t.Run("SOAP malformed Bearing over 512 bytes with secret straddling 250 and 510 leaks zero prefix", func(t *testing.T) {
		t.Parallel()
		for _, padLen := range []int{218, 510} {
			bearingVal := strings.Repeat("x", padLen) + reqRef + "tail"
			body := `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <MonitoredStopVisit>
            <MonitoredVehicleJourney><Bearing>` + bearingVal + `</Bearing></MonitoredVehicleJourney>
          </MonitoredStopVisit>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </soap:Body>
</soap:Envelope>`
			_, parseErr := siri.ParseSOAPVisitsWithRedactor(strings.NewReader(body), soapTr.RedactSecrets)
			if parseErr == nil {
				t.Fatalf("padLen=%d: expected Bearing parse error", padLen)
			}
			if strings.Contains(parseErr.Error(), reqRefPrefix) {
				t.Fatalf("padLen=%d: SOAP Bearing error leaked prefix %q: %q", padLen, reqRefPrefix, parseErr.Error())
			}
		}
	})
}

func TestParseVisits_ExtendedSIRIErrorConditionsObjectDescriptionsAndSOAPVariants(t *testing.T) {
	t.Parallel()

	extendedErrors := []string{
		"UnapprovedKeyAccessError",
		"ParametersIgnoredError",
		"EndpointDeniedAccessError",
		"EndpointNotAvailableAccessError",
		"UnknownSubscriberError",
		"UnknownSubscriptionError",
		"UnknownExtensionsError",
		"VendorCustomQuotaError",
	}

	for _, errName := range extendedErrors {
		t.Run("json_"+errName, func(t *testing.T) {
			t.Parallel()
			body := `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":{"ErrorCondition":{"` + errName + `":{"ErrorText":{"value":"Key expired","lang":"en"}}}}}}}`
			_, err := siri.ParseJSONVisits(strings.NewReader(body))
			if err == nil {
				t.Fatalf("expected error for JSON %s", errName)
			}
			if !strings.Contains(err.Error(), errName+": Key expired") {
				t.Errorf("err = %q, want substring %q", err.Error(), errName+": Key expired")
			}
		})

		t.Run("soap_"+errName, func(t *testing.T) {
			t.Parallel()
			body := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <GetStopMonitoringResponse>
      <Answer>
        <StopMonitoringDelivery>
          <ErrorCondition>
            <` + errName + `><ErrorText>Detail for ` + errName + `</ErrorText></` + errName + `>
          </ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringResponse>
  </S:Body>
</S:Envelope>`
			_, err := siri.ParseSOAPVisits(strings.NewReader(body))
			if err == nil {
				t.Fatalf("expected error for SOAP %s", errName)
			}
			if !strings.Contains(err.Error(), errName+": Detail for "+errName) {
				t.Errorf("err = %q, want substring %q", err.Error(), errName+": Detail for "+errName)
			}
		})
	}

	t.Run("json object and array form Description and ErrorText never fail type unmarshal", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name string
			body string
			want string
		}{
			{
				name: "localized value object Description",
				body: `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":{"Status":false,"ErrorCondition":{"Description":{"value":"Key expired","lang":"en"}}}}}}`,
				want: "Key expired",
			},
			{
				name: "xml-to-json #text Description with UnapprovedKeyAccessError",
				body: `{"Siri":{"ServiceDelivery":{"ErrorCondition":{"UnapprovedKeyAccessError":{},"Description":{"#text":"Unapproved key","@lang":"en"}}}}}`,
				want: "UnapprovedKeyAccessError: Unapproved key",
			},
			{
				name: "array of localized Description objects",
				body: `{"Siri":{"ServiceDelivery":{"ErrorCondition":{"Description":[{"value":"Rate limited","lang":"en"},{"value":"חריגה","lang":"he"}]}}}}`,
				want: "Rate limited",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				_, err := siri.ParseJSONVisits(strings.NewReader(tc.body))
				if err == nil {
					t.Fatalf("expected error for %s", tc.name)
				}
				if !strings.Contains(err.Error(), tc.want) {
					t.Errorf("err = %q, want substring %q", err.Error(), tc.want)
				}
				if strings.Contains(err.Error(), "cannot unmarshal") {
					t.Errorf("err returned raw JSON unmarshal failure: %q", err.Error())
				}
			})
		}
	})

	t.Run("SOAP Body.Siri.ServiceDelivery parses visits and surfaces errors", func(t *testing.T) {
		t.Parallel()
		visitsXML := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <Siri xmlns="http://www.siri.org.uk/siri">
      <ServiceDelivery>
        <Status>true</Status>
        <StopMonitoringDelivery>
          <Status>true</Status>
          <MonitoredStopVisit>
            <MonitoredVehicleJourney>
              <LineRef>480</LineRef>
              <OperatorRef>3</OperatorRef>
              <MonitoredCall><StopPointRef>30001</StopPointRef></MonitoredCall>
            </MonitoredVehicleJourney>
          </MonitoredStopVisit>
        </StopMonitoringDelivery>
      </ServiceDelivery>
    </Siri>
  </S:Body>
</S:Envelope>`
		visits, err := siri.ParseSOAPVisits(strings.NewReader(visitsXML))
		if err != nil {
			t.Fatalf("ParseSOAPVisits(Body.Siri.ServiceDelivery) error = %v", err)
		}
		if len(visits) != 1 || visits[0].LineRef != "480" || visits[0].StopPointRef != "30001" {
			t.Fatalf("unexpected visits: %+v", visits)
		}

		errXML := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <Siri xmlns="http://www.siri.org.uk/siri">
      <ServiceDelivery>
        <Status>false</Status>
        <ErrorCondition><UnapprovedKeyAccessError><ErrorText>Invalid subscriber key</ErrorText></UnapprovedKeyAccessError></ErrorCondition>
      </ServiceDelivery>
    </Siri>
  </S:Body>
</S:Envelope>`
		_, err = siri.ParseSOAPVisits(strings.NewReader(errXML))
		if err == nil || !strings.Contains(err.Error(), "UnapprovedKeyAccessError: Invalid subscriber key") {
			t.Fatalf("ParseSOAPVisits(Body.Siri error) = %v, want UnapprovedKeyAccessError", err)
		}
	})

	t.Run("SOAP GetStopMonitoringResponse omitting Answer parses visits and surfaces errors", func(t *testing.T) {
		t.Parallel()
		visitsXML := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <GetStopMonitoringResponse>
      <StopMonitoringDelivery>
        <Status>true</Status>
        <MonitoredStopVisit>
          <MonitoredVehicleJourney>
            <LineRef>240</LineRef>
            <OperatorRef>5</OperatorRef>
            <MonitoredCall><StopPointRef>37350</StopPointRef></MonitoredCall>
          </MonitoredVehicleJourney>
        </MonitoredStopVisit>
      </StopMonitoringDelivery>
    </GetStopMonitoringResponse>
  </S:Body>
</S:Envelope>`
		visits, err := siri.ParseSOAPVisits(strings.NewReader(visitsXML))
		if err != nil {
			t.Fatalf("ParseSOAPVisits(no Answer) error = %v", err)
		}
		if len(visits) != 1 || visits[0].LineRef != "240" || visits[0].StopPointRef != "37350" {
			t.Fatalf("unexpected visits: %+v", visits)
		}

		statusFalseXML := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <GetStopMonitoringResponse>
      <StopMonitoringDelivery>
        <Status>false</Status>
        <ErrorCondition><ParametersIgnoredError><ErrorText>Ignored DetailLevel</ErrorText></ParametersIgnoredError></ErrorCondition>
      </StopMonitoringDelivery>
    </GetStopMonitoringResponse>
  </S:Body>
</S:Envelope>`
		_, err = siri.ParseSOAPVisits(strings.NewReader(statusFalseXML))
		if err == nil || !strings.Contains(err.Error(), "ParametersIgnoredError: Ignored DetailLevel") {
			t.Fatalf("ParseSOAPVisits(no Answer error) = %v, want ParametersIgnoredError", err)
		}

		// Also verify HTTP 500 SOAP error detail extraction works for both Body.Siri and no-Answer responses.
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/xml; charset=utf-8")
			w.WriteHeader(http.StatusInternalServerError)
			if _, writeErr := w.Write([]byte(statusFalseXML)); writeErr != nil {
				t.Errorf("w.Write() error = %v", writeErr)
			}
		}))
		t.Cleanup(srv.Close)

		tr, err := siri.NewSOAPTransport(newTestUpstreamClient(t, srv), srv.URL, "ref", "")
		if err != nil {
			t.Fatalf("NewSOAPTransport() error = %v", err)
		}
		resp, err := tr.FetchAllActiveTrips(t.Context())
		closeBody(t, resp.Body)
		statusErr, ok := errors.AsType[*siri.HTTPStatusError](err)
		if !ok || !strings.Contains(statusErr.Detail, "ParametersIgnoredError: Ignored DetailLevel") {
			t.Fatalf("HTTP 500 err = %v, want ParametersIgnoredError detail", err)
		}
	})
}

func TestTransports_SOAPActionCTLRejectionAndNilReceiverGuards(t *testing.T) {
	t.Parallel()

	client := &http.Client{}
	for _, badAction := range []string{"Act\x00ion", "Act\x7fion", "Act\x1bion", "Act\x0bion"} {
		if _, err := siri.NewSOAPTransport(client, "https://mot.example/soap", "ref", badAction); err == nil {
			t.Errorf("NewSOAPTransport(soapAction=%q) succeeded, want CTL rejection", badAction)
		}
	}
	if _, err := siri.NewSOAPTransport(client, "https://mot.example/soap", "ref", "http://example.org/\tAction"); err != nil {
		t.Errorf("NewSOAPTransport with HTAB soapAction unexpected error = %v", err)
	}

	var nilJSON *siri.JSONGetTransport
	if _, err := nilJSON.FetchAllActiveTrips(t.Context()); err == nil {
		t.Error("nil JSONGetTransport.FetchAllActiveTrips() = nil, want error")
	}
	if _, err := nilJSON.FetchStopMonitoring(t.Context(), "37000"); err == nil {
		t.Error("nil JSONGetTransport.FetchStopMonitoring() = nil, want error")
	}
	zeroJSON := &siri.JSONGetTransport{}
	if _, err := zeroJSON.FetchAllActiveTrips(t.Context()); err == nil {
		t.Error("zero JSONGetTransport.FetchAllActiveTrips() = nil, want error")
	}

	var nilSOAP *siri.SOAPTransport
	if _, err := nilSOAP.FetchAllActiveTrips(t.Context()); err == nil {
		t.Error("nil SOAPTransport.FetchAllActiveTrips() = nil, want error")
	}
	if _, err := nilSOAP.FetchStopMonitoring(t.Context(), "37000"); err == nil {
		t.Error("nil SOAPTransport.FetchStopMonitoring() = nil, want error")
	}
	zeroSOAP := &siri.SOAPTransport{}
	if _, err := zeroSOAP.FetchAllActiveTrips(t.Context()); err == nil {
		t.Error("zero SOAPTransport.FetchAllActiveTrips() = nil, want error")
	}
}
