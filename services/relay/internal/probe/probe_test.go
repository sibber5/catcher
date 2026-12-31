// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package probe

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	gtfsrt "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"

	"github.com/sibber5/catcher/services/relay/internal/alerts"
	"github.com/sibber5/catcher/services/relay/internal/gtfs"
	"github.com/sibber5/catcher/services/relay/internal/netbind"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(data); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func newTestUpstreamClient(t *testing.T, rawURLs ...string) *http.Client {
	t.Helper()
	hosts := make([]string, 0, len(rawURLs))
	for _, raw := range rawURLs {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("parse test URL %q: %v", raw, err)
		}
		hosts = append(hosts, u.Host)
	}
	client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
		AllowPlainHTTP:               true,
		AllowedPlainHTTPHosts:        hosts,
		AllowCrossHostHTTPSRedirects: true,
		DialTimeout:                  5 * time.Second,
		TLSHandshakeTimeout:          5 * time.Second,
		ResponseHeaderTimeout:        5 * time.Second,
		IdleConnTimeout:              5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new upstream client: %v", err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func writeZipFile(t *testing.T, files map[string][]byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gtfs.zip")
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, content := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("create zip entry %s: %v", name, err)
		}
		if _, writeErr := w.Write(content); writeErr != nil {
			t.Fatalf("write zip entry %s: %v", name, writeErr)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write gtfs zip: %v", err)
	}
	return path
}

func TestRunWireAudit_ReportsCompressionAndProtocolCompatibility(t *testing.T) {
	t.Parallel()

	// 2 visits: both have DataFrameRef, DatedVehicleJourneyRef, VehicleLocation, Bearing, Velocity;
	// 1 has OriginAimedDepartureTime and VehicleRef; 0 have ExpectedArrivalTime (snapshot mode).
	// Include Bearing "0" and Velocity "0" on visit 2 to verify zero values still count as present.
	jsonPayload := []byte(`{
  "Siri": {
    "ServiceDelivery": {
      "StopMonitoringDelivery": [
        {
          "MonitoredStopVisit": [
            {
              "MonitoredVehicleJourney": {
                "LineRef": "101",
                "OperatorRef": "3",
                "VehicleRef": "BUS-1",
                "OriginAimedDepartureTime": "2026-03-27T08:00:00+03:00",
                "FramedVehicleJourneyRef": {
                  "DataFrameRef": "2026-03-27",
                  "DatedVehicleJourneyRef": "J-1"
                },
                "VehicleLocation": {"Latitude": "32.0853", "Longitude": "34.7818"},
                "Bearing": "180.0",
                "Velocity": "42",
                "MonitoredCall": {"StopPointRef": "30001"}
              }
            },
            {
              "MonitoredVehicleJourney": {
                "LineRef": "102",
                "OperatorRef": "3",
                "FramedVehicleJourneyRef": {
                  "DataFrameRef": "2026-03-27",
                  "DatedVehicleJourneyRef": "J-2"
                },
                "VehicleLocation": {"Latitude": "32.0900", "Longitude": "34.7900"},
                "Bearing": "0",
                "Velocity": "0",
                "MonitoredCall": {"StopPointRef": "30002"}
              }
            }
          ]
        }
      ]
    }
  }
}`)
	gzJSON := gzipBytes(t, jsonPayload)

	jsonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept-Encoding") != "gzip" {
			t.Errorf("expected Accept-Encoding: gzip, got %q", r.Header.Get("Accept-Encoding"))
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(gzJSON); err != nil {
			t.Errorf("write gzip json: %v", err)
		}
	}))
	defer jsonSrv.Close()

	soapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/xml; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, err := w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultcode>soap:Client</faultcode>
      <faultstring>AllActiveTripsFilter not supported on SOAP endpoint</faultstring>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>`))
		if err != nil {
			t.Errorf("write soap fault: %v", err)
		}
	}))
	defer soapSrv.Close()

	probeSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer probeSrv.Close()

	probePool := x509.NewCertPool()
	probePool.AddCert(probeSrv.Certificate())
	probeClient, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
		AllowPlainHTTP:        false,
		RootCAs:               probePool,
		DialTimeout:           5 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
		IdleConnTimeout:       5 * time.Second,
	})
	if err != nil {
		t.Fatalf("new probe client: %v", err)
	}
	t.Cleanup(probeClient.CloseIdleConnections)

	client := newTestUpstreamClient(t, jsonSrv.URL, soapSrv.URL)

	jsonTransport, err := siri.NewJSONGetTransport(client, jsonSrv.URL, "secret-key")
	if err != nil {
		t.Fatalf("new json transport: %v", err)
	}
	soapTransport, err := siri.NewSOAPTransport(client, soapSrv.URL, "secret-key", "")
	if err != nil {
		t.Fatalf("new soap transport: %v", err)
	}

	report, err := RunWireAudit(t.Context(), WireAuditOptions{
		JSONTransport:        jsonTransport,
		SOAPTransport:        soapTransport,
		HTTPSProbeURL:        probeSrv.URL,
		ProbeClient:          probeClient,
		MaxDecompressedBytes: 1 << 20,
	})
	if err != nil {
		t.Fatalf("RunWireAudit: %v", err)
	}

	if !report.JSONGetOK {
		t.Fatalf("expected JSONGetOK == true, got false (err=%s)", report.JSONError)
	}
	if !report.GzipSupported {
		t.Errorf("expected GzipSupported == true")
	}
	if report.ContentEncoding != "gzip" {
		t.Errorf("expected ContentEncoding gzip, got %q", report.ContentEncoding)
	}
	if report.CompressedBytes != int64(len(gzJSON)) {
		t.Errorf("expected CompressedBytes %d, got %d", len(gzJSON), report.CompressedBytes)
	}
	if report.UncompressedBytes != int64(len(jsonPayload)) {
		t.Errorf("expected UncompressedBytes %d, got %d", len(jsonPayload), report.UncompressedBytes)
	}
	if !report.SOAPAttempted || report.SOAPAllActiveTripsSupported {
		t.Errorf("expected SOAPAttempted=true and SOAPAllActiveTripsSupported=false, got attempted=%v supported=%v err=%q",
			report.SOAPAttempted, report.SOAPAllActiveTripsSupported, report.SOAPError)
	}
	if !report.HTTPSProbeAttempted || !report.HTTPSProbeOK {
		t.Errorf("expected HTTPS probe ok, got attempted=%v ok=%v err=%q",
			report.HTTPSProbeAttempted, report.HTTPSProbeOK, report.HTTPSProbeError)
	}
	if report.TotalVisits != 2 {
		t.Fatalf("expected TotalVisits == 2, got %d", report.TotalVisits)
	}

	fp := report.FieldPresence
	if fp.DataFrameRefPct != 100.0 ||
		fp.DatedVehicleJourneyRefPct != 100.0 ||
		fp.VehicleLocationPct != 100.0 ||
		fp.BearingPct != 100.0 ||
		fp.VelocityPct != 100.0 ||
		fp.OriginAimedDepartureTimePct != 50.0 ||
		fp.VehicleRefPct != 50.0 ||
		fp.ExpectedArrivalTimePct != 0.0 {
		t.Errorf("unexpected FieldPresence: %+v", fp)
	}
	if !report.DropOldestVerified {
		t.Errorf("expected DropOldestVerified == true")
	}
	if md := report.FormatMarkdown(); strings.TrimSpace(md) == "" {
		t.Errorf("expected non-empty FormatMarkdown()")
	}
}

func TestRunWireAudit_RejectsPlainHTTPProbeURL(t *testing.T) {
	t.Parallel()

	jsonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":[]}}}`)); err != nil {
			t.Errorf("write json: %v", err)
		}
	}))
	defer jsonSrv.Close()

	client := newTestUpstreamClient(t, jsonSrv.URL)
	jsonTransport, err := siri.NewJSONGetTransport(client, jsonSrv.URL, "secret-key")
	if err != nil {
		t.Fatalf("new json transport: %v", err)
	}

	report, err := RunWireAudit(t.Context(), WireAuditOptions{
		JSONTransport: jsonTransport,
		HTTPSProbeURL: jsonSrv.URL,
		ProbeClient:   client,
	})
	if err != nil {
		t.Fatalf("RunWireAudit: %v", err)
	}
	if !report.HTTPSProbeAttempted {
		t.Fatal("expected HTTPSProbeAttempted == true")
	}
	if report.HTTPSProbeOK {
		t.Fatal("expected HTTPSProbeOK == false for plain HTTP probe URL")
	}
	if !strings.Contains(strings.ToLower(report.HTTPSProbeError), "https") {
		t.Fatalf("expected HTTPSProbeError to mention https, got %q", report.HTTPSProbeError)
	}
}

func TestRunCoverageAudit_ClassifiesIsraelModes(t *testing.T) {
	t.Parallel()

	gtfsZip := writeZipFile(t, map[string][]byte{
		"agency.txt": []byte("\xEF\xBB\xBFagency_id,agency_name\n" +
			"3,אגד\n" +
			"30,מטרונית חיפה\n" +
			"25,דנקל - תבל\n" +
			"21,כפיר רכבת קלה ירושלים\n" +
			"2,רכבת ישראל\n"),
		"routes.txt": []byte("route_id,agency_id,route_short_name,route_long_name,route_type\n" +
			"R-BUS,3,480,ת\"א - ירושלים,3\n" +
			"R-MET,30,1,מטרונית 1,3\n" +
			"R-DAN,25,R1,הקו האדום,0\n" +
			"R-CFIR,21,1,הקו האדום ירושלים,0\n" +
			"R-RAIL,2,9001,נהריה - מודיעין,2\n"),
	})

	payload := []byte(`{
  "Siri": {
    "ServiceDelivery": {
      "StopMonitoringDelivery": [
        {
          "MonitoredStopVisit": [
            {"MonitoredVehicleJourney": {"LineRef": "R-BUS", "OperatorRef": "3", "VehicleLocation": {"Latitude": "31.78", "Longitude": "35.21"}}},
            {"MonitoredVehicleJourney": {"LineRef": "R-MET", "OperatorRef": "30", "VehicleLocation": {"Latitude": "32.81", "Longitude": "35.00"}}},
            {"MonitoredVehicleJourney": {"LineRef": "R-DAN", "OperatorRef": "25", "VehicleLocation": {"Latitude": "32.07", "Longitude": "34.77"}}},
            {"MonitoredVehicleJourney": {"LineRef": "R-RAIL", "OperatorRef": "2", "MonitoredCall": {"StopPointRef": "37000"}}}
          ]
        }
      ]
    }
  }
}`)
	gzPayload := gzipBytes(t, payload)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(gzPayload); err != nil {
			t.Errorf("write gzip coverage payload: %v", err)
		}
	}))
	defer srv.Close()

	client := newTestUpstreamClient(t, srv.URL)
	transport, err := siri.NewJSONGetTransport(client, srv.URL, "test-key")
	if err != nil {
		t.Fatalf("new json transport: %v", err)
	}

	report, err := RunCoverageAudit(t.Context(), transport, gtfsZip)
	if err != nil {
		t.Fatalf("RunCoverageAudit: %v", err)
	}

	if report.TotalVisits != 4 || report.MatchedVisits != 4 || report.UnmatchedVisits != 0 {
		t.Fatalf("expected 4/4/0 visits, got total=%d matched=%d unmatched=%d",
			report.TotalVisits, report.MatchedVisits, report.UnmatchedVisits)
	}
	if got := report.RecommendedByMode["buses"]; got != LiveFeedStatusSIRI {
		t.Errorf("buses status = %q, want %q", got, LiveFeedStatusSIRI)
	}
	if got := report.RecommendedByMode["metronit"]; got != LiveFeedStatusSIRI {
		t.Errorf("metronit status = %q, want %q", got, LiveFeedStatusSIRI)
	}
	if got := report.RecommendedByMode["dankal"]; got != LiveFeedStatusSIRI {
		t.Errorf("dankal status = %q, want %q", got, LiveFeedStatusSIRI)
	}
	if got := report.RecommendedByMode["cfir"]; got != LiveFeedStatusScheduleOnlyCrowdsourced {
		t.Errorf("cfir status = %q, want %q", got, LiveFeedStatusScheduleOnlyCrowdsourced)
	}
	if !report.IsraelRailwaysFlaggedForRailProbe {
		t.Errorf("expected IsraelRailwaysFlaggedForRailProbe == true")
	}
	if md := report.FormatMarkdown(); strings.TrimSpace(md) == "" {
		t.Errorf("expected non-empty FormatMarkdown()")
	}
}

type fakeRailTransport struct {
	mu      sync.Mutex
	calls   map[string]int
	base    time.Time
	gzipped bool
}

func (f *fakeRailTransport) Name() string {
	return "json_get"
}

func (f *fakeRailTransport) FetchAllActiveTrips(_ context.Context) (siri.StreamResponse, error) {
	return siri.StreamResponse{}, io.EOF
}

func (f *fakeRailTransport) FetchStopMonitoring(_ context.Context, stopCode string) (siri.StreamResponse, error) {
	f.mu.Lock()
	pass := f.calls[stopCode]
	f.calls[stopCode] = pass + 1
	f.mu.Unlock()

	now := time.Now().UTC()
	var visits []map[string]any
	// Station 37001 has trip RAIL-A visible on pass 0 with ETA at base+2s, disappearing on pass 1 (lag = 4s).
	// Station 37002 has trip RAIL-B visible on pass 1 with ETA at base+10s, disappearing on pass 2 (lag = 2s).
	if stopCode == "37001" && pass == 0 {
		visits = append(visits, map[string]any{
			"MonitoredVehicleJourney": map[string]any{
				"LineRef":     "9001",
				"OperatorRef": "2",
				"FramedVehicleJourneyRef": map[string]any{
					"DataFrameRef":           "2026-03-27",
					"DatedVehicleJourneyRef": "RAIL-A",
				},
				"MonitoredCall": map[string]any{
					"StopPointRef":        stopCode,
					"ExpectedArrivalTime": f.base.Add(2 * time.Second).Format(time.RFC3339),
				},
			},
		})
	}
	if stopCode == "37002" && pass == 1 {
		visits = append(visits, map[string]any{
			"MonitoredVehicleJourney": map[string]any{
				"LineRef":     "9002",
				"OperatorRef": "2",
				"FramedVehicleJourneyRef": map[string]any{
					"DataFrameRef":           "2026-03-27",
					"DatedVehicleJourneyRef": "RAIL-B",
				},
				"MonitoredCall": map[string]any{
					"StopPointRef":        stopCode,
					"ExpectedArrivalTime": f.base.Add(10 * time.Second).Format(time.RFC3339),
				},
			},
		})
	}

	doc := map[string]any{
		"Siri": map[string]any{
			"ServiceDelivery": map[string]any{
				"StopMonitoringDelivery": []map[string]any{
					{"MonitoredStopVisit": visits},
				},
			},
		},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return siri.StreamResponse{}, err
	}

	var buf bytes.Buffer
	encoding := ""
	if f.gzipped {
		gw := gzip.NewWriter(&buf)
		if _, writeErr := gw.Write(raw); writeErr != nil {
			return siri.StreamResponse{}, writeErr
		}
		if closeErr := gw.Close(); closeErr != nil {
			return siri.StreamResponse{}, closeErr
		}
		encoding = "gzip"
	} else {
		buf.Write(raw)
	}

	return siri.StreamResponse{
		Body:            io.NopCloser(&buf),
		ContentEncoding: encoding,
		ContentType:     "application/json",
		StatusCode:      http.StatusOK,
		FetchedAt:       now,
		ContentLength:   int64(buf.Len()),
	}, nil
}

func TestRunRailProbe_RespectsRateLimitAndEstimatesMonthlyEgress(t *testing.T) {
	t.Parallel()

	stations := []gtfs.RailStation{
		{StopID: "S1", StopCode: "37001", StopName: "Station 1"},
		{StopID: "S2", StopCode: "37002", StopName: "Station 2"},
		{StopID: "S3", StopCode: "37003", StopName: "Station 3"},
		{StopID: "S4", StopCode: "37004", StopName: "Station 4"},
		{StopID: "S5", StopCode: "37005", StopName: "Station 5"},
		{StopID: "S6", StopCode: "37006", StopName: "Station 6"},
	}

	// Rate cap validation (> 1.2 req/s must fail with ErrRailRateExceeded).
	if _, err := RunRailProbe(t.Context(), &fakeRailTransport{calls: map[string]int{}}, stations, RailProbeOptions{
		Window: 4 * time.Second, // 6 / 4 = 1.5 req/s > 1.2 req/s
		Passes: 3,
	}); !errors.Is(err, ErrRailRateExceeded) {
		t.Fatalf("RunRailProbe(rate > 1.2) error = %v, want %v", err, ErrRailRateExceeded)
	}

	synctest.Test(t, func(st *testing.T) {
		fake := &fakeRailTransport{
			calls:   make(map[string]int),
			base:    time.Now().UTC(),
			gzipped: true,
		}

		report, err := RunRailProbe(st.Context(), fake, stations, RailProbeOptions{
			Window: 6 * time.Second, // 6 / 6 = 1.0 req/s
			Passes: 3,
		})
		if err != nil {
			st.Fatalf("RunRailProbe: %v", err)
		}

		if report.TotalRequests != 18 || report.SuccessCount != 18 || report.ErrorCount != 0 {
			st.Fatalf("expected 18/18/0 requests, got total=%d ok=%d err=%d",
				report.TotalRequests, report.SuccessCount, report.ErrorCount)
		}
		if report.RateLimitViolations != 0 {
			st.Errorf("expected 0 rate limit violations, got %d", report.RateLimitViolations)
		}
		if report.ExpectedArrivalCoveragePct != 100.0 {
			st.Errorf("expected ExpectedArrivalCoveragePct == 100.0, got %.2f", report.ExpectedArrivalCoveragePct)
		}
		if report.ObservedVisitTransitions != 2 {
			st.Errorf("expected ObservedVisitTransitions == 2, got %d", report.ObservedVisitTransitions)
		}
		// RAIL-A disappears at pass 1, station 0: t = base+6s, ETA = base+2s -> lag = 4s.
		// RAIL-B disappears at pass 2, station 1: t = base+13s, ETA = base+10s -> lag = 3s.
		lag := report.DisappearanceLagStats
		if lag.Samples != 2 {
			st.Fatalf("expected DisappearanceLagStats.Samples == 2, got %d", lag.Samples)
		}
		if math.Abs(lag.MinSec-3.0) > 0.01 || math.Abs(lag.MedianSec-3.5) > 0.01 || math.Abs(lag.P90Sec-3.9) > 0.01 {
			st.Errorf("unexpected lag stats: %+v (want min=3.0, median=3.5, p90=3.9)", lag)
		}
		if report.ProjectedMonthlyEgressGB <= 0 || report.ProjectedMonthlyEgressGB >= 2.0 {
			st.Errorf("expected 0 < ProjectedMonthlyEgressGB < 2.0, got %.4f", report.ProjectedMonthlyEgressGB)
		}
		if !report.WithinEgressBudget {
			st.Errorf("expected WithinEgressBudget == true")
		}
		md := report.FormatMarkdown()
		wantWireRow := fmt.Sprintf("| Total Wire / Decoded Bytes | %d / %d |", report.TotalCompressedBytes, report.TotalUncompressedBytes)
		if !strings.Contains(md, wantWireRow) {
			st.Errorf("FormatMarkdown() missing %q:\n%s", wantWireRow, md)
		}
	})
}

func TestRunAlertsAudit_ReturnsSummaryAndFixtures(t *testing.T) {
	t.Parallel()

	feed := &gtfsrt.FeedMessage{
		Header: &gtfsrt.FeedHeader{
			GtfsRealtimeVersion: new("2.0"),
			Timestamp:           proto.Uint64(1774596600),
		},
		Entity: []*gtfsrt.FeedEntity{
			{
				Id: new("alert-1"),
				Alert: &gtfsrt.Alert{
					HeaderText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{
							{Text: new("עיכוב בקו 480 לפרטים 050-1234567"), Language: new("he")},
							{Text: new("تأخير على خط 480"), Language: new("ar")},
							{Text: new(""), Language: new("en")},
						},
					},
					DescriptionText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{
							{Text: new("עבודות תשתית בירושלים"), Language: new("he")},
						},
					},
				},
			},
			{
				Id: new("alert-2"),
				Alert: &gtfsrt.Alert{
					InformedEntity: []*gtfsrt.EntitySelector{
						{RouteId: new("R-1"), StopId: new("S-1")},
					},
					HeaderText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{
							{Text: new("Service delay"), Language: new("en")},
						},
					},
				},
			},
		},
	}

	rawProto, err := proto.Marshal(feed)
	if err != nil {
		t.Fatalf("marshal alerts proto: %v", err)
	}
	gzProto := gzipBytes(t, rawProto)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		if _, writeErr := w.Write(gzProto); writeErr != nil {
			t.Errorf("write gzip proto: %v", writeErr)
		}
	}))
	defer srv.Close()

	client := newTestUpstreamClient(t, srv.URL)
	fetcher, err := alerts.NewFetcher(client, srv.URL, "", "")
	if err != nil {
		t.Fatalf("new alerts fetcher: %v", err)
	}

	report, fixtures, err := RunAlertsAudit(t.Context(), fetcher, 10)
	if err != nil {
		t.Fatalf("RunAlertsAudit: %v", err)
	}

	if !report.GzipSupported || report.ContentEncoding != "gzip" {
		t.Errorf("expected gzip support, got supported=%v encoding=%q", report.GzipSupported, report.ContentEncoding)
	}
	if report.CompressedBytes != int64(len(gzProto)) || report.UncompressedBytes != int64(len(rawProto)) {
		t.Errorf("unexpected bytes: compressed=%d uncompressed=%d", report.CompressedBytes, report.UncompressedBytes)
	}
	if report.Summary.TotalAlerts != 2 || report.Summary.PctTextOnly != 50.0 || report.Summary.PctMissingRouteID != 50.0 {
		t.Errorf("unexpected summary: %+v", report.Summary)
	}
	if len(fixtures) != 2 || fixtures[0].Language != "he" {
		t.Fatalf("expected 2 fixtures starting with Hebrew, got %+v", fixtures)
	}
	if strings.Contains(fixtures[0].HeaderText, "050-1234567") {
		t.Errorf("expected PII phone number scrubbed, got %q", fixtures[0].HeaderText)
	}
	if report.EstimatedDailyTokens <= 0 {
		t.Errorf("expected positive EstimatedDailyTokens, got %d", report.EstimatedDailyTokens)
	}
	if report.EstimatedDailyCostUSD <= 0 {
		t.Errorf("expected positive EstimatedDailyCostUSD, got %.8f", report.EstimatedDailyCostUSD)
	}
	if !report.WithinDailyBudget {
		t.Errorf("expected WithinDailyBudget == true, got cost=%.6f", report.EstimatedDailyCostUSD)
	}
	md := report.FormatMarkdown()
	wantTokenRow := fmt.Sprintf("| Estimated Daily Tokens | %d |", report.EstimatedDailyTokens)
	if !strings.Contains(md, wantTokenRow) {
		t.Errorf("FormatMarkdown() missing %q:\n%s", wantTokenRow, md)
	}
	if report.Summary.TranslationBlockCounts["ar"] != 1 || report.Summary.EmptyTranslationBlockCounts["en"] != 1 {
		t.Errorf("unexpected translation block counts: populated=%+v empty=%+v",
			report.Summary.TranslationBlockCounts, report.Summary.EmptyTranslationBlockCounts)
	}
	for _, wantSub := range []string{
		"### Translation Blocks (Per-Alert Presence)",
		"| `ar` | 1 (50.0%) | 0 |",
		"| `en` | 1 (50.0%) | 1 |",
		"| `he` | 1 (50.0%) | 0 |",
	} {
		if !strings.Contains(md, wantSub) {
			t.Errorf("FormatMarkdown() missing %q:\n%s", wantSub, md)
		}
	}
}

func TestRunGTFSAudit_RecordsSizeETag304AndFallback(t *testing.T) {
	t.Parallel()

	zipData := []byte("PK-synthetic-gtfs-payload-for-streaming-audit")
	sum := sha256.Sum256(zipData)
	wantSHA := hex.EncodeToString(sum[:])
	const wantETag = `"gtfs-v1"`
	const wantLM = "Fri, 27 Mar 2026 05:00:00 GMT"

	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") == wantETag || r.Header.Get("If-Modified-Since") == wantLM {
			w.Header().Set("ETag", wantETag)
			w.Header().Set("Last-Modified", wantLM)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/zip")
		w.Header().Set("ETag", wantETag)
		w.Header().Set("Last-Modified", wantLM)
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(zipData); err != nil {
			t.Errorf("write primary gtfs: %v", err)
		}
	}))
	defer primarySrv.Close()

	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(zipData); err != nil {
			t.Errorf("write fallback gtfs: %v", err)
		}
	}))
	defer fallbackSrv.Close()

	primaryClient := newTestUpstreamClient(t, primarySrv.URL)
	fallbackClient := newTestUpstreamClient(t, fallbackSrv.URL)

	report, err := RunGTFSAudit(t.Context(), GTFSAuditConfig{
		PrimaryURL:  primarySrv.URL,
		FallbackURL: fallbackSrv.URL,
		Attempts:    2,
	}, primaryClient, fallbackClient)
	if err != nil {
		t.Fatalf("RunGTFSAudit: %v", err)
	}

	if len(report.Attempts) != 2 {
		t.Fatalf("expected 2 attempts, got %d", len(report.Attempts))
	}
	for _, att := range report.Attempts {
		if att.StatusCode != http.StatusOK || att.Bytes != int64(len(zipData)) || att.SHA256 != wantSHA {
			t.Errorf("unexpected attempt %+v", att)
		}
		if !att.HasETag || !att.HasLastModified {
			t.Errorf("expected ETag and Last-Modified on attempt %+v", att)
		}
	}
	if !report.ETagPresent || !report.LastModifiedPresent {
		t.Errorf("expected ETagPresent and LastModifiedPresent true")
	}
	if !report.ConditionalCheckAttempted || !report.Conditional304Supported || report.ConditionalStatusCode != http.StatusNotModified {
		t.Errorf("expected conditional 304 support, got attempted=%v supported=%v status=%d err=%q",
			report.ConditionalCheckAttempted, report.Conditional304Supported, report.ConditionalStatusCode, report.ConditionalError)
	}
	if !report.FallbackAttempted || !report.FallbackReachable || report.FallbackStatusCode != http.StatusOK {
		t.Errorf("expected fallback reachable, got attempted=%v reachable=%v status=%d err=%q",
			report.FallbackAttempted, report.FallbackReachable, report.FallbackStatusCode, report.FallbackError)
	}
	if md := report.FormatMarkdown(); strings.TrimSpace(md) == "" {
		t.Errorf("expected non-empty FormatMarkdown()")
	}
}

func TestGenerateSyntheticSIRI_MissingRailShapeAndDSTNoonAnchor(t *testing.T) {
	t.Parallel()

	// Friday before last Sunday of March 2026: 2026-03-27 (Israel spring-forward 23-hour DST day!).
	// Bus trip T-BUS runs 25:00:00 -> 25:30:00 on service_date 2026-03-27 (so active at 2026-03-28 01:15:00+03:00).
	// Rail trip T-RAIL runs 08:00:00 -> 09:00:00 with EMPTY shape_id on service_date 2026-03-27 (active at 2026-03-27 08:30:00+03:00).
	gtfsZip := writeZipFile(t, map[string][]byte{
		"agency.txt": []byte("\xEF\xBB\xBFagency_id,agency_name\n" +
			"3,\"אגד ת\"א\"\n" +
			"2,רכבת ישראל\n"),
		"routes.txt": []byte("\xEF\xBB\xBFroute_id,agency_id,route_short_name,route_long_name,route_type\n" +
			"R-BUS,3,480,\"ת\"א - בי\"ח איכילוב\",3\n" +
			"R-RAIL,2,9001,\"ת\"א - חיפה\",2\n"),
		"calendar.txt": []byte("\xEF\xBB\xBFservice_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
			"SVC-FRI,0,0,0,0,1,0,0,20260301,20260331\n" +
			"SVC-EXC,0,0,0,0,1,0,0,20260301,20260331\n"),
		"calendar_dates.txt": []byte("\xEF\xBB\xBFservice_id,date,exception_type\n" +
			"SVC-EXC,20260327,2\n"),
		"trips.txt": []byte("\xEF\xBB\xBFroute_id,service_id,trip_id,shape_id\n" +
			"R-BUS,SVC-FRI,T-BUS,SH-1\n" +
			"R-RAIL,SVC-FRI,T-RAIL,\n" +
			"R-BUS,SVC-EXC,T-REMOVED,SH-1\n"),
		"stops.txt": []byte("\xEF\xBB\xBFstop_id,stop_code,stop_name,stop_lat,stop_lon\n" +
			"ST-B1,10001,\"בי\"ח איכילוב\",32.0800,34.7900\n" +
			"ST-B2,10002,\"תחנה מרכזית ת\"א\",32.0900,34.8000\n" +
			"ST-R1,37001,\"ת\"א סבידור\",32.0830,34.7980\n" +
			"ST-R2,37002,\"בנימינה\",32.5130,34.9500\n"),
		"stop_times.txt": []byte("\xEF\xBB\xBFtrip_id,arrival_time,departure_time,stop_id,stop_sequence\n" +
			"T-BUS,25:00:00,25:00:00,ST-B1,1\n" +
			"T-BUS,25:30:00,25:30:00,ST-B2,2\n" +
			"T-RAIL,08:00:00,08:00:00,ST-R1,1\n" +
			"T-RAIL,09:00:00,09:00:00,ST-R2,2\n" +
			"T-REMOVED,08:00:00,08:00:00,ST-B1,1\n" +
			"T-REMOVED,09:00:00,09:00:00,ST-B2,2\n"),
		"shapes.txt": []byte("\xEF\xBB\xBFshape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\n" +
			"SH-1,32.0800,34.7900,1\n" +
			"SH-1,32.0900,34.8000,2\n"),
	})

	loc, err := time.LoadLocation("Asia/Jerusalem")
	if err != nil {
		t.Fatalf("load Asia/Jerusalem: %v", err)
	}

	// Case 1: Spring-forward DST day 2026-03-27 08:30:00+03:00 (IDT).
	railTarget := time.Date(2026, time.March, 27, 8, 30, 0, 0, loc)
	railJSON, railSummary, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
		TargetTime: railTarget,
		MaxTrips:   10,
		Seed:       42,
	})
	if err != nil {
		t.Fatalf("GenerateSyntheticSIRI rail DST: %v", err)
	}
	if railSummary.TripsEmitted != 1 || railSummary.StraightLineInterpolated != 1 {
		t.Fatalf("expected 1 straight-line rail trip (T-REMOVED excluded by calendar_dates), got %+v", railSummary)
	}

	railVisits, err := siri.ParseJSONVisits(bytes.NewReader(railJSON))
	if err != nil {
		t.Fatalf("ParseJSONVisits rail: %v", err)
	}
	if len(railVisits) != 1 {
		t.Fatalf("expected 1 rail visit, got %d", len(railVisits))
	}
	rv := railVisits[0]
	if rv.DataFrameRef != "2026-03-27" || rv.DatedVehicleJourneyRef != "T-RAIL" {
		t.Errorf("unexpected rail journey ref: %+v", rv)
	}
	if !rv.HasLocation || rv.Bearing <= 0 {
		t.Errorf("expected valid rail location and bearing, got %+v", rv)
	}
	// Exact UTC epoch check using local_noon(Asia/Jerusalem, 2026-03-27) - 12h + 8h00m = 2026-03-27T05:00:00Z.
	wantRailDep := time.Date(2026, time.March, 27, 5, 0, 0, 0, time.UTC)
	gotRailDep, err := time.Parse(time.RFC3339, rv.OriginAimedDepartureTime)
	if err != nil {
		t.Fatalf("parse OriginAimedDepartureTime %q: %v", rv.OriginAimedDepartureTime, err)
	}
	if !gotRailDep.Equal(wantRailDep) {
		t.Errorf("rail OriginAimedDepartureTime = %s, want %s (no ±1h DST shift)", gotRailDep.UTC(), wantRailDep)
	}
	// Verify midpoint strictly on straight segment between ST-R1 (32.0830, 34.7980) and ST-R2 (32.5130, 34.9500).
	const wantLat, wantLon = (32.0830 + 32.5130) / 2.0, (34.7980 + 34.9500) / 2.0
	if math.Abs(rv.Lat-wantLat) > 1e-5 || math.Abs(rv.Lon-wantLon) > 1e-5 {
		t.Errorf("rail interpolated coords = (%.6f, %.6f), want (%.6f, %.6f)", rv.Lat, rv.Lon, wantLat, wantLon)
	}

	// Case 2: Next calendar day 2026-03-28 01:15:00+03:00 -> must evaluate service_date - 1 day (2026-03-27)
	// and emit T-BUS (25:00:00 - 25:30:00).
	busTarget := time.Date(2026, time.March, 28, 1, 15, 0, 0, loc)
	busJSON, busSummary, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
		TargetTime: busTarget,
		MaxTrips:   10,
		Seed:       42,
	})
	if err != nil {
		t.Fatalf("GenerateSyntheticSIRI post-midnight bus: %v", err)
	}
	if busSummary.TripsEmitted != 1 || busSummary.ShapeInterpolated != 1 || busSummary.PostMidnightTrips != 1 {
		t.Fatalf("expected 1 post-midnight shape-interpolated bus trip, got %+v", busSummary)
	}

	busVisits, err := siri.ParseJSONVisits(bytes.NewReader(busJSON))
	if err != nil {
		t.Fatalf("ParseJSONVisits bus: %v", err)
	}
	if len(busVisits) != 1 {
		t.Fatalf("expected 1 bus visit, got %d", len(busVisits))
	}
	bv := busVisits[0]
	if bv.DataFrameRef != "2026-03-27" || bv.DatedVehicleJourneyRef != "T-BUS" {
		t.Errorf("unexpected bus journey ref: %+v", bv)
	}
	// local_noon(2026-03-27) - 12h = 2026-03-26T21:00:00Z; +25h = 2026-03-27T22:00:00Z (2026-03-28T01:00:00+03:00).
	wantBusDep := time.Date(2026, time.March, 27, 22, 0, 0, 0, time.UTC)
	gotBusDep, err := time.Parse(time.RFC3339, bv.OriginAimedDepartureTime)
	if err != nil {
		t.Fatalf("parse bus OriginAimedDepartureTime %q: %v", bv.OriginAimedDepartureTime, err)
	}
	if !gotBusDep.Equal(wantBusDep) {
		t.Errorf("bus OriginAimedDepartureTime = %s, want %s", gotBusDep.UTC(), wantBusDep)
	}
	if !bv.HasLocation || bv.Bearing <= 0 {
		t.Errorf("expected valid bus location and bearing, got %+v", bv)
	}
	if md := busSummary.FormatMarkdown(); strings.TrimSpace(md) == "" {
		t.Errorf("expected non-empty FormatMarkdown()")
	}
}

type failingRailTransport struct {
	mu           sync.Mutex
	calls        map[string]int
	failAll      bool
	failStopPass map[string]int
	base         time.Time
}

func (f *failingRailTransport) Name() string {
	return "json_get"
}

func (f *failingRailTransport) FetchAllActiveTrips(_ context.Context) (siri.StreamResponse, error) {
	return siri.StreamResponse{}, io.EOF
}

func (f *failingRailTransport) FetchStopMonitoring(_ context.Context, stopCode string) (siri.StreamResponse, error) {
	f.mu.Lock()
	pass := f.calls[stopCode]
	f.calls[stopCode] = pass + 1
	f.mu.Unlock()

	if f.failAll {
		return siri.StreamResponse{}, io.ErrUnexpectedEOF
	}
	if failPass, ok := f.failStopPass[stopCode]; ok && pass == failPass {
		return siri.StreamResponse{}, io.ErrUnexpectedEOF
	}

	var visits []map[string]any
	if stopCode == "37001" && pass == 0 {
		visits = append(visits, map[string]any{
			"MonitoredVehicleJourney": map[string]any{
				"LineRef":     "9001",
				"OperatorRef": "2",
				"FramedVehicleJourneyRef": map[string]any{
					"DataFrameRef":           "2026-03-27",
					"DatedVehicleJourneyRef": "RAIL-SKIP",
				},
				"MonitoredCall": map[string]any{
					"StopPointRef":        stopCode,
					"ExpectedArrivalTime": f.base.Add(2 * time.Second).Format(time.RFC3339),
				},
			},
		})
	}

	doc := map[string]any{
		"Siri": map[string]any{
			"ServiceDelivery": map[string]any{
				"StopMonitoringDelivery": []map[string]any{
					{"MonitoredStopVisit": visits},
				},
			},
		},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return siri.StreamResponse{}, err
	}
	return siri.StreamResponse{
		Body:          io.NopCloser(bytes.NewReader(raw)),
		ContentType:   "application/json",
		StatusCode:    http.StatusOK,
		FetchedAt:     time.Now().UTC(),
		ContentLength: int64(len(raw)),
	}, nil
}

func TestRunRailProbe_AllFailuresNotWithinEgressBudget(t *testing.T) {
	t.Parallel()

	stations := []gtfs.RailStation{
		{StopID: "S1", StopCode: "37001", StopName: "Station 1"},
		{StopID: "S2", StopCode: "37002", StopName: "Station 2"},
	}

	synctest.Test(t, func(st *testing.T) {
		fake := &failingRailTransport{
			calls:   make(map[string]int),
			failAll: true,
			base:    time.Now().UTC(),
		}
		report, err := RunRailProbe(st.Context(), fake, stations, RailProbeOptions{
			Window: 2 * time.Second,
			Passes: 2,
		})
		if err != nil {
			st.Fatalf("RunRailProbe: %v", err)
		}
		if report.SuccessCount != 0 || report.ErrorCount != 4 {
			st.Fatalf("expected 0 successes and 4 errors, got ok=%d err=%d", report.SuccessCount, report.ErrorCount)
		}
		if report.ProjectedMonthlyEgressGB != 0 {
			st.Errorf("expected ProjectedMonthlyEgressGB == 0, got %.4f", report.ProjectedMonthlyEgressGB)
		}
		if report.WithinEgressBudget {
			st.Errorf("expected WithinEgressBudget == false when SuccessCount == 0")
		}
	})
}

func TestRunRailProbe_FailedMiddlePassDoesNotSkewDisappearanceLag(t *testing.T) {
	t.Parallel()

	stations := []gtfs.RailStation{
		{StopID: "S1", StopCode: "37001", StopName: "Station 1"},
		{StopID: "S2", StopCode: "37002", StopName: "Station 2"},
	}

	synctest.Test(t, func(st *testing.T) {
		fake := &failingRailTransport{
			calls:        make(map[string]int),
			failStopPass: map[string]int{"37001": 1},
			base:         time.Now().UTC(),
		}
		report, err := RunRailProbe(st.Context(), fake, stations, RailProbeOptions{
			Window: 2 * time.Second,
			Passes: 3,
		})
		if err != nil {
			st.Fatalf("RunRailProbe: %v", err)
		}
		if report.SuccessCount != 5 || report.ErrorCount != 1 {
			st.Fatalf("expected 5 successes and 1 error, got ok=%d err=%d", report.SuccessCount, report.ErrorCount)
		}
		if report.ObservedVisitTransitions != 0 {
			st.Errorf("expected ObservedVisitTransitions == 0 after failed middle pass, got %d", report.ObservedVisitTransitions)
		}
		if report.DisappearanceLagStats.Samples != 0 {
			st.Errorf("expected DisappearanceLagStats.Samples == 0 after failed middle pass, got %+v", report.DisappearanceLagStats)
		}
	})
}

func TestGenerateSyntheticSIRI_SkipsInactiveStopTimes(t *testing.T) {
	t.Parallel()

	gtfsZip := writeZipFile(t, map[string][]byte{
		"routes.txt": []byte("route_id,agency_id,route_type\nR1,3,3\n"),
		"calendar.txt": []byte("service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
			"SVC-ACTIVE,0,0,0,0,1,0,0,20260301,20260331\n" +
			"SVC-INACTIVE,0,0,0,0,0,1,0,20260301,20260331\n"),
		"calendar_dates.txt": []byte("service_id,date,exception_type\n" +
			"SVC-EXCLUDED,20260327,2\n"),
		"trips.txt": []byte("route_id,service_id,trip_id,shape_id\n" +
			"R1,SVC-ACTIVE,T-ACTIVE,\n" +
			"R1,SVC-INACTIVE,T-INACTIVE,\n" +
			"R1,SVC-EXCLUDED,T-EXCLUDED,\n"),
		"stops.txt": []byte("stop_id,stop_code,stop_name,stop_lat,stop_lon\n" +
			"S1,1,A,32.0800,34.7900\n" +
			"S2,2,B,32.0900,34.8000\n"),
		// Inactive and excluded trips intentionally carry unparseable times to prove
		// stop_times.txt skips rows for inactive trips before parsing/allocating.
		"stop_times.txt": []byte("trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" +
			"T-ACTIVE,08:00:00,08:00:00,S1,1\n" +
			"T-ACTIVE,09:00:00,09:00:00,S2,2\n" +
			"T-INACTIVE,99:99:99,99:99:99,S1,1\n" +
			"T-EXCLUDED,BAD:TIME,BAD:TIME,S1,1\n"),
	})

	loc, err := time.LoadLocation("Asia/Jerusalem")
	if err != nil {
		t.Fatalf("load Asia/Jerusalem: %v", err)
	}
	target := time.Date(2026, time.March, 27, 8, 30, 0, 0, loc) // Friday; Saturday (SVC-INACTIVE) is not active on Thu/Fri.

	raw, summary, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
		TargetTime: target,
		MaxTrips:   10,
		Seed:       7,
	})
	if err != nil {
		t.Fatalf("GenerateSyntheticSIRI: %v", err)
	}
	if summary.TripsEmitted != 1 {
		t.Fatalf("expected 1 emitted trip, got %+v", summary)
	}
	visits, err := siri.ParseJSONVisits(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ParseJSONVisits: %v", err)
	}
	if len(visits) != 1 || visits[0].DatedVehicleJourneyRef != "T-ACTIVE" {
		t.Errorf("expected T-ACTIVE only, got %+v", visits)
	}
}

func TestRunRailProbe_DeduplicatesStationsByStopCode(t *testing.T) {
	t.Parallel()

	// 4 entries resolving to 2 unique codes ("37001" and "37002") over a 2s window:
	// without deduplication, 4/2 = 2.0 req/s would fail the 1.2 req/s cap.
	stations := []gtfs.RailStation{
		{StopID: "PLAT-1", StopCode: "37001", StopName: "Station 1 Platform 1"},
		{StopID: "PLAT-2", StopCode: " 37001 ", StopName: "Station 1 Platform 2"},
		{StopID: "37002", StopCode: "", StopName: "Station 2 Fallback StopID"},
		{StopID: "PLAT-3", StopCode: "37002", StopName: "Station 2 Platform 3"},
	}

	synctest.Test(t, func(st *testing.T) {
		fake := &fakeRailTransport{
			calls: make(map[string]int),
			base:  time.Now().UTC(),
		}

		report, err := RunRailProbe(st.Context(), fake, stations, RailProbeOptions{
			Window: 2 * time.Second,
			Passes: 2,
		})
		if err != nil {
			st.Fatalf("RunRailProbe: %v", err)
		}
		if report.StationsProbed != 2 {
			st.Fatalf("StationsProbed = %d, want 2", report.StationsProbed)
		}
		if report.TotalRequests != 4 || report.SuccessCount != 4 || report.ErrorCount != 0 {
			st.Fatalf("requests = total:%d ok:%d err:%d, want 4/4/0", report.TotalRequests, report.SuccessCount, report.ErrorCount)
		}
		if fake.calls["37001"] != 2 || fake.calls["37002"] != 2 {
			st.Fatalf("per-stop call counts = %+v, want 37001:2 37002:2", fake.calls)
		}
	})
}

type midnightRailTransport struct {
	mu    sync.Mutex
	calls int
	base  time.Time
}

func (m *midnightRailTransport) Name() string {
	return "json_get"
}

func (m *midnightRailTransport) FetchAllActiveTrips(_ context.Context) (siri.StreamResponse, error) {
	return siri.StreamResponse{}, io.EOF
}

func (m *midnightRailTransport) FetchStopMonitoring(_ context.Context, stopCode string) (siri.StreamResponse, error) {
	m.mu.Lock()
	pass := m.calls
	m.calls++
	m.mu.Unlock()

	dataFrame := "2026-03-27"
	if pass > 0 {
		dataFrame = "2026-03-28"
	}
	doc := map[string]any{
		"Siri": map[string]any{
			"ServiceDelivery": map[string]any{
				"StopMonitoringDelivery": []map[string]any{
					{
						"MonitoredStopVisit": []map[string]any{
							{
								"MonitoredVehicleJourney": map[string]any{
									"LineRef":     "9001",
									"OperatorRef": "2",
									"FramedVehicleJourneyRef": map[string]any{
										"DataFrameRef":           dataFrame,
										"DatedVehicleJourneyRef": "RAIL-MIDNIGHT",
									},
									"MonitoredCall": map[string]any{
										"StopPointRef":        stopCode,
										"ExpectedArrivalTime": m.base.Format(time.RFC3339),
									},
								},
							},
						},
					},
				},
			},
		},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return siri.StreamResponse{}, err
	}
	return siri.StreamResponse{
		Body:          io.NopCloser(bytes.NewReader(raw)),
		ContentType:   "application/json",
		StatusCode:    http.StatusOK,
		FetchedAt:     time.Now().UTC(),
		ContentLength: int64(len(raw)),
	}, nil
}

func TestRunRailProbe_VisitKeyIncludesDataFrameRef(t *testing.T) {
	t.Parallel()

	stations := []gtfs.RailStation{
		{StopID: "S1", StopCode: "37001", StopName: "Station 1"},
	}

	synctest.Test(t, func(st *testing.T) {
		fake := &midnightRailTransport{base: time.Now().UTC()}
		report, err := RunRailProbe(st.Context(), fake, stations, RailProbeOptions{
			Window: 2 * time.Second,
			Passes: 2,
		})
		if err != nil {
			st.Fatalf("RunRailProbe: %v", err)
		}
		if report.ObservedVisitTransitions != 1 {
			st.Fatalf("ObservedVisitTransitions = %d, want 1 across DataFrameRef midnight rollover", report.ObservedVisitTransitions)
		}
		if report.DisappearanceLagStats.Samples != 1 {
			st.Fatalf("DisappearanceLagStats.Samples = %d, want 1", report.DisappearanceLagStats.Samples)
		}
	})
}

func TestInspectSOAPAllActiveTrips_ExtractsSOAP12ReasonText(t *testing.T) {
	t.Parallel()

	const soap12Fault = `<?xml version="1.0" encoding="UTF-8"?>
<env:Envelope xmlns:env="http://www.w3.org/2003/05/soap-envelope">
  <env:Body>
    <env:Fault>
      <env:Code><env:Value>env:Sender</env:Value></env:Code>
      <env:Reason>
        <env:Text xml:lang="en">AllActiveTrips not supported in SOAP 1.2</env:Text>
        <env:Text xml:lang="he">לא נתמך</env:Text>
      </env:Reason>
    </env:Fault>
  </env:Body>
</env:Envelope>`

	supported, errMsg := inspectSOAPAllActiveTrips(strings.NewReader(soap12Fault), nil)
	if supported {
		t.Fatal("expected supported == false for SOAP 1.2 Fault")
	}
	if !strings.Contains(errMsg, "env:Sender") || !strings.Contains(errMsg, "AllActiveTrips not supported in SOAP 1.2") {
		t.Fatalf("errMsg = %q, want env:Sender and AllActiveTrips not supported in SOAP 1.2", errMsg)
	}
	if strings.Contains(errMsg, "לא נתמך") {
		t.Fatalf("errMsg = %q, should pick first non-empty Reason Text", errMsg)
	}
}

func TestInspectSOAPAllActiveTrips_EmptyFaultReturnsFaultMessage(t *testing.T) {
	t.Parallel()

	const emptyFault = `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultcode>soap:Server</faultcode>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>`

	supported, errMsg := inspectSOAPAllActiveTrips(strings.NewReader(emptyFault), nil)
	if supported {
		t.Fatal("expected supported == false for empty SOAP Fault")
	}
	if strings.TrimSpace(errMsg) == "" {
		t.Fatal("expected non-empty error message for empty SOAP Fault")
	}
}

func TestTruncateSafe_PreservesUTF8Boundaries(t *testing.T) {
	t.Parallel()

	const hebrew = "תקלה זמנית בשירות האוטובוסים"
	// Slice at an odd byte length inside 2-byte UTF-8 Hebrew runes.
	got := truncateSafe(hebrew, 7)
	if !utf8.ValidString(got) {
		t.Fatalf("truncateSafe produced invalid UTF-8: %q", got)
	}
	if len(got) > 7 {
		t.Fatalf("len(truncateSafe) = %d, want <= 7", len(got))
	}
	const wantPrefix = "תקל" // 3 * 2 bytes = 6 bytes; 4th rune starts at byte 6 and ends at byte 8.
	if got != wantPrefix {
		t.Fatalf("truncateSafe(%q, 7) = %q, want %q", hebrew, got, wantPrefix)
	}

	const multiLine = "Fault line 1\r\n\tline   2\nline 3"
	gotSingle := truncateSafe(multiLine, 256)
	if gotSingle != "Fault line 1 line 2 line 3" {
		t.Fatalf("truncateSafe(multiLine) = %q, want single-line collapsed text", gotSingle)
	}
}

func TestRunWireAudit_JSONErrorConditionNullIslandAndEmptyWarning(t *testing.T) {
	t.Parallel()

	t.Run("JSON ErrorCondition fails JSONGetOK", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":{"Status":false,"ErrorCondition":{"Description":"Invalid Key"}}}}}`)); err != nil {
				t.Errorf("write error json: %v", err)
			}
		}))
		defer srv.Close()

		tr, err := siri.NewJSONGetTransport(newTestUpstreamClient(t, srv.URL), srv.URL, "k")
		if err != nil {
			t.Fatalf("NewJSONGetTransport: %v", err)
		}
		report, err := RunWireAudit(t.Context(), WireAuditOptions{JSONTransport: tr})
		if err != nil {
			t.Fatalf("RunWireAudit: %v", err)
		}
		if report.JSONGetOK {
			t.Fatal("expected JSONGetOK == false on SIRI ErrorCondition")
		}
		if !strings.Contains(report.JSONError, "Invalid Key") {
			t.Errorf("JSONError = %q, want Invalid Key", report.JSONError)
		}
	})

	t.Run("null-island and out-of-range excluded from VehicleLocationPct and empty snapshot warns", func(t *testing.T) {
		t.Parallel()
		var empty bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if empty {
				if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"Status":true,"StopMonitoringDelivery":[]}}}`)); err != nil {
					t.Errorf("write empty json: %v", err)
				}
				return
			}
			if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":[{"MonitoredStopVisit":[
				{"MonitoredVehicleJourney":{"VehicleLocation":{"Latitude":"32.08","Longitude":"34.78"}}},
				{"MonitoredVehicleJourney":{"VehicleLocation":{"Latitude":"0","Longitude":"0"}}},
				{"MonitoredVehicleJourney":{"VehicleLocation":{"Latitude":"95.0","Longitude":"34.78"}}},
				{"MonitoredVehicleJourney":{"VehicleLocation":{"Latitude":"32.08","Longitude":"190.0"}}}
			]}]}}}`)); err != nil {
				t.Errorf("write coords json: %v", err)
			}
		}))
		defer srv.Close()

		tr, err := siri.NewJSONGetTransport(newTestUpstreamClient(t, srv.URL), srv.URL, "k")
		if err != nil {
			t.Fatalf("NewJSONGetTransport: %v", err)
		}
		report, err := RunWireAudit(t.Context(), WireAuditOptions{JSONTransport: tr})
		if err != nil {
			t.Fatalf("RunWireAudit: %v", err)
		}
		if !report.JSONGetOK || report.TotalVisits != 4 || report.FieldPresence.VehicleLocationPct != 25.0 {
			t.Fatalf("unexpected report: ok=%v total=%d locPct=%.1f", report.JSONGetOK, report.TotalVisits, report.FieldPresence.VehicleLocationPct)
		}

		empty = true
		emptyReport, err := RunWireAudit(t.Context(), WireAuditOptions{JSONTransport: tr})
		if err != nil {
			t.Fatalf("RunWireAudit(empty): %v", err)
		}
		if !emptyReport.JSONGetOK || emptyReport.TotalVisits != 0 || len(emptyReport.Warnings) == 0 {
			t.Fatalf("expected JSONGetOK=true and off-hours warning on 0-visit snapshot, got %+v", emptyReport)
		}
	})

	t.Run("inspectSOAPAllActiveTrips accepts MOT GetStopMonitoringServiceResponse and rejects unknown XML", func(t *testing.T) {
		t.Parallel()
		motXML := `<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/"><S:Body><ns2:GetStopMonitoringServiceResponse xmlns:ns2="http://new.webservice.namespace"><Answer><StopMonitoringDelivery><Status>true</Status><MonitoredStopVisit/></StopMonitoringDelivery></Answer></ns2:GetStopMonitoringServiceResponse></S:Body></S:Envelope>`
		if ok, msg := inspectSOAPAllActiveTrips(strings.NewReader(motXML), nil); !ok || msg != "" {
			t.Fatalf("inspectSOAPAllActiveTrips(MOT) = (%v, %q), want (true, \"\")", ok, msg)
		}
		unknownXML := `<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/"><S:Body><Other><MonitoredStopVisit/></Other></S:Body></S:Envelope>`
		if ok, _ := inspectSOAPAllActiveTrips(strings.NewReader(unknownXML), nil); ok {
			t.Fatal("expected inspectSOAPAllActiveTrips to reject unrecognized response element")
		}
	})
}

func TestClassifyIsraelMode_RealMOTAgenciesAndTokenBoundaries(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		routeType string
		agencyID  string
		agency    string
		longName  string
		shortName string
		desc      string
		want      string
	}{
		{name: "rail by agency id", routeType: "3", agencyID: "2", agency: "", want: modeIsraelRailways},
		{name: "cfir by agency id", routeType: "0", agencyID: "21", agency: "", want: modeCfir},
		{name: "dankal by agency id", routeType: "0", agencyID: "22", agency: "", want: modeDankal},
		{name: "dankal by standalone NTA token", routeType: "0", agencyID: "99", agency: "NTA - Tel Aviv", want: modeDankal},
		{name: "dankal by Hebrew gershayim NTA", routeType: "0", agencyID: "99", agency: "נת\u05f4ע - נתיבי תחבורה עירוניים", want: modeDankal},
		{name: "Central does not false-positive as NTA", routeType: "3", agencyID: "99", agency: "Central Bus Lines", want: modeBuses},
		{name: "Continental does not false-positive as NTA", routeType: "3", agencyID: "99", agency: "Continental Transit", want: modeBuses},
		{name: "Rental does not false-positive as NTA", routeType: "3", agencyID: "99", agency: "Rental Shuttle", want: modeBuses},
		{name: "Superbus Haifa Metronit line 5א", routeType: "3", agencyID: "16", agency: "סופרבוס", shortName: "5א", longName: "קריית אתא - חוף הכרמל חיפה", want: modeMetronit},
		{name: "Superbus Haifa Metronit hub line 1", routeType: "3", agencyID: "16", agency: "סופרבוס", shortName: "1", longName: "מרכזית המפרץ - בת גלים", want: modeMetronit},
		{name: "Superbus Tiberias Kiryat Shmuel line 1 stays bus", routeType: "3", agencyID: "16", agency: "סופרבוס", shortName: "1", longName: "טבריה מרכז - קריית שמואל", want: modeBuses},
		{name: "Superbus non-Haifa line 1 stays bus", routeType: "3", agencyID: "16", agency: "סופרבוס", shortName: "1", longName: "טבריה מרכז - טבריה עילית", want: modeBuses},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := classifyIsraelMode(tc.routeType, tc.agencyID, tc.agency, tc.longName, tc.shortName, tc.desc); got != tc.want {
				t.Errorf("classifyIsraelMode() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRunCoverageAudit_EmptySnapshotWarnsAndComputesPercentages(t *testing.T) {
	t.Parallel()

	gtfsZip := writeZipFile(t, map[string][]byte{
		"agency.txt": []byte("agency_id,agency_name\n3,אגד\n"),
		"routes.txt": []byte("route_id,agency_id,route_short_name,route_long_name,route_type\nR1,3,480,ת\"א-י-ם,3\n"),
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"Status":true,"StopMonitoringDelivery":[]}}}`)); err != nil {
			t.Errorf("write empty coverage json: %v", err)
		}
	}))
	defer srv.Close()

	tr, err := siri.NewJSONGetTransport(newTestUpstreamClient(t, srv.URL), srv.URL, "k")
	if err != nil {
		t.Fatalf("NewJSONGetTransport: %v", err)
	}
	report, err := RunCoverageAudit(t.Context(), tr, gtfsZip)
	if err != nil {
		t.Fatalf("RunCoverageAudit: %v", err)
	}
	if report.TotalVisits != 0 || len(report.Warnings) == 0 {
		t.Fatalf("expected off-hours warning for 0-visit coverage snapshot, got %+v", report)
	}
}

func TestGenerateSyntheticSIRI_DwellShapeDistCoincidentBearingAndSpringEve(t *testing.T) {
	t.Parallel()

	loc, err := time.LoadLocation("Asia/Jerusalem")
	if err != nil {
		t.Fatalf("load Asia/Jerusalem: %v", err)
	}

	// Build a GTFS zip exercising:
	// - Unused shape SH-UNUSED with invalid rows (must be skipped)
	// - Unused stop ST-NODE with blank stop_lat/stop_lon (location_type=3, must be skipped)
	// - Trip T-DWELL: dwells at ST-2 from 08:10:00 to 08:15:00
	// - Trip T-SHDIST: shapes.txt omits shape_dist_traveled while stop_times.txt has meters;
	//   segment 1 (0..1000m in 60s = 60 km/h) vs segment 2 (1000..2000m in 300s = 12 km/h);
	//   also includes coincident shape points to verify bearing scan.
	// - Trip T-SPRING-EVE: scheduled 00:15:00..00:45:00 on Friday 2026-03-27 (spring-forward day),
	//   active at Thursday 2026-03-26T23:30:00+02:00 because noon(2026-03-27)-12h = 2026-03-26T23:00+02:00!
	gtfsZip := writeZipFile(t, map[string][]byte{
		"routes.txt": []byte("route_id,agency_id,route_type\nR1,3,3\n"),
		"calendar.txt": []byte("service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
			"SVC-FRI,0,0,0,0,1,0,0,20260301,20260331\n"),
		"trips.txt": []byte("route_id,service_id,trip_id,shape_id\n" +
			"R1,SVC-FRI,T-DWELL,\n" +
			"R1,SVC-FRI,T-SHDIST,SH-NODIST\n" +
			"R1,SVC-FRI,T-SPRING-EVE,\n"),
		"stops.txt": []byte("stop_id,stop_code,stop_name,stop_lat,stop_lon\n" +
			"ST-NODE,9999,Node Without Coords,,\n" +
			"ST-1,1001,Stop 1,32.0000,34.8000\n" +
			"ST-2,1002,Stop 2,32.0090,34.8000\n" +
			"ST-3,1003,Stop 3,32.0180,34.8000\n"),
		"stop_times.txt": []byte("trip_id,arrival_time,departure_time,stop_id,stop_sequence,shape_dist_traveled\n" +
			"T-DWELL,08:00:00,08:00:00,ST-1,1,0\n" +
			"T-DWELL,08:10:00,08:15:00,ST-2,2,1000\n" +
			"T-DWELL,08:25:00,08:25:00,ST-3,3,2000\n" +
			"T-SHDIST,08:00:00,08:00:00,ST-1,1,0\n" +
			"T-SHDIST,08:01:00,08:01:00,ST-2,2,1000\n" +
			"T-SHDIST,08:06:00,08:06:00,ST-3,3,2000\n" +
			"T-SPRING-EVE,00:15:00,00:15:00,ST-1,1,\n" +
			"T-SPRING-EVE,00:45:00,00:45:00,ST-2,2,\n"),
		"shapes.txt": []byte("shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\n" +
			"SH-UNUSED,BADLAT,BADLON,BADSEQ\n" +
			"SH-NODIST,32.0000,34.8000,1\n" +
			"SH-NODIST,32.0045,34.8050,2\n" +
			"SH-NODIST,32.0045,34.8050,3\n" +
			"SH-NODIST,32.0090,34.8100,4\n" +
			"SH-NODIST,32.0180,34.8200,5\n"),
	})

	// 1. Dwell test at 08:12:00 (dwelling at ST-2).
	dwellRaw, _, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
		TargetTime: time.Date(2026, time.March, 27, 8, 12, 0, 0, loc),
		MaxTrips:   10,
		Seed:       1,
	})
	if err != nil {
		t.Fatalf("GenerateSyntheticSIRI(dwell): %v", err)
	}
	dwellVisits, err := siri.ParseJSONVisits(bytes.NewReader(dwellRaw))
	if err != nil {
		t.Fatalf("ParseJSONVisits(dwell): %v", err)
	}
	if len(dwellVisits) != 1 || dwellVisits[0].DatedVehicleJourneyRef != "T-DWELL" {
		t.Fatalf("expected T-DWELL only, got %+v", dwellVisits)
	}
	dv := dwellVisits[0]
	if math.Abs(dv.Lat-32.0090) > 1e-5 || math.Abs(dv.Lon-34.8000) > 1e-5 {
		t.Errorf("dwell coords = (%.6f, %.6f), want exact stop ST-2 (32.0090, 34.8000)", dv.Lat, dv.Lon)
	}
	if dv.Velocity != 0 {
		t.Errorf("dwell velocity = %.1f, want 0", dv.Velocity)
	}

	// 2. Shape interpolation with stop_times shape_dist_traveled + coincident points at 08:00:30.
	// Segment 1 is 0..1000m in 60s (~60 km/h) whereas trip average is 2000m in 360s (~20 km/h).
	shRaw, _, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
		TargetTime: time.Date(2026, time.March, 27, 8, 0, 30, 0, loc),
		MaxTrips:   10,
		Seed:       1,
	})
	if err != nil {
		t.Fatalf("GenerateSyntheticSIRI(shape): %v", err)
	}
	shVisits, err := siri.ParseJSONVisits(bytes.NewReader(shRaw))
	if err != nil {
		t.Fatalf("ParseJSONVisits(shape): %v", err)
	}
	var shVisit *siri.Visit
	for i := range shVisits {
		if shVisits[i].DatedVehicleJourneyRef == "T-SHDIST" {
			shVisit = &shVisits[i]
		}
	}
	if shVisit == nil {
		t.Fatalf("expected T-SHDIST in visits: %+v", shVisits)
	}
	// Bearing must follow northeast (~40°), NOT fake 0° from coincident points (seq 2 == seq 3).
	if shVisit.Bearing < 30 || shVisit.Bearing > 55 {
		t.Errorf("coincident-point shape bearing = %.1f, want ~42 deg", shVisit.Bearing)
	}
	// Segment velocity (~60 km/h) must be clearly higher than trip average (~20-27 km/h).
	if shVisit.Velocity < 50 {
		t.Errorf("segment velocity = %.1f km/h, want >= 50 km/h (active segment speed, not trip average)", shVisit.Velocity)
	}

	// 3. Spring-forward DST eve: 2026-03-26 23:30+02:00 must emit T-SPRING-EVE from service_date 2026-03-27.
	eveRaw, eveSummary, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
		TargetTime: time.Date(2026, time.March, 26, 23, 30, 0, 0, loc),
		MaxTrips:   10,
		Seed:       1,
	})
	if err != nil {
		t.Fatalf("GenerateSyntheticSIRI(spring-eve): %v", err)
	}
	if len(eveSummary.ActiveServiceDates) != 3 {
		t.Fatalf("ActiveServiceDates = %v, want 3 dates on >=23:00 target", eveSummary.ActiveServiceDates)
	}
	eveVisits, err := siri.ParseJSONVisits(bytes.NewReader(eveRaw))
	if err != nil {
		t.Fatalf("ParseJSONVisits(spring-eve): %v", err)
	}
	if len(eveVisits) != 1 || eveVisits[0].DatedVehicleJourneyRef != "T-SPRING-EVE" || eveVisits[0].DataFrameRef != "2026-03-27" {
		t.Fatalf("expected T-SPRING-EVE on 2026-03-27, got %+v", eveVisits)
	}

	// 4. Antipodal haversine must not return NaN.
	if d := haversineMeters(0, 0, 0, 180); math.IsNaN(d) || d <= 0 {
		t.Errorf("haversineMeters(antipodal) = %v, want finite positive distance", d)
	}

	// 5. Monotonic shapes.txt shape_dist_traveled interpolates directly on pts[i].dist.
	pts := []synthShapePoint{
		{lat: 32.0000, lon: 34.8000, seq: 1, cumDist: 0, dist: 0, hasDist: true},
		{lat: 32.0100, lon: 34.8000, seq: 2, cumDist: haversineMeters(32.0000, 34.8000, 32.0100, 34.8000), dist: 100, hasDist: true},
		{lat: 32.0100, lon: 34.8100, seq: 3, cumDist: haversineMeters(32.0000, 34.8000, 32.0100, 34.8000) + haversineMeters(32.0100, 34.8000, 32.0100, 34.8100), dist: 1000, hasDist: true},
	}
	prevST := synthStopTime{departure: 8 * time.Hour, shapeDist: 0, hasDist: true}
	nextST := synthStopTime{arrival: 8*time.Hour + 2*time.Minute, shapeDist: 100, hasDist: true}
	lastST := synthStopTime{arrival: 8*time.Hour + 20*time.Minute, shapeDist: 1000, hasDist: true}
	lat, lon, brg, vel := interpolateAlongShape(pts, prevST, prevST, nextST, lastST, 8*time.Hour+time.Minute, 8*time.Hour, 8*time.Hour+20*time.Minute, 0)
	if math.Abs(lat-32.0050) > 1e-5 || math.Abs(lon-34.8000) > 1e-5 {
		t.Errorf("monotonic shape_dist coords = (%.6f, %.6f), want (32.0050, 34.8000)", lat, lon)
	}
	if brg > 1.0 && brg < 359.0 {
		t.Errorf("bearing = %.1f, want due north (~0)", brg)
	}
	if vel < 30 || vel > 40 {
		t.Errorf("segment velocity = %.1f km/h, want ~33.4 km/h", vel)
	}
}

type edgeRailTransport struct {
	mu    sync.Mutex
	calls map[string]int
	base  time.Time
}

func (e *edgeRailTransport) Name() string { return "json_get" }

func (e *edgeRailTransport) FetchAllActiveTrips(_ context.Context) (siri.StreamResponse, error) {
	return siri.StreamResponse{}, io.EOF
}

func (e *edgeRailTransport) FetchStopMonitoring(_ context.Context, stopCode string) (siri.StreamResponse, error) {
	e.mu.Lock()
	pass := e.calls[stopCode]
	e.calls[stopCode] = pass + 1
	e.mu.Unlock()

	if stopCode == "37002" && pass == 0 {
		return siri.StreamResponse{}, &siri.HTTPStatusError{Transport: "json_get", StatusCode: http.StatusTooManyRequests}
	}
	if stopCode == "37002" && pass == 1 {
		// Return huge invalid JSON body so failed partial wire bytes would skew AvgBytesPerRequest if not excluded.
		badBody := strings.Repeat("x", 10000) + "429"
		return siri.StreamResponse{
			Body:        io.NopCloser(strings.NewReader(badBody)),
			ContentType: "application/json",
			StatusCode:  http.StatusOK,
			FetchedAt:   time.Now().UTC(),
		}, nil
	}

	var visits []map[string]any
	if stopCode == "37001" && pass == 0 {
		visits = []map[string]any{
			{
				// Origin terminal: only ExpectedDepartureTime, disappears AFTER ETA (+3s lag).
				"MonitoredVehicleJourney": map[string]any{
					"LineRef":     "9001",
					"OperatorRef": "2",
					"FramedVehicleJourneyRef": map[string]any{
						"DataFrameRef":           "2026-03-27",
						"DatedVehicleJourneyRef": "ORIGIN-DEP",
					},
					"MonitoredCall": map[string]any{
						"StopPointRef":          stopCode,
						"ExpectedDepartureTime": e.base.Add(1 * time.Second).Format(time.RFC3339),
					},
				},
			},
			{
				// Early cancellation: ETA is far in future (base+60s), disappears on pass 1 (lag < 0).
				"MonitoredVehicleJourney": map[string]any{
					"LineRef":     "9002",
					"OperatorRef": "2",
					"FramedVehicleJourneyRef": map[string]any{
						"DataFrameRef":           "2026-03-27",
						"DatedVehicleJourneyRef": "EARLY-CANCEL",
					},
					"MonitoredCall": map[string]any{
						"StopPointRef":        stopCode,
						"ExpectedArrivalTime": e.base.Add(60 * time.Second).Format(time.RFC3339),
					},
				},
			},
		}
	}

	raw, err := json.Marshal(map[string]any{
		"Siri": map[string]any{
			"ServiceDelivery": map[string]any{
				"StopMonitoringDelivery": []map[string]any{{"MonitoredStopVisit": visits}},
			},
		},
	})
	if err != nil {
		return siri.StreamResponse{}, err
	}
	return siri.StreamResponse{
		Body:          io.NopCloser(bytes.NewReader(raw)),
		ContentType:   "application/json",
		StatusCode:    http.StatusOK,
		FetchedAt:     time.Now().UTC(),
		ContentLength: int64(len(raw)),
	}, nil
}

func TestRunRailProbe_OriginDepartureEarlyCancelTyped429AndEgressAccounting(t *testing.T) {
	t.Parallel()

	stations := []gtfs.RailStation{
		{StopID: "S1", StopCode: "37001"},
		{StopID: "S2", StopCode: "37002"},
	}

	synctest.Test(t, func(st *testing.T) {
		fake := &edgeRailTransport{
			calls: make(map[string]int),
			base:  time.Now().UTC(),
		}
		report, err := RunRailProbe(st.Context(), fake, stations, RailProbeOptions{
			Window: 4 * time.Second,
			Passes: 2,
		})
		if err != nil {
			st.Fatalf("RunRailProbe: %v", err)
		}
		// 2 successes on 37001, 2 failures on 37002 (one typed 429, one malformed JSON mentioning "429").
		if report.SuccessCount != 2 || report.ErrorCount != 2 || report.RateLimitCount != 1 {
			st.Fatalf("counts ok=%d err=%d 429=%d, want 2/2/1", report.SuccessCount, report.ErrorCount, report.RateLimitCount)
		}
		if report.ExpectedArrivalCoveragePct != 100.0 {
			t.Errorf("ExpectedArrivalCoveragePct = %.1f, want 100.0 (origin ExpectedDepartureTime included)", report.ExpectedArrivalCoveragePct)
		}
		if report.DisappearanceLagStats.Samples != 1 || report.DisappearanceLagStats.EarlyDisappearances != 1 {
			st.Fatalf("lag stats = %+v, want Samples=1 EarlyDisappearances=1", report.DisappearanceLagStats)
		}
		if report.DisappearanceLagStats.MinSec < 0 {
			st.Errorf("MinSec = %.2f, early disappearance must not pollute lag percentiles", report.DisappearanceLagStats.MinSec)
		}
		// Failed 10,000-byte malformed response must NOT inflate AvgBytesPerRequest.
		if report.AvgBytesPerRequest > 1000 {
			st.Errorf("AvgBytesPerRequest = %.1f, failed partial bytes leaked into average", report.AvgBytesPerRequest)
		}
	})
}

func TestRunAlertsAudit_UsesDeduplicatedUniqueMissingRouteID(t *testing.T) {
	t.Parallel()

	dupFeed := &gtfsrt.FeedMessage{
		Header: &gtfsrt.FeedHeader{GtfsRealtimeVersion: new("2.0")},
		Entity: []*gtfsrt.FeedEntity{
			{
				Id: new("a1"),
				Alert: &gtfsrt.Alert{
					HeaderText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{{Text: new("הודעה חוזרת"), Language: new("he")}},
					},
				},
			},
			{
				Id: new("a2"),
				Alert: &gtfsrt.Alert{
					HeaderText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{{Text: new("הודעה חוזרת"), Language: new("he")}},
					},
				},
			},
		},
	}
	raw, err := proto.Marshal(dupFeed)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-protobuf")
		if _, writeErr := w.Write(raw); writeErr != nil {
			t.Errorf("write alerts proto: %v", writeErr)
		}
	}))
	defer srv.Close()

	fetcher, err := alerts.NewFetcher(newTestUpstreamClient(t, srv.URL), srv.URL, "", "")
	if err != nil {
		t.Fatalf("NewFetcher: %v", err)
	}
	report, _, err := RunAlertsAudit(t.Context(), fetcher, 10)
	if err != nil {
		t.Fatalf("RunAlertsAudit: %v", err)
	}
	if report.Summary.MissingRouteID != 2 || report.Summary.UniqueMissingRouteID != 1 {
		t.Fatalf("summary = %+v, want MissingRouteID=2 UniqueMissingRouteID=1", report.Summary)
	}
	if report.EstimatedDailyLLMParseCalls != 1*assumedDailyAlertTurnover {
		t.Errorf("EstimatedDailyLLMParseCalls = %d, want %d (deduplicated)", report.EstimatedDailyLLMParseCalls, assumedDailyAlertTurnover)
	}
}

func TestRunGTFSAudit_FallbackHead403FallsBackToRangedGET(t *testing.T) {
	t.Parallel()

	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if _, writeErr := w.Write([]byte("zip-body")); writeErr != nil {
			t.Errorf("write primary zip: %v", writeErr)
		}
	}))
	defer primarySrv.Close()

	var sawRange string
	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		sawRange = r.Header.Get("Range")
		w.WriteHeader(http.StatusPartialContent)
		if _, writeErr := w.Write([]byte("PK\x03\x04partial")); writeErr != nil {
			t.Errorf("write fallback partial: %v", writeErr)
		}
	}))
	defer fallbackSrv.Close()

	report, err := RunGTFSAudit(t.Context(), GTFSAuditConfig{
		PrimaryURL:  primarySrv.URL,
		FallbackURL: fallbackSrv.URL,
		Attempts:    1,
	}, newTestUpstreamClient(t, primarySrv.URL), newTestUpstreamClient(t, fallbackSrv.URL))
	if err != nil {
		t.Fatalf("RunGTFSAudit: %v", err)
	}
	if !report.FallbackReachable || report.FallbackStatusCode != http.StatusPartialContent {
		t.Fatalf("expected reachable 206 fallback after HEAD 403, got %+v", report)
	}
	if sawRange != "bytes=0-1023" {
		t.Errorf("Range header = %q, want bytes=0-1023", sawRange)
	}
}

func TestRunWireAudit_PopulatesHTTPStatusCodesAndSOAPFaultDetailOnNon200(t *testing.T) {
	t.Parallel()

	const soapRequestorRef = "wire-audit-soap-ref-999"
	jsonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer jsonSrv.Close()

	soapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/xml; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		_, err := w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultcode>soap:Client</faultcode>
      <faultstring>AllActiveTripsFilter rejected for ` + soapRequestorRef + `</faultstring>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>`))
		if err != nil {
			t.Errorf("write soap 500 fault: %v", err)
		}
	}))
	defer soapSrv.Close()

	client := newTestUpstreamClient(t, jsonSrv.URL, soapSrv.URL)
	jsonTr, err := siri.NewJSONGetTransport(client, jsonSrv.URL, "json-key")
	if err != nil {
		t.Fatalf("NewJSONGetTransport: %v", err)
	}
	soapTr, err := siri.NewSOAPTransport(client, soapSrv.URL, soapRequestorRef, "")
	if err != nil {
		t.Fatalf("NewSOAPTransport: %v", err)
	}

	report, err := RunWireAudit(t.Context(), WireAuditOptions{
		JSONTransport: jsonTr,
		SOAPTransport: soapTr,
	})
	if err != nil {
		t.Fatalf("RunWireAudit: %v", err)
	}
	if report.JSONGetOK || report.JSONStatusCode != http.StatusTooManyRequests {
		t.Errorf("JSON ok=%v status=%d, want false/429", report.JSONGetOK, report.JSONStatusCode)
	}
	if report.SOAPAllActiveTripsSupported || report.SOAPStatusCode != http.StatusInternalServerError {
		t.Errorf("SOAP supported=%v status=%d, want false/500", report.SOAPAllActiveTripsSupported, report.SOAPStatusCode)
	}
	if !strings.Contains(report.SOAPError, "soap:Client: AllActiveTripsFilter rejected for REDACTED") {
		t.Errorf("SOAPError = %q, want sanitized SOAP fault detail", report.SOAPError)
	}
	if strings.Contains(report.SOAPError, soapRequestorRef) {
		t.Errorf("SOAPError leaked secret: %q", report.SOAPError)
	}
}

func TestInspectSOAPAllActiveTrips_IgnoresVisitStatusAndJoinsErrorConditionChunks(t *testing.T) {
	t.Parallel()

	t.Run("ignores Status=false nested inside MonitoredStopVisit", func(t *testing.T) {
		t.Parallel()
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <Status>true</Status>
          <MonitoredStopVisit>
            <MonitoredVehicleJourney>
              <LineRef>240</LineRef>
              <Status>false</Status>
            </MonitoredVehicleJourney>
          </MonitoredStopVisit>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </S:Body>
</S:Envelope>`
		ok, errMsg := inspectSOAPAllActiveTrips(strings.NewReader(xmlBody), nil)
		if !ok || errMsg != "" {
			t.Fatalf("inspectSOAPAllActiveTrips() = (%v, %q), want (true, \"\")", ok, errMsg)
		}
	})

	t.Run("joins multiple ErrorCondition text chunks with colon-space", func(t *testing.T) {
		t.Parallel()
		xmlBody := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <ErrorCondition>
            <AccessNotAllowedError><ErrorText>Invalid API key</ErrorText></AccessNotAllowedError>
            <Description>Contact MOT support</Description>
          </ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </S:Body>
</S:Envelope>`
		ok, errMsg := inspectSOAPAllActiveTrips(strings.NewReader(xmlBody), nil)
		if ok {
			t.Fatal("expected supported == false on ErrorCondition")
		}
		if !strings.Contains(errMsg, "AccessNotAllowedError: Invalid API key: Contact MOT support") {
			t.Fatalf("errMsg = %q, want substring %q", errMsg, "AccessNotAllowedError: Invalid API key: Contact MOT support")
		}
	})

	t.Run("handles typed empty ErrorCondition, Body.ServiceDelivery, and zero visits", func(t *testing.T) {
		t.Parallel()
		typedEmpty := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <ErrorCondition><CapabilityNotSupportedError/></ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </S:Body>
</S:Envelope>`
		if ok, errMsg := inspectSOAPAllActiveTrips(strings.NewReader(typedEmpty), nil); ok || !strings.Contains(errMsg, "CapabilityNotSupportedError") {
			t.Fatalf("typed empty ErrorCondition = (%v, %q), want (false, contains CapabilityNotSupportedError)", ok, errMsg)
		}

		bodySD := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <ServiceDelivery>
      <Status>true</Status>
      <StopMonitoringDelivery>
        <MonitoredStopVisit>
          <MonitoredVehicleJourney><LineRef>101</LineRef></MonitoredVehicleJourney>
        </MonitoredStopVisit>
      </StopMonitoringDelivery>
    </ServiceDelivery>
  </S:Body>
</S:Envelope>`
		if ok, errMsg := inspectSOAPAllActiveTrips(strings.NewReader(bodySD), nil); !ok || errMsg != "" {
			t.Fatalf("Body.ServiceDelivery = (%v, %q), want (true, \"\")", ok, errMsg)
		}

		zeroVisits := `<?xml version="1.0" encoding="UTF-8"?>
<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/">
  <S:Body>
    <ServiceDelivery>
      <Status>true</Status>
      <StopMonitoringDelivery><Status>true</Status></StopMonitoringDelivery>
    </ServiceDelivery>
  </S:Body>
</S:Envelope>`
		if ok, errMsg := inspectSOAPAllActiveTrips(strings.NewReader(zeroVisits), nil); ok || errMsg != "SOAP response contained 0 MonitoredStopVisit records" {
			t.Fatalf("zero visits = (%v, %q), want 0-visit message", ok, errMsg)
		}
	})
}

func TestSynthSIRI_MissingLastStopDistUnitMismatchZeroSegAndVelocityCap(t *testing.T) {
	t.Parallel()

	// Northbound straight shape ~11.12 km long (32.00 -> 32.10 deg latitude),
	// turning east at the terminus (32.10, 34.80 -> 32.10, 34.81) so terminus bearing (~90°)
	// is clearly distinct from mid-route bearing (~0°).
	dNorth := haversineMeters(32.00, 34.80, 32.10, 34.80)
	dEast := haversineMeters(32.10, 34.80, 32.10, 34.81)
	ptsNoDist := []synthShapePoint{
		{lat: 32.00, lon: 34.80, seq: 1, cumDist: 0},
		{lat: 32.10, lon: 34.80, seq: 2, cumDist: dNorth},
		{lat: 32.10, lon: 34.81, seq: 3, cumDist: dNorth + dEast},
	}

	t.Run("missing lastST.hasDist with meter stop_times does not teleport to terminus", func(t *testing.T) {
		t.Parallel()
		prevST := synthStopTime{departure: 8 * time.Hour, shapeDist: 0, hasDist: true}
		nextST := synthStopTime{arrival: 8*time.Hour + 2*time.Minute, shapeDist: 1000, hasDist: true}
		lastST := synthStopTime{arrival: 8*time.Hour + 20*time.Minute, hasDist: false}

		lat, lon, _, vel := interpolateAlongShape(ptsNoDist, prevST, prevST, nextST, lastST, 8*time.Hour+time.Minute, 8*time.Hour, 8*time.Hour+20*time.Minute, 0)
		// Halfway along 0..1000m is 500m (~0.0045 deg north of 32.00), nowhere near terminus (32.10).
		if lat > 32.02 || math.Abs(lon-34.80) > 1e-5 {
			t.Fatalf("missing lastST teleported vehicle to (%.5f, %.5f), want ~32.0045, 34.80", lat, lon)
		}
		if vel < 25 || vel > 35 {
			t.Errorf("velocity = %.1f km/h, want ~30 km/h", vel)
		}
	})

	t.Run("missing lastST.hasDist with out-of-scale stop_times falls back to time fraction", func(t *testing.T) {
		t.Parallel()
		prevST := synthStopTime{departure: 8 * time.Hour, shapeDist: 0, hasDist: true}
		nextST := synthStopTime{arrival: 8*time.Hour + 2*time.Minute, shapeDist: 50000, hasDist: true}
		lastST := synthStopTime{arrival: 8*time.Hour + 20*time.Minute, hasDist: false}

		// 10m into a 20m trip -> 50% of shape (~32.054), NOT clamped at terminus 32.10.
		lat, _, _, _ := interpolateAlongShape(ptsNoDist, prevST, prevST, nextST, lastST, 8*time.Hour+10*time.Minute, 8*time.Hour, 8*time.Hour+20*time.Minute, 0)
		if lat < 32.04 || lat > 32.07 {
			t.Fatalf("out-of-scale fallback lat = %.5f, want ~32.054 (time fraction)", lat)
		}
	})

	t.Run("km shapes.txt with meter stop_times rescales into shape domain instead of terminus pileup", func(t *testing.T) {
		t.Parallel()
		totalKm := (dNorth + dEast) / 1000.0
		ptsKm := []synthShapePoint{
			{lat: 32.00, lon: 34.80, seq: 1, cumDist: 0, dist: 0, hasDist: true},
			{lat: 32.10, lon: 34.80, seq: 2, cumDist: dNorth, dist: dNorth / 1000.0, hasDist: true},
			{lat: 32.10, lon: 34.81, seq: 3, cumDist: dNorth + dEast, dist: totalKm, hasDist: true},
		}
		prevST := synthStopTime{stopID: "S1", departure: 8 * time.Hour, shapeDist: 0, hasDist: true}
		nextST := synthStopTime{stopID: "S2", arrival: 8*time.Hour + 2*time.Minute, shapeDist: 1000, hasDist: true}
		lastST := synthStopTime{stopID: "S3", arrival: 8*time.Hour + 20*time.Minute, shapeDist: dNorth + dEast, hasDist: true}

		lat, lon, brg, vel := interpolateAlongShape(ptsKm, prevST, prevST, nextST, lastST, 8*time.Hour+time.Minute, 8*time.Hour, 8*time.Hour+20*time.Minute, 0)
		if lat > 32.02 || math.Abs(lon-34.80) > 1e-5 {
			t.Fatalf("km-vs-meter mismatch piled vehicle up at (%.5f, %.5f), want ~32.0045, 34.80", lat, lon)
		}
		if brg > 5 && brg < 355 {
			t.Errorf("bearing = %.1f, want due north (~0°)", brg)
		}
		if vel < 25 || vel > 35 {
			t.Errorf("velocity = %.1f km/h, want ~30 km/h", vel)
		}

		// Also verify dwellForwardBearing rescales rather than clamping to the eastward terminus leg (~90°).
		dwellBrg := dwellForwardBearing([]synthStopTime{prevST, nextST, lastST}, 1, map[string]synthStop{}, ptsKm)
		if dwellBrg > 5 && dwellBrg < 355 {
			t.Errorf("dwellForwardBearing = %.1f, want northbound (~0°), not terminus eastbound (~90°)", dwellBrg)
		}
	})

	t.Run("zero-distance segment keeps velocity 0 instead of falling back to trip average", func(t *testing.T) {
		t.Parallel()
		prevST := synthStopTime{departure: 8 * time.Hour, shapeDist: 1000, hasDist: true}
		nextST := synthStopTime{arrival: 8*time.Hour + 2*time.Minute, shapeDist: 1000, hasDist: true}
		lastST := synthStopTime{arrival: 8*time.Hour + 20*time.Minute, shapeDist: dNorth + dEast, hasDist: true}

		_, _, _, vel := interpolateAlongShape(ptsNoDist, prevST, prevST, nextST, lastST, 8*time.Hour+time.Minute, 8*time.Hour, 8*time.Hour+20*time.Minute, 0)
		if vel != 0 {
			t.Fatalf("zero-distance segment velocity = %.2f km/h, want 0", vel)
		}
	})

	t.Run("absurd segment speed above 160 km/h falls back to capped trip average", func(t *testing.T) {
		t.Parallel()
		// 1000m in 5s = 720 km/h > 160 km/h; trip average is ~12 km in 20m = ~36 km/h.
		prevST := synthStopTime{departure: 8 * time.Hour, shapeDist: 0, hasDist: true}
		nextST := synthStopTime{arrival: 8*time.Hour + 5*time.Second, shapeDist: 1000, hasDist: true}
		lastST := synthStopTime{arrival: 8*time.Hour + 20*time.Minute, shapeDist: dNorth + dEast, hasDist: true}

		_, _, _, vel := interpolateAlongShape(ptsNoDist, prevST, prevST, nextST, lastST, 8*time.Hour+2*time.Second, 8*time.Hour, 8*time.Hour+20*time.Minute, 0)
		if vel > maxSynthVelocityKmh || vel < 30 || vel > 45 {
			t.Fatalf("capped velocity = %.2f km/h, want trip average (~36 km/h) <= %.0f", vel, maxSynthVelocityKmh)
		}
	})

	t.Run("non-zero shape start distance maps stop_times linearly with realistic velocity", func(t *testing.T) {
		t.Parallel()
		d1 := haversineMeters(32.00, 34.80, 32.01, 34.80)
		d2 := haversineMeters(32.01, 34.80, 32.01, 34.81)
		ptsOffset := []synthShapePoint{
			{lat: 32.00, lon: 34.80, seq: 1, cumDist: 0, dist: 1000, hasDist: true},
			{lat: 32.01, lon: 34.80, seq: 2, cumDist: d1, dist: 2000, hasDist: true},
			{lat: 32.01, lon: 34.81, seq: 3, cumDist: d1 + d2, dist: 3000, hasDist: true},
		}
		firstST := synthStopTime{stopID: "S1", departure: 8 * time.Hour, shapeDist: 0, hasDist: true}
		midST := synthStopTime{stopID: "S2", arrival: 8*time.Hour + 2*time.Minute, departure: 8*time.Hour + 2*time.Minute, shapeDist: 1000, hasDist: true}
		lastST := synthStopTime{stopID: "S3", arrival: 8*time.Hour + 4*time.Minute, shapeDist: 2000, hasDist: true}

		lat, lon, brg, vel := interpolateAlongShape(ptsOffset, firstST, firstST, midST, lastST, 8*time.Hour+time.Minute, 8*time.Hour, 8*time.Hour+4*time.Minute, 0)
		if math.Abs(lat-32.005) > 1e-5 || math.Abs(lon-34.80) > 1e-5 {
			t.Fatalf("offset shape midpoint = (%.6f, %.6f), want (32.005000, 34.800000)", lat, lon)
		}
		if brg > 5 && brg < 355 {
			t.Errorf("bearing = %.1f, want northbound (~0°)", brg)
		}
		// ~1112m in 120s = ~33.4 km/h.
		if vel < 30 || vel > 37 {
			t.Errorf("velocity = %.1f km/h, want ~33.4 km/h", vel)
		}

		// Second segment midpoint (08:03) should be halfway along the eastward leg (32.01, 34.805).
		lat2, lon2, brg2, vel2 := interpolateAlongShape(ptsOffset, firstST, midST, lastST, lastST, 8*time.Hour+3*time.Minute, 8*time.Hour, 8*time.Hour+4*time.Minute, 0)
		if math.Abs(lat2-32.01) > 1e-5 || math.Abs(lon2-34.805) > 1e-5 {
			t.Fatalf("offset shape seg2 midpoint = (%.6f, %.6f), want (32.010000, 34.805000)", lat2, lon2)
		}
		if brg2 < 85 || brg2 > 95 {
			t.Errorf("seg2 bearing = %.1f, want eastbound (~90°)", brg2)
		}
		if vel2 < 25 || vel2 > 32 {
			t.Errorf("seg2 velocity = %.1f km/h, want ~28.3 km/h", vel2)
		}
	})

	t.Run("non-zero shape start with missing firstST.hasDist stays direct in shape domain", func(t *testing.T) {
		t.Parallel()
		d1 := haversineMeters(32.00, 34.80, 32.01, 34.80)
		d2 := haversineMeters(32.01, 34.80, 32.01, 34.81)
		ptsOffset := []synthShapePoint{
			{lat: 32.00, lon: 34.80, seq: 1, cumDist: 0, dist: 1000, hasDist: true},
			{lat: 32.01, lon: 34.80, seq: 2, cumDist: d1, dist: 2000, hasDist: true},
			{lat: 32.01, lon: 34.81, seq: 3, cumDist: d1 + d2, dist: 3000, hasDist: true},
		}
		firstST := synthStopTime{stopID: "S1", departure: 8 * time.Hour, hasDist: false}
		prevST := synthStopTime{stopID: "S2", departure: 8*time.Hour + time.Minute, shapeDist: 1500, hasDist: true}
		nextST := synthStopTime{stopID: "S3", arrival: 8*time.Hour + 2*time.Minute, shapeDist: 2000, hasDist: true}
		lastST := synthStopTime{stopID: "S4", arrival: 8*time.Hour + 4*time.Minute, shapeDist: 3000, hasDist: true}

		// Halfway between 1500 and 2000 is 1750 -> 75% along northbound leg [1000..2000] = (32.0075, 34.80).
		lat, lon, brg, vel := interpolateAlongShape(ptsOffset, firstST, prevST, nextST, lastST, 8*time.Hour+90*time.Second, 8*time.Hour, 8*time.Hour+4*time.Minute, 0)
		if math.Abs(lat-32.0075) > 1e-5 || math.Abs(lon-34.80) > 1e-5 {
			t.Fatalf("missing firstST direct mapping = (%.6f, %.6f), want (32.007500, 34.800000)", lat, lon)
		}
		if brg > 5 && brg < 355 {
			t.Errorf("bearing = %.1f, want northbound (~0°), not eastbound rescaled leg", brg)
		}
		// 0.5*d1 (~556m) in 60s = ~33.4 km/h.
		if vel < 30 || vel > 37 {
			t.Errorf("velocity = %.1f km/h, want ~33.4 km/h", vel)
		}

		dwellBrg := dwellForwardBearing([]synthStopTime{firstST, prevST, nextST, lastST}, 1, map[string]synthStop{}, ptsOffset)
		if dwellBrg > 5 && dwellBrg < 355 {
			t.Errorf("dwellForwardBearing = %.1f, want northbound (~0°)", dwellBrg)
		}
	})

	t.Run("non-zero shape start with missing firstST and lastST falls back to cumDist when prevDist < minD", func(t *testing.T) {
		t.Parallel()
		d1 := haversineMeters(32.00, 34.80, 32.01, 34.80)
		d2 := haversineMeters(32.01, 34.80, 32.01, 34.81)
		ptsOffset := []synthShapePoint{
			{lat: 32.00, lon: 34.80, seq: 1, cumDist: 0, dist: 1000, hasDist: true},
			{lat: 32.01, lon: 34.80, seq: 2, cumDist: d1, dist: 2000, hasDist: true},
			{lat: 32.01, lon: 34.81, seq: 3, cumDist: d1 + d2, dist: 3000, hasDist: true},
		}
		firstST := synthStopTime{stopID: "S1", departure: 8 * time.Hour, hasDist: false}
		prevST := synthStopTime{stopID: "S2", departure: 8*time.Hour + time.Minute, shapeDist: 500, hasDist: true}
		nextST := synthStopTime{stopID: "S3", arrival: 8*time.Hour + 2*time.Minute, shapeDist: 1200, hasDist: true}
		lastST := synthStopTime{stopID: "S4", arrival: 8*time.Hour + 4*time.Minute, hasDist: false}

		// 0-based [500..1200] must not squash onto [1000..1200]; midpoint is 850m along cumDist (~76.4% of d1).
		lat, lon, brg, vel := interpolateAlongShape(ptsOffset, firstST, prevST, nextST, lastST, 8*time.Hour+90*time.Second, 8*time.Hour, 8*time.Hour+4*time.Minute, 0)
		wantLat := 32.00 + (850.0/d1)*0.01
		if math.Abs(lat-wantLat) > 1e-4 || math.Abs(lon-34.80) > 1e-5 {
			t.Fatalf("cumDist fallback position = (%.6f, %.6f), want (~%.6f, 34.800000)", lat, lon, wantLat)
		}
		if brg > 5 && brg < 355 {
			t.Errorf("bearing = %.1f, want northbound (~0°)", brg)
		}
		// 700m in 60s = 42.0 km/h (not squashed ~13.3 km/h).
		if vel < 40 || vel > 44 {
			t.Errorf("velocity = %.1f km/h, want ~42.0 km/h", vel)
		}
	})
}

func TestSynthSIRI_ShortTurnSharedShapePreservesPositionAndVelocity(t *testing.T) {
	t.Parallel()

	// Straight northbound 20 km shape: 32.0000 -> 32.1800 deg latitude (~20,015 m).
	// Each 0.009 deg latitude is ~1,000.75 m.
	const (
		baseLat = 32.0000
		baseLon = 34.8000
		endLat  = 32.1800
	)
	totalMeters := haversineMeters(baseLat, baseLon, endLat, baseLon)
	latAtMeters := func(m float64) float64 {
		return baseLat + (m/totalMeters)*(endLat-baseLat)
	}

	ptsWithDist := []synthShapePoint{
		{lat: baseLat, lon: baseLon, seq: 1, cumDist: 0, dist: 0, hasDist: true},
		{lat: endLat, lon: baseLon, seq: 2, cumDist: totalMeters, dist: totalMeters, hasDist: true},
	}
	ptsCumOnly := []synthShapePoint{
		{lat: baseLat, lon: baseLon, seq: 1, cumDist: 0},
		{lat: endLat, lon: baseLon, seq: 2, cumDist: totalMeters},
	}

	shortTurnCases := []struct {
		name         string
		startM       float64
		endM         float64
		midM         float64
		durationMin  time.Duration
		wantVelLow   float64
		wantVelHigh  float64
		pts          []synthShapePoint
		useShapeDist bool
	}{
		{
			name:         "shapeDist short-turn 0..8000m (40% of 20km shape)",
			startM:       0,
			endM:         8000,
			midM:         4000,
			durationMin:  16 * time.Minute, // 8000m / 16m = 30 km/h (rescaling would inflate to 75 km/h)
			wantVelLow:   28,
			wantVelHigh:  32,
			pts:          ptsWithDist,
			useShapeDist: true,
		},
		{
			name:         "shapeDist interior short-turn 5000..11000m (30% of 20km shape)",
			startM:       5000,
			endM:         11000,
			midM:         8000,
			durationMin:  12 * time.Minute, // 6000m / 12m = 30 km/h (rescaling would inflate to 100 km/h)
			wantVelLow:   28,
			wantVelHigh:  32,
			pts:          ptsWithDist,
			useShapeDist: true,
		},
		{
			name:         "cumDist short-turn 0..8000m (40% of 20km shape)",
			startM:       0,
			endM:         8000,
			midM:         4000,
			durationMin:  16 * time.Minute,
			wantVelLow:   28,
			wantVelHigh:  32,
			pts:          ptsCumOnly,
			useShapeDist: false,
		},
		{
			name:         "cumDist interior short-turn 2000..8000m (30% of 20km shape)",
			startM:       2000,
			endM:         8000,
			midM:         5000,
			durationMin:  12 * time.Minute,
			wantVelLow:   28,
			wantVelHigh:  32,
			pts:          ptsCumOnly,
			useShapeDist: false,
		},
	}

	for _, tc := range shortTurnCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			stops := map[string]synthStop{
				"S1": {stopID: "S1", lat: latAtMeters(tc.startM), lon: baseLon},
				"S2": {stopID: "S2", lat: latAtMeters(tc.endM), lon: baseLon},
			}
			firstST := synthStopTime{stopID: "S1", departure: 8 * time.Hour, shapeDist: tc.startM, hasDist: true}
			lastST := synthStopTime{stopID: "S2", arrival: 8*time.Hour + tc.durationMin, shapeDist: tc.endM, hasDist: true}
			stList := []synthStopTime{firstST, lastST}
			tripHav := tripHaversineMeters(stList, stops)

			if tc.useShapeDist {
				mapper, ok := newShapeDistMapper(tc.pts, firstST.shapeDist, lastST.shapeDist, firstST, lastST, tripHav)
				if !ok || !mapper.direct {
					t.Fatalf("newShapeDistMapper() = (%+v, %v), want direct=true", mapper, ok)
				}
			}

			lat, lon, _, vel := interpolateAlongShape(
				tc.pts, firstST, firstST, lastST, lastST,
				8*time.Hour+tc.durationMin/2, 8*time.Hour, 8*time.Hour+tc.durationMin,
				tripHav,
			)
			wantLat := latAtMeters(tc.midM)
			if math.Abs(lat-wantLat) > 1e-4 || math.Abs(lon-baseLon) > 1e-5 {
				t.Fatalf("position = (%.6f, %.6f), want (%.6f, %.6f)", lat, lon, wantLat, baseLon)
			}
			if vel < tc.wantVelLow || vel > tc.wantVelHigh {
				t.Fatalf("velocity = %.1f km/h, want [%.0f, %.0f] km/h", vel, tc.wantVelLow, tc.wantVelHigh)
			}
		})
	}

	t.Run("unit mismatch km stop_times on meter shape still rescales for both mappers", func(t *testing.T) {
		t.Parallel()
		stops := map[string]synthStop{
			"S1": {stopID: "S1", lat: baseLat, lon: baseLon},
			"S2": {stopID: "S2", lat: endLat, lon: baseLon},
		}
		totalKm := totalMeters / 1000.0
		firstST := synthStopTime{stopID: "S1", departure: 8 * time.Hour, shapeDist: 0, hasDist: true}
		lastST := synthStopTime{stopID: "S2", arrival: 8*time.Hour + 40*time.Minute, shapeDist: totalKm, hasDist: true}
		tripHav := tripHaversineMeters([]synthStopTime{firstST, lastST}, stops)
		wantMidLat := latAtMeters(totalMeters / 2)

		for _, pts := range [][]synthShapePoint{ptsWithDist, ptsCumOnly} {
			lat, lon, _, vel := interpolateAlongShape(
				pts, firstST, firstST, lastST, lastST,
				8*time.Hour+20*time.Minute, 8*time.Hour, 8*time.Hour+40*time.Minute,
				tripHav,
			)
			if math.Abs(lat-wantMidLat) > 1e-4 || math.Abs(lon-baseLon) > 1e-5 {
				t.Fatalf("km-on-meter rescaled position = (%.6f, %.6f), want (%.6f, %.6f)", lat, lon, wantMidLat, baseLon)
			}
			// ~20 km in 40 min = ~30 km/h.
			if vel < 28 || vel > 32 {
				t.Fatalf("km-on-meter rescaled velocity = %.1f km/h, want ~30 km/h", vel)
			}
		}
	})

	t.Run("unit mismatch normalized 0..100 stop_times on 0..1000 shape rescales", func(t *testing.T) {
		t.Parallel()
		ptsNorm := []synthShapePoint{
			{lat: baseLat, lon: baseLon, seq: 1, cumDist: 0, dist: 0, hasDist: true},
			{lat: endLat, lon: baseLon, seq: 2, cumDist: totalMeters, dist: 1000, hasDist: true},
		}
		stops := map[string]synthStop{
			"S1": {stopID: "S1", lat: baseLat, lon: baseLon},
			"S2": {stopID: "S2", lat: endLat, lon: baseLon},
		}
		firstST := synthStopTime{stopID: "S1", departure: 8 * time.Hour, shapeDist: 0, hasDist: true}
		lastST := synthStopTime{stopID: "S2", arrival: 8*time.Hour + 40*time.Minute, shapeDist: 100, hasDist: true}
		tripHav := tripHaversineMeters([]synthStopTime{firstST, lastST}, stops)

		lat, _, _, vel := interpolateAlongShape(
			ptsNorm, firstST, firstST, lastST, lastST,
			8*time.Hour+20*time.Minute, 8*time.Hour, 8*time.Hour+40*time.Minute,
			tripHav,
		)
		wantMidLat := latAtMeters(totalMeters / 2)
		if math.Abs(lat-wantMidLat) > 1e-4 {
			t.Fatalf("normalized rescaled lat = %.6f, want %.6f", lat, wantMidLat)
		}
		if vel < 28 || vel > 32 {
			t.Fatalf("normalized rescaled velocity = %.1f km/h, want ~30 km/h", vel)
		}
	})

	t.Run("end-to-end GenerateSyntheticSIRI keeps short-turn on segment", func(t *testing.T) {
		t.Parallel()
		loc, err := time.LoadLocation("Asia/Jerusalem")
		if err != nil {
			t.Fatalf("load Asia/Jerusalem: %v", err)
		}
		s1Lat := latAtMeters(5000)
		s2Lat := latAtMeters(11000)
		gtfsZip := writeZipFile(t, map[string][]byte{
			"routes.txt": []byte("route_id,agency_id,route_type\nR1,3,3\n"),
			"calendar.txt": []byte("service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
				"SVC,1,1,1,1,1,1,1,20260301,20260331\n"),
			"trips.txt": []byte("route_id,service_id,trip_id,shape_id\nR1,SVC,T-SHORT,SH-FULL\n"),
			"stops.txt": []byte(fmt.Sprintf("stop_id,stop_code,stop_lat,stop_lon\nS1,1001,%.6f,%.6f\nS2,1002,%.6f,%.6f\n", s1Lat, baseLon, s2Lat, baseLon)),
			"stop_times.txt": []byte("trip_id,arrival_time,departure_time,stop_id,stop_sequence,shape_dist_traveled\n" +
				"T-SHORT,08:00:00,08:00:00,S1,1,5000\n" +
				"T-SHORT,08:12:00,08:12:00,S2,2,11000\n"),
			"shapes.txt": []byte(fmt.Sprintf("shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence,shape_dist_traveled\nSH-FULL,%.6f,%.6f,1,0\nSH-FULL,%.6f,%.6f,2,%.2f\n", baseLat, baseLon, endLat, baseLon, totalMeters)),
		})

		raw, _, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
			TargetTime: time.Date(2026, time.March, 25, 8, 6, 0, 0, loc),
			MaxTrips:   10,
			Seed:       1,
		})
		if err != nil {
			t.Fatalf("GenerateSyntheticSIRI() error = %v", err)
		}
		visits, err := siri.ParseJSONVisits(bytes.NewReader(raw))
		if err != nil || len(visits) != 1 {
			t.Fatalf("ParseJSONVisits() = (%+v, %v)", visits, err)
		}
		wantMidLat := latAtMeters(8000)
		if math.Abs(visits[0].Lat-wantMidLat) > 1e-4 {
			t.Errorf("short-turn Lat = %.6f, want %.6f", visits[0].Lat, wantMidLat)
		}
		if visits[0].Velocity < 28 || visits[0].Velocity > 32 {
			t.Errorf("short-turn Velocity = %.1f km/h, want ~30 km/h", visits[0].Velocity)
		}
	})
}

func TestGenerateSyntheticSIRI_RejectsNonFiniteAndOutOfRangeCoordinatesCleanly(t *testing.T) {
	t.Parallel()

	loc, err := time.LoadLocation("Asia/Jerusalem")
	if err != nil {
		t.Fatalf("load Asia/Jerusalem: %v", err)
	}
	target := time.Date(2026, time.March, 27, 8, 30, 0, 0, loc)

	cases := []struct {
		name      string
		stopsCSV  string
		shapesCSV string
	}{
		{
			name:     "NaN stop_lat",
			stopsCSV: "stop_id,stop_code,stop_lat,stop_lon\nS1,1,NaN,34.8\nS2,2,32.1,34.8\n",
		},
		{
			name:     "out of range stop_lon",
			stopsCSV: "stop_id,stop_code,stop_lat,stop_lon\nS1,1,32.0,181.5\nS2,2,32.1,34.8\n",
		},
		{
			name:      "Inf shape_pt_lat",
			stopsCSV:  "stop_id,stop_code,stop_lat,stop_lon\nS1,1,32.0,34.8\nS2,2,32.1,34.8\n",
			shapesCSV: "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\nSH1,Inf,34.8,1\nSH1,32.1,34.8,2\n",
		},
		{
			name:      "out of range shape_pt_lat",
			stopsCSV:  "stop_id,stop_code,stop_lat,stop_lon\nS1,1,32.0,34.8\nS2,2,32.1,34.8\n",
			shapesCSV: "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\nSH1,-91.0,34.8,1\nSH1,32.1,34.8,2\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			files := map[string][]byte{
				"routes.txt": []byte("route_id,agency_id,route_type\nR1,3,3\n"),
				"trips.txt":  []byte("route_id,service_id,trip_id,shape_id\nR1,SVC,T1,SH1\n"),
				"stops.txt":  []byte(tc.stopsCSV),
				"stop_times.txt": []byte("trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" +
					"T1,08:00:00,08:00:00,S1,1\n" +
					"T1,09:00:00,09:00:00,S2,2\n"),
			}
			if tc.shapesCSV != "" {
				files["shapes.txt"] = []byte(tc.shapesCSV)
			}
			zipPath := writeZipFile(t, files)
			_, _, genErr := GenerateSyntheticSIRI(zipPath, SynthOptions{TargetTime: target, MaxTrips: 10})
			if genErr == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if strings.Contains(genErr.Error(), "%!w(<nil>)") {
				t.Errorf("error contains formatting bug %%!w(<nil>): %q", genErr.Error())
			}
		})
	}
}

type probeRoundTripFunc func(*http.Request) (*http.Response, error)

func (f probeRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type errReadCloser struct{ err error }

func (e errReadCloser) Read(_ []byte) (int, error) { return 0, e.err }
func (e errReadCloser) Close() error               { return nil }

func TestRunWireAudit_HTTPSProbeBodyDrainErrorMarksProbeNotOK(t *testing.T) {
	t.Parallel()

	jsonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"Status":true,"StopMonitoringDelivery":[]}}}`)); err != nil {
			t.Errorf("write json: %v", err)
		}
	}))
	defer jsonSrv.Close()

	jsonTr, err := siri.NewJSONGetTransport(newTestUpstreamClient(t, jsonSrv.URL), jsonSrv.URL, "k")
	if err != nil {
		t.Fatalf("NewJSONGetTransport: %v", err)
	}

	failingProbeClient := &http.Client{
		Transport: probeRoundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       errReadCloser{err: io.ErrUnexpectedEOF},
			}, nil
		}),
	}

	report, err := RunWireAudit(t.Context(), WireAuditOptions{
		JSONTransport: jsonTr,
		HTTPSProbeURL: "https://mot.example.test/health",
		ProbeClient:   failingProbeClient,
	})
	if err != nil {
		t.Fatalf("RunWireAudit: %v", err)
	}
	if !report.HTTPSProbeAttempted {
		t.Fatal("expected HTTPSProbeAttempted == true")
	}
	if report.HTTPSProbeStatusCode != http.StatusOK {
		t.Errorf("HTTPSProbeStatusCode = %d, want 200", report.HTTPSProbeStatusCode)
	}
	if report.HTTPSProbeOK {
		t.Fatal("expected HTTPSProbeOK == false when body drain fails")
	}
	if !strings.Contains(report.HTTPSProbeError, io.ErrUnexpectedEOF.Error()) {
		t.Errorf("HTTPSProbeError = %q, want drain error", report.HTTPSProbeError)
	}
}

func TestGenerateSyntheticSIRI_TwoPassSkipsOutOfWindowShapesBearingWrapAndNormalNight(t *testing.T) {
	t.Parallel()

	loc, err := time.LoadLocation("Asia/Jerusalem")
	if err != nil {
		t.Fatalf("load Asia/Jerusalem: %v", err)
	}

	// Verify bearing rounding normalization never emits "360.0" and handles non-finite inputs safely.
	if got := formatSIRIBearing(359.96); got != "0.0" {
		t.Fatalf("formatSIRIBearing(359.96) = %q, want 0.0", got)
	}
	if got := formatSIRIBearing(359.94); got != "359.9" {
		t.Fatalf("formatSIRIBearing(359.94) = %q, want 359.9", got)
	}
	if got := formatSIRIBearing(-0.01); got != "0.0" {
		t.Fatalf("formatSIRIBearing(-0.01) = %q, want 0.0", got)
	}
	for _, nonFinite := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if got := formatSIRIBearing(nonFinite); got != "0.0" {
			t.Fatalf("formatSIRIBearing(%v) = %q, want 0.0", nonFinite, got)
		}
	}

	// T-IN-WINDOW runs 08:00-09:00 with a bearing ~359.98 deg (rounds to 360.0 -> must emit "0.0").
	// T-OUT-OF-WINDOW is active on the SAME service day (14:00-15:00) and references SH-OUT-OF-WINDOW
	// with invalid coordinates; 2-pass window filtering must skip loading SH-OUT-OF-WINDOW.
	gtfsZip := writeZipFile(t, map[string][]byte{
		"routes.txt": []byte("route_id,agency_id,route_type\nR1,3,3\n"),
		"calendar.txt": []byte("service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
			"SVC-ALL,1,1,1,1,1,1,1,20260301,20260331\n"),
		"trips.txt": []byte("route_id,service_id,trip_id,shape_id\n" +
			"R1,SVC-ALL,T-IN-WINDOW,SH-OK\n" +
			"R1,SVC-ALL,T-OUT-OF-WINDOW,SH-OUT-OF-WINDOW\n"),
		"stops.txt": []byte("stop_id,stop_code,stop_lat,stop_lon\n" +
			"S1,1001,32.000000,34.800000\n" +
			"S2,1002,33.000000,34.799700\n"),
		"stop_times.txt": []byte("trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" +
			"T-IN-WINDOW,08:00:00,08:00:00,S1,1\n" +
			"T-IN-WINDOW,09:00:00,09:00:00,S2,2\n" +
			"T-OUT-OF-WINDOW,14:00:00,14:00:00,S1,1\n" +
			"T-OUT-OF-WINDOW,15:00:00,15:00:00,S2,2\n"),
		"shapes.txt": []byte("shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\n" +
			"SH-OK,32.000000,34.800000,1\n" +
			"SH-OK,33.000000,34.799700,2\n" +
			"SH-OUT-OF-WINDOW,NaN,NaN,1\n" +
			"SH-OUT-OF-WINDOW,999.0,999.0,2\n"),
	})

	raw, summary, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
		TargetTime: time.Date(2026, time.March, 25, 8, 30, 0, 0, loc),
		MaxTrips:   10,
		Seed:       1,
	})
	if err != nil {
		t.Fatalf("GenerateSyntheticSIRI() error = %v", err)
	}
	if summary.TripsEmitted != 1 {
		t.Fatalf("TripsEmitted = %d, want 1", summary.TripsEmitted)
	}
	if strings.Contains(string(raw), `"Bearing": "360.0"`) {
		t.Fatalf("payload emitted invalid SIRI Bearing 360.0: %s", string(raw))
	}
	visits, err := siri.ParseJSONVisits(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ParseJSONVisits() error = %v", err)
	}
	if len(visits) != 1 || visits[0].Bearing != 0.0 {
		t.Fatalf("visits = %+v, want single visit with Bearing 0.0", visits)
	}

	// Normal night (2026-03-25 23:30+02:00, NOT spring-forward eve) must evaluate
	// only 2 service dates (2026-03-24 and 2026-03-25), never day+1.
	_, nightSummary, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
		TargetTime: time.Date(2026, time.March, 25, 23, 30, 0, 0, loc),
		MaxTrips:   10,
		Seed:       1,
	})
	if err != nil {
		t.Fatalf("GenerateSyntheticSIRI(normal night) error = %v", err)
	}
	if len(nightSummary.ActiveServiceDates) != 2 ||
		nightSummary.ActiveServiceDates[0] != "2026-03-24" ||
		nightSummary.ActiveServiceDates[1] != "2026-03-25" {
		t.Fatalf("ActiveServiceDates on normal night = %v, want [2026-03-24 2026-03-25]", nightSummary.ActiveServiceDates)
	}

	// Huge JitterSec must be rejected cleanly instead of overflowing 2*JitterSec+1.
	for _, badJitter := range []int{MaxSynthJitterSec + 1, math.MaxInt} {
		if _, _, jitterErr := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
			TargetTime: time.Date(2026, time.March, 25, 8, 30, 0, 0, loc),
			MaxTrips:   10,
			JitterSec:  badJitter,
		}); jitterErr == nil {
			t.Errorf("GenerateSyntheticSIRI(JitterSec=%d) = nil, want error", badJitter)
		}
	}
}

func TestDwellForwardBearing_InteriorCornerUsesForwardHeading(t *testing.T) {
	t.Parallel()

	// L-shaped route: north from (32.00, 34.80) -> (32.01, 34.80), then east -> (32.01, 34.81).
	// Dwelling at the interior corner stop (idx 1) must report eastbound (~90°), not northbound (~0°).
	dNorth := haversineMeters(32.00, 34.80, 32.01, 34.80)
	dEast := haversineMeters(32.01, 34.80, 32.01, 34.81)

	stList := []synthStopTime{
		{stopID: "S1", departure: 8 * time.Hour, shapeDist: 0, hasDist: true},
		{stopID: "S2", arrival: 8*time.Hour + 5*time.Minute, departure: 8*time.Hour + 7*time.Minute, shapeDist: dNorth, hasDist: true},
		{stopID: "S3", arrival: 8*time.Hour + 12*time.Minute, shapeDist: dNorth + dEast, hasDist: true},
	}

	ptsWithDist := []synthShapePoint{
		{lat: 32.00, lon: 34.80, seq: 1, cumDist: 0, dist: 0, hasDist: true},
		{lat: 32.01, lon: 34.80, seq: 2, cumDist: dNorth, dist: dNorth, hasDist: true},
		{lat: 32.01, lon: 34.81, seq: 3, cumDist: dNorth + dEast, dist: dNorth + dEast, hasDist: true},
	}
	brgDist := dwellForwardBearing(stList, 1, map[string]synthStop{}, ptsWithDist)
	if brgDist < 85 || brgDist > 95 {
		t.Errorf("dwellForwardBearing(shapeDist interior corner) = %.1f°, want eastbound (~90°)", brgDist)
	}
	// Terminus dwell must stay in bounds and report the incoming leg heading (~90°).
	brgTerm := dwellForwardBearing(stList, 2, map[string]synthStop{}, ptsWithDist)
	if brgTerm < 85 || brgTerm > 95 {
		t.Errorf("dwellForwardBearing(shapeDist terminus) = %.1f°, want eastbound (~90°)", brgTerm)
	}

	ptsCumOnly := []synthShapePoint{
		{lat: 32.00, lon: 34.80, seq: 1, cumDist: 0},
		{lat: 32.01, lon: 34.80, seq: 2, cumDist: dNorth},
		{lat: 32.01, lon: 34.81, seq: 3, cumDist: dNorth + dEast},
	}
	brgCum := dwellForwardBearing(stList, 1, map[string]synthStop{}, ptsCumOnly)
	if brgCum < 85 || brgCum > 95 {
		t.Errorf("dwellForwardBearing(cumDist interior corner) = %.1f°, want eastbound (~90°)", brgCum)
	}
}

func TestGenerateSyntheticSIRI_FallBack25HourDSTAndJitterDeterminism(t *testing.T) {
	t.Parallel()

	loc, err := time.LoadLocation("Asia/Jerusalem")
	if err != nil {
		t.Fatalf("load Asia/Jerusalem: %v", err)
	}

	// Israel 2026 fall-back DST is Sunday 2026-10-25 (25-hour day; 02:00+03:00 -> 01:00+02:00).
	// local_noon(2026-10-25) - 12h = 2026-10-24T22:00:00Z = 2026-10-25T01:00:00+03:00.
	// local_noon(2026-10-24) - 12h = 2026-10-23T21:00:00Z = 2026-10-24T00:00:00+03:00.
	gtfsZip := writeZipFile(t, map[string][]byte{
		"routes.txt": []byte("route_id,agency_id,route_type\nR1,3,3\n"),
		"calendar.txt": []byte("service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
			"SVC-SAT,0,0,0,0,0,1,0,20261001,20261031\n" +
			"SVC-SUN,0,0,0,0,0,0,1,20261001,20261031\n"),
		"trips.txt": []byte("route_id,service_id,trip_id,shape_id\n" +
			"R1,SVC-SAT,T-SAT-POST,SH1\n" +
			"R1,SVC-SUN,T-SUN-00,SH1\n" +
			"R1,SVC-SUN,T-SUN-01,SH1\n" +
			"R1,SVC-SUN,T-DAY,SH1\n"),
		"stops.txt": []byte("stop_id,stop_code,stop_lat,stop_lon\n" +
			"S1,1001,32.0000,34.8000\n" +
			"S2,1002,32.1000,34.8000\n"),
		"stop_times.txt": []byte("trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" +
			"T-SAT-POST,24:00:00,24:00:00,S1,1\n" +
			"T-SAT-POST,25:00:00,25:00:00,S2,2\n" +
			"T-SUN-00,00:00:00,00:00:00,S1,1\n" +
			"T-SUN-00,01:00:00,01:00:00,S2,2\n" +
			"T-SUN-01,01:00:00,01:00:00,S1,1\n" +
			"T-SUN-01,02:00:00,02:00:00,S2,2\n" +
			"T-DAY,10:00:00,10:00:00,S1,1\n" +
			"T-DAY,10:10:00,10:10:00,S2,2\n"),
		"shapes.txt": []byte("shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\n" +
			"SH1,32.0000,34.8000,1\n" +
			"SH1,32.1000,34.8000,2\n"),
	})

	dstCases := []struct {
		name      string
		rfc3339   string
		wantTrip  string
		wantDate  string
		wantDepZC time.Time
	}{
		{
			name:      "00:30+03:00 evaluates Saturday 24:00-25:00 post-midnight trip",
			rfc3339:   "2026-10-25T00:30:00+03:00",
			wantTrip:  "T-SAT-POST",
			wantDate:  "2026-10-24",
			wantDepZC: time.Date(2026, time.October, 24, 21, 0, 0, 0, time.UTC),
		},
		{
			name:      "01:30+03:00 (first 01:30) evaluates Sunday 00:00-01:00 anchored to noon-12h",
			rfc3339:   "2026-10-25T01:30:00+03:00",
			wantTrip:  "T-SUN-00",
			wantDate:  "2026-10-25",
			wantDepZC: time.Date(2026, time.October, 24, 22, 0, 0, 0, time.UTC),
		},
		{
			name:      "01:30+02:00 (second 01:30 after fall-back) evaluates Sunday 01:00-02:00",
			rfc3339:   "2026-10-25T01:30:00+02:00",
			wantTrip:  "T-SUN-01",
			wantDate:  "2026-10-25",
			wantDepZC: time.Date(2026, time.October, 24, 23, 0, 0, 0, time.UTC),
		},
	}

	for _, tc := range dstCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			target, parseErr := time.Parse(time.RFC3339, tc.rfc3339)
			if parseErr != nil {
				t.Fatalf("time.Parse(%q) error = %v", tc.rfc3339, parseErr)
			}
			raw, _, genErr := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
				TargetTime: target.In(loc),
				MaxTrips:   10,
				Seed:       1,
			})
			if genErr != nil {
				t.Fatalf("GenerateSyntheticSIRI() error = %v", genErr)
			}
			visits, visitErr := siri.ParseJSONVisits(bytes.NewReader(raw))
			if visitErr != nil {
				t.Fatalf("ParseJSONVisits() error = %v", visitErr)
			}
			if len(visits) != 1 {
				t.Fatalf("len(visits) = %d, want 1 (%+v)", len(visits), visits)
			}
			v := visits[0]
			if v.DatedVehicleJourneyRef != tc.wantTrip || v.DataFrameRef != tc.wantDate {
				t.Fatalf("got trip=%q date=%q, want trip=%q date=%q", v.DatedVehicleJourneyRef, v.DataFrameRef, tc.wantTrip, tc.wantDate)
			}
			gotDep, depErr := time.Parse(time.RFC3339, v.OriginAimedDepartureTime)
			if depErr != nil {
				t.Fatalf("parse OriginAimedDepartureTime %q: %v", v.OriginAimedDepartureTime, depErr)
			}
			if !gotDep.Equal(tc.wantDepZC) {
				t.Errorf("OriginAimedDepartureTime = %s, want %s", gotDep.UTC(), tc.wantDepZC)
			}
			// Halfway through each 1-hour trip -> lat ~32.05.
			if math.Abs(v.Lat-32.05) > 1e-4 {
				t.Errorf("Lat = %.6f, want ~32.050000", v.Lat)
			}
		})
	}

	t.Run("JitterSec determinism cross-seed variation and endpoint clamping", func(t *testing.T) {
		t.Parallel()
		dayTarget := time.Date(2026, time.October, 25, 10, 5, 0, 0, loc)

		rawA1, _, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
			TargetTime: dayTarget,
			MaxTrips:   10,
			Seed:       123,
			JitterSec:  120,
		})
		if err != nil {
			t.Fatalf("GenerateSyntheticSIRI(seed=123 #1): %v", err)
		}
		rawA2, _, err := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
			TargetTime: dayTarget,
			MaxTrips:   10,
			Seed:       123,
			JitterSec:  120,
		})
		if err != nil {
			t.Fatalf("GenerateSyntheticSIRI(seed=123 #2): %v", err)
		}
		if !bytes.Equal(rawA1, rawA2) {
			t.Fatal("same Seed + JitterSec produced non-deterministic output")
		}

		// Cross-seed variation across multiple seeds.
		distinctLats := make(map[float64]struct{})
		for seed := int64(1); seed <= 8; seed++ {
			raw, _, seedErr := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
				TargetTime: dayTarget,
				MaxTrips:   10,
				Seed:       seed,
				JitterSec:  180,
			})
			if seedErr != nil {
				t.Fatalf("GenerateSyntheticSIRI(seed=%d): %v", seed, seedErr)
			}
			visits, visitErr := siri.ParseJSONVisits(bytes.NewReader(raw))
			if visitErr != nil || len(visits) != 1 {
				t.Fatalf("seed=%d visits=%+v err=%v", seed, visits, visitErr)
			}
			distinctLats[visits[0].Lat] = struct{}{}
		}
		if len(distinctLats) < 2 {
			t.Fatalf("expected cross-seed variation with JitterSec > 0, got distinct lats: %v", distinctLats)
		}

		// Large JitterSec (3600s on a 600s trip) must clamp effectiveOffset to [firstDep, lastArr].
		for seed := int64(1); seed <= 10; seed++ {
			raw, _, clampErr := GenerateSyntheticSIRI(gtfsZip, SynthOptions{
				TargetTime: dayTarget,
				MaxTrips:   10,
				Seed:       seed,
				JitterSec:  3600,
			})
			if clampErr != nil {
				t.Fatalf("GenerateSyntheticSIRI(large jitter seed=%d): %v", seed, clampErr)
			}
			visits, visitErr := siri.ParseJSONVisits(bytes.NewReader(raw))
			if visitErr != nil || len(visits) != 1 {
				t.Fatalf("large jitter seed=%d visits=%+v err=%v", seed, visits, visitErr)
			}
			if visits[0].Lat < 32.0-1e-6 || visits[0].Lat > 32.1+1e-6 {
				t.Errorf("seed=%d jittered Lat=%.6f escaped clamped trip bounds [32.0, 32.1]", seed, visits[0].Lat)
			}
		}
	})
}

func TestRunAudits_PropagateContextCancellationAndRejectPortOnlyHTTPSProbe(t *testing.T) {
	t.Parallel()

	t.Run("RunWireAudit propagates context.Canceled between probes and rejects port-only HTTPS URL", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		var soapCalled atomic.Bool

		jsonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			cancel()
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"Status":true,"StopMonitoringDelivery":[]}}}`)); err != nil {
				t.Errorf("write json: %v", err)
			}
		}))
		defer jsonSrv.Close()

		soapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			soapCalled.Store(true)
			w.WriteHeader(http.StatusOK)
		}))
		defer soapSrv.Close()

		client := newTestUpstreamClient(t, jsonSrv.URL, soapSrv.URL)
		jsonTr, err := siri.NewJSONGetTransport(client, jsonSrv.URL, "k")
		if err != nil {
			t.Fatalf("NewJSONGetTransport: %v", err)
		}
		soapTr, err := siri.NewSOAPTransport(client, soapSrv.URL, "k", "")
		if err != nil {
			t.Fatalf("NewSOAPTransport: %v", err)
		}

		_, runErr := RunWireAudit(ctx, WireAuditOptions{
			JSONTransport: jsonTr,
			SOAPTransport: soapTr,
		})
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("RunWireAudit(canceled) err = %v, want context.Canceled", runErr)
		}
		if soapCalled.Load() {
			t.Fatal("SOAP probe executed after context was canceled")
		}

		// Port-only HTTPS probe URL must fail cleanly without dialing.
		okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if _, writeErr := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"Status":true,"StopMonitoringDelivery":[]}}}`)); writeErr != nil {
				t.Errorf("write json: %v", writeErr)
			}
		}))
		defer okSrv.Close()

		okClient := newTestUpstreamClient(t, okSrv.URL)
		okTr, err := siri.NewJSONGetTransport(okClient, okSrv.URL, "k")
		if err != nil {
			t.Fatalf("NewJSONGetTransport: %v", err)
		}
		rep, repErr := RunWireAudit(t.Context(), WireAuditOptions{
			JSONTransport: okTr,
			HTTPSProbeURL: "https://:8443/health",
			ProbeClient:   okClient,
		})
		if repErr != nil {
			t.Fatalf("RunWireAudit(port-only probe) unexpected err: %v", repErr)
		}
		if rep.HTTPSProbeOK || !strings.Contains(rep.HTTPSProbeError, "host") {
			t.Fatalf("port-only HTTPSProbe = ok:%v err:%q, want false with host error", rep.HTTPSProbeOK, rep.HTTPSProbeError)
		}
	})

	t.Run("RunGTFSAudit propagates context.Canceled", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		var attemptsSeen atomic.Int32
		primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			attemptsSeen.Add(1)
			cancel()
			w.Header().Set("ETag", `"v1"`)
			if _, err := w.Write([]byte("zip")); err != nil {
				t.Errorf("write gtfs: %v", err)
			}
		}))
		defer primarySrv.Close()

		client := newTestUpstreamClient(t, primarySrv.URL)
		_, runErr := RunGTFSAudit(ctx, GTFSAuditConfig{
			PrimaryURL: primarySrv.URL,
			Attempts:   3,
		}, client, nil)
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("RunGTFSAudit(canceled) err = %v, want context.Canceled", runErr)
		}
		if got := attemptsSeen.Load(); got != 1 {
			t.Fatalf("attemptsSeen = %d, want 1 after cancel", got)
		}
	})
}

func TestRailProbeReport_FormatMarkdownIncludesErrors(t *testing.T) {
	t.Parallel()

	cleanMD := (RailProbeReport{StationsProbed: 2, Passes: 1}).FormatMarkdown()
	if strings.Contains(cleanMD, "### Errors") {
		t.Errorf("clean report should not render Errors section:\n%s", cleanMD)
	}

	errReport := RailProbeReport{
		StationsProbed: 3,
		Passes:         1,
		ErrorCount:     5,
		Errors: []string{
			"pass=0 stop=3700: HTTP 503",
			"pass=0 stop=680: i/o timeout",
		},
	}
	md := errReport.FormatMarkdown()
	if !strings.Contains(md, "### Errors") {
		t.Fatalf("expected Errors section in Markdown:\n%s", md)
	}
	for _, want := range []string{"pass=0 stop=3700: HTTP 503", "pass=0 stop=680: i/o timeout", "3"} {
		if !strings.Contains(md, want) {
			t.Errorf("Markdown output missing %q:\n%s", want, md)
		}
	}
}

type trackingTransport struct {
	name        string
	contentType string
	body        []byte
	bytesRead   *atomic.Int64
}

func (t *trackingTransport) Name() string { return t.name }

func (t *trackingTransport) makeResp() siri.StreamResponse {
	r := &atomicCountingReader{r: bytes.NewReader(t.body), total: t.bytesRead}
	return siri.StreamResponse{
		Body:        io.NopCloser(r),
		ContentType: t.contentType,
		StatusCode:  http.StatusOK,
		FetchedAt:   time.Now().UTC(),
	}
}

func (t *trackingTransport) FetchAllActiveTrips(_ context.Context) (siri.StreamResponse, error) {
	return t.makeResp(), nil
}

func (t *trackingTransport) FetchStopMonitoring(_ context.Context, _ string) (siri.StreamResponse, error) {
	return t.makeResp(), nil
}

type atomicCountingReader struct {
	r     io.Reader
	total *atomic.Int64
}

func (a *atomicCountingReader) Read(p []byte) (int, error) {
	n, err := a.r.Read(p)
	a.total.Add(int64(n))
	return n, err
}

func TestSIRIProbeParseFailures_BoundBodyDrain(t *testing.T) {
	t.Parallel()

	const trailingSize = 512 << 10
	const maxAllowedRead = 64 << 10
	malformedJSON := append([]byte("not-valid-json{"), bytes.Repeat([]byte("x"), trailingSize)...)
	malformedSOAP := append([]byte("<soap:Envelope><broken<<bad>"), bytes.Repeat([]byte("y"), trailingSize)...)

	t.Run("wire audit JSON and SOAP parse failures bound drain", func(t *testing.T) {
		t.Parallel()

		var jsonRead, soapRead atomic.Int64
		jsonTr := &trackingTransport{name: "json_get", contentType: "application/json", body: malformedJSON, bytesRead: &jsonRead}
		soapTr := &trackingTransport{name: "soap", contentType: "text/xml", body: malformedSOAP, bytesRead: &soapRead}

		report, err := RunWireAudit(t.Context(), WireAuditOptions{
			JSONTransport: jsonTr,
			SOAPTransport: soapTr,
		})
		if err != nil {
			t.Fatalf("RunWireAudit() error = %v", err)
		}
		if report.JSONGetOK || report.JSONError == "" {
			t.Fatalf("expected JSON parse failure, got ok=%v err=%q", report.JSONGetOK, report.JSONError)
		}
		if report.SOAPAllActiveTripsSupported || report.SOAPError == "" {
			t.Fatalf("expected SOAP parse failure, got supported=%v err=%q", report.SOAPAllActiveTripsSupported, report.SOAPError)
		}
		if got := jsonRead.Load(); got > maxAllowedRead {
			t.Errorf("wire-audit JSON parse failure drained %d bytes, want <= %d", got, maxAllowedRead)
		}
		if got := soapRead.Load(); got > maxAllowedRead {
			t.Errorf("wire-audit SOAP parse failure drained %d bytes, want <= %d", got, maxAllowedRead)
		}
	})

	t.Run("coverage audit parse failure bounds drain", func(t *testing.T) {
		t.Parallel()

		gtfsZip := writeZipFile(t, map[string][]byte{
			"routes.txt": []byte("route_id,route_type\nR1,3\n"),
		})
		var covRead atomic.Int64
		tr := &trackingTransport{name: "json_get", contentType: "application/json", body: malformedJSON, bytesRead: &covRead}

		if _, err := RunCoverageAudit(t.Context(), tr, gtfsZip); err == nil {
			t.Fatal("RunCoverageAudit() = nil, want parse error")
		}
		if got := covRead.Load(); got > maxAllowedRead {
			t.Errorf("coverage-audit parse failure drained %d bytes, want <= %d", got, maxAllowedRead)
		}
	})

	t.Run("rail probe parse failure bounds drain", func(t *testing.T) {
		t.Parallel()

		var railRead atomic.Int64
		tr := &trackingTransport{name: "json_get", contentType: "application/json", body: malformedJSON, bytesRead: &railRead}
		stations := []gtfs.RailStation{{StopID: "S1", StopCode: "3700"}}

		report, err := RunRailProbe(t.Context(), tr, stations, RailProbeOptions{
			Window: 2 * time.Second,
			Passes: 1,
		})
		if err != nil {
			t.Fatalf("RunRailProbe() error = %v", err)
		}
		if report.ErrorCount != 1 {
			t.Fatalf("ErrorCount = %d, want 1", report.ErrorCount)
		}
		if got := railRead.Load(); got > maxAllowedRead {
			t.Errorf("rail-probe parse failure drained %d bytes, want <= %d", got, maxAllowedRead)
		}
	})
}

func countUnescapedPipes(line string) int {
	count := 0
	for i := range len(line) {
		if line[i] == '|' && (i == 0 || line[i-1] != '\\') {
			count++
		}
	}
	return count
}

func assertValidMarkdownTables(t *testing.T, md string) {
	t.Helper()
	var expectedPipes int
	for line := range strings.SplitSeq(md, "\n") {
		if strings.HasPrefix(line, "|") {
			if !strings.HasSuffix(line, "|") {
				t.Errorf("markdown table row was split or malformed: %q", line)
			}
			pipes := countUnescapedPipes(line)
			if expectedPipes == 0 {
				expectedPipes = pipes
			} else if pipes != expectedPipes {
				t.Errorf("markdown table row has %d unescaped '|' (want %d): %q", pipes, expectedPipes, line)
			}
		} else {
			expectedPipes = 0
		}
	}
}

func TestFormatMarkdown_SanitizesMultilineAndPipeErrorCells(t *testing.T) {
	t.Parallel()

	wireMD := (WireAuditReport{
		SOAPAttempted:       true,
		HTTPSProbeAttempted: true,
		ContentEncoding:     "gzip\n|bad",
		JSONError:           "json failed\nline2 | detail",
		SOAPError:           "soap fault\r\ncode | msg",
		HTTPSProbeError:     "tls error\npeer | cert",
		Warnings:            []string{"warn line 1\nwarn line 2"},
	}).FormatMarkdown()
	assertValidMarkdownTables(t, wireMD)
	for _, want := range []string{`json failed line2 \| detail`, `soap fault code \| msg`, `tls error peer \| cert`, "- warn line 1 warn line 2\n"} {
		if !strings.Contains(wireMD, want) {
			t.Errorf("wire markdown missing sanitized substring %q:\n%s", want, wireMD)
		}
	}

	gtfsMD := (GTFSAuditReport{
		PrimaryURL:        "https://gtfs.example/feed.zip",
		FallbackURL:       "https://fallback.example/feed.zip",
		FallbackAttempted: true,
		Attempts: []GTFSAttemptResult{
			{Attempt: 1, StatusCode: 502, Error: "attempt err\nline2 | pipe"},
		},
		ConditionalCheckAttempted: true,
		ConditionalError:          "cond err\nsecond | third",
		FallbackError:             "fb err\nrow2 | col",
	}).FormatMarkdown()
	assertValidMarkdownTables(t, gtfsMD)
	for _, want := range []string{`attempt err line2 \| pipe`, `cond err second \| third`, `fb err row2 \| col`} {
		if !strings.Contains(gtfsMD, want) {
			t.Errorf("gtfs markdown missing sanitized substring %q:\n%s", want, gtfsMD)
		}
	}

	railMD := (RailProbeReport{
		StationsProbed: 1,
		Passes:         1,
		ErrorCount:     1,
		Errors:         []string{"pass=0 stop=3700: first line\nsecond line"},
	}).FormatMarkdown()
	assertValidMarkdownTables(t, railMD)
	if !strings.Contains(railMD, "- pass=0 stop=3700: first line second line\n") {
		t.Errorf("rail markdown did not collapse multiline error bullet:\n%s", railMD)
	}
}

func TestRunAlertsAudit_JSONUsesSnakeCaseKeys(t *testing.T) {
	t.Parallel()

	feed := &gtfsrt.FeedMessage{
		Header: &gtfsrt.FeedHeader{
			GtfsRealtimeVersion: new("2.0"),
			Timestamp:           proto.Uint64(1774596600),
		},
		Entity: []*gtfsrt.FeedEntity{
			{
				Id: new("alert-json-1"),
				Alert: &gtfsrt.Alert{
					InformedEntity: []*gtfsrt.EntitySelector{
						{RouteId: new("480"), StopId: new("21455")},
					},
					HeaderText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{
							{Text: new("שיבוש בקו 480"), Language: new("he")},
						},
					},
				},
			},
		},
	}
	rawProto, err := proto.Marshal(feed)
	if err != nil {
		t.Fatalf("marshal alerts proto: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
		if _, writeErr := w.Write(rawProto); writeErr != nil {
			t.Errorf("write proto: %v", writeErr)
		}
	}))
	defer srv.Close()

	client := newTestUpstreamClient(t, srv.URL)
	fetcher, err := alerts.NewFetcher(client, srv.URL, "", "")
	if err != nil {
		t.Fatalf("alerts.NewFetcher: %v", err)
	}

	report, fixtures, err := RunAlertsAudit(t.Context(), fetcher, 10)
	if err != nil {
		t.Fatalf("RunAlertsAudit: %v", err)
	}

	rawReport, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("json.Marshal(report): %v", err)
	}
	var reportObj map[string]any
	if unmarshalErr := json.Unmarshal(rawReport, &reportObj); unmarshalErr != nil {
		t.Fatalf("json.Unmarshal(report): %v", unmarshalErr)
	}
	summaryObj, ok := reportObj["summary"].(map[string]any)
	if !ok {
		t.Fatalf("report.summary missing or not object: %s", string(rawReport))
	}
	for k := range summaryObj {
		if k != strings.ToLower(k) {
			t.Errorf("summary JSON key %q is not snake_case", k)
		}
	}
	for _, wantKey := range []string{
		"total_alerts",
		"unique_alerts",
		"with_route_id",
		"missing_route_id",
		"pct_text_only",
		"language_counts",
		"translation_block_counts",
		"empty_translation_block_counts",
		"feed_timestamp",
	} {
		if _, exists := summaryObj[wantKey]; !exists {
			t.Errorf("summary JSON missing key %q: %s", wantKey, string(rawReport))
		}
	}

	rawFixtures, err := json.Marshal(fixtures)
	if err != nil {
		t.Fatalf("json.Marshal(fixtures): %v", err)
	}
	var fixtureObjs []map[string]any
	if unmarshalErr := json.Unmarshal(rawFixtures, &fixtureObjs); unmarshalErr != nil {
		t.Fatalf("json.Unmarshal(fixtures): %v", unmarshalErr)
	}
	if len(fixtureObjs) != 1 {
		t.Fatalf("len(fixtureObjs) = %d, want 1", len(fixtureObjs))
	}
	for k := range fixtureObjs[0] {
		if k != strings.ToLower(k) {
			t.Errorf("fixture JSON key %q is not snake_case", k)
		}
	}
	for _, wantKey := range []string{"id", "header_text", "language", "route_ids", "stop_ids"} {
		if _, exists := fixtureObjs[0][wantKey]; !exists {
			t.Errorf("fixture JSON missing key %q: %s", wantKey, string(rawFixtures))
		}
	}
}

type countingStopTransport struct {
	calls atomic.Int32
	body  []byte
}

func (c *countingStopTransport) Name() string { return "json_get" }

func (c *countingStopTransport) FetchAllActiveTrips(_ context.Context) (siri.StreamResponse, error) {
	return siri.StreamResponse{}, io.EOF
}

func (c *countingStopTransport) FetchStopMonitoring(_ context.Context, _ string) (siri.StreamResponse, error) {
	c.calls.Add(1)
	return siri.StreamResponse{
		Body:        io.NopCloser(bytes.NewReader(c.body)),
		ContentType: "application/json",
		StatusCode:  http.StatusOK,
		FetchedAt:   time.Now().UTC(),
	}, nil
}

func TestRunRailProbe_PreCanceledContextDoesNotIssueRequests(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	tr := &countingStopTransport{body: []byte(`{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":[]}}}`)}
	stations := []gtfs.RailStation{{StopID: "S1", StopCode: "37001"}}

	report, err := RunRailProbe(ctx, tr, stations, RailProbeOptions{
		Window: 2 * time.Second,
		Passes: 1,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunRailProbe(pre-canceled) error = %v, want context.Canceled", err)
	}
	if report.TotalRequests != 0 {
		t.Errorf("TotalRequests = %d, want 0", report.TotalRequests)
	}
	if got := tr.calls.Load(); got != 0 {
		t.Errorf("transport calls = %d, want 0", got)
	}
}

func TestRunRailProbe_MalformedETADoesNotInflateCoverage(t *testing.T) {
	t.Parallel()

	payload := []byte(`{
  "Siri": {
    "ServiceDelivery": {
      "StopMonitoringDelivery": [
        {
          "MonitoredStopVisit": [
            {
              "MonitoredVehicleJourney": {
                "LineRef": "9001",
                "OperatorRef": "2",
                "FramedVehicleJourneyRef": {
                  "DataFrameRef": "2026-03-27",
                  "DatedVehicleJourneyRef": "RAIL-VALID"
                },
                "MonitoredCall": {
                  "StopPointRef": "37001",
                  "ExpectedArrivalTime": "2026-03-27T08:30:00+03:00"
                }
              }
            },
            {
              "MonitoredVehicleJourney": {
                "LineRef": "9002",
                "OperatorRef": "2",
                "FramedVehicleJourneyRef": {
                  "DataFrameRef": "2026-03-27",
                  "DatedVehicleJourneyRef": "RAIL-BAD-ETA"
                },
                "MonitoredCall": {
                  "StopPointRef": "37001",
                  "ExpectedArrivalTime": "N/A"
                }
              }
            }
          ]
        }
      ]
    }
  }
}`)

	tr := &countingStopTransport{body: payload}
	stations := []gtfs.RailStation{{StopID: "S1", StopCode: "37001"}}

	report, err := RunRailProbe(t.Context(), tr, stations, RailProbeOptions{
		Window: 2 * time.Second,
		Passes: 1,
	})
	if err != nil {
		t.Fatalf("RunRailProbe() error = %v", err)
	}
	if report.TotalVisits != 2 {
		t.Fatalf("TotalVisits = %d, want 2", report.TotalVisits)
	}
	if report.VisitsWithExpectedArrival != 1 {
		t.Errorf("VisitsWithExpectedArrival = %d, want 1 (malformed \"N/A\" must not count)", report.VisitsWithExpectedArrival)
	}
	if report.ExpectedArrivalCoveragePct != 50.0 {
		t.Errorf("ExpectedArrivalCoveragePct = %.2f, want 50.00", report.ExpectedArrivalCoveragePct)
	}
}
