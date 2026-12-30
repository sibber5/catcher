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
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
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

	// Rate cap validation (> 1.2 req/s must fail).
	if _, err := RunRailProbe(t.Context(), &fakeRailTransport{calls: map[string]int{}}, stations, RailProbeOptions{
		Window: 4 * time.Second, // 6 / 4 = 1.5 req/s > 1.2 req/s
		Passes: 3,
	}); err == nil {
		t.Fatalf("expected error for rate > 1.2 req/s")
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
		if md := report.FormatMarkdown(); strings.TrimSpace(md) == "" {
			st.Errorf("expected non-empty FormatMarkdown()")
		}
	})
}

func TestRunAlertsAudit_ReturnsSummaryAndFixtures(t *testing.T) {
	t.Parallel()

	feed := &gtfsrt.FeedMessage{
		Header: &gtfsrt.FeedHeader{
			GtfsRealtimeVersion: proto.String("2.0"),
			Timestamp:           proto.Uint64(1774596600),
		},
		Entity: []*gtfsrt.FeedEntity{
			{
				Id: proto.String("alert-1"),
				Alert: &gtfsrt.Alert{
					HeaderText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{
							{Text: proto.String("עיכוב בקו 480 לפרטים 050-1234567"), Language: proto.String("he")},
						},
					},
					DescriptionText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{
							{Text: proto.String("עבודות תשתית בירושלים"), Language: proto.String("he")},
						},
					},
				},
			},
			{
				Id: proto.String("alert-2"),
				Alert: &gtfsrt.Alert{
					InformedEntity: []*gtfsrt.EntitySelector{
						{RouteId: proto.String("R-1"), StopId: proto.String("S-1")},
					},
					HeaderText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{
							{Text: proto.String("Service delay"), Language: proto.String("en")},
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
	if md := report.FormatMarkdown(); strings.TrimSpace(md) == "" {
		t.Errorf("expected non-empty FormatMarkdown()")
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

	supported, errMsg := inspectSOAPAllActiveTrips(strings.NewReader(soap12Fault))
	if supported {
		t.Fatal("expected supported == false for SOAP 1.2 Fault")
	}
	const wantMsg = "AllActiveTrips not supported in SOAP 1.2"
	if errMsg != wantMsg {
		t.Fatalf("errMsg = %q, want %q", errMsg, wantMsg)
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

	supported, errMsg := inspectSOAPAllActiveTrips(strings.NewReader(emptyFault))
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
}
