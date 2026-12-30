// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gtfsrt "github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"

	"github.com/sibber5/catcher/services/relay/internal/alerts"
	"github.com/sibber5/catcher/services/relay/internal/probe"
	"github.com/sibber5/catcher/services/relay/internal/siri"
	"github.com/sibber5/catcher/services/relay/internal/version"
)

func writeTestGTFSZip(t *testing.T) string {
	t.Helper()
	files := map[string]string{
		"agency.txt": "agency_id,agency_name,agency_url,agency_timezone\n" +
			"3,Egged,https://egged.co.il,Asia/Jerusalem\n" +
			"2,Israel Railways,https://rail.co.il,Asia/Jerusalem\n",
		"routes.txt": "route_id,agency_id,route_short_name,route_long_name,route_type\n" +
			"101,3,101,Tel Aviv - Haifa,3\n" +
			"R1,2,1,Tel Aviv - Jerusalem,2\n",
		"calendar.txt": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
			"SVC1,1,1,1,1,1,1,1,20260301,20260430\n",
		"stops.txt": "stop_id,stop_code,stop_name,stop_lat,stop_lon\n" +
			"S1,30001,Tel Aviv Central,32.0853,34.7818\n" +
			"S2,30002,Haifa Hof HaCarmel,32.7940,34.9596\n" +
			"RS1,3700,Tel Aviv Savidor,32.0836,34.7983\n" +
			"RS2,680,Jerusalem Navon,31.7889,35.2030\n",
		"trips.txt": "route_id,service_id,trip_id,shape_id\n" +
			"101,SVC1,T1,SH1\n" +
			"R1,SVC1,TR1,\n",
		"stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence,shape_dist_traveled\n" +
			"T1,08:00:00,08:00:00,S1,1,0\n" +
			"T1,09:00:00,09:00:00,S2,2,1000\n" +
			"TR1,08:00:00,08:00:00,RS1,1,\n" +
			"TR1,09:00:00,09:00:00,RS2,2,\n",
		"shapes.txt": "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence,shape_dist_traveled\n" +
			"SH1,32.0853,34.7818,1,0\n" +
			"SH1,32.7940,34.9596,2,1000\n",
	}

	zipPath := filepath.Join(t.TempDir(), "gtfs.zip")
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, body := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatalf("create zip entry %s: %v", name, err)
		}
		if _, writeErr := w.Write([]byte(body)); writeErr != nil {
			t.Fatalf("write zip entry %s: %v", name, writeErr)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close zip: %v", err)
	}
	if err := os.WriteFile(zipPath, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write gtfs zip: %v", err)
	}
	return zipPath
}

func gzipTestBytes(t *testing.T, data []byte) []byte {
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

func mustURLHost(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse url %q: %v", rawURL, err)
	}
	return u.Host
}

func runRootCmd(t *testing.T, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	cmd := NewRootCmd()
	cmd.SetOut(&outBuf)
	cmd.SetErr(&errBuf)
	cmd.SetArgs(args)
	err = cmd.ExecuteContext(t.Context())
	return outBuf.String(), errBuf.String(), err
}

func TestCLI_VersionOutputsToStdout(t *testing.T) {
	t.Parallel()

	stdout, stderr, err := runRootCmd(t, "version")
	if err != nil {
		t.Fatalf("version returned error: %v (stderr=%q)", err, stderr)
	}
	if !strings.Contains(stdout, version.Version) {
		t.Fatalf("version stdout = %q, want to contain %q", stdout, version.Version)
	}
	if stderr != "" {
		t.Fatalf("version stderr = %q, want empty", stderr)
	}
}

func TestCLI_SynthSiriEndToEnd(t *testing.T) {
	t.Parallel()

	zipPath := writeTestGTFSZip(t)
	outFile := filepath.Join(t.TempDir(), "synth_siri.json")

	stdout, stderr, err := runRootCmd(t,
		"synth-siri",
		"--gtfs-zip", zipPath,
		"--time", "2026-03-27T08:30:00+03:00",
		"--max-trips", "200",
		"--seed", "42",
		"--output", "json",
		"--out", outFile,
	)
	if err != nil {
		t.Fatalf("synth-siri returned error: %v (stderr=%q)", err, stderr)
	}

	var summary probe.SynthSummary
	if decodeErr := json.Unmarshal([]byte(stdout), &summary); decodeErr != nil {
		t.Fatalf("stdout is not valid JSON summary: %v\nstdout=%s", decodeErr, stdout)
	}
	if summary.TripsEmitted != 2 {
		t.Fatalf("TripsEmitted = %d, want 2", summary.TripsEmitted)
	}

	f, openErr := os.Open(outFile) //nolint:gosec // G304: test temp file path from t.TempDir().
	if openErr != nil {
		t.Fatalf("open synth output: %v", openErr)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			t.Errorf("close synth output: %v", closeErr)
		}
	}()

	visits, parseErr := siri.ParseJSONVisits(f)
	if parseErr != nil {
		t.Fatalf("ParseJSONVisits failed: %v", parseErr)
	}
	if len(visits) != 2 {
		t.Fatalf("parsed visits = %d, want 2", len(visits))
	}
}

func TestCLI_WireAuditAndAlertsAuditAgainstMockServers(t *testing.T) {
	t.Parallel()

	const (
		siriAPIKey      = "super-secret-siri-key-98765"
		alertsAuthName  = "X-Mot-Alerts-Key"
		alertsAuthValue = "super-secret-alerts-token-54321"
	)

	jsonPayload := gzipTestBytes(t, []byte(`{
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
                "MonitoredCall": {"StopPointRef": "30001", "ExpectedArrivalTime": "2026-03-27T08:35:00+03:00"}
              }
            }
          ]
        }
      ]
    }
  }
}`))

	siriSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("Key") != siriAPIKey {
			http.Error(w, "missing key", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(jsonPayload); err != nil {
			t.Errorf("write json payload: %v", err)
		}
	}))
	defer siriSrv.Close()

	soapPayload := []byte(`<?xml version="1.0" encoding="utf-8"?>
<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">
  <soapenv:Body>
    <GetStopMonitoringResponse>
      <Answer>
        <StopMonitoringDelivery>
          <Status>true</Status>
          <MonitoredStopVisit>
            <MonitoredVehicleJourney>
              <LineRef>101</LineRef>
              <OperatorRef>3</OperatorRef>
              <MonitoredCall><StopPointRef>30001</StopPointRef></MonitoredCall>
            </MonitoredVehicleJourney>
          </MonitoredStopVisit>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringResponse>
  </soapenv:Body>
</soapenv:Envelope>`)

	soapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "expected POST", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/xml; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(soapPayload); err != nil {
			t.Errorf("write soap payload: %v", err)
		}
	}))
	defer soapSrv.Close()

	langHe := "he"
	headerHe := "שיבושי תנועה בקו 101"
	descHe := "פרטים בטלפון 050-123-4567 או info@example.com"
	feedMsg := &gtfsrt.FeedMessage{
		Header: &gtfsrt.FeedHeader{
			GtfsRealtimeVersion: new("2.0"),
			Timestamp:           proto.Uint64(1774590000),
		},
		Entity: []*gtfsrt.FeedEntity{
			{
				Id: new("alert-1"),
				Alert: &gtfsrt.Alert{
					HeaderText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{
							{Text: &headerHe, Language: &langHe},
						},
					},
					DescriptionText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{
							{Text: &descHe, Language: &langHe},
						},
					},
				},
			},
		},
	}
	rawAlerts, marshalErr := proto.Marshal(feedMsg)
	if marshalErr != nil {
		t.Fatalf("marshal alerts feed: %v", marshalErr)
	}
	gzAlerts := gzipTestBytes(t, rawAlerts)

	alertsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(alertsAuthName) != alertsAuthValue {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(gzAlerts); err != nil {
			t.Errorf("write alerts payload: %v", err)
		}
	}))
	defer alertsSrv.Close()

	allowedHosts := strings.Join([]string{
		mustURLHost(t, siriSrv.URL),
		mustURLHost(t, soapSrv.URL),
		mustURLHost(t, alertsSrv.URL),
	}, ",")

	wireOut, wireErrOut, wireErr := runRootCmd(t,
		"wire-audit",
		"--allow-any-bind",
		"--json-url", siriSrv.URL,
		"--soap-url", soapSrv.URL,
		"--key", siriAPIKey,
		"--output", "markdown",
		"--allow-plain-http",
		"--allowed-plain-http-host", allowedHosts,
	)
	if wireErr != nil {
		t.Fatalf("wire-audit failed: %v (stderr=%q)", wireErr, wireErrOut)
	}
	if strings.TrimSpace(wireOut) == "" || !strings.Contains(wireOut, "AllActiveTripsFilter") || !strings.Contains(wireOut, "true") {
		t.Fatalf("unexpected wire-audit markdown output:\n%s", wireOut)
	}
	if strings.Contains(wireOut, siriAPIKey) || strings.Contains(wireErrOut, siriAPIKey) {
		t.Fatalf("wire-audit leaked API key! stdout=%q stderr=%q", wireOut, wireErrOut)
	}

	fixturesFile := filepath.Join(t.TempDir(), "hebrew_alerts_30.json")
	alertsOut, alertsErrOut, alertsErr := runRootCmd(t,
		"alerts-audit",
		"--bind-ip", "127.0.0.1",
		"--alerts-url", alertsSrv.URL,
		"--auth-header-name", alertsAuthName,
		"--auth-header-value", alertsAuthValue,
		"--out-fixtures", fixturesFile,
		"--max-fixtures", "30",
		"--output", "json",
		"--allow-plain-http",
		"--allowed-plain-http-host", allowedHosts,
	)
	if alertsErr != nil {
		t.Fatalf("alerts-audit failed: %v (stderr=%q)", alertsErr, alertsErrOut)
	}
	if strings.Contains(alertsOut, alertsAuthValue) || strings.Contains(alertsErrOut, alertsAuthValue) {
		t.Fatalf("alerts-audit leaked auth header value! stdout=%q stderr=%q", alertsOut, alertsErrOut)
	}

	var report probe.AlertsAuditReport
	if unmarshalErr := json.Unmarshal([]byte(alertsOut), &report); unmarshalErr != nil {
		t.Fatalf("alerts-audit stdout invalid JSON: %v\nstdout=%s", unmarshalErr, alertsOut)
	}
	if report.FixturesExported != 1 {
		t.Fatalf("FixturesExported = %d, want 1", report.FixturesExported)
	}

	rawFixtures, readErr := os.ReadFile(fixturesFile) //nolint:gosec // G304: test temp file path from t.TempDir().
	if readErr != nil {
		t.Fatalf("read fixtures file: %v", readErr)
	}
	var fixtures []alerts.SanitizedAlert
	if unmarshalErr := json.Unmarshal(rawFixtures, &fixtures); unmarshalErr != nil {
		t.Fatalf("fixtures file invalid JSON: %v\ncontent=%s", unmarshalErr, string(rawFixtures))
	}
	if len(fixtures) != 1 {
		t.Fatalf("len(fixtures) = %d, want 1", len(fixtures))
	}
	if strings.Contains(fixtures[0].DescriptionText, "050-123-4567") || strings.Contains(fixtures[0].DescriptionText, "info@example.com") {
		t.Fatalf("fixture PII was not scrubbed: %q", fixtures[0].DescriptionText)
	}
}

func TestCLI_InvalidFlagsSilenceUsageAndReturnError(t *testing.T) {
	t.Parallel()

	stdout, stderr, err := runRootCmd(t, "synth-siri", "--gtfs-zip", filepath.Join(t.TempDir(), "missing.zip"), "--out", filepath.Join(t.TempDir(), "out.json"))
	if err == nil {
		t.Fatal("expected error for missing gtfs zip, got nil")
	}
	if strings.Contains(stdout, "Usage:") || strings.Contains(stderr, "Usage:") {
		t.Fatalf("expected SilenceUsage to suppress usage spam, got stdout=%q stderr=%q", stdout, stderr)
	}
	if strings.Contains(stderr, "Error:") {
		t.Fatalf("expected SilenceErrors to suppress Cobra default error output, got stderr=%q", stderr)
	}

	// Also verify invalid output format returns an error without usage output.
	stdout, stderr, err = runRootCmd(t, "version", "--output", "xml")
	if err == nil {
		t.Fatal("expected error for invalid --output format, got nil")
	}
	if strings.Contains(stdout, "Usage:") || strings.Contains(stderr, "Usage:") {
		t.Fatalf("expected SilenceUsage on invalid --output, got stdout=%q stderr=%q", stdout, stderr)
	}
}

func TestCLI_CoverageAuditAndGTFSAuditAgainstMockServers(t *testing.T) {
	t.Parallel()

	zipPath := writeTestGTFSZip(t)
	siriPayload := gzipTestBytes(t, []byte(`{
  "Siri": {
    "ServiceDelivery": {
      "StopMonitoringDelivery": [
        {
          "MonitoredStopVisit": [
            {
              "MonitoredVehicleJourney": {
                "LineRef": "101",
                "OperatorRef": "3",
                "VehicleLocation": {"Latitude": "32.0853", "Longitude": "34.7818"}
              }
            }
          ]
        }
      ]
    }
  }
}`))
	siriSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(siriPayload); err != nil {
			t.Errorf("write coverage siri: %v", err)
		}
	}))
	defer siriSrv.Close()

	gtfsBytes, readErr := os.ReadFile(zipPath) //nolint:gosec // G304: test temp file path from t.TempDir().
	if readErr != nil {
		t.Fatalf("read test gtfs zip: %v", readErr)
	}
	var gtfsPlainHits atomic.Int32
	gtfsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gtfsPlainHits.Add(1)
		if r.Header.Get("If-None-Match") == `"etag-v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"etag-v1"`)
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			if _, err := w.Write(gtfsBytes); err != nil {
				t.Errorf("write gtfs bytes: %v", err)
			}
		}
	}))
	defer gtfsSrv.Close()

	allowed := mustURLHost(t, siriSrv.URL) + "," + mustURLHost(t, gtfsSrv.URL)

	covOut, covErrOut, covErr := runRootCmd(t,
		"coverage-audit",
		"--bind-ip", "127.0.0.1",
		"--json-url", siriSrv.URL,
		"--key", "cov-key",
		"--gtfs-zip", zipPath,
		"--allow-plain-http",
		"--allowed-plain-http-host", allowed,
	)
	if covErr != nil {
		t.Fatalf("coverage-audit failed: %v (stderr=%q)", covErr, covErrOut)
	}
	var covReport probe.CoverageAuditReport
	if err := json.Unmarshal([]byte(covOut), &covReport); err != nil {
		t.Fatalf("coverage-audit stdout invalid JSON: %v\nstdout=%s", err, covOut)
	}
	if covReport.MatchedVisits != 1 {
		t.Fatalf("MatchedVisits = %d, want 1", covReport.MatchedVisits)
	}

	// gtfs-audit must reject plain HTTP URLs up front with a usage error (exit 2)
	// without issuing any primary download attempts, even when --allow-plain-http is set.
	var plainOut, plainErrOut bytes.Buffer
	plainCode := execute(t.Context(), []string{
		"gtfs-audit",
		"--allow-any-bind",
		"--primary-url", gtfsSrv.URL,
		"--fallback-url", gtfsSrv.URL,
		"--attempts", "1",
		"--attempt-timeout", "10s",
		"--allow-plain-http",
		"--allowed-plain-http-host", allowed,
	}, &plainOut, &plainErrOut)
	if plainCode != 2 {
		t.Fatalf("gtfs-audit plain HTTP exit=%d, want 2 (stdout=%q stderr=%q)", plainCode, plainOut.String(), plainErrOut.String())
	}
	if gtfsPlainHits.Load() != 0 {
		t.Fatalf("gtfs-audit made %d requests on invalid plain HTTP URL, want 0", gtfsPlainHits.Load())
	}

	gtfsTLSSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") == `"etag-v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"etag-v1"`)
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			if _, err := w.Write(gtfsBytes); err != nil {
				t.Errorf("write tls gtfs bytes: %v", err)
			}
		}
	}))
	defer gtfsTLSSrv.Close()

	pool := x509.NewCertPool()
	pool.AddCert(gtfsTLSSrv.Certificate())
	var gtfsOut, gtfsErrOut bytes.Buffer
	gtfsCmd := newGTFSAuditCmd(&rootOptions{
		bindIP:                "127.0.0.1",
		outputFormat:          OutputFormatJSON,
		allowPlainHTTP:        true,
		allowedPlainHTTPHosts: []string{mustURLHost(t, gtfsTLSSrv.URL)},
		rootCAs:               pool,
	})
	gtfsCmd.SetOut(&gtfsOut)
	gtfsCmd.SetErr(&gtfsErrOut)
	gtfsCmd.SetArgs([]string{
		"--primary-url", gtfsTLSSrv.URL,
		"--fallback-url", gtfsTLSSrv.URL,
		"--attempts", "1",
		"--attempt-timeout", "10s",
	})
	if gtfsErr := gtfsCmd.ExecuteContext(t.Context()); gtfsErr != nil {
		t.Fatalf("gtfs-audit TLS failed: %v (stderr=%q)", gtfsErr, gtfsErrOut.String())
	}
	var gtfsReport probe.GTFSAuditReport
	if err := json.Unmarshal(gtfsOut.Bytes(), &gtfsReport); err != nil {
		t.Fatalf("gtfs-audit stdout invalid JSON: %v\nstdout=%s", err, gtfsOut.String())
	}
	if !gtfsReport.Conditional304Supported || !gtfsReport.FallbackReachable {
		t.Fatalf("unexpected gtfs report: %+v", gtfsReport)
	}
}

func TestCLI_RailProbeModesAndPerRequestTimeout(t *testing.T) {
	t.Parallel()

	var reqCount atomic.Int32
	jsonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqCount.Add(1)
		stop := r.URL.Query().Get("MonitoringRef")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		payload := map[string]any{
			"Siri": map[string]any{
				"ServiceDelivery": map[string]any{
					"StopMonitoringDelivery": []map[string]any{
						{
							"MonitoredStopVisit": []map[string]any{
								{
									"MonitoredVehicleJourney": map[string]any{
										"LineRef":     "R1",
										"OperatorRef": "2",
										"FramedVehicleJourneyRef": map[string]any{
											"DataFrameRef":           "2026-03-27",
											"DatedVehicleJourneyRef": "TR1",
										},
										"MonitoredCall": map[string]any{
											"StopPointRef":        stop,
											"ExpectedArrivalTime": "2026-03-27T08:45:00+03:00",
										},
									},
								},
							},
						},
					},
				},
			},
		}
		if err := json.NewEncoder(w).Encode(payload); err != nil {
			t.Errorf("write rail json: %v", err)
		}
	}))
	defer jsonSrv.Close()

	stopsFile := filepath.Join(t.TempDir(), "stops.txt")
	if err := os.WriteFile(stopsFile, []byte("# Israel Railways\n3700\n680\n"), 0o600); err != nil {
		t.Fatalf("write stops file: %v", err)
	}

	// Verify --timeout (400ms) is per-HTTP-request, not a total command deadline:
	// 2 stations over 1800ms window takes ~900ms wall time, well over 400ms.
	start := time.Now()
	out, errOut, err := runRootCmd(t,
		"rail-probe",
		"--bind-ip", "127.0.0.1",
		"--mode", "json_get",
		"--url", jsonSrv.URL,
		"--key", "rail-secret-key",
		"--stops-file", stopsFile,
		"--window", "1800ms",
		"--passes", "1",
		"--timeout", "400ms",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, jsonSrv.URL),
	)
	if err != nil {
		t.Fatalf("rail-probe json_get failed: %v (stderr=%q)", err, errOut)
	}
	if time.Since(start) < 500*time.Millisecond {
		t.Fatalf("expected staggered rail probe to exceed per-request timeout; elapsed=%s", time.Since(start))
	}
	var report probe.RailProbeReport
	if unmarshalErr := json.Unmarshal([]byte(out), &report); unmarshalErr != nil {
		t.Fatalf("rail-probe stdout invalid JSON: %v\nstdout=%s", unmarshalErr, out)
	}
	if report.SuccessCount != 2 || reqCount.Load() != 2 {
		t.Fatalf("SuccessCount=%d reqCount=%d, want 2", report.SuccessCount, reqCount.Load())
	}
	if strings.Contains(out, "rail-secret-key") || strings.Contains(errOut, "rail-secret-key") {
		t.Fatalf("rail-probe leaked API key")
	}

	// Verify mutually exclusive --gtfs-zip and --stops-file fails.
	_, _, mutexErr := runRootCmd(t,
		"rail-probe",
		"--mode", "json",
		"--url", jsonSrv.URL,
		"--key", "rail-secret-key",
		"--stops-file", stopsFile,
		"--gtfs-zip", filepath.Join(t.TempDir(), "unused.zip"),
	)
	if mutexErr == nil {
		t.Fatal("expected error when both --gtfs-zip and --stops-file are provided")
	}

	// Verify soap mode works with --gtfs-zip and defaults --requestor-ref to --key.
	var sawRequestorRef atomic.Bool
	soapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		if _, copyErr := buf.ReadFrom(r.Body); copyErr != nil {
			t.Errorf("read soap body: %v", copyErr)
		}
		if strings.Contains(buf.String(), "<siri:RequestorRef>rail-soap-key</siri:RequestorRef>") {
			sawRequestorRef.Store(true)
		}
		w.Header().Set("Content-Type", "text/xml; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if _, writeErr := w.Write([]byte(`<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"><soapenv:Body><GetStopMonitoringServiceResponse><Answer><StopMonitoringDelivery><Status>true</Status></StopMonitoringDelivery></Answer></GetStopMonitoringServiceResponse></soapenv:Body></soapenv:Envelope>`)); writeErr != nil {
			t.Errorf("write soap response: %v", writeErr)
		}
	}))
	defer soapSrv.Close()

	zipPath := writeTestGTFSZip(t)
	soapOut, soapErrOut, soapErr := runRootCmd(t,
		"rail-probe",
		"--allow-any-bind",
		"--mode", "soap",
		"--url", soapSrv.URL,
		"--key", "rail-soap-key",
		"--gtfs-zip", zipPath,
		"--window", "1800ms",
		"--passes", "1",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, soapSrv.URL),
	)
	if soapErr != nil {
		t.Fatalf("rail-probe soap failed: %v (stderr=%q)", soapErr, soapErrOut)
	}
	if !sawRequestorRef.Load() {
		t.Fatalf("expected SOAP RequestorRef to default to --key")
	}
	if strings.Contains(soapOut, "rail-soap-key") || strings.Contains(soapErrOut, "rail-soap-key") {
		t.Fatalf("rail-probe soap leaked key")
	}

	// Verify soap mode accepts --requestor-ref without requiring --key (L1).
	var sawStandaloneRef atomic.Bool
	soapRefSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var buf bytes.Buffer
		if _, copyErr := buf.ReadFrom(r.Body); copyErr != nil {
			t.Errorf("read soap body: %v", copyErr)
		}
		if strings.Contains(buf.String(), "<siri:RequestorRef>standalone-soap-ref</siri:RequestorRef>") {
			sawStandaloneRef.Store(true)
		}
		w.Header().Set("Content-Type", "text/xml; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if _, writeErr := w.Write([]byte(`<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"><soapenv:Body><GetStopMonitoringServiceResponse><Answer><StopMonitoringDelivery><Status>true</Status></StopMonitoringDelivery></Answer></GetStopMonitoringServiceResponse></soapenv:Body></soapenv:Envelope>`)); writeErr != nil {
			t.Errorf("write soap response: %v", writeErr)
		}
	}))
	defer soapRefSrv.Close()

	_, soapRefErrOut, soapRefErr := runRootCmd(t,
		"rail-probe",
		"--allow-any-bind",
		"--mode", "soap",
		"--url", soapRefSrv.URL,
		"--requestor-ref", "standalone-soap-ref",
		"--stops-file", stopsFile,
		"--window", "1800ms",
		"--passes", "1",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, soapRefSrv.URL),
	)
	if soapRefErr != nil {
		t.Fatalf("rail-probe soap with --requestor-ref only failed: %v (stderr=%q)", soapRefErr, soapRefErrOut)
	}
	if !sawStandaloneRef.Load() {
		t.Fatal("expected standalone --requestor-ref to be sent in SOAP envelope")
	}
}

func TestCLI_DetailLevelParamAndJitterSecFlags(t *testing.T) {
	t.Parallel()

	var sawDetailParam atomic.Bool
	siriSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("StopMonitoringDetailLevel") == "normal" {
			sawDetailParam.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"Status":true,"StopMonitoringDelivery":[]}}}`)); err != nil {
			t.Errorf("write json: %v", err)
		}
	}))
	defer siriSrv.Close()

	_, errOut, err := runRootCmd(t,
		"wire-audit",
		"--allow-any-bind",
		"--json-url", siriSrv.URL,
		"--key", "k",
		"--detail-level-param", "StopMonitoringDetailLevel",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, siriSrv.URL),
	)
	if err != nil {
		t.Fatalf("wire-audit with --detail-level-param failed: %v (stderr=%q)", err, errOut)
	}
	if !sawDetailParam.Load() {
		t.Fatal("expected StopMonitoringDetailLevel=normal query param to be sent")
	}

	zipPath := writeTestGTFSZip(t)
	outFile := filepath.Join(t.TempDir(), "jitter.json")
	_, jitterErrOut, jitterErr := runRootCmd(t,
		"synth-siri",
		"--gtfs-zip", zipPath,
		"--time", "2026-03-27T08:30:00+03:00",
		"--jitter-sec", "15",
		"--out", outFile,
	)
	if jitterErr != nil {
		t.Fatalf("synth-siri --jitter-sec 15 failed: %v (stderr=%q)", jitterErr, jitterErrOut)
	}

	_, _, negJitterErr := runRootCmd(t,
		"synth-siri",
		"--gtfs-zip", zipPath,
		"--jitter-sec", "-1",
		"--out", outFile,
	)
	if negJitterErr == nil || !isUsageError(negJitterErr) {
		t.Fatalf("synth-siri --jitter-sec -1 err = %v, want usage error", negJitterErr)
	}
}

func TestCLI_EnvVarFallbacksAndExitCodes(t *testing.T) {
	const (
		envSiriKey = "env-secret-siri-key"
		envAlerts  = "env-secret-alerts-val"
	)

	var seenKey atomic.Bool
	siriSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("Key") == envSiriKey {
			seenKey.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":[]}}}`)); err != nil {
			t.Errorf("write empty siri: %v", err)
		}
	}))
	defer siriSrv.Close()

	var seenAlertsAuth atomic.Bool
	emptyFeed, marshalErr := proto.Marshal(&gtfsrt.FeedMessage{
		Header: &gtfsrt.FeedHeader{GtfsRealtimeVersion: new("2.0")},
	})
	if marshalErr != nil {
		t.Fatalf("marshal empty alerts feed: %v", marshalErr)
	}
	alertsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Test-Auth") == envAlerts {
			seenAlertsAuth.Store(true)
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(emptyFeed); err != nil {
			t.Errorf("write empty alerts: %v", err)
		}
	}))
	defer alertsSrv.Close()

	t.Setenv("CATCHER_RELAY_BIND_IP", "127.0.0.1")
	t.Setenv("CATCHER_RELAY_SIRI_URL", siriSrv.URL)
	t.Setenv("CATCHER_RELAY_SIRI_KEY", envSiriKey)
	t.Setenv("CATCHER_RELAY_ALERTS_URL", alertsSrv.URL)
	t.Setenv("CATCHER_RELAY_ALERTS_AUTH_HEADER_NAME", "X-Test-Auth")
	t.Setenv("CATCHER_RELAY_ALERTS_AUTH_HEADER_VALUE", envAlerts)

	var stdout, stderr bytes.Buffer
	code := execute(t.Context(), []string{
		"wire-audit",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, siriSrv.URL),
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("execute wire-audit via env vars exit=%d, want 0 (stderr=%s)", code, stderr.String())
	}
	if !seenKey.Load() {
		t.Fatal("expected CATCHER_RELAY_SIRI_KEY env var fallback to be sent")
	}
	if strings.Contains(stdout.String(), envSiriKey) || strings.Contains(stderr.String(), envSiriKey) {
		t.Fatal("env key leaked to output")
	}

	stdout.Reset()
	stderr.Reset()
	code = execute(t.Context(), []string{
		"alerts-audit",
		"--out-fixtures", "",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, alertsSrv.URL),
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("execute alerts-audit via env vars exit=%d, want 0 (stderr=%s)", code, stderr.String())
	}
	if !seenAlertsAuth.Load() {
		t.Fatal("expected CATCHER_RELAY_ALERTS_AUTH_HEADER_VALUE env var fallback to be sent")
	}
	if strings.Contains(stdout.String(), envAlerts) || strings.Contains(stderr.String(), envAlerts) {
		t.Fatal("env alerts auth value leaked to output")
	}

	// Usage errors exit with code 2 (unknown flag, unknown command, invalid flag parse).
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "unknown flag", args: []string{"--nonexistent-flag"}},
		{name: "unknown command", args: []string{"nonexistent-subcommand"}},
		{name: "invalid flag value", args: []string{"rail-probe", "--passes=not-an-int"}},
		{name: "allow plain http without host allowlist", args: []string{"wire-audit", "--allow-any-bind", "--allow-plain-http", "--json-url", siriSrv.URL, "--key", "k"}},
	} {
		stdout.Reset()
		stderr.Reset()
		code = execute(t.Context(), tc.args, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("%s exit=%d, want 2 (stderr=%s)", tc.name, code, stderr.String())
		}
	}

	// Runtime error exits with code 1.
	stdout.Reset()
	stderr.Reset()
	code = execute(t.Context(), []string{
		"synth-siri",
		"--gtfs-zip", filepath.Join(t.TempDir(), "does-not-exist.zip"),
		"--out", filepath.Join(t.TempDir(), "out.json"),
	}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("runtime failure exit=%d, want 1 (stderr=%s)", code, stderr.String())
	}

	// Runtime OS EINVAL ("invalid argument") must not be misclassified as a usage error.
	if isUsageError(errors.New("open /tmp/file: invalid argument")) {
		t.Fatal("isUsageError misclassified runtime invalid argument (EINVAL) as a usage error")
	}
}

func TestCLI_FailClosedBindIP(t *testing.T) {
	t.Setenv("CATCHER_RELAY_BIND_IP", "")
	t.Setenv("CATCHER_RELAY_ALLOW_ANY_BIND", "")

	siriSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":[]}}}`)); err != nil {
			t.Errorf("write empty siri: %v", err)
		}
	}))
	defer siriSrv.Close()

	var stdout, stderr bytes.Buffer
	code := execute(t.Context(), []string{
		"wire-audit",
		"--json-url", siriSrv.URL,
		"--key", "test-key",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, siriSrv.URL),
	}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("wire-audit without --bind-ip or --allow-any-bind exit=%d, want 2 (stderr=%s)", code, stderr.String())
	}

	// Offline commands remain unaffected without --bind-ip.
	stdout.Reset()
	stderr.Reset()
	if verCode := execute(t.Context(), []string{"version"}, &stdout, &stderr); verCode != 0 {
		t.Fatalf("version without --bind-ip exit=%d, want 0 (stderr=%s)", verCode, stderr.String())
	}

	zipPath := writeTestGTFSZip(t)
	outFile := filepath.Join(t.TempDir(), "synth.json")
	stdout.Reset()
	stderr.Reset()
	if synthCode := execute(t.Context(), []string{
		"synth-siri",
		"--gtfs-zip", zipPath,
		"--time", "2026-03-27T08:30:00+03:00",
		"--out", outFile,
	}, &stdout, &stderr); synthCode != 0 {
		t.Fatalf("synth-siri without --bind-ip exit=%d, want 0 (stderr=%s)", synthCode, stderr.String())
	}

	// Env fallback CATCHER_RELAY_ALLOW_ANY_BIND=true permits wire-audit without --bind-ip.
	t.Setenv("CATCHER_RELAY_ALLOW_ANY_BIND", "true")
	stdout.Reset()
	stderr.Reset()
	if envCode := execute(t.Context(), []string{
		"wire-audit",
		"--json-url", siriSrv.URL,
		"--key", "test-key",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, siriSrv.URL),
	}, &stdout, &stderr); envCode != 0 {
		t.Fatalf("wire-audit with CATCHER_RELAY_ALLOW_ANY_BIND=true exit=%d, want 0 (stderr=%s)", envCode, stderr.String())
	}

	// Explicit --allow-any-bind=false overrides env var back to fail-closed exit code 2.
	stdout.Reset()
	stderr.Reset()
	if overrideCode := execute(t.Context(), []string{
		"wire-audit",
		"--allow-any-bind=false",
		"--json-url", siriSrv.URL,
		"--key", "test-key",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, siriSrv.URL),
	}, &stdout, &stderr); overrideCode != 2 {
		t.Fatalf("wire-audit with --allow-any-bind=false override exit=%d, want 2 (stderr=%s)", overrideCode, stderr.String())
	}

	// Invalid CATCHER_RELAY_ALLOW_ANY_BIND value exits with usage code 2.
	t.Setenv("CATCHER_RELAY_ALLOW_ANY_BIND", "not-a-bool")
	stdout.Reset()
	stderr.Reset()
	if badEnvCode := execute(t.Context(), []string{"version"}, &stdout, &stderr); badEnvCode != 2 {
		t.Fatalf("invalid CATCHER_RELAY_ALLOW_ANY_BIND exit=%d, want 2 (stderr=%s)", badEnvCode, stderr.String())
	}

	// Invalid --bind-ip literals exit with usage code 2 without issuing requests.
	t.Setenv("CATCHER_RELAY_ALLOW_ANY_BIND", "")
	for _, badBindIP := range []string{"not-an-ip", "0.0.0.0"} {
		stdout.Reset()
		stderr.Reset()
		code := execute(t.Context(), []string{
			"wire-audit",
			"--bind-ip", badBindIP,
			"--json-url", siriSrv.URL,
			"--key", "test-key",
			"--allow-plain-http",
			"--allowed-plain-http-host", mustURLHost(t, siriSrv.URL),
		}, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("wire-audit --bind-ip=%s exit=%d, want 2 (stderr=%s)", badBindIP, code, stderr.String())
		}
	}
}

func TestCLI_StopsFileBOMStrippingAndConfigValidationExitCode2(t *testing.T) {
	t.Parallel()

	t.Run("loadStopsFile strips UTF-8 BOM from first line", func(t *testing.T) {
		t.Parallel()
		stopsPath := filepath.Join(t.TempDir(), "bom_stops.txt")
		if err := os.WriteFile(stopsPath, []byte("\xef\xbb\xbf3700\n# comment\n680\n"), 0o600); err != nil {
			t.Fatalf("write BOM stops file: %v", err)
		}
		stations, err := loadStopsFile(stopsPath)
		if err != nil {
			t.Fatalf("loadStopsFile() error = %v", err)
		}
		if len(stations) != 2 || stations[0].StopCode != "3700" || stations[1].StopCode != "680" {
			t.Fatalf("stations = %+v, want [3700, 680] without BOM", stations)
		}
	})

	t.Run("transport and fetcher config validation failures exit with code 2", func(t *testing.T) {
		t.Parallel()
		zipPath := writeTestGTFSZip(t)
		stopsPath := filepath.Join(t.TempDir(), "stops.txt")
		if err := os.WriteFile(stopsPath, []byte("3700\n"), 0o600); err != nil {
			t.Fatalf("write stops file: %v", err)
		}
		twoStopsPath := filepath.Join(t.TempDir(), "two_stops.txt")
		if err := os.WriteFile(twoStopsPath, []byte("3700\n680\n"), 0o600); err != nil {
			t.Fatalf("write two stops file: %v", err)
		}

		cases := []struct {
			name string
			args []string
		}{
			{
				name: "wire-audit invalid detail-level-param",
				args: []string{"wire-audit", "--allow-any-bind", "--json-url", "https://mot.example", "--key", "k", "--detail-level-param", "OperatorRef"},
			},
			{
				name: "wire-audit invalid soap-action CRLF",
				args: []string{"wire-audit", "--allow-any-bind", "--json-url", "https://mot.example", "--soap-url", "https://mot.example/soap", "--key", "k", "--soap-action", "Bad\r\nHeader"},
			},
			{
				name: "coverage-audit invalid detail-level-param syntax",
				args: []string{"coverage-audit", "--allow-any-bind", "--json-url", "https://mot.example", "--key", "k", "--gtfs-zip", zipPath, "--detail-level-param", "Bad-Param"},
			},
			{
				name: "rail-probe invalid detail-level-param",
				args: []string{"rail-probe", "--allow-any-bind", "--mode", "json", "--url", "https://mot.example", "--key", "k", "--stops-file", stopsPath, "--detail-level-param", "DestinationRef"},
			},
			{
				name: "rail-probe soap invalid soap-action",
				args: []string{"rail-probe", "--allow-any-bind", "--mode", "soap", "--url", "https://mot.example/soap", "--key", "k", "--stops-file", stopsPath, "--soap-action", "Act\nInject"},
			},
			{
				name: "rail-probe rate exceeds safety cap",
				args: []string{"rail-probe", "--allow-any-bind", "--mode", "json", "--url", "https://mot.example", "--key", "k", "--stops-file", twoStopsPath, "--window", "1s", "--passes", "1"},
			},
			{
				name: "alerts-audit invalid alerts-url scheme",
				args: []string{"alerts-audit", "--allow-any-bind", "--alerts-url", "ftp://mot.example/alerts"},
			},
			{
				name: "alerts-audit invalid auth-header-name syntax",
				args: []string{"alerts-audit", "--allow-any-bind", "--alerts-url", "https://mot.example/alerts", "--auth-header-name", "Bad Header", "--auth-header-value", "tok"},
			},
			{
				name: "alerts-audit auth-header-value CRLF",
				args: []string{"alerts-audit", "--allow-any-bind", "--alerts-url", "https://mot.example/alerts", "--auth-header-name", "X-Api-Key", "--auth-header-value", "tok\r\nX-Injected: 1"},
			},
			{
				name: "gtfs-audit non-https primary-url",
				args: []string{"gtfs-audit", "--allow-any-bind", "--primary-url", "http://gtfs.example/feed.zip"},
			},
			{
				name: "gtfs-audit missing host primary-url",
				args: []string{"gtfs-audit", "--allow-any-bind", "--primary-url", "https:///feed.zip"},
			},
			{
				name: "gtfs-audit empty primary-url",
				args: []string{"gtfs-audit", "--allow-any-bind", "--primary-url", ""},
			},
			{
				name: "gtfs-audit invalid fallback-url fails up front",
				args: []string{"gtfs-audit", "--allow-any-bind", "--primary-url", "https://gtfs.example/feed.zip", "--fallback-url", "http://fallback.example/feed.zip"},
			},
		}

		for _, tc := range cases {
			var stdout, stderr bytes.Buffer
			code := execute(t.Context(), tc.args, &stdout, &stderr)
			if code != 2 {
				t.Errorf("%s exit=%d, want 2 (stderr=%s)", tc.name, code, stderr.String())
			}
		}
	})
}

func TestCLI_DetailLevelParamAndSOAPActionEnvFallbacks(t *testing.T) {
	var (
		jsonDetailHits atomic.Int32
		soapActionHits atomic.Int32
	)

	jsonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("StopMonitoringDetailLevel") == "normal" && !r.URL.Query().Has("StopVisitDetailLevel") {
			jsonDetailHits.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"Status":true,"StopMonitoringDelivery":[]}}}`)); err != nil {
			t.Errorf("write json: %v", err)
		}
	}))
	defer jsonSrv.Close()

	soapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("SoapAction") == `"http://mot.example/GetStopMonitoring"` {
			soapActionHits.Add(1)
		}
		w.Header().Set("Content-Type", "text/xml; charset=utf-8")
		if _, err := w.Write([]byte(`<S:Envelope xmlns:S="http://schemas.xmlsoap.org/soap/envelope/"><S:Body><GetStopMonitoringServiceResponse><Answer><StopMonitoringDelivery><Status>true</Status><MonitoredStopVisit/></StopMonitoringDelivery></Answer></GetStopMonitoringServiceResponse></S:Body></S:Envelope>`)); err != nil {
			t.Errorf("write soap: %v", err)
		}
	}))
	defer soapSrv.Close()

	zipPath := writeTestGTFSZip(t)
	stopsPath := filepath.Join(t.TempDir(), "stops.txt")
	if err := os.WriteFile(stopsPath, []byte("3700\n"), 0o600); err != nil {
		t.Fatalf("write stops file: %v", err)
	}

	allowedHosts := mustURLHost(t, jsonSrv.URL) + "," + mustURLHost(t, soapSrv.URL)
	t.Setenv("CATCHER_RELAY_ALLOW_ANY_BIND", "true")
	t.Setenv("CATCHER_RELAY_SIRI_URL", jsonSrv.URL)
	t.Setenv("CATCHER_RELAY_SIRI_KEY", "env-key")
	t.Setenv("CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM", "StopMonitoringDetailLevel")
	t.Setenv("CATCHER_RELAY_SIRI_SOAP_ACTION", "http://mot.example/GetStopMonitoring")

	// 1. wire-audit picks up both env fallbacks.
	if _, errOut, err := runRootCmd(t,
		"wire-audit",
		"--soap-url", soapSrv.URL,
		"--allow-plain-http",
		"--allowed-plain-http-host", allowedHosts,
	); err != nil {
		t.Fatalf("wire-audit failed: %v (stderr=%q)", err, errOut)
	}

	// 2. coverage-audit picks up CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM.
	if _, errOut, err := runRootCmd(t,
		"coverage-audit",
		"--gtfs-zip", zipPath,
		"--allow-plain-http",
		"--allowed-plain-http-host", allowedHosts,
	); err != nil {
		t.Fatalf("coverage-audit failed: %v (stderr=%q)", err, errOut)
	}

	// 3. rail-probe json_get picks up CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM.
	if _, errOut, err := runRootCmd(t,
		"rail-probe",
		"--mode", "json_get",
		"--stops-file", stopsPath,
		"--window", "1s",
		"--passes", "1",
		"--allow-plain-http",
		"--allowed-plain-http-host", allowedHosts,
	); err != nil {
		t.Fatalf("rail-probe json_get failed: %v (stderr=%q)", err, errOut)
	}

	// 4. rail-probe soap picks up CATCHER_RELAY_SIRI_SOAP_ACTION.
	if _, errOut, err := runRootCmd(t,
		"rail-probe",
		"--mode", "soap",
		"--url", soapSrv.URL,
		"--stops-file", stopsPath,
		"--window", "1s",
		"--passes", "1",
		"--allow-plain-http",
		"--allowed-plain-http-host", allowedHosts,
	); err != nil {
		t.Fatalf("rail-probe soap failed: %v (stderr=%q)", err, errOut)
	}

	if got := jsonDetailHits.Load(); got != 3 {
		t.Errorf("jsonDetailHits = %d, want 3 (wire-audit, coverage-audit, rail-probe)", got)
	}
	if got := soapActionHits.Load(); got != 2 {
		t.Errorf("soapActionHits = %d, want 2 (wire-audit, rail-probe)", got)
	}
}

func TestCLI_WireAuditSOAPStraddlingSecretRedaction(t *testing.T) {
	t.Parallel()

	const (
		jsonKey      = "json-test-val-9999"
		requestorRef = "zqx9-secret-token-7741"
		secretPrefix = "zqx9"
	)

	jsonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(`{"Siri":{"ServiceDelivery":{"Status":true,"StopMonitoringDelivery":[]}}}`)); err != nil {
			t.Errorf("write json: %v", err)
		}
	}))
	t.Cleanup(jsonSrv.Close)

	// Case 1: HTTP 500 SOAP ErrorCondition (>260 bytes) where requestorRef straddles bytes 250..272.
	http500Pad := strings.Repeat("a", 250-len("AccessNotAllowedError: "))
	http500Body := `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <ErrorCondition>
            <AccessNotAllowedError><ErrorText>` + http500Pad + requestorRef + ` tail</ErrorText></AccessNotAllowedError>
          </ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </soap:Body>
</soap:Envelope>`

	// Case 2: HTTP 200 SOAP ErrorCondition where requestorRef sits at bytes 250..272 of
	// the inner ErrorCondition text (previously truncated at 256 bytes before redaction).
	http200InnerPad := strings.Repeat("b", 250-len("AccessNotAllowedError: "))
	http200Body := `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <ErrorCondition>
            <AccessNotAllowedError><ErrorText>` + http200InnerPad + requestorRef + ` tail</ErrorText></AccessNotAllowedError>
          </ErrorCondition>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </soap:Body>
</soap:Envelope>`

	// Case 3: HTTP 200 SOAP Fault where requestorRef sits at bytes 248..270 of the inner fault text.
	http200FaultPad := strings.Repeat("c", 248-len("soap:Client: "))
	http200FaultBody := `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultcode>soap:Client</faultcode>
      <faultstring>` + http200FaultPad + requestorRef + ` tail</faultstring>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>`

	// Case 4: HTTP 200 SOAP parse error (malformed <Bearing> >512 bytes with requestorRef straddling byte 510).
	http200BearingBody := `<?xml version="1.0" encoding="UTF-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <GetStopMonitoringServiceResponse>
      <Answer>
        <StopMonitoringDelivery>
          <MonitoredStopVisit>
            <MonitoredVehicleJourney><Bearing>` + strings.Repeat("x", 510) + requestorRef + ` tail</Bearing></MonitoredVehicleJourney>
          </MonitoredStopVisit>
        </StopMonitoringDelivery>
      </Answer>
    </GetStopMonitoringServiceResponse>
  </soap:Body>
</soap:Envelope>`

	cases := []struct {
		name       string
		statusCode int
		body       string
		wantMarker string
	}{
		{name: "HTTP 500 long ErrorCondition", statusCode: http.StatusInternalServerError, body: http500Body, wantMarker: "REDACT"},
		{name: "HTTP 200 ErrorCondition straddling 256-byte inner cap", statusCode: http.StatusOK, body: http200Body, wantMarker: "REDACT"},
		{name: "HTTP 200 Fault straddling 256-byte inner cap", statusCode: http.StatusOK, body: http200FaultBody, wantMarker: "REDACTED"},
		{name: "HTTP 200 malformed Bearing over 512 bytes", statusCode: http.StatusOK, body: http200BearingBody, wantMarker: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			soapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/xml; charset=utf-8")
				w.WriteHeader(tc.statusCode)
				if _, err := w.Write([]byte(tc.body)); err != nil {
					t.Errorf("write soap: %v", err)
				}
			}))
			t.Cleanup(soapSrv.Close)

			allowedHosts := mustURLHost(t, jsonSrv.URL) + "," + mustURLHost(t, soapSrv.URL)
			stdout, stderr, err := runRootCmd(t,
				"wire-audit",
				"--allow-any-bind",
				"--json-url", jsonSrv.URL,
				"--soap-url", soapSrv.URL,
				"--key", jsonKey,
				"--requestor-ref", requestorRef,
				"--allow-plain-http",
				"--allowed-plain-http-host", allowedHosts,
			)
			if err != nil {
				t.Fatalf("wire-audit failed: %v (stderr=%q)", err, stderr)
			}
			if strings.Contains(stdout, secretPrefix) || strings.Contains(stderr, secretPrefix) {
				t.Fatalf("leaked requestorRef prefix %q! stdout=%q stderr=%q", secretPrefix, stdout, stderr)
			}
			var report probe.WireAuditReport
			if unmarshalErr := json.Unmarshal([]byte(stdout), &report); unmarshalErr != nil {
				t.Fatalf("invalid wire-audit JSON: %v\nstdout=%s", unmarshalErr, stdout)
			}
			if report.SOAPAllActiveTripsSupported {
				t.Fatal("expected SOAPAllActiveTripsSupported == false")
			}
			if tc.wantMarker != "" && !strings.Contains(report.SOAPError, tc.wantMarker) {
				t.Fatalf("expected %q marker in SOAPError, got %q", tc.wantMarker, report.SOAPError)
			}
		})
	}

	// Also verify HTTP 200 JSON ErrorCondition with apiKey straddling bytes 248..270 of the inner error text.
	t.Run("HTTP 200 JSON ErrorCondition straddling 256-byte inner cap", func(t *testing.T) {
		t.Parallel()
		const jsonKeyVal = "jxk8-test-val-4421"
		const jsonPrefix = "jxk8"
		jsonPad := strings.Repeat("d", 248-len("AccessNotAllowedError: "))
		errJSON := `{"Siri":{"ServiceDelivery":{"StopMonitoringDelivery":{"ErrorCondition":{"AccessNotAllowedError":{"ErrorText":"` + jsonPad + jsonKeyVal + ` tail"}}}}}}`
		errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write([]byte(errJSON)); err != nil {
				t.Errorf("write json error: %v", err)
			}
		}))
		t.Cleanup(errSrv.Close)

		stdout, stderr, err := runRootCmd(t,
			"wire-audit",
			"--allow-any-bind",
			"--json-url", errSrv.URL,
			"--key", jsonKeyVal,
			"--allow-plain-http",
			"--allowed-plain-http-host", mustURLHost(t, errSrv.URL),
		)
		if err != nil {
			t.Fatalf("wire-audit failed: %v (stderr=%q)", err, stderr)
		}
		if strings.Contains(stdout, jsonPrefix) || strings.Contains(stderr, jsonPrefix) {
			t.Fatalf("leaked apiKey prefix %q! stdout=%q stderr=%q", jsonPrefix, stdout, stderr)
		}
		var report probe.WireAuditReport
		if unmarshalErr := json.Unmarshal([]byte(stdout), &report); unmarshalErr != nil {
			t.Fatalf("invalid wire-audit JSON: %v\nstdout=%s", unmarshalErr, stdout)
		}
		if report.JSONGetOK {
			t.Fatal("expected JSONGetOK == false")
		}
		if !strings.Contains(report.JSONError, "REDACTED") {
			t.Fatalf("expected REDACTED marker in JSONError, got %q", report.JSONError)
		}
	})
}

func TestCLI_RejectNonPositiveMaxFlagsAndZeroFixturesExportedWhenOutEmpty(t *testing.T) {
	t.Parallel()

	zipPath := writeTestGTFSZip(t)
	outSynth := filepath.Join(t.TempDir(), "synth.json")

	usageCases := []struct {
		name string
		args []string
	}{
		{
			name: "alerts-audit --max-fixtures 0",
			args: []string{"alerts-audit", "--allow-any-bind", "--alerts-url", "https://mot.example/alerts", "--max-fixtures", "0"},
		},
		{
			name: "alerts-audit --max-fixtures -1",
			args: []string{"alerts-audit", "--allow-any-bind", "--alerts-url", "https://mot.example/alerts", "--max-fixtures", "-1"},
		},
		{
			name: "synth-siri --max-trips 0",
			args: []string{"synth-siri", "--gtfs-zip", zipPath, "--out", outSynth, "--max-trips", "0"},
		},
		{
			name: "synth-siri --max-trips -5",
			args: []string{"synth-siri", "--gtfs-zip", zipPath, "--out", outSynth, "--max-trips", "-5"},
		},
		{
			name: "synth-siri whitespace --out",
			args: []string{"synth-siri", "--gtfs-zip", zipPath, "--out", "   "},
		},
		{
			name: "synth-siri dot --out",
			args: []string{"synth-siri", "--gtfs-zip", zipPath, "--out", "."},
		},
		{
			name: "synth-siri whitespace --gtfs-zip",
			args: []string{"synth-siri", "--gtfs-zip", "   ", "--out", outSynth},
		},
		{
			name: "synth-siri excessive --jitter-sec",
			args: []string{"synth-siri", "--gtfs-zip", zipPath, "--out", outSynth, "--jitter-sec", "999999"},
		},
		{
			name: "coverage-audit whitespace --gtfs-zip",
			args: []string{"coverage-audit", "--allow-any-bind", "--json-url", "https://mot.example", "--key", "k", "--gtfs-zip", "   "},
		},
		{
			name: "rail-probe empty --gtfs-zip",
			args: []string{"rail-probe", "--allow-any-bind", "--url", "https://mot.example", "--key", "k", "--gtfs-zip", ""},
		},
		{
			name: "rail-probe dot --gtfs-zip",
			args: []string{"rail-probe", "--allow-any-bind", "--url", "https://mot.example", "--key", "k", "--gtfs-zip", " . "},
		},
		{
			name: "rail-probe empty --stops-file",
			args: []string{"rail-probe", "--allow-any-bind", "--url", "https://mot.example", "--key", "k", "--stops-file", "   "},
		},
		{
			name: "rail-probe dot --stops-file",
			args: []string{"rail-probe", "--allow-any-bind", "--url", "https://mot.example", "--key", "k", "--stops-file", "./"},
		},
		{
			name: "wire-audit CTL byte in --soap-action",
			args: []string{"wire-audit", "--allow-any-bind", "--json-url", "https://mot.example", "--soap-url", "https://mot.example/soap", "--key", "k", "--soap-action", "Bad\x7fAction"},
		},
	}

	for _, badPath := range []string{"", "   ", "."} {
		if err := writeFileAtomic(badPath, []byte("x")); err == nil {
			t.Errorf("writeFileAtomic(%q) = nil, want error", badPath)
		}
	}

	for _, tc := range usageCases {
		var stdout, stderr bytes.Buffer
		code := execute(t.Context(), tc.args, &stdout, &stderr)
		if code != 2 {
			t.Errorf("%s exit=%d, want 2 (stderr=%s)", tc.name, code, stderr.String())
		}
	}

	langHe := "he"
	headerHe := "שיבושים בקו 101"
	rawFeed, marshalErr := proto.Marshal(&gtfsrt.FeedMessage{
		Header: &gtfsrt.FeedHeader{GtfsRealtimeVersion: new("2.0")},
		Entity: []*gtfsrt.FeedEntity{
			{
				Id: new("alert-empty-out-1"),
				Alert: &gtfsrt.Alert{
					HeaderText: &gtfsrt.TranslatedString{
						Translation: []*gtfsrt.TranslatedString_Translation{
							{Text: &headerHe, Language: &langHe},
						},
					},
				},
			},
		},
	})
	if marshalErr != nil {
		t.Fatalf("marshal alerts feed: %v", marshalErr)
	}
	alertsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(rawFeed); err != nil {
			t.Errorf("write alerts feed: %v", err)
		}
	}))
	defer alertsSrv.Close()

	jsonOut, jsonErrOut, jsonErr := runRootCmd(t,
		"alerts-audit",
		"--allow-any-bind",
		"--alerts-url", alertsSrv.URL,
		"--out-fixtures", "",
		"--output", "json",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, alertsSrv.URL),
	)
	if jsonErr != nil {
		t.Fatalf("alerts-audit --out-fixtures \"\" json failed: %v (stderr=%q)", jsonErr, jsonErrOut)
	}
	var report probe.AlertsAuditReport
	if err := json.Unmarshal([]byte(jsonOut), &report); err != nil {
		t.Fatalf("unmarshal alerts report: %v\nstdout=%s", err, jsonOut)
	}
	if report.Summary.TotalAlerts != 1 {
		t.Fatalf("TotalAlerts = %d, want 1", report.Summary.TotalAlerts)
	}
	if report.FixturesExported != 0 {
		t.Fatalf("FixturesExported = %d, want 0 when --out-fixtures is empty", report.FixturesExported)
	}

	mdOut, mdErrOut, mdErr := runRootCmd(t,
		"alerts-audit",
		"--allow-any-bind",
		"--alerts-url", alertsSrv.URL,
		"--out-fixtures", "   ",
		"--output", "markdown",
		"--allow-plain-http",
		"--allowed-plain-http-host", mustURLHost(t, alertsSrv.URL),
	)
	if mdErr != nil {
		t.Fatalf("alerts-audit --out-fixtures \"   \" markdown failed: %v (stderr=%q)", mdErr, mdErrOut)
	}
	if !strings.Contains(mdOut, "| Fixtures Exported | 0 |") {
		t.Fatalf("markdown report should show 0 exported fixtures, got:\n%s", mdOut)
	}

	// Reject --out-fixtures="." (and equivalent paths cleaning to ".") up front
	// with usage exit code 2 and 0 HTTP requests made.
	var dotHits atomic.Int32
	dotSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		dotHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer dotSrv.Close()

	for _, badOut := range []string{".", " . ", "./"} {
		var dotOut, dotErrOut bytes.Buffer
		dotCode := execute(t.Context(), []string{
			"alerts-audit",
			"--allow-any-bind",
			"--alerts-url", dotSrv.URL,
			"--out-fixtures", badOut,
			"--allow-plain-http",
			"--allowed-plain-http-host", mustURLHost(t, dotSrv.URL),
		}, &dotOut, &dotErrOut)
		if dotCode != 2 {
			t.Fatalf("alerts-audit --out-fixtures=%q exit=%d, want 2 (stderr=%s)", badOut, dotCode, dotErrOut.String())
		}
	}
	if dotHits.Load() != 0 {
		t.Fatalf("alerts-audit made %d HTTP requests on invalid --out-fixtures, want 0", dotHits.Load())
	}
}
