// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

// Package probe provides Gate-0 MOT audit engines and a synthetic MOT SIRI-SM
// v2.8 fixture generator for Catcher's Spike #1 verification tooling.
package probe

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
	"github.com/sibber5/catcher/services/relay/internal/relay"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

const (
	defaultMaxDecompressedBytes int64 = 64 << 20
	maxProbeErrorBodyDrain      int64 = 4 << 10
	outageTestMaxAge                  = 30 * time.Second
)

// WireAuditOptions configures RunWireAudit.
type WireAuditOptions struct {
	JSONTransport        siri.Transport
	SOAPTransport        siri.Transport
	HTTPSProbeURL        string
	ProbeClient          *http.Client
	MaxDecompressedBytes int64
}

// FieldPresence reports the percentage (0-100) of SIRI MonitoredStopVisit
// records containing each key field.
type FieldPresence struct {
	VehicleLocationPct          float64 `json:"vehicle_location_pct"`
	BearingPct                  float64 `json:"bearing_pct"`
	VelocityPct                 float64 `json:"velocity_pct"`
	DataFrameRefPct             float64 `json:"data_frame_ref_pct"`
	DatedVehicleJourneyRefPct   float64 `json:"dated_vehicle_journey_ref_pct"`
	OriginAimedDepartureTimePct float64 `json:"origin_aimed_departure_time_pct"`
	VehicleRefPct               float64 `json:"vehicle_ref_pct"`
	ExpectedArrivalTimePct      float64 `json:"expected_arrival_time_pct"`
}

// WireAuditReport summarizes Gate-0 wire protocol, compression, field presence,
// and >30s drop-oldest outage guard verification results.
type WireAuditReport struct {
	JSONGetOK                   bool          `json:"json_get_ok"`
	GzipSupported               bool          `json:"gzip_supported"`
	ContentEncoding             string        `json:"content_encoding"`
	JSONStatusCode              int           `json:"json_status_code"`
	JSONLatencyMs               float64       `json:"json_latency_ms"`
	CompressedBytes             int64         `json:"compressed_bytes"`
	UncompressedBytes           int64         `json:"uncompressed_bytes"`
	CompressionRatio            float64       `json:"compression_ratio"`
	JSONError                   string        `json:"json_error,omitempty"`
	SOAPAttempted               bool          `json:"soap_attempted"`
	SOAPAllActiveTripsSupported bool          `json:"soap_all_active_trips_supported"`
	SOAPStatusCode              int           `json:"soap_status_code"`
	SOAPLatencyMs               float64       `json:"soap_latency_ms"`
	SOAPCompressedBytes         int64         `json:"soap_compressed_bytes"`
	SOAPUncompressedBytes       int64         `json:"soap_uncompressed_bytes"`
	SOAPError                   string        `json:"soap_error,omitempty"`
	HTTPSProbeAttempted         bool          `json:"https_probe_attempted"`
	HTTPSProbeOK                bool          `json:"https_probe_ok"`
	HTTPSProbeStatusCode        int           `json:"https_probe_status_code"`
	HTTPSProbeLatencyMs         float64       `json:"https_probe_latency_ms"`
	HTTPSProbeError             string        `json:"https_probe_error,omitempty"`
	TotalVisits                 int           `json:"total_visits"`
	FieldPresence               FieldPresence `json:"field_presence"`
	DropOldestVerified          bool          `json:"drop_oldest_verified"`
	DropOldestReplaced          bool          `json:"drop_oldest_replaced"`
	DropOldestStaleRejected     bool          `json:"drop_oldest_stale_rejected"`
	Warnings                    []string      `json:"warnings,omitempty"`
}

// RunWireAudit probes the primary JSON GET endpoint, optional SOAP fallback
// endpoint, and optional HTTPS endpoint, decoding bodies through
// siri.OpenDecodedBody and verifying the >30s drop-oldest outage guard.
func RunWireAudit(ctx context.Context, opts WireAuditOptions) (WireAuditReport, error) {
	if ctx == nil {
		return WireAuditReport{}, errors.New("probe: context must not be nil")
	}
	if opts.JSONTransport == nil {
		return WireAuditReport{}, errors.New("probe: JSONTransport must not be nil")
	}
	if opts.MaxDecompressedBytes < 0 {
		return WireAuditReport{}, errors.New("probe: MaxDecompressedBytes must not be negative")
	}
	if strings.TrimSpace(opts.HTTPSProbeURL) != "" && opts.ProbeClient == nil {
		return WireAuditReport{}, errors.New("probe: ProbeClient must not be nil when HTTPSProbeURL is set")
	}

	maxBytes := opts.MaxDecompressedBytes
	if maxBytes == 0 {
		maxBytes = defaultMaxDecompressedBytes
	}

	var report WireAuditReport
	if ctx.Err() != nil {
		return report, ctx.Err()
	}

	auditJSONProbe(ctx, opts.JSONTransport, maxBytes, &report)
	if ctx.Err() != nil {
		return report, ctx.Err()
	}

	if opts.SOAPTransport != nil {
		report.SOAPAttempted = true
		auditSOAPProbe(ctx, opts.SOAPTransport, maxBytes, &report)
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
	}

	if probeURL := strings.TrimSpace(opts.HTTPSProbeURL); probeURL != "" {
		report.HTTPSProbeAttempted = true
		auditHTTPSProbe(ctx, opts.ProbeClient, probeURL, &report)
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
	}

	report.DropOldestReplaced, report.DropOldestStaleRejected = verifyDropOldestGuard()
	report.DropOldestVerified = report.DropOldestReplaced && report.DropOldestStaleRejected
	return report, nil
}

func auditJSONProbe(ctx context.Context, transport siri.Transport, maxBytes int64, report *WireAuditReport) {
	redact := transportRedactor(transport)
	start := time.Now()
	resp, err := transport.FetchAllActiveTrips(ctx)
	if err != nil {
		report.JSONLatencyMs = elapsedMs(start)
		if statusErr, ok := errors.AsType[*siri.HTTPStatusError](err); ok {
			report.JSONStatusCode = statusErr.StatusCode
		}
		report.JSONError = safeProbeError(err, redact)
		return
	}
	defer closeIgnore(resp.Body)

	report.JSONStatusCode = resp.StatusCode
	report.ContentEncoding = strings.ToLower(strings.TrimSpace(resp.ContentEncoding))
	report.GzipSupported = isGzipEncoding(report.ContentEncoding)

	wireCounter := &countingReader{r: resp.Body}
	decoded, err := siri.OpenDecodedBody(wireCounter, resp.ContentEncoding, maxBytes)
	if err != nil {
		drainIgnore(wireCounter)
		report.CompressedBytes = wireCounter.n
		report.JSONLatencyMs = elapsedMs(start)
		report.JSONError = safeProbeError(err, redact)
		return
	}
	defer closeIgnore(decoded)

	decodedCounter := &countingReader{r: decoded}
	totalVisits, presence, err := parseJSONVisitsWithPresence(decodedCounter, redact)
	if err != nil {
		drainIgnore(wireCounter)
		report.JSONLatencyMs = elapsedMs(start)
		report.CompressedBytes = wireCounter.n
		report.UncompressedBytes = decodedCounter.n
		if report.UncompressedBytes > 0 {
			report.CompressionRatio = float64(report.CompressedBytes) / float64(report.UncompressedBytes)
		}
		report.JSONError = safeProbeError(err, redact)
		return
	}
	drainErr := drainAll(decodedCounter)
	report.JSONLatencyMs = elapsedMs(start)
	report.CompressedBytes = wireCounter.n
	report.UncompressedBytes = decodedCounter.n
	if report.UncompressedBytes > 0 {
		report.CompressionRatio = float64(report.CompressedBytes) / float64(report.UncompressedBytes)
	}
	if drainErr != nil {
		report.JSONError = safeProbeError(drainErr, redact)
		return
	}

	report.JSONGetOK = true
	report.TotalVisits = totalVisits
	report.FieldPresence = presence
	if totalVisits == 0 {
		report.Warnings = append(report.Warnings,
			"JSON GET returned HTTP 200 with 0 MonitoredStopVisit records (possible Shabbat or overnight off-hours snapshot)")
	}
}

func auditSOAPProbe(ctx context.Context, transport siri.Transport, maxBytes int64, report *WireAuditReport) {
	redact := transportRedactor(transport)
	start := time.Now()
	resp, err := transport.FetchAllActiveTrips(ctx)
	if err != nil {
		report.SOAPLatencyMs = elapsedMs(start)
		if statusErr, ok := errors.AsType[*siri.HTTPStatusError](err); ok {
			report.SOAPStatusCode = statusErr.StatusCode
		}
		report.SOAPError = safeProbeError(err, redact)
		return
	}
	defer closeIgnore(resp.Body)

	report.SOAPStatusCode = resp.StatusCode
	wireCounter := &countingReader{r: resp.Body}
	decoded, err := siri.OpenDecodedBody(wireCounter, resp.ContentEncoding, maxBytes)
	if err != nil {
		drainIgnore(wireCounter)
		report.SOAPCompressedBytes = wireCounter.n
		report.SOAPLatencyMs = elapsedMs(start)
		report.SOAPError = safeProbeError(err, redact)
		return
	}
	defer closeIgnore(decoded)

	decodedCounter := &countingReader{r: decoded}
	supported, inspectErr := inspectSOAPAllActiveTrips(decodedCounter, redact)
	if inspectErr != "" {
		drainIgnore(wireCounter)
		report.SOAPLatencyMs = elapsedMs(start)
		report.SOAPCompressedBytes = wireCounter.n
		report.SOAPUncompressedBytes = decodedCounter.n
		report.SOAPAllActiveTripsSupported = supported
		report.SOAPError = inspectErr
		return
	}
	drainErr := drainAll(decodedCounter)
	report.SOAPLatencyMs = elapsedMs(start)
	report.SOAPCompressedBytes = wireCounter.n
	report.SOAPUncompressedBytes = decodedCounter.n
	if drainErr != nil {
		report.SOAPError = safeProbeError(drainErr, redact)
		return
	}
	report.SOAPAllActiveTripsSupported = supported
}

func auditHTTPSProbe(ctx context.Context, client *http.Client, rawURL string, report *WireAuditReport) {
	start := time.Now()
	parsed, err := url.Parse(rawURL)
	if err != nil {
		report.HTTPSProbeLatencyMs = elapsedMs(start)
		report.HTTPSProbeError = netbind.SafeError(err)
		return
	}
	if !strings.EqualFold(parsed.Scheme, "https") || parsed.Host == "" || parsed.Hostname() == "" {
		report.HTTPSProbeLatencyMs = elapsedMs(start)
		report.HTTPSProbeError = "https probe URL must use https scheme with host"
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		report.HTTPSProbeLatencyMs = elapsedMs(start)
		report.HTTPSProbeError = netbind.SafeError(err)
		return
	}
	req.Header.Set("Accept-Encoding", "gzip")

	resp, err := client.Do(req)
	report.HTTPSProbeLatencyMs = elapsedMs(start)
	if err != nil {
		report.HTTPSProbeError = netbind.SafeError(err)
		return
	}
	defer func() { ignoreCloseErr(resp.Body.Close()) }()

	_, drainErr := io.Copy(io.Discard, io.LimitReader(resp.Body, maxProbeErrorBodyDrain))
	report.HTTPSProbeStatusCode = resp.StatusCode
	statusOK := resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices
	report.HTTPSProbeOK = statusOK && drainErr == nil
	if !statusOK {
		report.HTTPSProbeError = fmt.Sprintf("unexpected HTTP status %d", resp.StatusCode)
	} else if drainErr != nil {
		report.HTTPSProbeError = netbind.SafeError(drainErr)
	}
}

func verifyDropOldestGuard() (replaced, staleRejected bool) {
	var slot relay.LatestSlot[int]
	base := time.Unix(0, 0).UTC()

	firstDropped := slot.Put(1, base)
	secondDropped := slot.Put(2, base)
	val, ok, stale := slot.TakeFresh(base.Add(10*time.Second), outageTestMaxAge)
	replaced = !firstDropped && secondDropped && ok && !stale && val == 2

	slot.Put(3, base)
	_, okLate, droppedLate := slot.TakeFresh(base.Add(outageTestMaxAge+time.Second), outageTestMaxAge)
	staleRejected = !okLate && droppedLate
	return replaced, staleRejected
}

func parseJSONVisitsWithPresence(r io.Reader, redact func(string) string) (int, FieldPresence, error) {
	visits, err := siri.ParseJSONVisitsWithRedactor(r, redact)
	if err != nil {
		return 0, FieldPresence{}, fmt.Errorf("probe: decode SIRI JSON: %w", err)
	}

	total := len(visits)
	if total == 0 {
		return 0, FieldPresence{}, nil
	}

	var withLoc, withBearing, withVelocity, withDataFrame, withJourneyRef, withOriginDep, withVehicleRef, withETA int
	for _, v := range visits {
		if v.HasLocation {
			withLoc++
		}
		if v.HasBearing {
			withBearing++
		}
		if v.HasVelocity {
			withVelocity++
		}
		if strings.TrimSpace(v.DataFrameRef) != "" {
			withDataFrame++
		}
		if strings.TrimSpace(v.DatedVehicleJourneyRef) != "" {
			withJourneyRef++
		}
		if strings.TrimSpace(v.OriginAimedDepartureTime) != "" {
			withOriginDep++
		}
		if strings.TrimSpace(v.VehicleRef) != "" {
			withVehicleRef++
		}
		if strings.TrimSpace(v.ExpectedArrivalTime) != "" {
			withETA++
		}
	}

	return total, FieldPresence{
		VehicleLocationPct:          pct(withLoc, total),
		BearingPct:                  pct(withBearing, total),
		VelocityPct:                 pct(withVelocity, total),
		DataFrameRefPct:             pct(withDataFrame, total),
		DatedVehicleJourneyRefPct:   pct(withJourneyRef, total),
		OriginAimedDepartureTimePct: pct(withOriginDep, total),
		VehicleRefPct:               pct(withVehicleRef, total),
		ExpectedArrivalTimePct:      pct(withETA, total),
	}, nil
}

func inspectSOAPAllActiveTrips(r io.Reader, redact func(string) string) (supported bool, errMsg string) {
	visits, err := siri.ParseSOAPVisitsWithRedactor(r, redact)
	if err != nil {
		return false, truncateSafeWithRedactor(err.Error(), 512, redact)
	}
	if len(visits) == 0 {
		return false, "SOAP response contained 0 MonitoredStopVisit records"
	}
	return true, ""
}

// FormatMarkdown renders the wire audit report as GitHub-flavored Markdown tables.
func (r WireAuditReport) FormatMarkdown() string {
	var buf []byte
	buf = fmt.Appendf(buf, "## Wire Protocol & Compression Audit\n\n")
	buf = fmt.Appendf(buf, "| Check | OK | Status | Content-Encoding | Wire Bytes | Decoded Bytes | Ratio | Latency (ms) | Notes |\n")
	buf = fmt.Appendf(buf, "| :--- | :---: | :---: | :--- | ---: | ---: | ---: | ---: | :--- |\n")
	buf = fmt.Appendf(buf, "| JSON GET (`AllActiveTripsFilter`) | %t | %d | `%s` | %d | %d | %.3f | %.1f | %s |\n",
		r.JSONGetOK, r.JSONStatusCode, markdownCell(r.ContentEncoding), r.CompressedBytes, r.UncompressedBytes, r.CompressionRatio, r.JSONLatencyMs, markdownCell(r.JSONError))
	if r.SOAPAttempted {
		buf = fmt.Appendf(buf, "| SOAP Fallback (`:8081`) | %t | %d | - | %d | %d | - | %.1f | %s |\n",
			r.SOAPAllActiveTripsSupported, r.SOAPStatusCode, r.SOAPCompressedBytes, r.SOAPUncompressedBytes, r.SOAPLatencyMs, markdownCell(r.SOAPError))
	}
	if r.HTTPSProbeAttempted {
		buf = fmt.Appendf(buf, "| HTTPS Probe | %t | %d | - | - | - | - | %.1f | %s |\n",
			r.HTTPSProbeOK, r.HTTPSProbeStatusCode, r.HTTPSProbeLatencyMs, markdownCell(r.HTTPSProbeError))
	}
	buf = fmt.Appendf(buf, "| `>30s` Drop-Oldest Guard | %t | - | - | - | - | - | - | replaced=%t, stale_rejected=%t |\n",
		r.DropOldestVerified, r.DropOldestReplaced, r.DropOldestStaleRejected)

	buf = fmt.Appendf(buf, "\n### Field Presence (`TotalVisits=%d`)\n\n", r.TotalVisits)
	buf = fmt.Appendf(buf, "| Field | Presence (%%) |\n")
	buf = fmt.Appendf(buf, "| :--- | ---: |\n")
	buf = fmt.Appendf(buf, "| `VehicleLocation` | %.1f%% |\n", r.FieldPresence.VehicleLocationPct)
	buf = fmt.Appendf(buf, "| `Bearing` | %.1f%% |\n", r.FieldPresence.BearingPct)
	buf = fmt.Appendf(buf, "| `Velocity` | %.1f%% |\n", r.FieldPresence.VelocityPct)
	buf = fmt.Appendf(buf, "| `DataFrameRef` | %.1f%% |\n", r.FieldPresence.DataFrameRefPct)
	buf = fmt.Appendf(buf, "| `DatedVehicleJourneyRef` | %.1f%% |\n", r.FieldPresence.DatedVehicleJourneyRefPct)
	buf = fmt.Appendf(buf, "| `OriginAimedDepartureTime` | %.1f%% |\n", r.FieldPresence.OriginAimedDepartureTimePct)
	buf = fmt.Appendf(buf, "| `VehicleRef` | %.1f%% |\n", r.FieldPresence.VehicleRefPct)
	buf = fmt.Appendf(buf, "| `ExpectedArrivalTime` | %.1f%% |\n", r.FieldPresence.ExpectedArrivalTimePct)
	if len(r.Warnings) > 0 {
		buf = fmt.Appendf(buf, "\n### Warnings\n\n")
		for _, w := range r.Warnings {
			buf = fmt.Appendf(buf, "- %s\n", collapseMarkdownLine(w))
		}
	}
	return string(buf)
}

func collapseMarkdownLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func markdownCell(s string) string {
	return strings.ReplaceAll(collapseMarkdownLine(s), "|", `\|`)
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func isGzipEncoding(raw string) bool {
	enc := strings.ToLower(strings.TrimSpace(raw))
	return enc == "gzip" || enc == "x-gzip"
}

func elapsedMs(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000.0
}

func pct(part, total int) float64 {
	if total <= 0 {
		return 0
	}
	return (float64(part) / float64(total)) * 100.0
}

func drainAll(r io.Reader) error {
	_, err := io.Copy(io.Discard, r)
	return err
}

func drainIgnore(r io.Reader) {
	if r == nil {
		return
	}
	if _, err := io.Copy(io.Discard, io.LimitReader(r, maxProbeErrorBodyDrain)); err != nil {
		return
	}
}

func closeIgnore(c io.Closer) {
	if c == nil {
		return
	}
	if err := c.Close(); err != nil {
		return
	}
}

func ignoreCloseErr(_ error) {}

func transportRedactor(t siri.Transport) func(string) string {
	if r, ok := t.(siri.SecretRedactor); ok && r != nil {
		return r.RedactSecrets
	}
	return nil
}

func safeProbeError(err error, redact func(string) string) string {
	if err == nil {
		return ""
	}
	msg := netbind.SafeError(err)
	if redact != nil {
		msg = redact(msg)
	}
	return msg
}

func truncateSafe(s string, maxLen int) string {
	return truncateSafeWithRedactor(s, maxLen, nil)
}

func truncateSafeWithRedactor(s string, maxLen int, redact func(string) string) string {
	if maxLen <= 0 {
		return ""
	}
	cleaned := s
	if redact != nil {
		cleaned = redact(cleaned)
	}
	cleaned = netbind.SafeError(errors.New(cleaned))
	if redact != nil {
		cleaned = redact(cleaned)
	}
	redacted := strings.Join(strings.Fields(cleaned), " ")
	if len(redacted) <= maxLen {
		return redacted
	}
	cut := maxLen
	for cut > 0 && !utf8.RuneStart(redacted[cut]) {
		cut--
	}
	return redacted[:cut]
}
