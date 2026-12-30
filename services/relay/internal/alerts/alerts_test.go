// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package alerts_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"

	"github.com/sibber5/catcher/services/relay/internal/alerts"
	"github.com/sibber5/catcher/services/relay/internal/netbind"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

func newTestUpstreamClient(t *testing.T, srv *httptest.Server) *http.Client {
	t.Helper()

	pool := x509.NewCertPool()
	if srv != nil && srv.Certificate() != nil {
		pool.AddCert(srv.Certificate())
	}

	client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
		RootCAs:               pool,
		DialTimeout:           5 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("netbind.NewUpstreamClient() error = %v", err)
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
	if err := gz.Close(); err != nil {
		t.Fatalf("gz.Close() error = %v", err)
	}
	return buf.Bytes()
}

func closeBody(t *testing.T, c io.Closer) {
	t.Helper()
	if c == nil {
		return
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

func mustMarshalFeed(t *testing.T, timestamp uint64, entities []*gtfs.FeedEntity) []byte {
	t.Helper()

	msg := &gtfs.FeedMessage{
		Header: &gtfs.FeedHeader{
			GtfsRealtimeVersion: new("2.0"),
			Incrementality:      gtfs.FeedHeader_FULL_DATASET.Enum(),
			Timestamp:           new(timestamp),
		},
		Entity: entities,
	}

	raw, err := proto.Marshal(msg)
	if err != nil {
		t.Fatalf("proto.Marshal() error = %v", err)
	}
	return raw
}

func TestNewFetcher_Validation(t *testing.T) {
	t.Parallel()

	client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{})
	if err != nil {
		t.Fatalf("netbind.NewUpstreamClient() error = %v", err)
	}

	cases := []struct {
		name            string
		client          *http.Client
		alertsURL       string
		authHeaderName  string
		authHeaderValue string
	}{
		{
			name:      "nil client",
			client:    nil,
			alertsURL: "https://gtfs.mot.gov.il/alerts.pb",
		},
		{
			name:      "empty url",
			client:    client,
			alertsURL: "   ",
		},
		{
			name:      "unsupported scheme",
			client:    client,
			alertsURL: "ftp://gtfs.mot.gov.il/alerts.pb",
		},
		{
			name:            "header name without value",
			client:          client,
			alertsURL:       "https://gtfs.mot.gov.il/alerts.pb",
			authHeaderName:  "X-API-Key",
			authHeaderValue: "   ",
		},
		{
			name:            "header value without name",
			client:          client,
			alertsURL:       "https://gtfs.mot.gov.il/alerts.pb",
			authHeaderName:  "",
			authHeaderValue: "secret-token",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f, newErr := alerts.NewFetcher(tc.client, tc.alertsURL, tc.authHeaderName, tc.authHeaderValue)
			if newErr == nil {
				t.Fatalf("NewFetcher() = %v, want error", f)
			}
		})
	}

	if _, okErr := alerts.NewFetcher(client, "https://gtfs.mot.gov.il/alerts.pb", "", ""); okErr != nil {
		t.Fatalf("NewFetcher() without auth header error = %v", okErr)
	}
}

func TestFetcher_StreamsProtobufAndRedactsErrors(t *testing.T) {
	t.Parallel()

	const (
		authHeader = "X-Api-Key"
		authSecret = "super-secret-alerts-key"
	)

	feedBytes := mustMarshalFeed(t, 1735417200, []*gtfs.FeedEntity{
		{
			Id: new("alert-1"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("שינוי מסלול בקו 5"), Language: new("he")},
					},
				},
				InformedEntity: []*gtfs.EntitySelector{
					{RouteId: new("5"), StopId: new("21455")},
				},
			},
		},
	})
	gzPayload := gzipBytes(t, feedBytes)

	var callCount atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
		}
		if got := r.Header.Get("Accept-Encoding"); got != "gzip" {
			t.Errorf("Accept-Encoding = %q, want %q", got, "gzip")
		}
		if got := r.Header.Get(authHeader); got != authSecret {
			t.Errorf("%s = %q, want %q", authHeader, got, authSecret)
		}

		if callCount.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/x-protobuf")
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusOK)
			if _, writeErr := w.Write(gzPayload); writeErr != nil {
				t.Errorf("w.Write() error = %v", writeErr)
			}
			return
		}

		w.WriteHeader(http.StatusServiceUnavailable)
		if _, writeErr := io.WriteString(w, "upstream 503 unavailable"); writeErr != nil {
			t.Errorf("w.Write() error = %v", writeErr)
		}
	}))
	defer srv.Close()

	client := newTestUpstreamClient(t, srv)
	fetcher, err := alerts.NewFetcher(client, srv.URL+"/gtfs-rt/alerts?key=url-secret", authHeader, authSecret)
	if err != nil {
		t.Fatalf("NewFetcher() error = %v", err)
	}

	res, err := fetcher.Fetch(t.Context())
	if err != nil {
		t.Fatalf("Fetch() #1 error = %v", err)
	}
	if res.ContentEncoding != "gzip" {
		t.Errorf("ContentEncoding = %q, want %q", res.ContentEncoding, "gzip")
	}
	if res.ContentType != "application/x-protobuf" {
		t.Errorf("ContentType = %q, want %q", res.ContentType, "application/x-protobuf")
	}
	if res.FetchedAt.IsZero() {
		t.Error("FetchedAt should not be zero")
	}

	decoded, err := siri.OpenDecodedBody(res.Body, res.ContentEncoding, 1<<20)
	if err != nil {
		closeBody(t, res.Body)
		t.Fatalf("siri.OpenDecodedBody() error = %v", err)
	}
	raw, readErr := io.ReadAll(decoded)
	closeBody(t, decoded)
	closeBody(t, res.Body)
	if readErr != nil {
		t.Fatalf("io.ReadAll(decoded) error = %v", readErr)
	}

	summary, fixtures, err := alerts.AuditFeed(raw, 30)
	if err != nil {
		t.Fatalf("AuditFeed() error = %v", err)
	}
	if summary.TotalAlerts != 1 || summary.WithRouteID != 1 || summary.WithStopID != 1 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	if len(fixtures) != 1 || fixtures[0].HeaderText != "שינוי מסלול בקו 5" {
		t.Fatalf("unexpected fixtures: %+v", fixtures)
	}

	// Second call returns HTTP 503 and must never leak authSecret or URL query secret.
	_, err = fetcher.Fetch(t.Context())
	if err == nil {
		t.Fatal("Fetch() #2 = nil error, want HTTP 503 error")
	}
	if !strings.Contains(err.Error(), "503") {
		t.Errorf("error %q does not mention 503", err.Error())
	}
	if strings.Contains(err.Error(), authSecret) {
		t.Errorf("error leaked authSecret: %q", err.Error())
	}
	if strings.Contains(err.Error(), "url-secret") {
		t.Errorf("error leaked URL query secret: %q", err.Error())
	}

	// Cancelled context preserves context.Canceled and scrubs authSecret / URL query secrets.
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = fetcher.Fetch(cancelCtx)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Fetch(canceled) error = %v, want context.Canceled", err)
	}
	if strings.Contains(err.Error(), "url-secret") || strings.Contains(err.Error(), authSecret) {
		t.Errorf("canceled error leaked secret: %q", err.Error())
	}
}

func TestAuditFeed_ComputesCompletenessAndExportsSanitizedHebrewFixtures(t *testing.T) {
	t.Parallel()

	const feedTS uint64 = 1735418000
	raw := mustMarshalFeed(t, feedTS, []*gtfs.FeedEntity{
		{
			Id: new("he-both"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("שינוי תחנה בקו 480"), Language: new("he")},
					},
				},
				DescriptionText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("תחנה 21455 סגורה זמנית"), Language: new("he")},
					},
				},
				InformedEntity: []*gtfs.EntitySelector{
					{RouteId: new("480"), StopId: new("21455")},
				},
				ActivePeriod: []*gtfs.TimeRange{ //nolint:staticcheck // SA1019: verify backwards-compatibility parsing of GTFS-RT v2.0 active_period.
					{Start: proto.Uint64(1735410000), End: proto.Uint64(1735420000)},
				},
				Cause:  gtfs.Alert_CONSTRUCTION.Enum(),
				Effect: gtfs.Alert_DETOUR.Enum(),
			},
		},
		{
			Id: new("he-route-only"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("עיכובים בקו 5"), Language: new("he")},
					},
				},
				InformedEntity: []*gtfs.EntitySelector{
					{RouteId: new("5")},
				},
			},
		},
		{
			Id: new("he-text-only"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("הודעה כללית לנוסעים")},
					},
				},
				DescriptionText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("לפרטים חייגו 050-1234567 או כתבו ל-test@example.com בתאריך 02-12-2026")},
					},
				},
				InformedEntity: []*gtfs.EntitySelector{
					{AgencyId: new("3")},
				},
			},
		},
		{
			Id: new("ar-text-only"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("إلغاء مؤقت للرحلات")},
					},
				},
			},
		},
	})

	summary, fixtures, err := alerts.AuditFeed(raw, 30)
	if err != nil {
		t.Fatalf("AuditFeed() error = %v", err)
	}

	if summary.FeedTimestamp != feedTS {
		t.Errorf("FeedTimestamp = %d, want %d", summary.FeedTimestamp, feedTS)
	}
	if summary.TotalAlerts != 4 {
		t.Errorf("TotalAlerts = %d, want 4", summary.TotalAlerts)
	}
	if summary.WithRouteID != 2 {
		t.Errorf("WithRouteID = %d, want 2", summary.WithRouteID)
	}
	if summary.WithStopID != 1 {
		t.Errorf("WithStopID = %d, want 1", summary.WithStopID)
	}
	if summary.MissingRouteID != 2 {
		t.Errorf("MissingRouteID = %d, want 2", summary.MissingRouteID)
	}
	if summary.MissingStopID != 3 {
		t.Errorf("MissingStopID = %d, want 3", summary.MissingStopID)
	}
	if summary.MissingBothRouteAndStop != 2 {
		t.Errorf("MissingBothRouteAndStop = %d, want 2", summary.MissingBothRouteAndStop)
	}
	if summary.PctMissingRouteID != 50.0 {
		t.Errorf("PctMissingRouteID = %v, want 50.0", summary.PctMissingRouteID)
	}
	if summary.PctMissingStopID != 75.0 {
		t.Errorf("PctMissingStopID = %v, want 75.0", summary.PctMissingStopID)
	}
	if summary.PctTextOnly != 50.0 {
		t.Errorf("PctTextOnly = %v, want 50.0", summary.PctTextOnly)
	}
	if summary.LanguageCounts["he"] != 3 {
		t.Errorf("LanguageCounts[he] = %d, want 3", summary.LanguageCounts["he"])
	}
	if summary.LanguageCounts["ar"] != 1 {
		t.Errorf("LanguageCounts[ar] = %d, want 1", summary.LanguageCounts["ar"])
	}

	var foundPIIAlert bool
	for _, f := range fixtures {
		if f.ID != "he-text-only" {
			continue
		}
		foundPIIAlert = true
		if f.Language != "he" {
			t.Errorf("he-text-only Language = %q, want %q", f.Language, "he")
		}
		if strings.Contains(f.DescriptionText, "050-1234567") {
			t.Errorf("phone number not scrubbed: %q", f.DescriptionText)
		}
		if strings.Contains(f.DescriptionText, "test@example.com") {
			t.Errorf("email not scrubbed: %q", f.DescriptionText)
		}
		if !strings.Contains(f.DescriptionText, "<REDACTED_PHONE>") {
			t.Errorf("missing <REDACTED_PHONE> placeholder: %q", f.DescriptionText)
		}
		if !strings.Contains(f.DescriptionText, "<REDACTED_EMAIL>") {
			t.Errorf("missing <REDACTED_EMAIL> placeholder: %q", f.DescriptionText)
		}
		if !strings.Contains(f.DescriptionText, "לפרטים חייגו") {
			t.Errorf("Hebrew transit text lost: %q", f.DescriptionText)
		}
		if !strings.Contains(f.DescriptionText, "02-12-2026") {
			t.Errorf("date wrongly scrubbed: %q", f.DescriptionText)
		}
	}
	if !foundPIIAlert {
		t.Fatalf("expected he-text-only in exported fixtures: %+v", fixtures)
	}
}

func TestAuditFeed_DeduplicatesAndPrioritizesHebrewFixtures(t *testing.T) {
	t.Parallel()

	entities := []*gtfs.FeedEntity{
		{
			Id: new("en-1"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("English detour notice"), Language: new("en")},
					},
				},
			},
		},
		{
			Id: new("he-dup-a"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("שינוי מסלול קו 10"), Language: new("he")},
					},
				},
			},
		},
		{
			Id: new("he-dup-b"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("  שינוי   מסלול קו 10 "), Language: new("he")},
					},
				},
			},
		},
	}

	for i := range 5 {
		entities = append(entities, &gtfs.FeedEntity{
			Id: new(fmt.Sprintf("he-extra-%d", i)),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new(fmt.Sprintf("הודעה %d על שיבושים בקו %d", i, 100+i)), Language: new("he")},
					},
				},
			},
		})
	}

	raw := mustMarshalFeed(t, 1735419000, entities)

	summary, fixtures, err := alerts.AuditFeed(raw, 4)
	if err != nil {
		t.Fatalf("AuditFeed() error = %v", err)
	}
	if summary.TotalAlerts != 8 {
		t.Errorf("TotalAlerts = %d, want 8", summary.TotalAlerts)
	}
	if len(fixtures) != 4 {
		t.Fatalf("len(fixtures) = %d, want 4", len(fixtures))
	}
	for i, f := range fixtures {
		if f.Language != "he" {
			t.Errorf("fixtures[%d].Language = %q, want Hebrew prioritized", i, f.Language)
		}
		if f.ID == "he-dup-b" {
			t.Errorf("duplicate alert he-dup-b should have been deduplicated")
		}
	}

	if _, _, negErr := alerts.AuditFeed(raw, -1); negErr == nil {
		t.Fatal("AuditFeed(maxFixtures=-1) = nil, want error")
	}

	// maxFixtures == 0 defaults to DefaultMaxFixtures (30).
	summaryDefault, fixturesDefault, defaultErr := alerts.AuditFeed(raw, 0)
	if defaultErr != nil {
		t.Fatalf("AuditFeed(maxFixtures=0) error = %v", defaultErr)
	}
	if summaryDefault.TotalAlerts != 8 || len(fixturesDefault) != 7 {
		t.Fatalf("unexpected default-cap result: summary=%+v len(fixtures)=%d", summaryDefault, len(fixturesDefault))
	}
}

func TestAuditFeed_EmptyFeedAndTripRouteFallback(t *testing.T) {
	t.Parallel()

	raw := mustMarshalFeed(t, 1735420000, []*gtfs.FeedEntity{
		{
			Id: new("trip-route-only"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("שיבוש בנסיעה"), Language: new("he")},
					},
				},
				InformedEntity: []*gtfs.EntitySelector{
					{
						Trip: &gtfs.TripDescriptor{
							RouteId: new("901"),
						},
					},
				},
			},
		},
	})

	summary, fixtures, err := alerts.AuditFeed(raw, 0)
	if err != nil {
		t.Fatalf("AuditFeed() error = %v", err)
	}
	if summary.WithRouteID != 1 || summary.MissingRouteID != 0 || summary.MissingStopID != 1 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	if len(fixtures) != 1 || len(fixtures[0].RouteIDs) != 1 || fixtures[0].RouteIDs[0] != "901" {
		t.Fatalf("unexpected fixtures: %+v", fixtures)
	}
}

func TestAuditFeed_RejectsCorruptProtobuf(t *testing.T) {
	t.Parallel()

	if _, _, err := alerts.AuditFeed([]byte("not-a-valid-gtfs-rt-protobuf"), 30); err == nil {
		t.Fatal("AuditFeed(corrupt) = nil, want error")
	}
	if _, _, err := alerts.AuditFeed(nil, 30); err == nil {
		t.Fatal("AuditFeed(nil) = nil, want error")
	}
}

func TestAuditFeed_ScrubsSingleDigitCountryCodesAndTwoDigitAreaCodes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "us single-digit country code",
			in:   "Support +1-800-555-0199 available",
			want: "Support <REDACTED_PHONE> available",
		},
		{
			name: "us single-digit country code with parens",
			in:   "Call +1 (800) 555-0199 now",
			want: "Call <REDACTED_PHONE> now",
		},
		{
			name: "israel two-digit parenthesized area code",
			in:   "לפרטים (03) 555-1234 תודה",
			want: "לפרטים <REDACTED_PHONE> תודה",
		},
		{
			name: "three-digit parenthesized area code",
			in:   "Call (800) 555-0199 today",
			want: "Call <REDACTED_PHONE> today",
		},
		{
			name: "israel international mobile",
			in:   "חייגו +972-50-123-4567",
			want: "חייגו <REDACTED_PHONE>",
		},
		{
			name: "israel 4+3 landline formatting",
			in:   "מוקד מידע 02-1234-567 או (02) 1234-567",
			want: "מוקד מידע <REDACTED_PHONE> או <REDACTED_PHONE>",
		},
		{
			name: "preserves date route and stop ids",
			in:   "קו 480 תחנה 21455 בתאריך 02-12-2026",
			want: "קו 480 תחנה 21455 בתאריך 02-12-2026",
		},
		{
			name: "does not partially match longer trailing number",
			in:   "ref (03) 555-12345",
			want: "ref (03) 555-12345",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			raw := mustMarshalFeed(t, 1735421000, []*gtfs.FeedEntity{
				{
					Id: new("pii-case"),
					Alert: &gtfs.Alert{
						HeaderText: &gtfs.TranslatedString{
							Translation: []*gtfs.TranslatedString_Translation{
								{Text: new(tc.in), Language: new("he")},
							},
						},
					},
				},
			})

			_, fixtures, err := alerts.AuditFeed(raw, 10)
			if err != nil {
				t.Fatalf("AuditFeed() error = %v", err)
			}
			if len(fixtures) != 1 {
				t.Fatalf("len(fixtures) = %d, want 1", len(fixtures))
			}
			if got := fixtures[0].HeaderText; got != tc.want {
				t.Errorf("HeaderText = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAuditFeed_TracksUniqueMissingAndMetadataFields(t *testing.T) {
	t.Parallel()

	raw := mustMarshalFeed(t, 1735422000, []*gtfs.FeedEntity{
		{
			Id: new("dup-1"),
			Alert: &gtfs.Alert{
				SeverityLevel: gtfs.Alert_SEVERE.Enum(),
				InformedEntity: []*gtfs.EntitySelector{
					{AgencyId: new("3")},
				},
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("שיבוש כללי"), Language: new("he")},
					},
				},
			},
		},
		{
			Id: new("dup-2"),
			Alert: &gtfs.Alert{
				SeverityLevel: gtfs.Alert_SEVERE.Enum(),
				InformedEntity: []*gtfs.EntitySelector{
					{AgencyId: new("3")},
				},
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("  שיבוש   כללי "), Language: new("he")},
					},
				},
			},
		},
		{
			Id: new("trip-1"),
			Alert: &gtfs.Alert{
				SeverityLevel: gtfs.Alert_WARNING.Enum(),
				InformedEntity: []*gtfs.EntitySelector{
					{
						AgencyId: new("5"),
						RouteId:  new("101"),
						StopId:   new("21455"),
						Trip:     &gtfs.TripDescriptor{TripId: new("T-99")},
					},
				},
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{
						{Text: new("עיכוב בנסיעה"), Language: new("he")},
					},
				},
			},
		},
	})

	summary, fixtures, err := alerts.AuditFeed(raw, 10)
	if err != nil {
		t.Fatalf("AuditFeed() error = %v", err)
	}
	if summary.TotalAlerts != 3 || summary.UniqueAlerts != 2 {
		t.Fatalf("TotalAlerts=%d UniqueAlerts=%d, want 3 / 2", summary.TotalAlerts, summary.UniqueAlerts)
	}
	if summary.MissingRouteID != 2 || summary.UniqueMissingRouteID != 1 {
		t.Fatalf("MissingRouteID=%d UniqueMissingRouteID=%d, want 2 / 1", summary.MissingRouteID, summary.UniqueMissingRouteID)
	}
	if summary.MissingStopID != 2 || summary.UniqueMissingStopID != 1 {
		t.Fatalf("MissingStopID=%d UniqueMissingStopID=%d, want 2 / 1", summary.MissingStopID, summary.UniqueMissingStopID)
	}
	if summary.WithAgencyID != 3 || summary.WithTripID != 1 {
		t.Fatalf("WithAgencyID=%d WithTripID=%d, want 3 / 1", summary.WithAgencyID, summary.WithTripID)
	}
	if len(fixtures) != 2 {
		t.Fatalf("len(fixtures) = %d, want 2", len(fixtures))
	}
	if fixtures[0].SeverityLevel != "SEVERE" || len(fixtures[0].AgencyIDs) != 1 || fixtures[0].AgencyIDs[0] != "3" {
		t.Errorf("unexpected fixtures[0]: %+v", fixtures[0])
	}
	if fixtures[1].SeverityLevel != "WARNING" || len(fixtures[1].AgencyIDs) != 1 || fixtures[1].AgencyIDs[0] != "5" {
		t.Errorf("unexpected fixtures[1]: %+v", fixtures[1])
	}
}

func TestAuditFeed_ActivePeriodPrecedence(t *testing.T) {
	t.Parallel()

	raw := mustMarshalFeed(t, 1735423000, []*gtfs.FeedEntity{
		{
			Id: new("impact-wins"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{{Text: new("אזהרת השפעה"), Language: new("he")}},
				},
				ImpactPeriod: []*gtfs.TimeRange{
					{Start: proto.Uint64(100), End: proto.Uint64(200)},
				},
				CommunicationPeriod: []*gtfs.TimeRange{
					{Start: proto.Uint64(300), End: proto.Uint64(400)},
				},
				ActivePeriod: []*gtfs.TimeRange{ //nolint:staticcheck // SA1019: verify ImpactPeriod takes precedence over deprecated active_period.
					{Start: proto.Uint64(500), End: proto.Uint64(600)},
				},
			},
		},
		{
			Id: new("communication-wins"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{{Text: new("אזהרת תקשורת"), Language: new("he")}},
				},
				CommunicationPeriod: []*gtfs.TimeRange{
					{Start: proto.Uint64(300), End: proto.Uint64(400)},
				},
				ActivePeriod: []*gtfs.TimeRange{ //nolint:staticcheck // SA1019: verify CommunicationPeriod takes precedence over deprecated active_period.
					{Start: proto.Uint64(500), End: proto.Uint64(600)},
				},
			},
		},
		{
			Id: new("active-fallback"),
			Alert: &gtfs.Alert{
				HeaderText: &gtfs.TranslatedString{
					Translation: []*gtfs.TranslatedString_Translation{{Text: new("אזהרת תקופה פעילה"), Language: new("he")}},
				},
				ActivePeriod: []*gtfs.TimeRange{ //nolint:staticcheck // SA1019: verify fallback to deprecated active_period.
					{Start: proto.Uint64(500), End: proto.Uint64(600)},
				},
			},
		},
	})

	_, fixtures, err := alerts.AuditFeed(raw, 10)
	if err != nil {
		t.Fatalf("AuditFeed() error = %v", err)
	}
	if len(fixtures) != 3 {
		t.Fatalf("len(fixtures) = %d, want 3", len(fixtures))
	}

	gotByID := make(map[string][][2]uint64, len(fixtures))
	for _, f := range fixtures {
		gotByID[f.ID] = f.ActivePeriods
	}

	wantByID := map[string][2]uint64{
		"impact-wins":        {100, 200},
		"communication-wins": {300, 400},
		"active-fallback":    {500, 600},
	}
	for id, want := range wantByID {
		got := gotByID[id]
		if len(got) != 1 || got[0] != want {
			t.Errorf("%s ActivePeriods = %v, want [%v]", id, got, want)
		}
	}
}
