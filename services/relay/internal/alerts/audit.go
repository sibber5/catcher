// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package alerts

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode"

	"github.com/MobilityData/gtfs-realtime-bindings/golang/gtfs"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultMaxFixtures is the default cap on exported sanitized alert fixtures.
	DefaultMaxFixtures = 30

	redactedPhone = "<REDACTED_PHONE>"
	redactedEmail = "<REDACTED_EMAIL>"

	langHebrew  = "he"
	langArabic  = "ar"
	langEnglish = "en"
	langOther   = "other"
)

var (
	emailRegexp = regexp.MustCompile(`(?i)[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}`)
	phoneRegexp = regexp.MustCompile(`(?:\+[1-9]\d{0,2}[-.\s]?\(?\d{1,4}\)?(?:[-.\s]?\d{2,4}){2,3}\b|\b0(?:[23489]|[57]\d)[-.\s]?(?:\d{3}[-.\s]?\d{4}|\d{4}[-.\s]?\d{3}|\d{2}[-.\s]\d{2}[-.\s]\d{3}|\d{3}[-.\s]\d{2}[-.\s]\d{2})\b|\b1[-.\s]?[78]00(?:[-.\s]?\d{2,3}){2,3}\b|\(\d{2,3}\)[-.\s]?(?:\d{3}[-.\s]?\d{4}|\d{4}[-.\s]?\d{3}|\d{2}[-.\s]\d{2}[-.\s]\d{3}|\d{3}[-.\s]\d{2}[-.\s]\d{2})\b|\b\d{3}[-.\s]\d{3}[-.\s]\d{4}\b)`)
)

// AuditSummary reports GTFS-RT Service Alerts informed_entity completeness
// statistics and language breakdown for a single feed snapshot.
type AuditSummary struct {
	TotalAlerts                 int            `json:"total_alerts"`
	UniqueAlerts                int            `json:"unique_alerts"`
	WithRouteID                 int            `json:"with_route_id"`
	WithStopID                  int            `json:"with_stop_id"`
	WithAgencyID                int            `json:"with_agency_id"`
	WithTripID                  int            `json:"with_trip_id"`
	MissingRouteID              int            `json:"missing_route_id"`
	MissingStopID               int            `json:"missing_stop_id"`
	UniqueMissingRouteID        int            `json:"unique_missing_route_id"`
	UniqueMissingStopID         int            `json:"unique_missing_stop_id"`
	MissingBothRouteAndStop     int            `json:"missing_both_route_and_stop"`
	PctMissingRouteID           float64        `json:"pct_missing_route_id"`
	PctMissingStopID            float64        `json:"pct_missing_stop_id"`
	PctTextOnly                 float64        `json:"pct_text_only"`
	LanguageCounts              map[string]int `json:"language_counts"`
	TranslationBlockCounts      map[string]int `json:"translation_block_counts"`
	EmptyTranslationBlockCounts map[string]int `json:"empty_translation_block_counts"`
	FeedTimestamp               uint64         `json:"feed_timestamp"`
}

// SanitizedAlert represents a PII-scrubbed GTFS-RT Service Alert fixture.
type SanitizedAlert struct {
	ID              string      `json:"id"`
	HeaderText      string      `json:"header_text"`
	DescriptionText string      `json:"description_text"`
	Language        string      `json:"language"`
	RouteIDs        []string    `json:"route_ids,omitempty"`
	StopIDs         []string    `json:"stop_ids,omitempty"`
	AgencyIDs       []string    `json:"agency_ids,omitempty"`
	ActivePeriods   [][2]uint64 `json:"active_periods,omitempty"`
	Cause           string      `json:"cause"`
	Effect          string      `json:"effect"`
	SeverityLevel   string      `json:"severity_level"`
}

// AuditFeed decodes a GTFS-RT FeedMessage protobuf payload, computes
// informed_entity completeness and language metrics, scrubs phone numbers and
// email addresses from alert text, and exports up to maxFixtures unique alert
// fixtures (defaulting to DefaultMaxFixtures when maxFixtures == 0, prioritizing
// canonical Hebrew MOT alerts while preserving a bounded slice for Arabic-only
// alerts when present).
func AuditFeed(rawProtobuf []byte, maxFixtures int) (AuditSummary, []SanitizedAlert, error) {
	if maxFixtures < 0 {
		return AuditSummary{}, nil, errors.New("alerts: maxFixtures must not be negative")
	}
	if maxFixtures == 0 {
		maxFixtures = DefaultMaxFixtures
	}

	var feed gtfs.FeedMessage
	if err := proto.Unmarshal(rawProtobuf, &feed); err != nil {
		return AuditSummary{}, nil, fmt.Errorf("alerts: unmarshal GTFS-RT feed: %w", err)
	}

	summary := AuditSummary{
		LanguageCounts:              make(map[string]int),
		TranslationBlockCounts:      make(map[string]int),
		EmptyTranslationBlockCounts: make(map[string]int),
		FeedTimestamp:               feed.GetHeader().GetTimestamp(),
	}

	seenHashes := make(map[[32]byte]struct{})
	seenMissingRouteHashes := make(map[[32]byte]struct{})
	seenMissingStopHashes := make(map[[32]byte]struct{})
	capHint := min(maxFixtures, len(feed.GetEntity()))
	hebrewFixtures := make([]SanitizedAlert, 0, capHint)
	arabicFixtures := make([]SanitizedAlert, 0, capHint)
	otherFixtures := make([]SanitizedAlert, 0, capHint)

	for _, entity := range feed.GetEntity() {
		if entity == nil || entity.GetIsDeleted() {
			continue
		}
		alert := entity.GetAlert()
		if alert == nil {
			continue
		}

		summary.TotalAlerts++

		routeIDs, stopIDs, agencyIDs, hasTripID := extractEntitySelectors(alert.GetInformedEntity())
		hasRoute := len(routeIDs) > 0
		hasStop := len(stopIDs) > 0

		if hasRoute {
			summary.WithRouteID++
		} else {
			summary.MissingRouteID++
		}
		if hasStop {
			summary.WithStopID++
		} else {
			summary.MissingStopID++
		}
		if len(agencyIDs) > 0 {
			summary.WithAgencyID++
		}
		if hasTripID {
			summary.WithTripID++
		}
		if !hasRoute && !hasStop {
			summary.MissingBothRouteAndStop++
		}

		headerRaw, headerLang := extractPreferredTranslation(alert.GetHeaderText())
		descRaw, descLang := extractPreferredTranslation(alert.GetDescriptionText())

		recordTranslationBlocks(
			alert.GetHeaderText(),
			alert.GetDescriptionText(),
			summary.TranslationBlockCounts,
			summary.EmptyTranslationBlockCounts,
		)

		headerScrubbed := scrubPII(headerRaw)
		descScrubbed := scrubPII(descRaw)
		lang := classifyLanguage(headerScrubbed, descScrubbed, headerLang, descLang)
		summary.LanguageCounts[lang]++

		hash := sha256.Sum256([]byte(normalizeForHash(headerScrubbed, descScrubbed)))
		if !hasRoute {
			if _, dup := seenMissingRouteHashes[hash]; !dup {
				seenMissingRouteHashes[hash] = struct{}{}
				summary.UniqueMissingRouteID++
			}
		}
		if !hasStop {
			if _, dup := seenMissingStopHashes[hash]; !dup {
				seenMissingStopHashes[hash] = struct{}{}
				summary.UniqueMissingStopID++
			}
		}
		if _, dup := seenHashes[hash]; dup {
			continue
		}
		seenHashes[hash] = struct{}{}
		summary.UniqueAlerts++

		fixture := SanitizedAlert{
			ID:              entity.GetId(),
			HeaderText:      headerScrubbed,
			DescriptionText: descScrubbed,
			Language:        lang,
			RouteIDs:        routeIDs,
			StopIDs:         stopIDs,
			AgencyIDs:       agencyIDs,
			ActivePeriods:   extractActivePeriods(alert),
			Cause:           alert.GetCause().String(),
			Effect:          alert.GetEffect().String(),
			SeverityLevel:   alert.GetSeverityLevel().String(),
		}

		switch lang {
		case langHebrew:
			if len(hebrewFixtures) < maxFixtures {
				hebrewFixtures = append(hebrewFixtures, fixture)
			}
		case langArabic:
			if len(arabicFixtures) < maxFixtures {
				arabicFixtures = append(arabicFixtures, fixture)
			}
		default:
			if len(otherFixtures) < maxFixtures {
				otherFixtures = append(otherFixtures, fixture)
			}
		}
	}

	if summary.TotalAlerts > 0 {
		total := float64(summary.TotalAlerts)
		summary.PctMissingRouteID = (float64(summary.MissingRouteID) / total) * 100
		summary.PctMissingStopID = (float64(summary.MissingStopID) / total) * 100
		summary.PctTextOnly = (float64(summary.MissingBothRouteAndStop) / total) * 100
	}

	fixtures := combineFixtures(hebrewFixtures, arabicFixtures, otherFixtures, maxFixtures)
	return summary, fixtures, nil
}

func extractEntitySelectors(selectors []*gtfs.EntitySelector) (routeIDs, stopIDs, agencyIDs []string, hasTripID bool) {
	seenRoutes := make(map[string]struct{})
	seenStops := make(map[string]struct{})
	seenAgencies := make(map[string]struct{})

	for _, ie := range selectors {
		if ie == nil {
			continue
		}
		routeID := strings.TrimSpace(ie.GetRouteId())
		if routeID == "" {
			routeID = strings.TrimSpace(ie.GetTrip().GetRouteId())
		}
		if routeID != "" {
			if _, ok := seenRoutes[routeID]; !ok {
				seenRoutes[routeID] = struct{}{}
				routeIDs = append(routeIDs, routeID)
			}
		}

		stopID := strings.TrimSpace(ie.GetStopId())
		if stopID != "" {
			if _, ok := seenStops[stopID]; !ok {
				seenStops[stopID] = struct{}{}
				stopIDs = append(stopIDs, stopID)
			}
		}

		agencyID := strings.TrimSpace(ie.GetAgencyId())
		if agencyID != "" {
			if _, ok := seenAgencies[agencyID]; !ok {
				seenAgencies[agencyID] = struct{}{}
				agencyIDs = append(agencyIDs, agencyID)
			}
		}

		if strings.TrimSpace(ie.GetTrip().GetTripId()) != "" {
			hasTripID = true
		}
	}
	return routeIDs, stopIDs, agencyIDs, hasTripID
}

func extractActivePeriods(alert *gtfs.Alert) [][2]uint64 {
	periods := alert.GetImpactPeriod()
	if len(periods) == 0 {
		periods = alert.GetCommunicationPeriod()
	}
	if len(periods) == 0 {
		periods = alert.GetActivePeriod() //nolint:staticcheck // SA1019: GTFS-RT v2.0 producers (including MOT Israel) still emit deprecated active_period.
	}
	if len(periods) == 0 {
		return nil
	}

	out := make([][2]uint64, 0, len(periods))
	for _, tr := range periods {
		if tr == nil {
			continue
		}
		out = append(out, [2]uint64{tr.GetStart(), tr.GetEnd()})
	}
	return out
}

func extractPreferredTranslation(ts *gtfs.TranslatedString) (text, declaredLang string) {
	translations := ts.GetTranslation()
	if len(translations) == 0 {
		return "", ""
	}

	bestPriority := 99
	for _, tr := range translations {
		if tr == nil {
			continue
		}
		candidate := strings.TrimSpace(tr.GetText())
		if candidate == "" {
			continue
		}
		langTag := normalizeLanguageTag(tr.GetLanguage())
		priority := translationPriority(langTag, candidate)
		if priority < bestPriority {
			bestPriority = priority
			text = candidate
			declaredLang = langTag
			if bestPriority == 0 {
				break
			}
		}
	}
	return text, declaredLang
}

func recordTranslationBlocks(header, desc *gtfs.TranslatedString, populated, empty map[string]int) {
	var nonEmpty, emptyOnly map[string]struct{}

	for _, ts := range [...]*gtfs.TranslatedString{header, desc} {
		for _, tr := range ts.GetTranslation() {
			if tr == nil {
				continue
			}
			langTag := normalizeLanguageTag(tr.GetLanguage())
			candidate := strings.TrimSpace(tr.GetText())
			if candidate != "" {
				if langTag == "" {
					langTag = classifyLanguage(scrubPII(candidate), "", "", "")
				}
				if nonEmpty == nil {
					nonEmpty = make(map[string]struct{}, 3)
				}
				nonEmpty[langTag] = struct{}{}
				continue
			}
			if langTag == "" {
				langTag = langOther
			}
			if emptyOnly == nil {
				emptyOnly = make(map[string]struct{}, 3)
			}
			emptyOnly[langTag] = struct{}{}
		}
	}

	for lang := range nonEmpty {
		populated[lang]++
	}
	for lang := range emptyOnly {
		if _, hasNonEmpty := nonEmpty[lang]; !hasNonEmpty {
			empty[lang]++
		}
	}
}

func translationPriority(langTag, text string) int {
	switch langTag {
	case langHebrew:
		return 0
	case "":
		if containsScript(text, unicode.Hebrew) {
			return 1
		}
		if containsScript(text, unicode.Latin) {
			return 4
		}
		if containsScript(text, unicode.Arabic) {
			return 5
		}
		return 6
	case langEnglish:
		return 2
	case langArabic:
		return 3
	default:
		return 6
	}
}

func containsScript(s string, table *unicode.RangeTable) bool {
	for _, r := range s {
		if unicode.In(r, table) {
			return true
		}
	}
	return false
}

func normalizeLanguageTag(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return ""
	}
	base, _, _ := strings.Cut(lower, "-")
	base, _, _ = strings.Cut(base, "_")
	switch base {
	case "he", "iw":
		return langHebrew
	case "ar":
		return langArabic
	case "en":
		return langEnglish
	default:
		return base
	}
}

func classifyLanguage(headerScrubbed, descScrubbed, headerLang, descLang string) string {
	combined := headerScrubbed + " " + descScrubbed
	combined = strings.ReplaceAll(combined, redactedPhone, " ")
	combined = strings.ReplaceAll(combined, redactedEmail, " ")

	var hebrewCount, arabicCount, latinCount, otherLetterCount int
	for _, r := range combined {
		switch {
		case unicode.In(r, unicode.Hebrew):
			hebrewCount++
		case unicode.In(r, unicode.Arabic):
			arabicCount++
		case unicode.In(r, unicode.Latin):
			latinCount++
		case unicode.IsLetter(r):
			otherLetterCount++
		}
	}

	switch {
	case hebrewCount > 0 && hebrewCount >= arabicCount:
		return langHebrew
	case arabicCount > 0:
		return langArabic
	case latinCount > 0 && latinCount >= otherLetterCount:
		return langEnglish
	case otherLetterCount > 0:
		return langOther
	}

	for _, tag := range []string{headerLang, descLang} {
		switch tag {
		case langHebrew, langArabic, langEnglish:
			return tag
		}
	}
	return langOther
}

func scrubPII(s string) string {
	if s == "" {
		return ""
	}
	cleaned := emailRegexp.ReplaceAllString(s, redactedEmail)
	cleaned = phoneRegexp.ReplaceAllString(cleaned, redactedPhone)
	return cleaned
}

func normalizeForHash(headerText, descText string) string {
	h := strings.Join(strings.Fields(strings.ToLower(headerText)), " ")
	d := strings.Join(strings.Fields(strings.ToLower(descText)), " ")
	return h + "\n" + d
}

func combineFixtures(hebrewFixtures, arabicFixtures, otherFixtures []SanitizedAlert, maxFixtures int) []SanitizedAlert {
	totalCap := min(len(hebrewFixtures)+len(arabicFixtures)+len(otherFixtures), maxFixtures)
	out := make([]SanitizedAlert, 0, totalCap)

	// Reserve a bounded slice for Arabic-only (Hebrew-absent) alerts when present
	// so they are not starved out by >= maxFixtures Hebrew alerts.
	reservedArabic := 0
	if len(arabicFixtures) > 0 && maxFixtures > 1 {
		reservedArabic = min(len(arabicFixtures), max(1, maxFixtures/5))
	}
	hebrewLimit := maxFixtures - reservedArabic

	heIdx := 0
	for ; heIdx < len(hebrewFixtures) && len(out) < hebrewLimit; heIdx++ {
		out = append(out, hebrewFixtures[heIdx])
	}
	arIdx := 0
	for ; arIdx < len(arabicFixtures) && len(out) < maxFixtures; arIdx++ {
		out = append(out, arabicFixtures[arIdx])
	}
	for ; heIdx < len(hebrewFixtures) && len(out) < maxFixtures; heIdx++ {
		out = append(out, hebrewFixtures[heIdx])
	}
	for _, f := range otherFixtures {
		if len(out) >= maxFixtures {
			break
		}
		out = append(out, f)
	}
	return out
}
