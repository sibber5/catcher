// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package probe

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"

	"github.com/sibber5/catcher/services/relay/internal/siri"
)

// LiveFeedStatus classifies the recommended ingestion mode for an Israeli
// transit mode after Gate-0 coverage auditing.
type LiveFeedStatus string

const (
	// LiveFeedStatusSIRI indicates the mode emits live GPS vehicle positions in AllActiveTripsFilter.
	LiveFeedStatusSIRI LiveFeedStatus = "live_siri"
	// LiveFeedStatusStopMonitoringPoll indicates the mode lacks snapshot GPS but exposes stop-level ETAs.
	LiveFeedStatusStopMonitoringPoll LiveFeedStatus = "stop_monitoring_poll"
	// LiveFeedStatusScheduleOnlyCrowdsourced indicates no live MOT feed was verified and schedule/crowdsourcing should be used.
	LiveFeedStatusScheduleOnlyCrowdsourced LiveFeedStatus = "schedule_only_crowdsourced"
)

const (
	modeBuses          = "buses"
	modeMetronit       = "metronit"
	modeDankal         = "dankal"
	modeCfir           = "cfir"
	modeIsraelRailways = "israel_railways"
)

var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

type modeSpec struct {
	key         string
	displayName string
}

var israelModes = []modeSpec{
	{key: modeBuses, displayName: "Buses"},
	{key: modeMetronit, displayName: "Metronit (Haifa BRT)"},
	{key: modeDankal, displayName: "Tel Aviv Light Rail (Dankal)"},
	{key: modeCfir, displayName: "Jerusalem Light Rail (Cfir)"},
	{key: modeIsraelRailways, displayName: "Israel Railways"},
}

// ModeCoverage summarizes GTFS route counts, live SIRI visit coverage, and the
// recommended live feed status for a single Israeli transit mode.
type ModeCoverage struct {
	Mode                      string         `json:"mode"`
	DisplayName               string         `json:"display_name"`
	TotalRoutes               int            `json:"total_routes"`
	MatchedRoutes             int            `json:"matched_routes"`
	TotalVisits               int            `json:"total_visits"`
	VisitsWithGPS             int            `json:"visits_with_gps"`
	VisitsWithExpectedArrival int            `json:"visits_with_expected_arrival"`
	GPSCoveragePct            float64        `json:"gps_coverage_pct"`
	ETACoveragePct            float64        `json:"eta_coverage_pct"`
	RecommendedStatus         LiveFeedStatus `json:"recommended_status"`
	FlaggedForRailProbe       bool           `json:"flagged_for_rail_probe"`
	Notes                     string         `json:"notes,omitempty"`
}

// CoverageAuditReport summarizes live SIRI-SM coverage across Israeli transit
// modes joined against static GTFS agency.txt and routes.txt.
type CoverageAuditReport struct {
	TotalVisits                       int                       `json:"total_visits"`
	MatchedVisits                     int                       `json:"matched_visits"`
	UnmatchedVisits                   int                       `json:"unmatched_visits"`
	Modes                             []ModeCoverage            `json:"modes"`
	RecommendedByMode                 map[string]LiveFeedStatus `json:"recommended_by_mode"`
	IsraelRailwaysFlaggedForRailProbe bool                      `json:"israel_railways_flagged_for_rail_probe"`
	Warnings                          []string                  `json:"warnings,omitempty"`
}

type gtfsRouteMeta struct {
	routeType string
	shortName string
	longName  string
	desc      string
	mode      string
}

type modeAccumulator struct {
	totalRoutes   int
	matchedRoutes map[string]struct{}
	totalVisits   int
	visitsWithGPS int
	visitsWithETA int
}

// RunCoverageAudit fetches AllActiveTripsFilter visits, decodes through
// siri.OpenDecodedBody, joins LineRef -> routes.txt:route_id and
// OperatorRef -> agency.txt:agency_id, classifies counts across Israeli transit
// modes, and recommends a LiveFeedStatus per mode.
func RunCoverageAudit(ctx context.Context, transport siri.Transport, gtfsZipPath string) (CoverageAuditReport, error) {
	if ctx == nil {
		return CoverageAuditReport{}, errors.New("probe: context must not be nil")
	}
	if transport == nil {
		return CoverageAuditReport{}, errors.New("probe: transport must not be nil")
	}
	if strings.TrimSpace(gtfsZipPath) == "" {
		return CoverageAuditReport{}, errors.New("probe: gtfsZipPath must not be empty")
	}

	agencies, routes, err := loadGTFSModeIndex(gtfsZipPath)
	if err != nil {
		return CoverageAuditReport{}, err
	}

	resp, err := transport.FetchAllActiveTrips(ctx)
	if err != nil {
		return CoverageAuditReport{}, err
	}
	defer closeIgnore(resp.Body)

	decoded, err := siri.OpenDecodedBody(resp.Body, resp.ContentEncoding, defaultMaxDecompressedBytes)
	if err != nil {
		drainIgnore(resp.Body)
		return CoverageAuditReport{}, err
	}
	defer closeIgnore(decoded)

	visits, err := parseTransportVisits(transport, resp.ContentType, decoded)
	if err != nil {
		drainIgnore(resp.Body)
		return CoverageAuditReport{}, err
	}
	if drainErr := drainAll(decoded); drainErr != nil {
		return CoverageAuditReport{}, fmt.Errorf("probe: drain coverage stream: %w", drainErr)
	}

	accs := make(map[string]*modeAccumulator, len(israelModes))
	for _, spec := range israelModes {
		accs[spec.key] = &modeAccumulator{
			matchedRoutes: make(map[string]struct{}),
		}
	}
	for _, rt := range routes {
		if acc, ok := accs[rt.mode]; ok && acc != nil {
			acc.totalRoutes++
		}
	}

	report := CoverageAuditReport{
		TotalVisits:       len(visits),
		Modes:             make([]ModeCoverage, 0, len(israelModes)),
		RecommendedByMode: make(map[string]LiveFeedStatus, len(israelModes)),
	}

	for _, v := range visits {
		lineRef := strings.TrimSpace(v.LineRef)
		operatorRef := strings.TrimSpace(v.OperatorRef)

		rt, hasRoute := routes[lineRef]
		agencyName, hasAgency := agencies[operatorRef]

		if !hasRoute && !hasAgency {
			report.UnmatchedVisits++
			continue
		}
		report.MatchedVisits++

		var modeKey string
		if hasRoute {
			// Prefer the explicit OperatorRef -> agency.txt join when available.
			if hasAgency {
				modeKey = classifyIsraelMode(rt.routeType, operatorRef, agencyName, rt.longName, rt.shortName, rt.desc)
			} else {
				modeKey = rt.mode
			}
		} else {
			modeKey = classifyIsraelMode("", operatorRef, agencyName, "", "", "")
		}

		acc, ok := accs[modeKey]
		if !ok || acc == nil {
			continue
		}
		if hasRoute {
			acc.matchedRoutes[lineRef] = struct{}{}
		}
		acc.totalVisits++
		if v.HasLocation {
			acc.visitsWithGPS++
		}
		if strings.TrimSpace(v.ExpectedArrivalTime) != "" || strings.TrimSpace(v.ExpectedDepartureTime) != "" {
			acc.visitsWithETA++
		}
	}

	if report.TotalVisits == 0 {
		report.Warnings = append(report.Warnings,
			"snapshot returned 0 visits (possible Shabbat, holiday, or overnight off-hours window; re-run during active weekday service before concluding missing live coverage)")
	}

	for _, spec := range israelModes {
		acc, ok := accs[spec.key]
		if !ok || acc == nil {
			continue
		}
		status, flagged, notes := recommendModeStatus(spec.key, acc.visitsWithGPS, acc.visitsWithETA)
		mc := ModeCoverage{
			Mode:                      spec.key,
			DisplayName:               spec.displayName,
			TotalRoutes:               acc.totalRoutes,
			MatchedRoutes:             len(acc.matchedRoutes),
			TotalVisits:               acc.totalVisits,
			VisitsWithGPS:             acc.visitsWithGPS,
			VisitsWithExpectedArrival: acc.visitsWithETA,
			GPSCoveragePct:            pct(acc.visitsWithGPS, acc.totalVisits),
			ETACoveragePct:            pct(acc.visitsWithETA, acc.totalVisits),
			RecommendedStatus:         status,
			FlaggedForRailProbe:       flagged,
			Notes:                     notes,
		}
		report.Modes = append(report.Modes, mc)
		report.RecommendedByMode[spec.key] = status
		if spec.key == modeIsraelRailways && flagged {
			report.IsraelRailwaysFlaggedForRailProbe = true
		}
	}

	return report, nil
}

func recommendModeStatus(modeKey string, visitsWithGPS, visitsWithETA int) (LiveFeedStatus, bool, string) {
	if visitsWithGPS > 0 {
		return LiveFeedStatusSIRI, false, "Live GPS coordinates present in snapshot"
	}
	if modeKey == modeIsraelRailways {
		if visitsWithETA > 0 {
			return LiveFeedStatusStopMonitoringPoll, true, "No GPS coordinates; run rail-probe to validate station ETA polling"
		}
		return LiveFeedStatusScheduleOnlyCrowdsourced, true, "No GPS coordinates or snapshot ETAs; run rail-probe before enabling polling"
	}
	return LiveFeedStatusScheduleOnlyCrowdsourced, false, "No live GPS visits observed in snapshot"
}

func liveFeedStatusLabel(s LiveFeedStatus) string {
	switch s {
	case LiveFeedStatusSIRI:
		return string(LiveFeedStatusSIRI)
	case LiveFeedStatusStopMonitoringPoll:
		return string(LiveFeedStatusStopMonitoringPoll)
	case LiveFeedStatusScheduleOnlyCrowdsourced:
		return string(LiveFeedStatusScheduleOnlyCrowdsourced)
	default:
		return string(s)
	}
}

// FormatMarkdown renders the mode coverage audit as a GitHub-flavored Markdown table.
func (r CoverageAuditReport) FormatMarkdown() string {
	var buf []byte
	buf = fmt.Appendf(buf, "## Mode Coverage Audit\n\n")
	buf = fmt.Appendf(buf, "Total visits: %d | Matched: %d | Unmatched: %d\n\n",
		r.TotalVisits, r.MatchedVisits, r.UnmatchedVisits)
	if len(r.Warnings) > 0 {
		for _, w := range r.Warnings {
			buf = fmt.Appendf(buf, "> **Warning:** %s\n\n", collapseMarkdownLine(w))
		}
	}
	buf = fmt.Appendf(buf, "| Mode | GTFS Routes | Matched Routes | Visits | GPS Visits | ETA Visits | Recommended Status | Rail Probe Flag |\n")
	buf = fmt.Appendf(buf, "| :--- | ---: | ---: | ---: | ---: | ---: | :--- | :---: |\n")
	for _, m := range r.Modes {
		buf = fmt.Appendf(buf, "| %s | %d | %d | %d | %d (%.1f%%) | %d (%.1f%%) | `%s` | %t |\n",
			markdownCell(m.DisplayName), m.TotalRoutes, m.MatchedRoutes, m.TotalVisits,
			m.VisitsWithGPS, m.GPSCoveragePct, m.VisitsWithExpectedArrival, m.ETACoveragePct,
			markdownCell(liveFeedStatusLabel(m.RecommendedStatus)), m.FlaggedForRailProbe)
	}
	return string(buf)
}

func parseTransportVisits(transport siri.Transport, contentType string, r io.Reader) ([]siri.Visit, error) {
	redact := transportRedactor(transport)
	if transport.Name() == "soap" || strings.Contains(strings.ToLower(contentType), "xml") {
		return siri.ParseSOAPVisitsWithRedactor(r, redact)
	}
	return siri.ParseJSONVisitsWithRedactor(r, redact)
}

func loadGTFSModeIndex(zipPath string) (agencies map[string]string, routes map[string]gtfsRouteMeta, retErr error) {
	cleaned := filepath.Clean(zipPath)
	f, err := os.Open(cleaned)
	if err != nil {
		return nil, nil, fmt.Errorf("probe: open gtfs archive %q: %w", cleaned, err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("probe: close gtfs archive %q: %w", cleaned, closeErr)
		}
	}()

	info, err := f.Stat()
	if err != nil {
		return nil, nil, fmt.Errorf("probe: stat gtfs archive %q: %w", cleaned, err)
	}

	zr, err := zip.NewReader(f, info.Size())
	if err != nil {
		return nil, nil, fmt.Errorf("probe: open gtfs zip %q: %w", cleaned, err)
	}

	files := make(map[string]*zip.File, len(zr.File))
	for _, zf := range zr.File {
		files[zf.Name] = zf
	}

	routesFile, ok := files["routes.txt"]
	if !ok {
		return nil, nil, errors.New("probe: gtfs archive missing required file \"routes.txt\"")
	}

	agencies = make(map[string]string)
	if agencyFile, hasAgency := files["agency.txt"]; hasAgency {
		agencies, err = readGTFSAgencies(agencyFile)
		if err != nil {
			return nil, nil, err
		}
	}

	routes, err = readGTFSRoutes(routesFile, agencies)
	if err != nil {
		return nil, nil, err
	}
	return agencies, routes, nil
}

func readGTFSAgencies(f *zip.File) (map[string]string, error) {
	cr, cols, closer, err := openBOMStrippedZipCSV(f)
	if err != nil {
		return nil, err
	}
	idIdx, hasID := cols["agency_id"]
	nameIdx, hasName := cols["agency_name"]
	if !hasID || !hasName {
		closeIgnore(closer)
		return nil, errors.New("probe: agency.txt missing agency_id or agency_name")
	}

	agencies := make(map[string]string)
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: read agency.txt: %w", readErr)
		}
		id := strings.TrimSpace(fieldAt(rec, idIdx))
		if id != "" {
			agencies[id] = strings.TrimSpace(fieldAt(rec, nameIdx))
		}
	}
	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("probe: close agency.txt: %w", closeErr)
	}
	return agencies, nil
}

func readGTFSRoutes(f *zip.File, agencies map[string]string) (map[string]gtfsRouteMeta, error) {
	cr, cols, closer, err := openBOMStrippedZipCSV(f)
	if err != nil {
		return nil, err
	}
	routeIDIdx, hasRouteID := cols["route_id"]
	routeTypeIdx, hasRouteType := cols["route_type"]
	if !hasRouteID || !hasRouteType {
		closeIgnore(closer)
		return nil, errors.New("probe: routes.txt missing route_id or route_type")
	}
	agencyIDIdx := optionalCol(cols, "agency_id")
	shortIdx := optionalCol(cols, "route_short_name")
	longIdx := optionalCol(cols, "route_long_name")
	descIdx := optionalCol(cols, "route_desc")

	routes := make(map[string]gtfsRouteMeta)
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: read routes.txt: %w", readErr)
		}
		routeID := strings.TrimSpace(fieldAt(rec, routeIDIdx))
		if routeID == "" {
			continue
		}
		agencyID := strings.TrimSpace(fieldAt(rec, agencyIDIdx))
		routeType := strings.TrimSpace(fieldAt(rec, routeTypeIdx))
		shortName := strings.TrimSpace(fieldAt(rec, shortIdx))
		longName := strings.TrimSpace(fieldAt(rec, longIdx))
		desc := strings.TrimSpace(fieldAt(rec, descIdx))
		agencyName := agencies[agencyID]

		routes[routeID] = gtfsRouteMeta{
			routeType: routeType,
			shortName: shortName,
			longName:  longName,
			desc:      desc,
			mode:      classifyIsraelMode(routeType, agencyID, agencyName, longName, shortName, desc),
		}
	}
	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("probe: close routes.txt: %w", closeErr)
	}
	return routes, nil
}

func classifyIsraelMode(routeType, agencyID, agencyName, routeLongName, routeShortName, routeDesc string) string {
	agencyLower := strings.ToLower(agencyName)
	routeText := strings.ToLower(routeLongName + " " + routeShortName + " " + routeDesc)

	if routeType == "2" || agencyID == "2" ||
		strings.Contains(agencyLower, "israel railways") ||
		strings.Contains(agencyLower, "רכבת ישראל") ||
		strings.Contains(agencyLower, "railway") {
		return modeIsraelRailways
	}
	if agencyID == "21" ||
		strings.Contains(agencyLower, "cfir") ||
		strings.Contains(agencyLower, "כפיר") ||
		strings.Contains(agencyLower, "citypass") ||
		strings.Contains(agencyLower, "סיטיפס") ||
		(routeType == "0" && (strings.Contains(agencyLower, "jerusalem") || strings.Contains(agencyLower, "ירושלים") || strings.Contains(routeText, "ירושלים"))) {
		return modeCfir
	}
	if agencyID == "22" ||
		strings.Contains(agencyLower, "dankal") ||
		strings.Contains(agencyLower, "דנקל") ||
		strings.Contains(agencyLower, "tevel") ||
		strings.Contains(agencyLower, "תבל") ||
		containsWordToken(agencyLower, "nta") ||
		strings.Contains(agencyLower, "נת\"ע") ||
		strings.Contains(agencyLower, "נת\u05f4ע") ||
		(routeType == "0" && (strings.Contains(agencyLower, "tel aviv") || strings.Contains(agencyLower, "תל אביב") || strings.Contains(agencyLower, "גוש דן") || strings.Contains(agencyLower, "gush dan"))) {
		return modeDankal
	}
	if strings.Contains(agencyLower, "metronit") ||
		strings.Contains(agencyLower, "מטרונית") ||
		strings.Contains(routeText, "metronit") ||
		strings.Contains(routeText, "מטרונית") ||
		containsWordToken(routeText, "brt") ||
		isSuperbusHaifaMetronit(routeType, agencyID, routeShortName, routeLongName, routeDesc) {
		return modeMetronit
	}
	return modeBuses
}

func containsWordToken(text, want string) bool {
	tokens := strings.FieldsFunc(text, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	return slices.Contains(tokens, want)
}

func isSuperbusHaifaMetronit(routeType, agencyID, routeShortName, routeLongName, routeDesc string) bool {
	if agencyID != "16" || routeType != "3" {
		return false
	}
	switch strings.TrimSpace(routeShortName) {
	case "1", "2", "3", "4", "5", "5א":
	default:
		return false
	}
	areaText := strings.ToLower(routeLongName + " " + routeDesc)
	for _, kw := range []string{
		"חיפה",
		"קריות",
		"קריית מוצקין",
		"קרית מוצקין",
		"קריית ביאליק",
		"קרית ביאליק",
		"קריית ים",
		"קרית ים",
		"קריית אתא",
		"קרית אתא",
		"קריית חיים",
		"קרית חיים",
		"מרכזית המפרץ",
		"חוף הכרמל",
		"בת גלים",
		"מטרונית",
		"haifa",
		"krayot",
		"metronit",
	} {
		if strings.Contains(areaText, kw) {
			return true
		}
	}
	return false
}

func openBOMStrippedZipCSV(f *zip.File) (*csv.Reader, map[string]int, io.Closer, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("probe: open %q: %w", f.Name, err)
	}

	br := bufio.NewReader(rc)
	bom, peekErr := br.Peek(len(utf8BOM))
	if peekErr == nil && bytes.Equal(bom, utf8BOM) {
		if _, discardErr := br.Discard(len(utf8BOM)); discardErr != nil {
			closeIgnore(rc)
			return nil, nil, nil, fmt.Errorf("probe: strip UTF-8 BOM in %q: %w", f.Name, discardErr)
		}
	}

	cr := csv.NewReader(br)
	cr.LazyQuotes = true
	cr.FieldsPerRecord = -1
	cr.ReuseRecord = true

	header, headerErr := cr.Read()
	if headerErr != nil {
		closeIgnore(rc)
		return nil, nil, nil, fmt.Errorf("probe: read header in %q: %w", f.Name, headerErr)
	}

	cols := make(map[string]int, len(header))
	for idx, raw := range header {
		col := strings.TrimSpace(raw)
		if col == "" {
			continue
		}
		if _, exists := cols[col]; !exists {
			cols[col] = idx
		}
	}
	return cr, cols, rc, nil
}

func optionalCol(cols map[string]int, name string) int {
	if idx, ok := cols[name]; ok {
		return idx
	}
	return -1
}

func fieldAt(rec []string, idx int) string {
	if idx < 0 || idx >= len(rec) {
		return ""
	}
	return rec[idx]
}
