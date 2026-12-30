// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package probe

import (
	"archive/zip"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // Embed IANA timezone data for static CGO_ENABLED=0 Linux binaries.
)

const (
	jerusalemTZ      = "Asia/Jerusalem"
	defaultMaxTrips  = 200
	earthRadiusMeter = 6_371_000.0
	seedStreamSalt   = uint64(0x9e3779b97f4a7c15)
)

// SynthOptions configures GenerateSyntheticSIRI.
type SynthOptions struct {
	TargetTime time.Time
	MaxTrips   int
	Seed       int64
	JitterSec  int
}

// SynthSummary reports counts and metadata for a generated synthetic MOT SIRI-SM payload.
type SynthSummary struct {
	TargetTime               string   `json:"target_time"`
	MaxTrips                 int      `json:"max_trips"`
	Seed                     int64    `json:"seed"`
	ActiveServiceDates       []string `json:"active_service_dates"`
	ActiveTripsTotal         int      `json:"active_trips_total"`
	TripsEmitted             int      `json:"trips_emitted"`
	ShapeInterpolated        int      `json:"shape_interpolated"`
	StraightLineInterpolated int      `json:"straight_line_interpolated"`
	PostMidnightTrips        int      `json:"post_midnight_trips"`
	PayloadBytes             int      `json:"payload_bytes"`
}

// FormatMarkdown renders the synthetic SIRI fixture summary as a Markdown table.
func (s SynthSummary) FormatMarkdown() string {
	var buf []byte
	buf = fmt.Appendf(buf, "## Synthetic MOT SIRI-SM v2.8 Fixture\n\n")
	buf = fmt.Appendf(buf, "| Metric | Value |\n")
	buf = fmt.Appendf(buf, "| :--- | :--- |\n")
	buf = fmt.Appendf(buf, "| Target Time | `%s` |\n", s.TargetTime)
	buf = fmt.Appendf(buf, "| Active Service Dates | `%s` |\n", strings.Join(s.ActiveServiceDates, ", "))
	buf = fmt.Appendf(buf, "| Active Trips Total | %d |\n", s.ActiveTripsTotal)
	buf = fmt.Appendf(buf, "| Trips Emitted | %d (max=%d) |\n", s.TripsEmitted, s.MaxTrips)
	buf = fmt.Appendf(buf, "| Shape Interpolated | %d |\n", s.ShapeInterpolated)
	buf = fmt.Appendf(buf, "| Straight-Line Interpolated | %d |\n", s.StraightLineInterpolated)
	buf = fmt.Appendf(buf, "| Post-Midnight Trips (`>=24:00:00`) | %d |\n", s.PostMidnightTrips)
	buf = fmt.Appendf(buf, "| Seed | %d |\n", s.Seed)
	buf = fmt.Appendf(buf, "| Payload Bytes | %d |\n", s.PayloadBytes)
	return string(buf)
}

type synthRoute struct {
	agencyID string
}

type synthTrip struct {
	routeID   string
	serviceID string
	tripID    string
	shapeID   string
}

type synthStop struct {
	stopID   string
	stopCode string
	lat      float64
	lon      float64
}

type synthStopTime struct {
	stopID    string
	seq       int
	arrival   time.Duration
	departure time.Duration
	shapeDist float64
	hasDist   bool
}

type synthShapePoint struct {
	lat     float64
	lon     float64
	seq     int
	cumDist float64
	dist    float64
	hasDist bool
}

type synthCalendarRule struct {
	serviceID string
	weekdays  [7]bool // indexed by time.Weekday (Sunday=0 .. Saturday=6)
	startDate string
	endDate   string
}

type synthCandidate struct {
	serviceDate    string
	tripID         string
	lineRef        string
	operatorRef    string
	originAimedDep string
	stopPointRef   string
	aimedArrival   string
	lat            float64
	lon            float64
	bearing        float64
	velocityKmh    float64
	usedShape      bool
	isPostMidnight bool
}

type synthSIRIDocument struct {
	Siri synthSIRIWrapper `json:"Siri"`
}

type synthSIRIWrapper struct {
	ServiceDelivery synthServiceDelivery `json:"ServiceDelivery"`
}

type synthServiceDelivery struct {
	ResponseTimestamp      string                        `json:"ResponseTimestamp"`
	StopMonitoringDelivery []synthStopMonitoringDelivery `json:"StopMonitoringDelivery"`
}

type synthStopMonitoringDelivery struct {
	ResponseTimestamp  string                    `json:"ResponseTimestamp"`
	Status             string                    `json:"Status"`
	MonitoredStopVisit []synthMonitoredStopVisit `json:"MonitoredStopVisit"`
}

type synthMonitoredStopVisit struct {
	RecordedAtTime          string                       `json:"RecordedAtTime"`
	MonitoredVehicleJourney synthMonitoredVehicleJourney `json:"MonitoredVehicleJourney"`
}

type synthMonitoredVehicleJourney struct {
	LineRef                  string                       `json:"LineRef"`
	OperatorRef              string                       `json:"OperatorRef"`
	VehicleRef               string                       `json:"VehicleRef"`
	OriginAimedDepartureTime string                       `json:"OriginAimedDepartureTime"`
	FramedVehicleJourneyRef  synthFramedVehicleJourneyRef `json:"FramedVehicleJourneyRef"`
	VehicleLocation          synthVehicleLocation         `json:"VehicleLocation"`
	Bearing                  string                       `json:"Bearing"`
	Velocity                 string                       `json:"Velocity"`
	MonitoredCall            synthMonitoredCall           `json:"MonitoredCall"`
}

type synthFramedVehicleJourneyRef struct {
	DataFrameRef           string `json:"DataFrameRef"`
	DatedVehicleJourneyRef string `json:"DatedVehicleJourneyRef"`
}

type synthVehicleLocation struct {
	Longitude string `json:"Longitude"`
	Latitude  string `json:"Latitude"`
}

type synthMonitoredCall struct {
	StopPointRef     string `json:"StopPointRef"`
	AimedArrivalTime string `json:"AimedArrivalTime"`
}

type serviceDayWindow struct {
	isoDate string
	ymd     string
	weekday time.Weekday
	origin  time.Time
}

// GenerateSyntheticSIRI parses a static GTFS zip (BOM and lazy-quote tolerant),
// evaluates both service_date and service_date - 1 day anchored to
// local_noon(Asia/Jerusalem, service_date) - 12h, interpolates positions along
// shapes.txt (or straight-line between consecutive stops when shape_id is empty),
// and emits a valid MOT SIRI-SM v2.8 AllActiveTripsFilter JSON payload.
func GenerateSyntheticSIRI(gtfsZipPath string, opts SynthOptions) (payload []byte, summary SynthSummary, retErr error) {
	if strings.TrimSpace(gtfsZipPath) == "" {
		return nil, SynthSummary{}, errors.New("probe: gtfsZipPath must not be empty")
	}
	if opts.TargetTime.IsZero() {
		return nil, SynthSummary{}, errors.New("probe: TargetTime must not be zero")
	}
	if opts.MaxTrips < 0 {
		return nil, SynthSummary{}, errors.New("probe: MaxTrips must not be negative")
	}
	if opts.JitterSec < 0 {
		return nil, SynthSummary{}, errors.New("probe: JitterSec must not be negative")
	}

	maxTrips := opts.MaxTrips
	if maxTrips == 0 {
		maxTrips = defaultMaxTrips
	}

	loc, err := time.LoadLocation(jerusalemTZ)
	if err != nil {
		return nil, SynthSummary{}, fmt.Errorf("probe: load location %q: %w", jerusalemTZ, err)
	}
	target := opts.TargetTime.In(loc)

	ty, tm, td := target.Date()
	prevNoon := time.Date(ty, tm, td-1, 12, 0, 0, 0, loc)
	currNoon := time.Date(ty, tm, td, 12, 0, 0, 0, loc)
	days := []serviceDayWindow{
		{
			isoDate: prevNoon.Format("2006-01-02"),
			ymd:     prevNoon.Format("20060102"),
			weekday: prevNoon.Weekday(),
			origin:  prevNoon.Add(-12 * time.Hour),
		},
		{
			isoDate: currNoon.Format("2006-01-02"),
			ymd:     currNoon.Format("20060102"),
			weekday: currNoon.Weekday(),
			origin:  currNoon.Add(-12 * time.Hour),
		},
	}

	data, err := loadSynthGTFS(gtfsZipPath, days)
	if err != nil {
		return nil, SynthSummary{}, err
	}

	seedLo := uint64(opts.Seed) //nolint:gosec // G115: PRNG seed intentionally uses raw 64-bit bit pattern.
	rng := rand.New(rand.NewPCG(seedLo, seedLo^seedStreamSalt))

	var candidates []synthCandidate
	for i, day := range days {
		activeServices := data.activeServicesByDay[i]
		targetOffset := target.Sub(day.origin)

		for _, trip := range data.trips {
			if data.hasCalendar {
				if _, ok := activeServices[trip.serviceID]; !ok {
					continue
				}
			}
			stList := data.stopTimesByTrip[trip.tripID]
			if len(stList) < 2 {
				continue
			}
			firstDep := stList[0].departure
			lastArr := stList[len(stList)-1].arrival
			if targetOffset < firstDep || targetOffset > lastArr {
				continue
			}

			effectiveOffset := targetOffset
			if opts.JitterSec > 0 {
				delta := rng.IntN(2*opts.JitterSec+1) - opts.JitterSec
				effectiveOffset = min(max(targetOffset+time.Duration(delta)*time.Second, firstDep), lastArr)
			}

			cand, ok := buildCandidate(day, trip, data.routes[trip.routeID], stList, data.stops, data.shapes, effectiveOffset, firstDep, lastArr)
			if !ok {
				continue
			}
			candidates = append(candidates, cand)
		}
	}

	slices.SortFunc(candidates, func(a, b synthCandidate) int {
		if c := cmp.Compare(a.serviceDate, b.serviceDate); c != 0 {
			return c
		}
		return cmp.Compare(a.tripID, b.tripID)
	})

	activeTotal := len(candidates)
	if len(candidates) > maxTrips {
		rng.Shuffle(len(candidates), func(i, j int) {
			candidates[i], candidates[j] = candidates[j], candidates[i]
		})
		candidates = candidates[:maxTrips]
		slices.SortFunc(candidates, func(a, b synthCandidate) int {
			if c := cmp.Compare(a.serviceDate, b.serviceDate); c != 0 {
				return c
			}
			return cmp.Compare(a.tripID, b.tripID)
		})
	}

	targetStr := target.Format(time.RFC3339)
	visits := make([]synthMonitoredStopVisit, 0, len(candidates))
	summary = SynthSummary{
		TargetTime:         targetStr,
		MaxTrips:           maxTrips,
		Seed:               opts.Seed,
		ActiveServiceDates: []string{days[0].isoDate, days[1].isoDate},
		ActiveTripsTotal:   activeTotal,
		TripsEmitted:       len(candidates),
	}

	for _, c := range candidates {
		if c.usedShape {
			summary.ShapeInterpolated++
		} else {
			summary.StraightLineInterpolated++
		}
		if c.isPostMidnight {
			summary.PostMidnightTrips++
		}
		visits = append(visits, synthMonitoredStopVisit{
			RecordedAtTime: targetStr,
			MonitoredVehicleJourney: synthMonitoredVehicleJourney{
				LineRef:                  c.lineRef,
				OperatorRef:              c.operatorRef,
				VehicleRef:               "SYNTH-" + c.tripID,
				OriginAimedDepartureTime: c.originAimedDep,
				FramedVehicleJourneyRef: synthFramedVehicleJourneyRef{
					DataFrameRef:           c.serviceDate,
					DatedVehicleJourneyRef: c.tripID,
				},
				VehicleLocation: synthVehicleLocation{
					Latitude:  strconv.FormatFloat(c.lat, 'f', 6, 64),
					Longitude: strconv.FormatFloat(c.lon, 'f', 6, 64),
				},
				Bearing:  strconv.FormatFloat(c.bearing, 'f', 1, 64),
				Velocity: strconv.FormatFloat(c.velocityKmh, 'f', 0, 64),
				MonitoredCall: synthMonitoredCall{
					StopPointRef:     c.stopPointRef,
					AimedArrivalTime: c.aimedArrival,
				},
			},
		})
	}

	doc := synthSIRIDocument{
		Siri: synthSIRIWrapper{
			ServiceDelivery: synthServiceDelivery{
				ResponseTimestamp: targetStr,
				StopMonitoringDelivery: []synthStopMonitoringDelivery{
					{
						ResponseTimestamp:  targetStr,
						Status:             "true",
						MonitoredStopVisit: visits,
					},
				},
			},
		},
	}

	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, SynthSummary{}, fmt.Errorf("probe: marshal synthetic SIRI JSON: %w", err)
	}
	summary.PayloadBytes = len(raw)
	return raw, summary, nil
}

func buildCandidate(
	day serviceDayWindow,
	trip synthTrip,
	route synthRoute,
	stList []synthStopTime,
	stops map[string]synthStop,
	shapes map[string][]synthShapePoint,
	effectiveOffset, firstDep, lastArr time.Duration,
) (synthCandidate, bool) {
	segIdx := 0
	for i := range len(stList) - 1 {
		if effectiveOffset >= stList[i].departure && effectiveOffset <= stList[i+1].arrival {
			segIdx = i
			break
		}
		if effectiveOffset > stList[i].departure {
			segIdx = i
		}
	}
	prevST := stList[segIdx]
	nextST := stList[segIdx+1]
	prevStop, okPrev := stops[prevST.stopID]
	nextStop, okNext := stops[nextST.stopID]
	if !okPrev || !okNext {
		return synthCandidate{}, false
	}

	var lat, lon, bearing, velocityKmh float64
	usedShape := false

	shapePts := shapes[trip.shapeID]
	if trip.shapeID != "" && len(shapePts) >= 2 {
		lat, lon, bearing, velocityKmh = interpolateAlongShape(shapePts, prevST, nextST, effectiveOffset, firstDep, lastArr)
		usedShape = true
	} else {
		lat, lon, bearing, velocityKmh = interpolateStraightLine(prevStop, nextStop, prevST, nextST, effectiveOffset)
	}

	stopPointRef := nextStop.stopCode
	if stopPointRef == "" {
		stopPointRef = nextStop.stopID
	}

	return synthCandidate{
		serviceDate:    day.isoDate,
		tripID:         trip.tripID,
		lineRef:        trip.routeID,
		operatorRef:    route.agencyID,
		originAimedDep: day.origin.Add(firstDep).Format(time.RFC3339),
		stopPointRef:   stopPointRef,
		aimedArrival:   day.origin.Add(nextST.arrival).Format(time.RFC3339),
		lat:            lat,
		lon:            lon,
		bearing:        bearing,
		velocityKmh:    velocityKmh,
		usedShape:      usedShape,
		isPostMidnight: firstDep >= 24*time.Hour || effectiveOffset >= 24*time.Hour,
	}, true
}

func interpolateAlongShape(
	pts []synthShapePoint,
	prevST, nextST synthStopTime,
	effectiveOffset, firstDep, lastArr time.Duration,
) (lat, lon, bearing, velocityKmh float64) {
	totalDist := pts[len(pts)-1].cumDist
	var targetDist float64
	if prevST.hasDist && nextST.hasDist && nextST.shapeDist > prevST.shapeDist && pts[len(pts)-1].hasDist && pts[len(pts)-1].dist > 0 {
		segFrac := segmentFraction(effectiveOffset, prevST.departure, nextST.arrival)
		distVal := prevST.shapeDist + segFrac*(nextST.shapeDist-prevST.shapeDist)
		ratio := clamp01(distVal / pts[len(pts)-1].dist)
		targetDist = ratio * totalDist
	} else {
		tripFrac := segmentFraction(effectiveOffset, firstDep, lastArr)
		targetDist = tripFrac * totalDist
	}

	idx := 0
	for i := range len(pts) - 1 {
		if targetDist <= pts[i+1].cumDist {
			idx = i
			break
		}
		idx = i
	}
	a := pts[idx]
	b := pts[idx+1]
	segDist := b.cumDist - a.cumDist
	frac := 0.0
	if segDist > 0 {
		frac = clamp01((targetDist - a.cumDist) / segDist)
	}
	lat = a.lat + frac*(b.lat-a.lat)
	lon = a.lon + frac*(b.lon-a.lon)
	bearing = initialBearingDeg(a.lat, a.lon, b.lat, b.lon)

	totalSec := (lastArr - firstDep).Seconds()
	if totalSec > 0 && totalDist > 0 {
		velocityKmh = (totalDist / totalSec) * 3.6
	}
	return lat, lon, bearing, velocityKmh
}

func interpolateStraightLine(
	prevStop, nextStop synthStop,
	prevST, nextST synthStopTime,
	effectiveOffset time.Duration,
) (lat, lon, bearing, velocityKmh float64) {
	frac := segmentFraction(effectiveOffset, prevST.departure, nextST.arrival)
	lat = prevStop.lat + frac*(nextStop.lat-prevStop.lat)
	lon = prevStop.lon + frac*(nextStop.lon-prevStop.lon)
	bearing = initialBearingDeg(prevStop.lat, prevStop.lon, nextStop.lat, nextStop.lon)

	segDist := haversineMeters(prevStop.lat, prevStop.lon, nextStop.lat, nextStop.lon)
	segSec := (nextST.arrival - prevST.departure).Seconds()
	if segSec > 0 && segDist > 0 {
		velocityKmh = (segDist / segSec) * 3.6
	}
	return lat, lon, bearing, velocityKmh
}

func segmentFraction(t, start, end time.Duration) float64 {
	denom := end - start
	if denom <= 0 {
		return 0
	}
	return clamp01(float64(t-start) / float64(denom))
}

func clamp01(v float64) float64 {
	return min(max(v, 0), 1)
}

func haversineMeters(lat1, lon1, lat2, lon2 float64) float64 {
	rLat1 := lat1 * math.Pi / 180.0
	rLat2 := lat2 * math.Pi / 180.0
	dLat := (lat2 - lat1) * math.Pi / 180.0
	dLon := (lon2 - lon1) * math.Pi / 180.0
	sinDLat := math.Sin(dLat / 2.0)
	sinDLon := math.Sin(dLon / 2.0)
	a := sinDLat*sinDLat + math.Cos(rLat1)*math.Cos(rLat2)*sinDLon*sinDLon
	return 2.0 * earthRadiusMeter * math.Atan2(math.Sqrt(a), math.Sqrt(1.0-a))
}

func initialBearingDeg(lat1, lon1, lat2, lon2 float64) float64 {
	if lat1 == lat2 && lon1 == lon2 {
		return 0
	}
	rLat1 := lat1 * math.Pi / 180.0
	rLat2 := lat2 * math.Pi / 180.0
	dLon := (lon2 - lon1) * math.Pi / 180.0
	y := math.Sin(dLon) * math.Cos(rLat2)
	x := math.Cos(rLat1)*math.Sin(rLat2) - math.Sin(rLat1)*math.Cos(rLat2)*math.Cos(dLon)
	deg := math.Atan2(y, x) * 180.0 / math.Pi
	return math.Mod(deg+360.0, 360.0)
}

type synthGTFSData struct {
	routes              map[string]synthRoute
	trips               []synthTrip
	stops               map[string]synthStop
	stopTimesByTrip     map[string][]synthStopTime
	shapes              map[string][]synthShapePoint
	activeServicesByDay []map[string]struct{}
	hasCalendar         bool
}

func loadSynthGTFS(zipPath string, days []serviceDayWindow) (data synthGTFSData, retErr error) {
	cleaned := filepath.Clean(zipPath)
	f, err := os.Open(cleaned) //nolint:gosec // G304: zipPath is an explicit caller-provided GTFS archive path.
	if err != nil {
		return synthGTFSData{}, fmt.Errorf("probe: open gtfs archive %q: %w", cleaned, err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("probe: close gtfs archive %q: %w", cleaned, closeErr)
		}
	}()

	info, err := f.Stat()
	if err != nil {
		return synthGTFSData{}, fmt.Errorf("probe: stat gtfs archive %q: %w", cleaned, err)
	}
	zr, err := zip.NewReader(f, info.Size())
	if err != nil {
		return synthGTFSData{}, fmt.Errorf("probe: open gtfs zip %q: %w", cleaned, err)
	}

	files := make(map[string]*zip.File, len(zr.File))
	for _, zf := range zr.File {
		files[zf.Name] = zf
	}
	for _, required := range []string{"routes.txt", "trips.txt", "stops.txt", "stop_times.txt"} {
		if _, ok := files[required]; !ok {
			return synthGTFSData{}, fmt.Errorf("probe: gtfs archive missing required file %q", required)
		}
	}

	var calendarRules []synthCalendarRule
	var calendarExceptions map[string]map[string]string
	if calFile, ok := files["calendar.txt"]; ok {
		data.hasCalendar = true
		calendarRules, err = readSynthCalendar(calFile)
		if err != nil {
			return synthGTFSData{}, err
		}
	}
	if calDatesFile, ok := files["calendar_dates.txt"]; ok {
		data.hasCalendar = true
		calendarExceptions, err = readSynthCalendarDates(calDatesFile)
		if err != nil {
			return synthGTFSData{}, err
		}
	}

	data.activeServicesByDay = make([]map[string]struct{}, len(days))
	activeServiceUnion := make(map[string]struct{})
	for i, day := range days {
		activeForDay := resolveActiveServices(data.hasCalendar, calendarRules, calendarExceptions, day)
		data.activeServicesByDay[i] = activeForDay
		for svcID := range activeForDay {
			activeServiceUnion[svcID] = struct{}{}
		}
	}

	data.routes, err = readSynthRoutes(files["routes.txt"])
	if err != nil {
		return synthGTFSData{}, err
	}
	data.trips, err = readSynthTrips(files["trips.txt"], data.hasCalendar, activeServiceUnion)
	if err != nil {
		return synthGTFSData{}, err
	}
	data.stops, err = readSynthStops(files["stops.txt"])
	if err != nil {
		return synthGTFSData{}, err
	}

	activeTripIDs := make(map[string]struct{}, len(data.trips))
	for _, trip := range data.trips {
		activeTripIDs[trip.tripID] = struct{}{}
	}
	if len(activeTripIDs) == 0 {
		data.stopTimesByTrip = make(map[string][]synthStopTime)
	} else {
		data.stopTimesByTrip, err = readSynthStopTimes(files["stop_times.txt"], activeTripIDs)
		if err != nil {
			return synthGTFSData{}, err
		}
	}

	if shapesFile, ok := files["shapes.txt"]; ok {
		data.shapes, err = readSynthShapes(shapesFile)
		if err != nil {
			return synthGTFSData{}, err
		}
	}
	return data, nil
}

func resolveActiveServices(hasCalendar bool, rules []synthCalendarRule, exceptions map[string]map[string]string, day serviceDayWindow) map[string]struct{} {
	active := make(map[string]struct{})
	if !hasCalendar {
		return active
	}
	for _, rule := range rules {
		if day.ymd >= rule.startDate && day.ymd <= rule.endDate && rule.weekdays[day.weekday] {
			active[rule.serviceID] = struct{}{}
		}
	}
	for svcID, excType := range exceptions[day.ymd] {
		switch excType {
		case "1":
			active[svcID] = struct{}{}
		case "2":
			delete(active, svcID)
		}
	}
	return active
}

func readSynthRoutes(f *zip.File) (map[string]synthRoute, error) {
	cr, cols, closer, err := openBOMStrippedZipCSV(f)
	if err != nil {
		return nil, err
	}
	routeIDIdx, hasRouteID := cols["route_id"]
	if !hasRouteID {
		closeIgnore(closer)
		return nil, errors.New("probe: routes.txt missing route_id")
	}
	agencyIDIdx := optionalCol(cols, "agency_id")

	out := make(map[string]synthRoute)
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: read routes.txt: %w", readErr)
		}
		id := strings.TrimSpace(fieldAt(rec, routeIDIdx))
		if id == "" {
			continue
		}
		out[id] = synthRoute{agencyID: strings.TrimSpace(fieldAt(rec, agencyIDIdx))}
	}
	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("probe: close routes.txt: %w", closeErr)
	}
	return out, nil
}

func readSynthTrips(f *zip.File, hasCalendar bool, activeServices map[string]struct{}) ([]synthTrip, error) {
	cr, cols, closer, err := openBOMStrippedZipCSV(f)
	if err != nil {
		return nil, err
	}
	routeIDIdx, hasRouteID := cols["route_id"]
	tripIDIdx, hasTripID := cols["trip_id"]
	if !hasRouteID || !hasTripID {
		closeIgnore(closer)
		return nil, errors.New("probe: trips.txt missing route_id or trip_id")
	}
	serviceIDIdx := optionalCol(cols, "service_id")
	shapeIDIdx := optionalCol(cols, "shape_id")

	var out []synthTrip
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: read trips.txt: %w", readErr)
		}
		tripID := strings.TrimSpace(fieldAt(rec, tripIDIdx))
		if tripID == "" {
			continue
		}
		serviceID := strings.TrimSpace(fieldAt(rec, serviceIDIdx))
		if hasCalendar {
			if _, ok := activeServices[serviceID]; !ok {
				continue
			}
		}
		out = append(out, synthTrip{
			routeID:   strings.TrimSpace(fieldAt(rec, routeIDIdx)),
			serviceID: serviceID,
			tripID:    tripID,
			shapeID:   strings.TrimSpace(fieldAt(rec, shapeIDIdx)),
		})
	}
	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("probe: close trips.txt: %w", closeErr)
	}
	return out, nil
}

func readSynthStops(f *zip.File) (map[string]synthStop, error) {
	cr, cols, closer, err := openBOMStrippedZipCSV(f)
	if err != nil {
		return nil, err
	}
	idIdx, hasID := cols["stop_id"]
	latIdx, hasLat := cols["stop_lat"]
	lonIdx, hasLon := cols["stop_lon"]
	if !hasID || !hasLat || !hasLon {
		closeIgnore(closer)
		return nil, errors.New("probe: stops.txt missing stop_id, stop_lat, or stop_lon")
	}
	codeIdx := optionalCol(cols, "stop_code")

	out := make(map[string]synthStop)
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: read stops.txt: %w", readErr)
		}
		stopID := strings.TrimSpace(fieldAt(rec, idIdx))
		if stopID == "" {
			continue
		}
		lat, latErr := strconv.ParseFloat(strings.TrimSpace(fieldAt(rec, latIdx)), 64)
		if latErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid stop_lat for %q: %w", stopID, latErr)
		}
		lon, lonErr := strconv.ParseFloat(strings.TrimSpace(fieldAt(rec, lonIdx)), 64)
		if lonErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid stop_lon for %q: %w", stopID, lonErr)
		}
		out[stopID] = synthStop{
			stopID:   stopID,
			stopCode: strings.TrimSpace(fieldAt(rec, codeIdx)),
			lat:      lat,
			lon:      lon,
		}
	}
	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("probe: close stops.txt: %w", closeErr)
	}
	return out, nil
}

func readSynthStopTimes(f *zip.File, activeTripIDs map[string]struct{}) (map[string][]synthStopTime, error) {
	cr, cols, closer, err := openBOMStrippedZipCSV(f)
	if err != nil {
		return nil, err
	}
	tripIDIdx, hasTripID := cols["trip_id"]
	stopIDIdx, hasStopID := cols["stop_id"]
	seqIdx, hasSeq := cols["stop_sequence"]
	if !hasTripID || !hasStopID || !hasSeq {
		closeIgnore(closer)
		return nil, errors.New("probe: stop_times.txt missing trip_id, stop_id, or stop_sequence")
	}
	arrIdx := optionalCol(cols, "arrival_time")
	depIdx := optionalCol(cols, "departure_time")
	distIdx := optionalCol(cols, "shape_dist_traveled")

	out := make(map[string][]synthStopTime, len(activeTripIDs))
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: read stop_times.txt: %w", readErr)
		}
		tripID := strings.TrimSpace(fieldAt(rec, tripIDIdx))
		if tripID == "" {
			continue
		}
		if _, active := activeTripIDs[tripID]; !active {
			continue
		}
		stopID := strings.TrimSpace(fieldAt(rec, stopIDIdx))
		if stopID == "" {
			continue
		}
		seq, seqErr := strconv.Atoi(strings.TrimSpace(fieldAt(rec, seqIdx)))
		if seqErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid stop_sequence for trip %q: %w", tripID, seqErr)
		}

		arrRaw := strings.TrimSpace(fieldAt(rec, arrIdx))
		depRaw := strings.TrimSpace(fieldAt(rec, depIdx))
		if arrRaw == "" {
			arrRaw = depRaw
		}
		if depRaw == "" {
			depRaw = arrRaw
		}
		if arrRaw == "" {
			continue
		}

		arrDur, arrErr := parseGTFSTime(arrRaw)
		if arrErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid arrival_time %q for trip %q: %w", arrRaw, tripID, arrErr)
		}
		depDur, depErr := parseGTFSTime(depRaw)
		if depErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid departure_time %q for trip %q: %w", depRaw, tripID, depErr)
		}

		var dist float64
		var hasDist bool
		if distRaw := strings.TrimSpace(fieldAt(rec, distIdx)); distRaw != "" {
			if d, dErr := strconv.ParseFloat(distRaw, 64); dErr == nil {
				dist = d
				hasDist = true
			}
		}

		out[tripID] = append(out[tripID], synthStopTime{
			stopID:    stopID,
			seq:       seq,
			arrival:   arrDur,
			departure: depDur,
			shapeDist: dist,
			hasDist:   hasDist,
		})
	}
	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("probe: close stop_times.txt: %w", closeErr)
	}

	for tripID := range out {
		slices.SortFunc(out[tripID], func(a, b synthStopTime) int {
			return cmp.Compare(a.seq, b.seq)
		})
	}
	return out, nil
}

func readSynthShapes(f *zip.File) (map[string][]synthShapePoint, error) {
	cr, cols, closer, err := openBOMStrippedZipCSV(f)
	if err != nil {
		return nil, err
	}
	idIdx, hasID := cols["shape_id"]
	latIdx, hasLat := cols["shape_pt_lat"]
	lonIdx, hasLon := cols["shape_pt_lon"]
	seqIdx, hasSeq := cols["shape_pt_sequence"]
	if !hasID || !hasLat || !hasLon || !hasSeq {
		closeIgnore(closer)
		return nil, errors.New("probe: shapes.txt missing required columns")
	}
	distIdx := optionalCol(cols, "shape_dist_traveled")

	out := make(map[string][]synthShapePoint)
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: read shapes.txt: %w", readErr)
		}
		shapeID := strings.TrimSpace(fieldAt(rec, idIdx))
		if shapeID == "" {
			continue
		}
		lat, latErr := strconv.ParseFloat(strings.TrimSpace(fieldAt(rec, latIdx)), 64)
		if latErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid shape_pt_lat for %q: %w", shapeID, latErr)
		}
		lon, lonErr := strconv.ParseFloat(strings.TrimSpace(fieldAt(rec, lonIdx)), 64)
		if lonErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid shape_pt_lon for %q: %w", shapeID, lonErr)
		}
		seq, seqErr := strconv.Atoi(strings.TrimSpace(fieldAt(rec, seqIdx)))
		if seqErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid shape_pt_sequence for %q: %w", shapeID, seqErr)
		}

		var dist float64
		var hasDist bool
		if distRaw := strings.TrimSpace(fieldAt(rec, distIdx)); distRaw != "" {
			if d, dErr := strconv.ParseFloat(distRaw, 64); dErr == nil {
				dist = d
				hasDist = true
			}
		}

		out[shapeID] = append(out[shapeID], synthShapePoint{
			lat:     lat,
			lon:     lon,
			seq:     seq,
			dist:    dist,
			hasDist: hasDist,
		})
	}
	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("probe: close shapes.txt: %w", closeErr)
	}

	for shapeID, pts := range out {
		slices.SortFunc(pts, func(a, b synthShapePoint) int {
			return cmp.Compare(a.seq, b.seq)
		})
		for i := 1; i < len(pts); i++ {
			pts[i].cumDist = pts[i-1].cumDist + haversineMeters(pts[i-1].lat, pts[i-1].lon, pts[i].lat, pts[i].lon)
		}
		out[shapeID] = pts
	}
	return out, nil
}

func readSynthCalendar(f *zip.File) ([]synthCalendarRule, error) {
	cr, cols, closer, err := openBOMStrippedZipCSV(f)
	if err != nil {
		return nil, err
	}
	svcIdx, hasSvc := cols["service_id"]
	startIdx, hasStart := cols["start_date"]
	endIdx, hasEnd := cols["end_date"]
	if !hasSvc || !hasStart || !hasEnd {
		closeIgnore(closer)
		return nil, errors.New("probe: calendar.txt missing service_id, start_date, or end_date")
	}

	dayNames := [7]string{"sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"}
	var dayIdx [7]int
	for i, name := range dayNames {
		dayIdx[i] = optionalCol(cols, name)
	}

	var rules []synthCalendarRule
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: read calendar.txt: %w", readErr)
		}
		svcID := strings.TrimSpace(fieldAt(rec, svcIdx))
		if svcID == "" {
			continue
		}
		var wd [7]bool
		for i, idx := range dayIdx {
			wd[i] = strings.TrimSpace(fieldAt(rec, idx)) == "1"
		}
		rules = append(rules, synthCalendarRule{
			serviceID: svcID,
			weekdays:  wd,
			startDate: strings.TrimSpace(fieldAt(rec, startIdx)),
			endDate:   strings.TrimSpace(fieldAt(rec, endIdx)),
		})
	}
	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("probe: close calendar.txt: %w", closeErr)
	}
	return rules, nil
}

func readSynthCalendarDates(f *zip.File) (map[string]map[string]string, error) {
	cr, cols, closer, err := openBOMStrippedZipCSV(f)
	if err != nil {
		return nil, err
	}
	svcIdx, hasSvc := cols["service_id"]
	dateIdx, hasDate := cols["date"]
	excIdx, hasExc := cols["exception_type"]
	if !hasSvc || !hasDate || !hasExc {
		closeIgnore(closer)
		return nil, errors.New("probe: calendar_dates.txt missing service_id, date, or exception_type")
	}

	out := make(map[string]map[string]string)
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: read calendar_dates.txt: %w", readErr)
		}
		svcID := strings.TrimSpace(fieldAt(rec, svcIdx))
		dateStr := strings.TrimSpace(fieldAt(rec, dateIdx))
		excType := strings.TrimSpace(fieldAt(rec, excIdx))
		if svcID == "" || dateStr == "" {
			continue
		}
		if out[dateStr] == nil {
			out[dateStr] = make(map[string]string)
		}
		out[dateStr][svcID] = excType
	}
	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("probe: close calendar_dates.txt: %w", closeErr)
	}
	return out, nil
}

func parseGTFSTime(raw string) (time.Duration, error) {
	parts := strings.Split(strings.TrimSpace(raw), ":")
	if len(parts) != 3 {
		return 0, fmt.Errorf("expected HH:MM:SS, got %q", raw)
	}
	hh, err := strconv.Atoi(parts[0])
	if err != nil || hh < 0 {
		return 0, fmt.Errorf("invalid hours in %q", raw)
	}
	mm, err := strconv.Atoi(parts[1])
	if err != nil || mm < 0 || mm >= 60 {
		return 0, fmt.Errorf("invalid minutes in %q", raw)
	}
	ss, err := strconv.Atoi(parts[2])
	if err != nil || ss < 0 || ss >= 60 {
		return 0, fmt.Errorf("invalid seconds in %q", raw)
	}
	return time.Duration(hh)*time.Hour + time.Duration(mm)*time.Minute + time.Duration(ss)*time.Second, nil
}
