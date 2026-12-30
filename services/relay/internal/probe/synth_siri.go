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
	jerusalemTZ         = "Asia/Jerusalem"
	defaultMaxTrips     = 200
	earthRadiusMeter    = 6_371_000.0
	maxSynthVelocityKmh = 160.0
	seedStreamSalt      = uint64(0x9e3779b97f4a7c15)

	// MaxSynthJitterSec caps SynthOptions.JitterSec at 24 hours to prevent
	// signed integer overflow in 2*JitterSec+1 and absurd timestamp shifts.
	MaxSynthJitterSec = 24 * 60 * 60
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
	buf = fmt.Appendf(buf, "| Target Time | `%s` |\n", markdownCell(s.TargetTime))
	buf = fmt.Appendf(buf, "| Active Service Dates | `%s` |\n", markdownCell(strings.Join(s.ActiveServiceDates, ", ")))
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
	if opts.JitterSec < 0 || opts.JitterSec > MaxSynthJitterSec {
		return nil, SynthSummary{}, fmt.Errorf("probe: JitterSec must be between 0 and %d (got %d)", MaxSynthJitterSec, opts.JitterSec)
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
	nextNoon := time.Date(ty, tm, td+1, 12, 0, 0, 0, loc)
	nextOrigin := nextNoon.Add(-12 * time.Hour)
	if !target.Before(nextOrigin) {
		// On spring-forward DST eve, next service day's (local_noon - 12h) starts at 23:00.
		days = append(days, serviceDayWindow{
			isoDate: nextNoon.Format("2006-01-02"),
			ymd:     nextNoon.Format("20060102"),
			weekday: nextNoon.Weekday(),
			origin:  nextOrigin,
		})
	}

	data, err := loadSynthGTFS(gtfsZipPath, days, target)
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
	activeDates := make([]string, 0, len(days))
	for _, day := range days {
		activeDates = append(activeDates, day.isoDate)
	}
	summary = SynthSummary{
		TargetTime:         targetStr,
		MaxTrips:           maxTrips,
		Seed:               opts.Seed,
		ActiveServiceDates: activeDates,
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
				Bearing:  formatSIRIBearing(c.bearing),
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
	shapePts := shapes[trip.shapeID]
	hasShape := trip.shapeID != "" && len(shapePts) >= 2
	firstST := stList[0]
	lastST := stList[len(stList)-1]

	// Detect stop dwell: vehicle is stationary at stop k with velocity 0 and
	// forward heading along the next non-degenerate segment.
	for k, st := range stList {
		if st.arrival <= effectiveOffset && effectiveOffset <= st.departure {
			stopK, okStop := stops[st.stopID]
			if !okStop {
				return synthCandidate{}, false
			}
			stopPointRef := stopK.stopCode
			if stopPointRef == "" {
				stopPointRef = stopK.stopID
			}
			return synthCandidate{
				serviceDate:    day.isoDate,
				tripID:         trip.tripID,
				lineRef:        trip.routeID,
				operatorRef:    route.agencyID,
				originAimedDep: day.origin.Add(firstDep).Format(time.RFC3339),
				stopPointRef:   stopPointRef,
				aimedArrival:   day.origin.Add(st.arrival).Format(time.RFC3339),
				lat:            stopK.lat,
				lon:            stopK.lon,
				bearing:        dwellForwardBearing(stList, k, stops, shapePts),
				velocityKmh:    0,
				usedShape:      hasShape,
				isPostMidnight: firstDep >= 24*time.Hour || effectiveOffset >= 24*time.Hour,
			}, true
		}
	}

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

	if hasShape {
		lat, lon, bearing, velocityKmh = interpolateAlongShape(shapePts, firstST, prevST, nextST, lastST, effectiveOffset, firstDep, lastArr, tripHaversineMeters(stList, stops))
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

func dwellForwardBearing(stList []synthStopTime, k int, stops map[string]synthStop, shapePts []synthShapePoint) float64 {
	st := stList[k]
	if len(shapePts) >= 2 && st.hasDist {
		firstST := stList[0]
		lastST := stList[len(stList)-1]
		tripHaversine := tripHaversineMeters(stList, stops)
		if shapeHasMonotonicDist(shapePts) {
			if mapper, ok := newShapeDistMapper(shapePts, st.shapeDist, st.shapeDist, firstST, lastST, tripHaversine); ok {
				mapped := mapper.mapDist(st.shapeDist)
				idx, frac := locateOnShapeDist(shapePts, mapped)
				if frac >= 1.0 && idx+1 < len(shapePts)-1 {
					idx++
				}
				return bearingAlongShape(shapePts, idx)
			}
		}
		totalCum := shapePts[len(shapePts)-1].cumDist
		if totalCum > 0 {
			if targetCum, _, _, ok := mapStopDistToCumDist(st.shapeDist, st.shapeDist, st.shapeDist, firstST, lastST, totalCum, tripHaversine); ok {
				idx, frac := locateOnCumDist(shapePts, targetCum)
				if frac >= 1.0 && idx+1 < len(shapePts)-1 {
					idx++
				}
				return bearingAlongShape(shapePts, idx)
			}
		}
	}

	stopK, ok := stops[st.stopID]
	if !ok {
		return 0
	}
	for m := k + 1; m < len(stList); m++ {
		if nextStop, okNext := stops[stList[m].stopID]; okNext && (nextStop.lat != stopK.lat || nextStop.lon != stopK.lon) {
			return initialBearingDeg(stopK.lat, stopK.lon, nextStop.lat, nextStop.lon)
		}
	}
	for m := k - 1; m >= 0; m-- {
		if prevStop, okPrev := stops[stList[m].stopID]; okPrev && (prevStop.lat != stopK.lat || prevStop.lon != stopK.lon) {
			return initialBearingDeg(prevStop.lat, prevStop.lon, stopK.lat, stopK.lon)
		}
	}
	return 0
}

func shapeHasMonotonicDist(pts []synthShapePoint) bool {
	if len(pts) < 2 || !pts[0].hasDist || !pts[len(pts)-1].hasDist {
		return false
	}
	if pts[len(pts)-1].dist <= pts[0].dist {
		return false
	}
	for i := 1; i < len(pts); i++ {
		if !pts[i].hasDist || pts[i].dist < pts[i-1].dist {
			return false
		}
	}
	return true
}

func locateOnShapeDist(pts []synthShapePoint, targetDist float64) (idx int, frac float64) {
	for i := range len(pts) - 1 {
		idx = i
		if targetDist <= pts[i+1].dist {
			break
		}
	}
	segSpan := pts[idx+1].dist - pts[idx].dist
	if segSpan > 0 {
		frac = clamp01((targetDist - pts[idx].dist) / segSpan)
	}
	return idx, frac
}

func locateOnCumDist(pts []synthShapePoint, targetCum float64) (idx int, frac float64) {
	for i := range len(pts) - 1 {
		idx = i
		if targetCum <= pts[i+1].cumDist {
			break
		}
	}
	segSpan := pts[idx+1].cumDist - pts[idx].cumDist
	if segSpan > 0 {
		frac = clamp01((targetCum - pts[idx].cumDist) / segSpan)
	}
	return idx, frac
}

func cumDistAtShapeDist(pts []synthShapePoint, targetDist float64) float64 {
	idx, frac := locateOnShapeDist(pts, targetDist)
	return pts[idx].cumDist + frac*(pts[idx+1].cumDist-pts[idx].cumDist)
}

type shapeDistMapper struct {
	minD      float64
	maxD      float64
	stopStart float64
	scale     float64
	direct    bool
}

func (m shapeDistMapper) mapDist(d float64) float64 {
	if m.direct {
		return min(max(d, m.minD), m.maxD)
	}
	return min(max(m.minD+(d-m.stopStart)*m.scale, m.minD), m.maxD)
}

func tripHaversineMeters(stList []synthStopTime, stops map[string]synthStop) float64 {
	if len(stList) < 2 || len(stops) == 0 {
		return 0
	}
	var total float64
	var prev synthStop
	hasPrev := false
	for _, st := range stList {
		cur, ok := stops[st.stopID]
		if !ok {
			continue
		}
		if hasPrev {
			total += haversineMeters(prev.lat, prev.lon, cur.lat, cur.lon)
		}
		prev = cur
		hasPrev = true
	}
	return total
}

func isDirectShapeDistConsistent(pts []synthShapePoint, startD, endD, tripHaversine float64) bool {
	if tripHaversine > 0 {
		mappedShapeMeters := cumDistAtShapeDist(pts, endD) - cumDistAtShapeDist(pts, startD)
		return mappedShapeMeters >= 0.5*tripHaversine
	}
	return false
}

func isDirectCumDistMeters(firstST synthStopTime, refTotal, tripHaversine float64) bool {
	if tripHaversine <= 0 {
		return false
	}
	var stopStart float64
	if firstST.hasDist {
		stopStart = firstST.shapeDist
	}
	stopSpan := refTotal - stopStart
	return stopSpan >= 0.5*tripHaversine
}

func newShapeDistMapper(
	pts []synthShapePoint,
	prevDist, nextDist float64,
	firstST, lastST synthStopTime,
	tripHaversine float64,
) (shapeDistMapper, bool) {
	minD := pts[0].dist
	maxD := pts[len(pts)-1].dist
	shapeSpan := maxD - minD
	if shapeSpan <= 0 {
		return shapeDistMapper{}, false
	}

	var stopStart float64
	if firstST.hasDist {
		stopStart = firstST.shapeDist
	}

	if lastST.hasDist {
		stopEnd := max(lastST.shapeDist, nextDist)
		if !firstST.hasDist && prevDist >= minD && stopEnd <= maxD+0.5*shapeSpan {
			directRatio := (stopEnd - minD) / shapeSpan
			if directRatio >= 0.5 && directRatio <= 1.5 {
				return shapeDistMapper{
					minD:   minD,
					maxD:   maxD,
					direct: true,
				}, true
			}
			if stopEnd <= maxD+0.05*shapeSpan && isDirectShapeDistConsistent(pts, minD, stopEnd, tripHaversine) {
				return shapeDistMapper{
					minD:   minD,
					maxD:   maxD,
					direct: true,
				}, true
			}
		}
		stopSpan := stopEnd - stopStart
		if stopSpan <= 0 {
			return shapeDistMapper{}, false
		}
		ratio := stopSpan / shapeSpan
		if stopStart >= minD && stopEnd <= maxD+0.5*shapeSpan && ratio >= 0.5 && ratio <= 1.5 {
			return shapeDistMapper{
				minD:   minD,
				maxD:   maxD,
				direct: true,
			}, true
		}
		if stopStart >= minD && stopEnd <= maxD+0.05*shapeSpan && isDirectShapeDistConsistent(pts, stopStart, stopEnd, tripHaversine) {
			return shapeDistMapper{
				minD:   minD,
				maxD:   maxD,
				direct: true,
			}, true
		}
		return shapeDistMapper{
			minD:      minD,
			maxD:      maxD,
			stopStart: stopStart,
			scale:     shapeSpan / stopSpan,
		}, true
	}

	if prevDist >= minD && nextDist >= minD && nextDist <= maxD+0.5*shapeSpan && (!firstST.hasDist || firstST.shapeDist >= minD) {
		return shapeDistMapper{
			minD:   minD,
			maxD:   maxD,
			direct: true,
		}, true
	}
	return shapeDistMapper{}, false
}

func mapStopDistToCumDist(
	distVal, prevDist, nextDist float64,
	firstST, lastST synthStopTime,
	totalCumDist, tripHaversine float64,
) (targetCum, prevCum, nextCum float64, ok bool) {
	if totalCumDist <= 0 {
		return 0, 0, 0, false
	}
	if lastST.hasDist && lastST.shapeDist > 0 {
		refTotal := max(lastST.shapeDist, nextDist)
		// Treat stop_times shape_dist_traveled as meters directly when consistent with
		// cumulative Haversine shape length or verified against inter-stop Haversine span
		// (preserving in-range short-turn trips on shared shapes); otherwise scale proportionally.
		if (refTotal >= 0.5*totalCumDist && refTotal <= 1.5*totalCumDist) ||
			(refTotal <= 1.05*totalCumDist && isDirectCumDistMeters(firstST, refTotal, tripHaversine)) {
			return min(max(distVal, 0), totalCumDist),
				min(max(prevDist, 0), totalCumDist),
				min(max(nextDist, 0), totalCumDist),
				true
		}
		scale := totalCumDist / refTotal
		return clamp01(distVal/refTotal) * totalCumDist,
			min(max(prevDist*scale, 0), totalCumDist),
			min(max(nextDist*scale, 0), totalCumDist),
			true
	}
	// When lastST lacks a positive shape_dist_traveled, never rescale using an
	// intermediate stop's distance (which would teleport the vehicle to the terminus).
	if nextDist <= 1.5*totalCumDist {
		return min(max(distVal, 0), totalCumDist),
			min(max(prevDist, 0), totalCumDist),
			min(max(nextDist, 0), totalCumDist),
			true
	}
	return 0, 0, 0, false
}

func bearingAlongShape(pts []synthShapePoint, idx int) float64 {
	a := pts[idx]
	b := pts[idx+1]
	if a.lat != b.lat || a.lon != b.lon {
		return initialBearingDeg(a.lat, a.lon, b.lat, b.lon)
	}
	// Scan forward for the nearest distinct shape point.
	for j := idx + 2; j < len(pts); j++ {
		if pts[j].lat != a.lat || pts[j].lon != a.lon {
			return initialBearingDeg(a.lat, a.lon, pts[j].lat, pts[j].lon)
		}
	}
	// Fall back to scanning backward for the incoming bearing into a.
	for j := idx - 1; j >= 0; j-- {
		if pts[j].lat != a.lat || pts[j].lon != a.lon {
			return initialBearingDeg(pts[j].lat, pts[j].lon, a.lat, a.lon)
		}
	}
	return 0
}

func interpolateAlongShape(
	pts []synthShapePoint,
	firstST, prevST, nextST, lastST synthStopTime,
	effectiveOffset, firstDep, lastArr time.Duration,
	tripHaversine float64,
) (lat, lon, bearing, velocityKmh float64) {
	totalCumDist := pts[len(pts)-1].cumDist
	segFrac := segmentFraction(effectiveOffset, prevST.departure, nextST.arrival)
	segSec := (nextST.arrival - prevST.departure).Seconds()

	var idx int
	var frac float64
	var segDistMeters float64
	var hasSegDist bool
	var located bool

	if prevST.hasDist && nextST.hasDist && nextST.shapeDist >= prevST.shapeDist {
		if shapeHasMonotonicDist(pts) {
			if mapper, ok := newShapeDistMapper(pts, prevST.shapeDist, nextST.shapeDist, firstST, lastST, tripHaversine); ok {
				prevD := mapper.mapDist(prevST.shapeDist)
				nextD := mapper.mapDist(nextST.shapeDist)
				distVal := min(max(prevD+segFrac*(nextD-prevD), mapper.minD), mapper.maxD)

				idx, frac = locateOnShapeDist(pts, distVal)
				startCum := cumDistAtShapeDist(pts, prevD)
				endCum := cumDistAtShapeDist(pts, nextD)
				segDistMeters = max(endCum-startCum, 0)
				hasSegDist = true
				located = true
			}
		}
		if !located && totalCumDist > 0 {
			distVal := prevST.shapeDist + segFrac*(nextST.shapeDist-prevST.shapeDist)
			if targetCum, prevCum, nextCum, ok := mapStopDistToCumDist(distVal, prevST.shapeDist, nextST.shapeDist, firstST, lastST, totalCumDist, tripHaversine); ok {
				idx, frac = locateOnCumDist(pts, targetCum)
				segDistMeters = max(nextCum-prevCum, 0)
				hasSegDist = true
				located = true
			}
		}
	}

	if !located {
		tripFrac := segmentFraction(effectiveOffset, firstDep, lastArr)
		targetCum := tripFrac * totalCumDist
		idx, frac = locateOnCumDist(pts, targetCum)
	}

	a := pts[idx]
	b := pts[idx+1]
	lat = a.lat + frac*(b.lat-a.lat)
	lon = a.lon + frac*(b.lon-a.lon)
	bearing = bearingAlongShape(pts, idx)

	var tripAvgVelocityKmh float64
	if totalSec := (lastArr - firstDep).Seconds(); totalSec > 0 && totalCumDist > 0 {
		tripAvgVelocityKmh = (totalCumDist / totalSec) * 3.6
	}

	if hasSegDist {
		if segSec > 0 && segDistMeters > 0 {
			velocityKmh = (segDistMeters / segSec) * 3.6
		}
	} else {
		velocityKmh = tripAvgVelocityKmh
	}

	if velocityKmh > maxSynthVelocityKmh {
		velocityKmh = min(tripAvgVelocityKmh, maxSynthVelocityKmh)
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
		velocityKmh = min((segDist/segSec)*3.6, maxSynthVelocityKmh)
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
	a = min(a, 1.0)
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

func formatSIRIBearing(deg float64) string {
	if math.IsNaN(deg) || math.IsInf(deg, 0) {
		return "0.0"
	}
	norm := math.Mod(deg, 360.0)
	if norm < 0 {
		norm += 360.0
	}
	rounded := math.Round(norm*10.0) / 10.0
	if rounded >= 360.0 || rounded == 0 {
		rounded = 0.0
	}
	return strconv.FormatFloat(rounded, 'f', 1, 64)
}

type synthTripWindow struct {
	minSeq   int
	maxSeq   int
	firstDep time.Duration
	lastArr  time.Duration
	count    int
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

func loadSynthGTFS(zipPath string, days []serviceDayWindow, target time.Time) (data synthGTFSData, retErr error) {
	cleaned := filepath.Clean(zipPath)
	f, err := os.Open(cleaned)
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
	routesFile, ok := files["routes.txt"]
	if !ok || routesFile == nil {
		return synthGTFSData{}, errors.New(`probe: gtfs archive missing required file "routes.txt"`)
	}
	tripsFile, ok := files["trips.txt"]
	if !ok || tripsFile == nil {
		return synthGTFSData{}, errors.New(`probe: gtfs archive missing required file "trips.txt"`)
	}
	stopsFile, ok := files["stops.txt"]
	if !ok || stopsFile == nil {
		return synthGTFSData{}, errors.New(`probe: gtfs archive missing required file "stops.txt"`)
	}
	stopTimesFile, ok := files["stop_times.txt"]
	if !ok || stopTimesFile == nil {
		return synthGTFSData{}, errors.New(`probe: gtfs archive missing required file "stop_times.txt"`)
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

	data.routes, err = readSynthRoutes(routesFile)
	if err != nil {
		return synthGTFSData{}, err
	}
	data.trips, err = readSynthTrips(tripsFile, data.hasCalendar, activeServiceUnion)
	if err != nil {
		return synthGTFSData{}, err
	}
	data.stops, err = readSynthStops(stopsFile)
	if err != nil {
		return synthGTFSData{}, err
	}

	if len(data.trips) == 0 {
		data.stopTimesByTrip = make(map[string][]synthStopTime)
	} else {
		// Pass 1: track only compact per-trip [firstDep, lastArr] windows across
		// stop_times.txt so out-of-window trips never allocate stop_time slices.
		windowTrips, windowTripIDs, selectErr := selectWindowTrips(stopTimesFile, data.trips, data.hasCalendar, data.activeServicesByDay, days, target)
		if selectErr != nil {
			return synthGTFSData{}, selectErr
		}
		data.trips = windowTrips

		// Pass 2: materialize []synthStopTime only for trips active at target.
		if len(windowTripIDs) == 0 {
			data.stopTimesByTrip = make(map[string][]synthStopTime)
		} else {
			data.stopTimesByTrip, err = readSynthStopTimes(stopTimesFile, windowTripIDs)
			if err != nil {
				return synthGTFSData{}, err
			}
		}
	}

	if shapesFile, hasShapes := files["shapes.txt"]; hasShapes {
		activeShapeIDs := make(map[string]struct{})
		for _, trip := range data.trips {
			if trip.shapeID == "" {
				continue
			}
			if len(data.stopTimesByTrip[trip.tripID]) >= 2 {
				activeShapeIDs[trip.shapeID] = struct{}{}
			}
		}
		if len(activeShapeIDs) > 0 {
			data.shapes, err = readSynthShapes(shapesFile, activeShapeIDs)
			if err != nil {
				return synthGTFSData{}, err
			}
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
		latRaw := strings.TrimSpace(fieldAt(rec, latIdx))
		lonRaw := strings.TrimSpace(fieldAt(rec, lonIdx))
		if latRaw == "" || lonRaw == "" {
			// GTFS location_type=3/4 nodes and boarding areas legitimately omit coordinates.
			continue
		}
		lat, latErr := parseFiniteFloat(latRaw)
		if latErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid stop_lat for %q: %w", stopID, latErr)
		}
		if math.Abs(lat) > 90 {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid stop_lat for %q: out of range %v", stopID, lat)
		}
		lon, lonErr := parseFiniteFloat(lonRaw)
		if lonErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid stop_lon for %q: %w", stopID, lonErr)
		}
		if math.Abs(lon) > 180 {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid stop_lon for %q: out of range %v", stopID, lon)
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

func selectWindowTrips(
	stopTimesFile *zip.File,
	trips []synthTrip,
	hasCalendar bool,
	activeServicesByDay []map[string]struct{},
	days []serviceDayWindow,
	target time.Time,
) ([]synthTrip, map[string]struct{}, error) {
	activeTripIDs := make(map[string]struct{}, len(trips))
	for _, trip := range trips {
		activeTripIDs[trip.tripID] = struct{}{}
	}

	windows, err := scanSynthStopTimeWindows(stopTimesFile, activeTripIDs)
	if err != nil {
		return nil, nil, err
	}

	dayOffsets := make([]time.Duration, len(days))
	for i, day := range days {
		dayOffsets[i] = target.Sub(day.origin)
	}

	windowTripIDs := make(map[string]struct{})
	var windowTrips []synthTrip
	for _, trip := range trips {
		w, hasWindow := windows[trip.tripID]
		if !hasWindow || w.count < 2 {
			continue
		}
		inWindow := false
		for i := range days {
			if hasCalendar {
				if _, active := activeServicesByDay[i][trip.serviceID]; !active {
					continue
				}
			}
			if dayOffsets[i] >= w.firstDep && dayOffsets[i] <= w.lastArr {
				inWindow = true
				break
			}
		}
		if inWindow {
			windowTripIDs[trip.tripID] = struct{}{}
			windowTrips = append(windowTrips, trip)
		}
	}
	return windowTrips, windowTripIDs, nil
}

func scanSynthStopTimeWindows(f *zip.File, activeTripIDs map[string]struct{}) (map[string]synthTripWindow, error) {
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

	windows := make(map[string]synthTripWindow, len(activeTripIDs))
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
		if strings.TrimSpace(fieldAt(rec, stopIDIdx)) == "" {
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

		w, exists := windows[tripID]
		if !exists {
			windows[tripID] = synthTripWindow{
				minSeq:   seq,
				maxSeq:   seq,
				firstDep: depDur,
				lastArr:  arrDur,
				count:    1,
			}
			continue
		}
		w.count++
		if seq < w.minSeq {
			w.minSeq = seq
			w.firstDep = depDur
		}
		if seq >= w.maxSeq {
			w.maxSeq = seq
			w.lastArr = arrDur
		}
		windows[tripID] = w
	}
	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("probe: close stop_times.txt: %w", closeErr)
	}
	return windows, nil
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
			if d, dErr := parseFiniteFloat(distRaw); dErr == nil && d >= 0 {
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

func readSynthShapes(f *zip.File, activeShapeIDs map[string]struct{}) (map[string][]synthShapePoint, error) {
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

	out := make(map[string][]synthShapePoint, len(activeShapeIDs))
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
		if _, needed := activeShapeIDs[shapeID]; !needed {
			continue
		}
		lat, latErr := parseFiniteFloat(fieldAt(rec, latIdx))
		if latErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid shape_pt_lat for %q: %w", shapeID, latErr)
		}
		if math.Abs(lat) > 90 {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid shape_pt_lat for %q: out of range %v", shapeID, lat)
		}
		lon, lonErr := parseFiniteFloat(fieldAt(rec, lonIdx))
		if lonErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid shape_pt_lon for %q: %w", shapeID, lonErr)
		}
		if math.Abs(lon) > 180 {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid shape_pt_lon for %q: out of range %v", shapeID, lon)
		}
		seq, seqErr := strconv.Atoi(strings.TrimSpace(fieldAt(rec, seqIdx)))
		if seqErr != nil {
			closeIgnore(closer)
			return nil, fmt.Errorf("probe: invalid shape_pt_sequence for %q: %w", shapeID, seqErr)
		}

		var dist float64
		var hasDist bool
		if distRaw := strings.TrimSpace(fieldAt(rec, distIdx)); distRaw != "" {
			if d, dErr := parseFiniteFloat(distRaw); dErr == nil && d >= 0 {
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

func parseFiniteFloat(raw string) (float64, error) {
	trimmed := strings.TrimSpace(raw)
	v, err := strconv.ParseFloat(trimmed, 64)
	if err != nil {
		return 0, err
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("non-finite float %q", trimmed)
	}
	return v, nil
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
