// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package gtfs

import (
	"archive/zip"
	"bufio"
	"bytes"
	"cmp"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const railRouteType = "2"

var utf8BOM = []byte{0xEF, 0xBB, 0xBF}

// RailStation describes a unique GTFS stop served by an Israel Railways route
// (route_type == "2").
type RailStation struct {
	StopID   string
	StopCode string
	StopName string
	Lat      float64
	Lon      float64
}

// ExtractRailStops opens the GTFS zip archive at zipPath and extracts all
// unique stops served by rail routes (route_type == "2"), sorted by StopCode
// (falling back to StopID when StopCode is empty).
func ExtractRailStops(zipPath string) (stations []RailStation, retErr error) {
	trimmed := strings.TrimSpace(zipPath)
	if trimmed == "" {
		return nil, errors.New("gtfs: zipPath must not be empty")
	}
	cleaned := filepath.Clean(trimmed)

	f, err := os.Open(cleaned)
	if err != nil {
		return nil, fmt.Errorf("gtfs: open archive %q: %w", cleaned, err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("gtfs: close archive %q: %w", cleaned, closeErr)
		}
	}()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("gtfs: stat archive %q: %w", cleaned, err)
	}

	return ExtractRailStopsFromReader(f, info.Size())
}

// ExtractRailStopsFromReader reads a GTFS zip archive from r of length size and
// extracts all unique stops served by rail routes (route_type == "2"), sorted
// deterministically by StopCode (falling back to StopID when StopCode is empty).
func ExtractRailStopsFromReader(r io.ReaderAt, size int64) ([]RailStation, error) {
	if r == nil {
		return nil, errors.New("gtfs: archive reader must not be nil")
	}
	if size < 0 {
		return nil, errors.New("gtfs: archive size must be non-negative")
	}

	zr, err := zip.NewReader(r, size)
	if err != nil {
		return nil, fmt.Errorf("gtfs: open zip archive: %w", err)
	}

	files := make(map[string]*zip.File, len(zr.File))
	for _, zf := range zr.File {
		files[zf.Name] = zf
	}

	routesFile, ok := files["routes.txt"]
	if !ok || routesFile == nil {
		return nil, errors.New(`gtfs: missing required file "routes.txt" in archive`)
	}
	tripsFile, ok := files["trips.txt"]
	if !ok || tripsFile == nil {
		return nil, errors.New(`gtfs: missing required file "trips.txt" in archive`)
	}
	stopTimesFile, ok := files["stop_times.txt"]
	if !ok || stopTimesFile == nil {
		return nil, errors.New(`gtfs: missing required file "stop_times.txt" in archive`)
	}
	stopsFile, ok := files["stops.txt"]
	if !ok || stopsFile == nil {
		return nil, errors.New(`gtfs: missing required file "stops.txt" in archive`)
	}

	railRoutes, err := scanRailRoutes(routesFile)
	if err != nil {
		return nil, err
	}
	if len(railRoutes) == 0 {
		return []RailStation{}, nil
	}

	railTrips, err := scanRailTrips(tripsFile, railRoutes)
	if err != nil {
		return nil, err
	}
	if len(railTrips) == 0 {
		return []RailStation{}, nil
	}

	railStopIDs, err := scanRailStopIDs(stopTimesFile, railTrips)
	if err != nil {
		return nil, err
	}
	if len(railStopIDs) == 0 {
		return []RailStation{}, nil
	}

	return scanRailStops(stopsFile, railStopIDs)
}

func openBOMStrippedCSV(f *zip.File) (*csv.Reader, map[string]int, io.Closer, error) {
	rc, err := f.Open()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("gtfs: open %q: %w", f.Name, err)
	}

	br := bufio.NewReader(rc)
	bom, peekErr := br.Peek(len(utf8BOM))
	if peekErr == nil && bytes.Equal(bom, utf8BOM) {
		if _, discardErr := br.Discard(len(utf8BOM)); discardErr != nil {
			return nil, nil, nil, closeWithError(rc, fmt.Errorf("gtfs: strip UTF-8 BOM in %q: %w", f.Name, discardErr))
		}
	}

	cr := csv.NewReader(br)
	cr.LazyQuotes = true
	cr.FieldsPerRecord = -1
	cr.ReuseRecord = true

	header, headerErr := cr.Read()
	if headerErr != nil {
		return nil, nil, nil, closeWithError(rc, fmt.Errorf("gtfs: read header in %q: %w", f.Name, headerErr))
	}

	colIndex := make(map[string]int, len(header))
	for idx, rawCol := range header {
		col := strings.TrimSpace(rawCol)
		if col == "" {
			continue
		}
		if _, exists := colIndex[col]; !exists {
			colIndex[col] = idx
		}
	}

	return cr, colIndex, rc, nil
}

func scanRailRoutes(f *zip.File) (map[string]struct{}, error) {
	cr, cols, closer, err := openBOMStrippedCSV(f)
	if err != nil {
		return nil, err
	}

	routeIDIdx, routeTypeIdx, colErr := requireColumns2(f.Name, cols, "route_id", "route_type")
	if colErr != nil {
		return nil, closeWithError(closer, colErr)
	}

	railRoutes := make(map[string]struct{})
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, closeWithError(closer, fmt.Errorf("gtfs: read %s: %w", f.Name, readErr))
		}

		if strings.TrimSpace(csvField(rec, routeTypeIdx)) != railRouteType {
			continue
		}
		if routeID := strings.TrimSpace(csvField(rec, routeIDIdx)); routeID != "" {
			railRoutes[routeID] = struct{}{}
		}
	}

	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("gtfs: close %s: %w", f.Name, closeErr)
	}
	return railRoutes, nil
}

func scanRailTrips(f *zip.File, railRoutes map[string]struct{}) (map[string]struct{}, error) {
	cr, cols, closer, err := openBOMStrippedCSV(f)
	if err != nil {
		return nil, err
	}

	routeIDIdx, tripIDIdx, colErr := requireColumns2(f.Name, cols, "route_id", "trip_id")
	if colErr != nil {
		return nil, closeWithError(closer, colErr)
	}

	railTrips := make(map[string]struct{})
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, closeWithError(closer, fmt.Errorf("gtfs: read %s: %w", f.Name, readErr))
		}

		routeID := strings.TrimSpace(csvField(rec, routeIDIdx))
		if _, isRail := railRoutes[routeID]; !isRail {
			continue
		}
		if tripID := strings.TrimSpace(csvField(rec, tripIDIdx)); tripID != "" {
			railTrips[tripID] = struct{}{}
		}
	}

	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("gtfs: close %s: %w", f.Name, closeErr)
	}
	return railTrips, nil
}

func scanRailStopIDs(f *zip.File, railTrips map[string]struct{}) (map[string]struct{}, error) {
	cr, cols, closer, err := openBOMStrippedCSV(f)
	if err != nil {
		return nil, err
	}

	tripIDIdx, stopIDIdx, colErr := requireColumns2(f.Name, cols, "trip_id", "stop_id")
	if colErr != nil {
		return nil, closeWithError(closer, colErr)
	}

	railStopIDs := make(map[string]struct{})
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, closeWithError(closer, fmt.Errorf("gtfs: read %s: %w", f.Name, readErr))
		}

		tripID := strings.TrimSpace(csvField(rec, tripIDIdx))
		if _, isRail := railTrips[tripID]; !isRail {
			continue
		}
		if stopID := strings.TrimSpace(csvField(rec, stopIDIdx)); stopID != "" {
			railStopIDs[stopID] = struct{}{}
		}
	}

	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("gtfs: close %s: %w", f.Name, closeErr)
	}
	return railStopIDs, nil
}

func scanRailStops(f *zip.File, railStopIDs map[string]struct{}) ([]RailStation, error) {
	cr, cols, closer, err := openBOMStrippedCSV(f)
	if err != nil {
		return nil, err
	}

	stopIDIdx, stopNameIdx, colErr := requireColumns2(f.Name, cols, "stop_id", "stop_name")
	if colErr != nil {
		return nil, closeWithError(closer, colErr)
	}
	stopLatIdx, stopLonIdx, coordErr := requireColumns2(f.Name, cols, "stop_lat", "stop_lon")
	if coordErr != nil {
		return nil, closeWithError(closer, coordErr)
	}
	stopCodeIdx, hasStopCode := cols["stop_code"]

	stationsByID := make(map[string]RailStation, len(railStopIDs))
	for {
		rec, readErr := cr.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return nil, closeWithError(closer, fmt.Errorf("gtfs: read %s: %w", f.Name, readErr))
		}

		stopID := strings.TrimSpace(csvField(rec, stopIDIdx))
		if _, isRail := railStopIDs[stopID]; !isRail {
			continue
		}
		if _, seen := stationsByID[stopID]; seen {
			continue
		}

		latStr := strings.TrimSpace(csvField(rec, stopLatIdx))
		lat, latErr := strconv.ParseFloat(latStr, 64)
		if latErr != nil {
			return nil, closeWithError(closer, fmt.Errorf("gtfs: invalid stop_lat %q for stop_id %q: %w", latStr, stopID, latErr))
		}
		if math.IsNaN(lat) || math.IsInf(lat, 0) {
			return nil, closeWithError(closer, fmt.Errorf("gtfs: non-finite stop_lat %q for stop_id %q", latStr, stopID))
		}
		if math.Abs(lat) > 90 {
			return nil, closeWithError(closer, fmt.Errorf("gtfs: out-of-range stop_lat %q for stop_id %q", latStr, stopID))
		}

		lonStr := strings.TrimSpace(csvField(rec, stopLonIdx))
		lon, lonErr := strconv.ParseFloat(lonStr, 64)
		if lonErr != nil {
			return nil, closeWithError(closer, fmt.Errorf("gtfs: invalid stop_lon %q for stop_id %q: %w", lonStr, stopID, lonErr))
		}
		if math.IsNaN(lon) || math.IsInf(lon, 0) {
			return nil, closeWithError(closer, fmt.Errorf("gtfs: non-finite stop_lon %q for stop_id %q", lonStr, stopID))
		}
		if math.Abs(lon) > 180 {
			return nil, closeWithError(closer, fmt.Errorf("gtfs: out-of-range stop_lon %q for stop_id %q", lonStr, stopID))
		}

		var stopCode string
		if hasStopCode {
			stopCode = strings.TrimSpace(csvField(rec, stopCodeIdx))
		}

		stationsByID[stopID] = RailStation{
			StopID:   stopID,
			StopCode: stopCode,
			StopName: strings.TrimSpace(csvField(rec, stopNameIdx)),
			Lat:      lat,
			Lon:      lon,
		}
	}

	if closeErr := closer.Close(); closeErr != nil {
		return nil, fmt.Errorf("gtfs: close %s: %w", f.Name, closeErr)
	}

	stations := make([]RailStation, 0, len(stationsByID))
	for _, st := range stationsByID {
		stations = append(stations, st)
	}

	slices.SortFunc(stations, func(a, b RailStation) int {
		if c := cmp.Compare(stationSortKey(a), stationSortKey(b)); c != 0 {
			return c
		}
		return cmp.Compare(a.StopID, b.StopID)
	})

	return stations, nil
}

func stationSortKey(s RailStation) string {
	if s.StopCode != "" {
		return s.StopCode
	}
	return s.StopID
}

func requireColumns2(fileName string, cols map[string]int, colA, colB string) (int, int, error) {
	idxA, okA := cols[colA]
	if !okA {
		return 0, 0, fmt.Errorf("gtfs: missing required column %q in %s", colA, fileName)
	}
	idxB, okB := cols[colB]
	if !okB {
		return 0, 0, fmt.Errorf("gtfs: missing required column %q in %s", colB, fileName)
	}
	return idxA, idxB, nil
}

func csvField(rec []string, idx int) string {
	if idx < 0 || idx >= len(rec) {
		return ""
	}
	return rec[idx]
}

func closeWithError(c io.Closer, err error) error {
	if closeErr := c.Close(); closeErr != nil {
		return fmt.Errorf("%w (close: %w)", err, closeErr)
	}
	return err
}
