// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package probe

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/gtfs"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

const (
	// MaxRailRequestsPerSecond is the hard safety cap for staggered Israel Railways polling.
	MaxRailRequestsPerSecond = 1.2
	// DefaultRailPasses is the default number of full-station passes performed by RunRailProbe.
	DefaultRailPasses = 3
	// MonthlyRailEgressBudgetGB is the decimal GB/month egress budget ceiling.
	MonthlyRailEgressBudgetGB = 2.0

	secondsPerMonth   = 30.0 * 24.0 * 3600.0
	bytesPerDecimalGB = 1_000_000_000.0
	maxRecordedErrors = 20
)

// ErrRailRateExceeded is returned when the requested station count and pass
// window exceed MaxRailRequestsPerSecond.
var ErrRailRateExceeded = errors.New("probe rail: request rate exceeds safety cap")

// RailProbeOptions configures RunRailProbe.
type RailProbeOptions struct {
	Window               time.Duration
	Passes               int
	MaxDecompressedBytes int64
}

// DisappearanceLagStats summarizes (disappearedPassTime - lastExpectedArrivalTime)
// across consecutive rail polling passes. Pre-arrival disappearances (lag < 0,
// such as early cancellations) are tracked separately in EarlyDisappearances.
type DisappearanceLagStats struct {
	Samples             int     `json:"samples"`
	EarlyDisappearances int     `json:"early_disappearances"`
	PassWindowSec       float64 `json:"pass_window_sec"`
	MinSec              float64 `json:"min_sec"`
	MedianSec           float64 `json:"median_sec"`
	P90Sec              float64 `json:"p90_sec"`
}

// RailProbeReport summarizes staggered Israel Railways StopMonitoring polling
// performance, ETA coverage, trip disappearance lag, and projected egress.
type RailProbeReport struct {
	StationsProbed             int                   `json:"stations_probed"`
	Passes                     int                   `json:"passes"`
	WindowSec                  float64               `json:"window_sec"`
	EffectiveRatePerSec        float64               `json:"effective_rate_per_sec"`
	TotalRequests              int                   `json:"total_requests"`
	SuccessCount               int                   `json:"success_count"`
	ErrorCount                 int                   `json:"error_count"`
	RateLimitCount             int                   `json:"rate_limit_count"`
	RateLimitViolations        int                   `json:"rate_limit_violations"`
	TotalVisits                int                   `json:"total_visits"`
	VisitsWithExpectedArrival  int                   `json:"visits_with_expected_arrival"`
	ExpectedArrivalCoveragePct float64               `json:"expected_arrival_coverage_pct"`
	ObservedVisitTransitions   int                   `json:"observed_visit_transitions"`
	DisappearanceLagStats      DisappearanceLagStats `json:"disappearance_lag_stats"`
	TotalCompressedBytes       int64                 `json:"total_compressed_bytes"`
	TotalUncompressedBytes     int64                 `json:"total_uncompressed_bytes"`
	AvgBytesPerRequest         float64               `json:"avg_bytes_per_request"`
	ProjectedMonthlyEgressGB   float64               `json:"projected_monthly_egress_gb"`
	WithinEgressBudget         bool                  `json:"within_egress_budget"`
	Errors                     []string              `json:"errors,omitempty"`
}

type railVisitKey struct {
	stopCode               string
	dataFrameRef           string
	datedVehicleJourneyRef string
}

type railVisitState struct {
	expectedArrival time.Time
	hasETA          bool
}

// RunRailProbe staggers StopMonitoring requests across stations over opts.Window
// for opts.Passes (default 3), enforcing a hard <=1.2 req/s rate cap, measuring
// ExpectedArrivalTime coverage, multi-pass disappearance lag statistics, and
// projecting monthly egress against the <2 GB/mo budget.
func RunRailProbe(ctx context.Context, transport siri.Transport, stations []gtfs.RailStation, opts RailProbeOptions) (RailProbeReport, error) {
	if ctx == nil {
		return RailProbeReport{}, errors.New("probe: context must not be nil")
	}
	if transport == nil {
		return RailProbeReport{}, errors.New("probe: transport must not be nil")
	}
	if len(stations) == 0 {
		return RailProbeReport{}, errors.New("probe: stations must not be empty")
	}
	if opts.Window <= 0 {
		return RailProbeReport{}, errors.New("probe: Window must be positive")
	}
	if opts.Passes < 0 {
		return RailProbeReport{}, errors.New("probe: Passes must not be negative")
	}
	if opts.MaxDecompressedBytes < 0 {
		return RailProbeReport{}, errors.New("probe: MaxDecompressedBytes must not be negative")
	}

	seenStops := make(map[string]struct{}, len(stations))
	stopCodes := make([]string, 0, len(stations))
	for i, st := range stations {
		code := strings.TrimSpace(st.StopCode)
		if code == "" {
			code = strings.TrimSpace(st.StopID)
		}
		if code == "" {
			return RailProbeReport{}, fmt.Errorf("probe: station at index %d has empty StopCode and StopID", i)
		}
		if _, dup := seenStops[code]; dup {
			continue
		}
		seenStops[code] = struct{}{}
		stopCodes = append(stopCodes, code)
	}

	rate := float64(len(stopCodes)) / opts.Window.Seconds()
	if rate > MaxRailRequestsPerSecond {
		return RailProbeReport{}, fmt.Errorf("%w: %.3f req/s exceeds hard cap %.1f req/s (%d stations / %s)",
			ErrRailRateExceeded, rate, MaxRailRequestsPerSecond, len(stopCodes), opts.Window)
	}

	passes := opts.Passes
	if passes == 0 {
		passes = DefaultRailPasses
	}
	maxBytes := opts.MaxDecompressedBytes
	if maxBytes == 0 {
		maxBytes = defaultMaxDecompressedBytes
	}

	redact := transportRedactor(transport)
	step := opts.Window / time.Duration(len(stopCodes))
	minAllowedGap := time.Duration(math.Floor(float64(time.Second)/MaxRailRequestsPerSecond)) - time.Millisecond

	report := RailProbeReport{
		StationsProbed:      len(stopCodes),
		Passes:              passes,
		WindowSec:           opts.Window.Seconds(),
		EffectiveRatePerSec: rate,
		DisappearanceLagStats: DisappearanceLagStats{
			PassWindowSec: opts.Window.Seconds(),
		},
	}

	prevByStop := make(map[string]map[railVisitKey]railVisitState, len(stopCodes))
	var lags []float64
	var earlyDisappearances int
	var successCompressedBytes int64

	nextSlot := time.Now()
	var prevReqStart time.Time

	for pass := range passes {
		for _, stopCode := range stopCodes {
			slotTime := nextSlot
			if !prevReqStart.IsZero() {
				if minNext := prevReqStart.Add(step); minNext.After(slotTime) {
					slotTime = minNext
				}
			}
			nextSlot = nextSlot.Add(step)

			if wait := time.Until(slotTime); wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-ctx.Done():
					timer.Stop()
					return report, ctx.Err()
				case <-timer.C:
				}
			}

			if err := ctx.Err(); err != nil {
				return report, err
			}

			reqStart := time.Now()
			if !prevReqStart.IsZero() && reqStart.Sub(prevReqStart) < minAllowedGap {
				report.RateLimitViolations++
			}
			prevReqStart = reqStart
			report.TotalRequests++

			visits, compBytes, uncompBytes, fetchedAt, reqErr := fetchRailStation(ctx, transport, stopCode, maxBytes)
			report.TotalCompressedBytes += compBytes
			report.TotalUncompressedBytes += uncompBytes

			if reqErr != nil {
				if ctx.Err() != nil {
					return report, ctx.Err()
				}
				// Drop the previous snapshot for this stop so a failed middle pass
				// cannot skew disappearance lag across multiple pass windows.
				delete(prevByStop, stopCode)
				report.ErrorCount++
				if statusErr, ok := errors.AsType[*siri.HTTPStatusError](reqErr); ok && statusErr.StatusCode == http.StatusTooManyRequests {
					report.RateLimitCount++
				}
				safeMsg := safeProbeError(reqErr, redact)
				if len(report.Errors) < maxRecordedErrors {
					report.Errors = append(report.Errors, fmt.Sprintf("pass=%d stop=%s: %s", pass, stopCode, safeMsg))
				}
				continue
			}

			report.SuccessCount++
			successCompressedBytes += compBytes
			curr := make(map[railVisitKey]railVisitState, len(visits))
			for _, v := range visits {
				report.TotalVisits++
				etaRaw := strings.TrimSpace(v.ExpectedArrivalTime)
				if etaRaw == "" {
					// Origin rail terminals emit ExpectedDepartureTime instead of ExpectedArrivalTime.
					etaRaw = strings.TrimSpace(v.ExpectedDepartureTime)
				}
				var etaTime time.Time
				hasETA := false
				if etaRaw != "" {
					if parsed, parseErr := time.Parse(time.RFC3339, etaRaw); parseErr == nil {
						report.VisitsWithExpectedArrival++
						etaTime = parsed
						hasETA = true
					}
				}
				journeyRef := strings.TrimSpace(v.DatedVehicleJourneyRef)
				if journeyRef == "" {
					continue
				}
				key := railVisitKey{
					stopCode:               stopCode,
					dataFrameRef:           strings.TrimSpace(v.DataFrameRef),
					datedVehicleJourneyRef: journeyRef,
				}
				curr[key] = railVisitState{expectedArrival: etaTime, hasETA: hasETA}
			}

			if prev, hadPrev := prevByStop[stopCode]; hadPrev {
				for key, prevState := range prev {
					if _, stillPresent := curr[key]; stillPresent {
						continue
					}
					report.ObservedVisitTransitions++
					if prevState.hasETA {
						lagSec := fetchedAt.Sub(prevState.expectedArrival).Seconds()
						if lagSec < 0 {
							earlyDisappearances++
						} else {
							lags = append(lags, lagSec)
						}
					}
				}
			}
			prevByStop[stopCode] = curr
		}
	}

	report.ExpectedArrivalCoveragePct = pct(report.VisitsWithExpectedArrival, report.TotalVisits)
	report.DisappearanceLagStats = computeLagStats(lags, earlyDisappearances, opts.Window.Seconds())

	if report.SuccessCount > 0 {
		report.AvgBytesPerRequest = float64(successCompressedBytes) / float64(report.SuccessCount)
		report.ProjectedMonthlyEgressGB = (report.AvgBytesPerRequest * rate * secondsPerMonth) / bytesPerDecimalGB
	}
	report.WithinEgressBudget = report.SuccessCount > 0 && report.ProjectedMonthlyEgressGB < MonthlyRailEgressBudgetGB
	return report, nil
}

func fetchRailStation(ctx context.Context, transport siri.Transport, stopCode string, maxBytes int64) ([]siri.Visit, int64, int64, time.Time, error) {
	resp, err := transport.FetchStopMonitoring(ctx, stopCode)
	if err != nil {
		return nil, 0, 0, time.Time{}, err
	}
	defer closeIgnore(resp.Body)

	fetchedAt := resp.FetchedAt
	if fetchedAt.IsZero() {
		fetchedAt = time.Now().UTC()
	}

	wireCounter := &countingReader{r: resp.Body}
	decoded, err := siri.OpenDecodedBody(wireCounter, resp.ContentEncoding, maxBytes)
	if err != nil {
		drainIgnore(wireCounter)
		return nil, wireCounter.n, 0, fetchedAt, err
	}
	defer closeIgnore(decoded)

	decodedCounter := &countingReader{r: decoded}
	visits, parseErr := parseTransportVisits(transport, resp.ContentType, decodedCounter)
	if parseErr != nil {
		drainIgnore(wireCounter)
		return nil, wireCounter.n, decodedCounter.n, fetchedAt, parseErr
	}
	if drainErr := drainAll(decodedCounter); drainErr != nil {
		return nil, wireCounter.n, decodedCounter.n, fetchedAt, drainErr
	}
	return visits, wireCounter.n, decodedCounter.n, fetchedAt, nil
}

// computeLagStats uses linear interpolation for percentile computation (sorted
// values indexed at p*(n-1)).
func computeLagStats(lags []float64, earlyDisappearances int, passWindowSec float64) DisappearanceLagStats {
	stats := DisappearanceLagStats{
		Samples:             len(lags),
		EarlyDisappearances: earlyDisappearances,
		PassWindowSec:       passWindowSec,
	}
	if len(lags) == 0 {
		return stats
	}

	sorted := slices.Clone(lags)
	slices.Sort(sorted)
	stats.MinSec = sorted[0]
	stats.MedianSec = percentileLinear(sorted, 0.50)
	stats.P90Sec = percentileLinear(sorted, 0.90)
	return stats
}

func percentileLinear(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	pos := p * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	frac := pos - float64(lo)
	return sorted[lo] + frac*(sorted[hi]-sorted[lo])
}

// FormatMarkdown renders the rail probe report as GitHub-flavored Markdown tables.
func (r RailProbeReport) FormatMarkdown() string {
	var buf []byte
	buf = fmt.Appendf(buf, "## Israel Railways StopMonitoring Probe\n\n")
	buf = fmt.Appendf(buf, "| Metric | Value |\n")
	buf = fmt.Appendf(buf, "| :--- | ---: |\n")
	buf = fmt.Appendf(buf, "| Stations Probed | %d |\n", r.StationsProbed)
	buf = fmt.Appendf(buf, "| Passes | %d |\n", r.Passes)
	buf = fmt.Appendf(buf, "| Pass Window (s) | %.1f |\n", r.WindowSec)
	buf = fmt.Appendf(buf, "| Effective Rate (req/s) | %.3f |\n", r.EffectiveRatePerSec)
	buf = fmt.Appendf(buf, "| Requests (ok / err / 429) | %d / %d / %d |\n", r.SuccessCount, r.ErrorCount, r.RateLimitCount)
	buf = fmt.Appendf(buf, "| Rate-Limit Violations | %d |\n", r.RateLimitViolations)
	buf = fmt.Appendf(buf, "| `ExpectedArrivalTime` Coverage | %.1f%% (%d/%d) |\n",
		r.ExpectedArrivalCoveragePct, r.VisitsWithExpectedArrival, r.TotalVisits)
	buf = fmt.Appendf(buf, "| Observed Visit Transitions | %d |\n", r.ObservedVisitTransitions)
	buf = fmt.Appendf(buf, "| Disappearance Lag Samples (early) | %d (%d) |\n",
		r.DisappearanceLagStats.Samples, r.DisappearanceLagStats.EarlyDisappearances)
	buf = fmt.Appendf(buf, "| Disappearance Lag min / median / p90 (s) | %.1f / %.1f / %.1f |\n",
		r.DisappearanceLagStats.MinSec, r.DisappearanceLagStats.MedianSec, r.DisappearanceLagStats.P90Sec)
	buf = fmt.Appendf(buf, "| Total Wire / Decoded Bytes | %d / %d |\n", r.TotalCompressedBytes, r.TotalUncompressedBytes)
	buf = fmt.Appendf(buf, "| Avg Compressed Bytes / Req | %.1f |\n", r.AvgBytesPerRequest)
	buf = fmt.Appendf(buf, "| Projected Monthly Egress (GB/mo) | %.3f (budget <%.1f, within=%t) |\n",
		r.ProjectedMonthlyEgressGB, MonthlyRailEgressBudgetGB, r.WithinEgressBudget)
	if len(r.Errors) > 0 {
		buf = fmt.Appendf(buf, "\n### Errors\n\n")
		for _, errMsg := range r.Errors {
			buf = fmt.Appendf(buf, "- %s\n", collapseMarkdownLine(errMsg))
		}
		if omitted := r.ErrorCount - len(r.Errors); omitted > 0 {
			buf = fmt.Appendf(buf, "- ... and %d additional errors omitted\n", omitted)
		}
	}
	return string(buf)
}
