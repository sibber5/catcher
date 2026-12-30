// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package relay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/alerts"
	"github.com/sibber5/catcher/services/relay/internal/gtfs"
	"github.com/sibber5/catcher/services/relay/internal/sink"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

const (
	siriFetchTimeout         = 20 * time.Second
	railFetchTimeout         = 15 * time.Second
	railPushTimeout          = 15 * time.Second
	railMaxInputBytes        = int64(16 << 20)
	railMaxCompressedBytes   = int64(4 << 20)
	alertsFetchTimeout       = 20 * time.Second
	alertsPushTimeout        = 30 * time.Second
	alertsMaxInputBytes      = int64(16 << 20)
	alertsMaxCompressedBytes = int64(4 << 20)
	alertsBackoffBase        = 15 * time.Second
	alertsBackoffCap         = 5 * time.Minute
	gtfsCycleTimeout         = 15 * time.Minute
)

var gtfsRetrySchedule = [...]time.Duration{
	5 * time.Minute,
	15 * time.Minute,
	30 * time.Minute,
	time.Hour,
}

// Dependencies provides externally constructed clients and transports to Runner.
type Dependencies struct {
	SiriTransport  siri.SiriTransport
	AlertsFetcher  *alerts.Fetcher
	GTFSFetcher    *gtfs.Fetcher
	Sink           sink.Sink
	WatchdogClient *http.Client
}

type queuedPayload struct {
	data            []byte
	fetchedAt       time.Time
	contentType     string
	contentEncoding string
	sha256          string
}

// Runner coordinates the SIRI drop-oldest pipeline, optional rail stop poller,
// GTFS-RT alerts loop, static GTFS conditional stream loop, and watchdog.
type Runner struct {
	cfg       Config
	deps      Dependencies
	logger    *slog.Logger
	startedAt time.Time
	railStops []string

	siriSlot   LatestSlot[queuedPayload]
	siriNotify chan struct{}

	lastSiriOKNano      atomic.Int64
	lastAlertsOKNano    atomic.Int64
	lastGTFSOKNano      atomic.Int64
	droppedReplacedSiri atomic.Int64
	droppedStaleSiri    atomic.Int64
}

// NewRunner validates cfg and deps and constructs a ready-to-run Runner.
func NewRunner(cfg Config, deps Dependencies, logger *slog.Logger) (*Runner, error) {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if deps.Sink == nil {
		return nil, errors.New("relay: sink dependency must not be nil")
	}

	applyRunnerDefaults(&cfg)

	if cfg.SiriURL != "" {
		if deps.SiriTransport == nil {
			return nil, errors.New("relay: siri transport dependency must not be nil when SiriURL is set")
		}
		if cfg.SiriInterval < MinSiriInterval {
			return nil, fmt.Errorf("relay: SiriInterval must be >= %s (got %s)", MinSiriInterval, cfg.SiriInterval)
		}
		if _, err := parseSiriMode(string(cfg.SiriMode)); err != nil {
			return nil, err
		}
	}
	if cfg.SiriInterval < 0 {
		return nil, fmt.Errorf("relay: SiriInterval must not be negative (got %s)", cfg.SiriInterval)
	}
	if cfg.SiriPushTimeout <= 0 {
		return nil, errors.New("relay: SiriPushTimeout must be positive")
	}
	if cfg.SiriMaxAge <= 0 {
		return nil, errors.New("relay: SiriMaxAge must be positive")
	}
	if cfg.SiriMaxInputBytes <= 0 {
		return nil, errors.New("relay: SiriMaxInputBytes must be positive")
	}
	if cfg.SiriMaxCompressedBytes <= 0 {
		return nil, errors.New("relay: SiriMaxCompressedBytes must be positive")
	}
	if cfg.RailWindow <= 0 {
		return nil, errors.New("relay: RailWindow must be positive")
	}
	if cfg.AlertsInterval <= 0 {
		return nil, errors.New("relay: AlertsInterval must be positive")
	}
	if cfg.GTFSInterval <= 0 {
		return nil, errors.New("relay: GTFSInterval must be positive")
	}
	if cfg.WatchdogInterval <= 0 {
		return nil, errors.New("relay: WatchdogInterval must be positive")
	}

	var railStops []string
	if cfg.EnableRailPoll {
		if cfg.SiriURL == "" || deps.SiriTransport == nil {
			return nil, errors.New("relay: SiriURL and SiriTransport are required when EnableRailPoll is true")
		}
		resolved, err := resolveRailStops(cfg.RailStopCodes, cfg.RailStopsFile)
		if err != nil {
			return nil, err
		}
		if len(resolved) == 0 {
			return nil, errors.New("relay: EnableRailPoll requires at least one rail stop code")
		}
		if err = validateRailRate(len(resolved), cfg.RailWindow); err != nil {
			return nil, err
		}
		railStops = resolved
	}

	if cfg.AlertsURL != "" && deps.AlertsFetcher == nil {
		return nil, errors.New("relay: alerts fetcher dependency must not be nil when AlertsURL is set")
	}
	if cfg.GTFSPrimaryURL != "" && deps.GTFSFetcher == nil {
		return nil, errors.New("relay: gtfs fetcher dependency must not be nil when GTFSPrimaryURL is set")
	}
	if cfg.WatchdogHeartbeatURL != "" && deps.WatchdogClient == nil {
		return nil, errors.New("relay: watchdog client dependency must not be nil when WatchdogHeartbeatURL is set")
	}
	if cfg.HealthzAddr != "" {
		if err := validateHealthzAddr(cfg.HealthzAddr); err != nil {
			return nil, err
		}
	}

	return &Runner{
		cfg:        cfg,
		deps:       deps,
		logger:     logger,
		startedAt:  time.Now().UTC(),
		railStops:  railStops,
		siriNotify: make(chan struct{}, 1),
	}, nil
}

// Run executes all configured feed loops and the watchdog until ctx is canceled
// and every worker goroutine exits cleanly.
func (r *Runner) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("relay: context must not be nil")
	}

	var healthzLn net.Listener
	if r.cfg.HealthzAddr != "" {
		if ctx.Err() != nil {
			return nil
		}
		var lc net.ListenConfig
		ln, err := lc.Listen(ctx, "tcp", r.cfg.HealthzAddr)
		if err != nil {
			if ctx.Err() != nil {
				return nil //nolint:nilerr // context cancellation during healthz listener startup is an expected clean shutdown
			}
			return fmt.Errorf("relay: listen healthz %q: %w", r.cfg.HealthzAddr, err)
		}
		healthzLn = ln
	}

	var wg sync.WaitGroup
	start := func(fn func()) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fn()
		}()
	}

	if r.cfg.SiriURL != "" {
		start(func() { r.runSiriFetcher(ctx) })
		start(func() { r.runSiriPusher(ctx) })
	}
	if r.cfg.EnableRailPoll {
		start(func() { r.runRailPoller(ctx) })
	}
	if r.cfg.AlertsURL != "" {
		start(func() { r.runAlertsLoop(ctx) })
	}
	if r.cfg.GTFSPrimaryURL != "" {
		start(func() { r.runGTFSLoop(ctx) })
	}
	if healthzLn != nil {
		start(func() { r.serveHealthz(ctx, healthzLn) })
	}
	if r.cfg.WatchdogHeartbeatURL != "" || r.cfg.SiriURL != "" || r.cfg.AlertsURL != "" || r.cfg.GTFSPrimaryURL != "" {
		start(func() { r.runWatchdogLoop(ctx) })
	}

	<-ctx.Done()
	wg.Wait()
	return nil
}

func (r *Runner) runSiriFetcher(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}

		fetchStart := time.Now().UTC()
		r.fetchOnceSiri(ctx, fetchStart)

		nextAt := fetchStart.Add(r.cfg.SiriInterval)
		if !sleepWithContext(ctx, time.Until(nextAt)) {
			return
		}
	}
}

func (r *Runner) fetchOnceSiri(ctx context.Context, fetchStart time.Time) {
	fetchCtx, cancel := context.WithTimeout(ctx, siriFetchTimeout)
	defer cancel()

	resp, err := r.deps.SiriTransport.FetchAllActiveTrips(fetchCtx)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		r.logger.Warn("siri fetch failed", slog.String("error", err.Error()))
		return
	}

	data, stats, streamErr := streamToBoundedBuffer(
		fetchCtx,
		resp.Body,
		resp.ContentEncoding,
		r.cfg.SiriMaxInputBytes,
		r.cfg.SiriMaxCompressedBytes,
	)
	if closeErr := resp.Body.Close(); closeErr != nil {
		r.logger.Warn("siri response body close failed", slog.String("error", closeErr.Error()))
	}
	if streamErr != nil {
		if ctx.Err() != nil {
			return
		}
		r.logger.Warn("siri stream compress failed", slog.String("error", streamErr.Error()))
		return
	}

	contentType := resp.ContentType
	if contentType == "" {
		contentType = defaultSiriContentType(r.cfg.SiriMode)
	}

	if dropped := r.siriSlot.Put(queuedPayload{
		data:            data,
		fetchedAt:       fetchStart,
		contentType:     contentType,
		contentEncoding: stats.ContentEncoding,
		sha256:          stats.SHA256,
	}, fetchStart); dropped {
		r.droppedReplacedSiri.Add(1)
	}

	select {
	case r.siriNotify <- struct{}{}:
	default:
	}
}

func (r *Runner) runSiriPusher(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.siriNotify:
		}

		for {
			if ctx.Err() != nil {
				return
			}
			item, ok, droppedStale := r.siriSlot.TakeFresh(time.Now().UTC(), r.cfg.SiriMaxAge)
			if droppedStale {
				r.droppedStaleSiri.Add(1)
				r.logger.Warn("dropped stale siri snapshot", slog.Duration("max_age", r.cfg.SiriMaxAge))
				continue
			}
			if !ok {
				break
			}

			pushCtx, cancel := context.WithTimeout(ctx, r.cfg.SiriPushTimeout)
			pushErr := r.deps.Sink.Push(pushCtx, sink.Payload{
				FeedType:        sink.FeedSiriSnapshot,
				RegionID:        r.cfg.RegionID,
				FetchedAt:       item.fetchedAt,
				ContentType:     item.contentType,
				ContentEncoding: item.contentEncoding,
				SHA256:          item.sha256,
				Body:            bytes.NewReader(item.data),
				ContentLength:   int64(len(item.data)),
			})
			cancel()

			if pushErr != nil {
				if ctx.Err() != nil {
					return
				}
				r.logger.Warn("siri push failed", slog.String("error", pushErr.Error()))
				continue
			}
			r.lastSiriOKNano.Store(item.fetchedAt.UnixNano())
		}
	}
}

func (r *Runner) runRailPoller(ctx context.Context) {
	interval := r.cfg.RailWindow / time.Duration(len(r.railStops))
	idx := 0

	for {
		if ctx.Err() != nil {
			return
		}

		slotStart := time.Now().UTC()
		stopCode := r.railStops[idx]
		idx = (idx + 1) % len(r.railStops)

		r.pollOneRailStop(ctx, stopCode, slotStart)

		nextAt := slotStart.Add(interval)
		if !sleepWithContext(ctx, time.Until(nextAt)) {
			return
		}
	}
}

func (r *Runner) pollOneRailStop(ctx context.Context, stopCode string, fetchStart time.Time) {
	fetchCtx, cancelFetch := context.WithTimeout(ctx, railFetchTimeout)
	resp, err := r.deps.SiriTransport.FetchStopMonitoring(fetchCtx, stopCode)
	if err != nil {
		cancelFetch()
		if ctx.Err() != nil {
			return
		}
		r.logger.Warn("rail stop fetch failed",
			slog.String("stop_code", stopCode),
			slog.String("error", err.Error()),
		)
		return
	}

	data, stats, streamErr := streamToBoundedBuffer(
		fetchCtx,
		resp.Body,
		resp.ContentEncoding,
		railMaxInputBytes,
		railMaxCompressedBytes,
	)
	if closeErr := resp.Body.Close(); closeErr != nil {
		r.logger.Warn("rail stop body close failed",
			slog.String("stop_code", stopCode),
			slog.String("error", closeErr.Error()),
		)
	}
	cancelFetch()
	if streamErr != nil {
		if ctx.Err() != nil {
			return
		}
		r.logger.Warn("rail stop stream compress failed",
			slog.String("stop_code", stopCode),
			slog.String("error", streamErr.Error()),
		)
		return
	}

	contentType := resp.ContentType
	if contentType == "" {
		contentType = defaultSiriContentType(r.cfg.SiriMode)
	}

	pushCtx, cancelPush := context.WithTimeout(ctx, railPushTimeout)
	pushErr := r.deps.Sink.Push(pushCtx, sink.Payload{
		FeedType:        sink.FeedRailStopMonitoring,
		RegionID:        r.cfg.RegionID,
		FetchedAt:       fetchStart,
		ContentType:     contentType,
		ContentEncoding: stats.ContentEncoding,
		SHA256:          stats.SHA256,
		Body:            bytes.NewReader(data),
		ContentLength:   int64(len(data)),
		ExtraHeaders: map[string]string{
			"X-Catcher-Stop-Code": stopCode,
		},
	})
	cancelPush()

	if pushErr != nil && ctx.Err() == nil {
		r.logger.Warn("rail stop push failed",
			slog.String("stop_code", stopCode),
			slog.String("error", pushErr.Error()),
		)
	}
}

func (r *Runner) runAlertsLoop(ctx context.Context) {
	failures := 0

	for {
		if ctx.Err() != nil {
			return
		}

		fetchStart := time.Now().UTC()
		if err := r.runOneAlertsCycle(ctx, fetchStart); err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			delay := alertsRetryBackoff(failures)
			r.logger.Warn("alerts cycle failed",
				slog.Int("consecutive_failures", failures),
				slog.Duration("retry_in", delay),
				slog.String("error", err.Error()),
			)
			if !sleepWithContext(ctx, delay) {
				return
			}
			continue
		}

		failures = 0
		nextAt := fetchStart.Add(r.cfg.AlertsInterval)
		if !sleepWithContext(ctx, time.Until(nextAt)) {
			return
		}
	}
}

func (r *Runner) runOneAlertsCycle(ctx context.Context, fetchStart time.Time) error {
	fetchCtx, cancelFetch := context.WithTimeout(ctx, alertsFetchTimeout)
	res, err := r.deps.AlertsFetcher.Fetch(fetchCtx)
	if err != nil {
		cancelFetch()
		return err
	}

	data, stats, streamErr := streamToBoundedBuffer(
		fetchCtx,
		res.Body,
		res.ContentEncoding,
		alertsMaxInputBytes,
		alertsMaxCompressedBytes,
	)
	if closeErr := res.Body.Close(); closeErr != nil {
		r.logger.Warn("alerts response body close failed", slog.String("error", closeErr.Error()))
	}
	cancelFetch()
	if streamErr != nil {
		return streamErr
	}

	contentType := res.ContentType
	if contentType == "" {
		contentType = "application/x-protobuf"
	}

	pushCtx, cancelPush := context.WithTimeout(ctx, alertsPushTimeout)
	pushErr := r.deps.Sink.Push(pushCtx, sink.Payload{
		FeedType:        sink.FeedGTFSRTAlerts,
		RegionID:        r.cfg.RegionID,
		FetchedAt:       fetchStart,
		ContentType:     contentType,
		ContentEncoding: stats.ContentEncoding,
		SHA256:          stats.SHA256,
		Body:            bytes.NewReader(data),
		ContentLength:   int64(len(data)),
	})
	cancelPush()
	if pushErr != nil {
		return pushErr
	}

	r.lastAlertsOKNano.Store(fetchStart.UnixNano())
	return nil
}

func (r *Runner) runGTFSLoop(ctx context.Context) {
	var (
		lastETag      string
		lastModified  string
		retryFailures int
	)

	for {
		if ctx.Err() != nil {
			return
		}

		cycleStart := time.Now().UTC()
		cycleCtx, cancelCycle := context.WithTimeout(ctx, gtfsCycleTimeout)
		res, fetchErr := r.deps.GTFSFetcher.Fetch(cycleCtx, lastETag, lastModified)
		if fetchErr != nil {
			cancelCycle()
			if ctx.Err() != nil {
				return
			}
			retryFailures++
			delay := gtfsRetryBackoff(retryFailures)
			r.logger.Warn("gtfs static fetch failed",
				slog.Int("retry_failures", retryFailures),
				slog.Int("consecutive_primary_failures", r.deps.GTFSFetcher.ConsecutivePrimaryFailures()),
				slog.Duration("retry_in", delay),
				slog.String("error", fetchErr.Error()),
			)
			if !sleepWithContext(ctx, delay) {
				return
			}
			continue
		}

		fetchedAt := res.FetchedAt
		if fetchedAt.IsZero() {
			fetchedAt = cycleStart
		}

		pushErr := r.pushGTFSResult(cycleCtx, res, fetchedAt)
		cancelCycle()
		if pushErr != nil {
			if ctx.Err() != nil {
				return
			}
			retryFailures++
			delay := gtfsRetryBackoff(retryFailures)
			r.logger.Warn("gtfs static push failed",
				slog.String("source", string(res.Source)),
				slog.Int("retry_failures", retryFailures),
				slog.Duration("retry_in", delay),
				slog.String("error", pushErr.Error()),
			)
			if !sleepWithContext(ctx, delay) {
				return
			}
			continue
		}

		if res.NotModified {
			if res.ETag != "" {
				lastETag = res.ETag
			}
			if res.LastModified != "" {
				lastModified = res.LastModified
			}
		} else {
			switch res.Source {
			case gtfs.SourcePrimary:
				lastETag = res.ETag
				lastModified = res.LastModified
			case gtfs.SourceMobilityDatabase:
				lastETag = ""
				lastModified = ""
			}
		}

		r.lastGTFSOKNano.Store(fetchedAt.UnixNano())
		retryFailures = 0
		if !sleepWithContext(ctx, r.cfg.GTFSInterval) {
			return
		}
	}
}

func (r *Runner) pushGTFSResult(ctx context.Context, res gtfs.FetchResult, fetchedAt time.Time) error {
	if res.NotModified {
		return r.deps.Sink.Push(ctx, sink.Payload{
			FeedType:      sink.FeedGTFSStatic,
			RegionID:      r.cfg.RegionID,
			FetchedAt:     fetchedAt,
			Body:          http.NoBody,
			ContentLength: 0,
			ExtraHeaders: map[string]string{
				"X-Catcher-Not-Modified": "true",
			},
		})
	}

	if res.Body == nil {
		return errors.New("relay: gtfs response body is nil for modified response")
	}

	hasher := sha256.New()
	tee := io.TeeReader(res.Body, hasher)
	pushErr := r.deps.Sink.Push(ctx, sink.Payload{
		FeedType:      sink.FeedGTFSStatic,
		RegionID:      r.cfg.RegionID,
		FetchedAt:     fetchedAt,
		ContentType:   "application/zip",
		SHA256:        "",
		Body:          tee,
		ContentLength: res.ContentLength,
	})
	if closeErr := res.Body.Close(); closeErr != nil {
		r.logger.Warn("gtfs static response body close failed", slog.String("error", closeErr.Error()))
	}
	if pushErr != nil {
		return pushErr
	}

	r.logger.Info("gtfs static feed pushed",
		slog.String("source", string(res.Source)),
		slog.String("sha256", hex.EncodeToString(hasher.Sum(nil))),
	)
	return nil
}

// Buffers only compressed wire bytes (4 MiB cap for rail/alerts, 16 MiB for siri; zero uncompressed buffering) so Content-Length and X-Catcher-Sha256 match ingest-contract.md.
func streamToBoundedBuffer(ctx context.Context, body io.Reader, contentEncoding string, maxInputBytes, maxCompressedBytes int64) ([]byte, siri.StreamStats, error) {
	var buf bytes.Buffer
	stats, err := siri.StreamPassThroughOrGzip(ctx, body, contentEncoding, &buf, maxInputBytes, maxCompressedBytes)
	if err != nil {
		return nil, stats, err
	}
	return buf.Bytes(), stats, nil
}

func defaultSiriContentType(mode SiriMode) string {
	switch mode {
	case SiriModeJSONGet:
		return "application/json"
	case SiriModeSOAP:
		return "text/xml"
	default:
		return "application/octet-stream"
	}
}

func alertsRetryBackoff(failures int) time.Duration {
	if failures <= 1 {
		return alertsBackoffBase
	}
	if failures >= 6 {
		return alertsBackoffCap
	}
	delay := alertsBackoffBase << (failures - 1)
	if delay > alertsBackoffCap {
		return alertsBackoffCap
	}
	return delay
}

func gtfsRetryBackoff(failures int) time.Duration {
	if failures <= 1 {
		return gtfsRetrySchedule[0]
	}
	idx := min(failures-1, len(gtfsRetrySchedule)-1)
	return gtfsRetrySchedule[idx]
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func applyRunnerDefaults(cfg *Config) {
	if cfg.RegionID == "" {
		cfg.RegionID = DefaultRegionID
	}
	if cfg.SiriMode == "" {
		cfg.SiriMode = SiriModeJSONGet
	}
	if cfg.SiriInterval == 0 {
		cfg.SiriInterval = DefaultSiriInterval
	}
	if cfg.SiriPushTimeout == 0 {
		cfg.SiriPushTimeout = DefaultSiriPushTimeout
	}
	if cfg.SiriMaxAge == 0 {
		cfg.SiriMaxAge = DefaultSiriMaxAge
	}
	if cfg.SiriMaxInputBytes == 0 {
		cfg.SiriMaxInputBytes = DefaultSiriMaxInputBytes
	}
	if cfg.SiriMaxCompressedBytes == 0 {
		cfg.SiriMaxCompressedBytes = DefaultSiriMaxCompressedBytes
	}
	if cfg.RailWindow == 0 {
		cfg.RailWindow = DefaultRailWindow
	}
	if cfg.AlertsInterval == 0 {
		cfg.AlertsInterval = DefaultAlertsInterval
	}
	if cfg.GTFSInterval == 0 {
		cfg.GTFSInterval = DefaultGTFSInterval
	}
	if cfg.WatchdogInterval == 0 {
		cfg.WatchdogInterval = DefaultWatchdogInterval
	}
}
