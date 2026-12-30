// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

const (
	siriStaleThreshold       = 60 * time.Second
	alertsStaleThreshold     = 20 * time.Minute
	gtfsStaleThreshold       = 30 * time.Hour
	healthzReadHeaderTimeout = 5 * time.Second
	healthzShutdownTimeout   = 5 * time.Second
	maxHeartbeatTimeout      = 10 * time.Second
	maxHeartbeatBodyDrain    = 4 << 10
)

// HealthStatus captures point-in-time feed freshness and drop metrics.
type HealthStatus struct {
	StartedAt               time.Time `json:"started_at"`
	LastSiriOK              time.Time `json:"last_siri_ok"`
	LastAlertsOK            time.Time `json:"last_alerts_ok"`
	LastGTFSOK              time.Time `json:"last_gtfs_ok"`
	SiriLagSec              float64   `json:"siri_lag_sec"`
	SiriStale               bool      `json:"siri_stale"`
	AlertsStale             bool      `json:"alerts_stale"`
	GTFSStale               bool      `json:"gtfs_stale"`
	DroppedReplacedSiri     int64     `json:"dropped_replaced_siri"`
	DroppedStaleSiri        int64     `json:"dropped_stale_siri"`
	ConsecutiveGTFSFailures int       `json:"consecutive_gtfs_failures"`
}

// Status computes the runner's feed staleness and queue counters as of now.
func (r *Runner) Status(now time.Time) HealthStatus {
	if now.IsZero() {
		now = time.Now().UTC()
	}

	st := HealthStatus{
		StartedAt:           r.startedAt,
		LastSiriOK:          loadTimeUnixNano(r.lastSiriOKNano.Load()),
		LastAlertsOK:        loadTimeUnixNano(r.lastAlertsOKNano.Load()),
		LastGTFSOK:          loadTimeUnixNano(r.lastGTFSOKNano.Load()),
		DroppedReplacedSiri: r.droppedReplacedSiri.Load(),
		DroppedStaleSiri:    r.droppedStaleSiri.Load(),
	}

	if r.deps.GTFSFetcher != nil {
		st.ConsecutiveGTFSFailures = r.deps.GTFSFetcher.ConsecutivePrimaryFailures()
	}

	if r.cfg.SiriURL != "" {
		if st.LastSiriOK.IsZero() {
			st.SiriStale = true
		} else {
			lag := now.Sub(st.LastSiriOK)
			if lag > 0 {
				st.SiriLagSec = lag.Seconds()
			}
			st.SiriStale = lag > siriStaleThreshold
		}
	}

	if r.cfg.AlertsURL != "" {
		anchor := st.LastAlertsOK
		if anchor.IsZero() {
			anchor = r.startedAt
		}
		st.AlertsStale = now.Sub(anchor) > alertsStaleThreshold
	}

	if r.cfg.GTFSPrimaryURL != "" {
		anchor := st.LastGTFSOK
		if anchor.IsZero() {
			anchor = r.startedAt
		}
		st.GTFSStale = now.Sub(anchor) > gtfsStaleThreshold
	}

	return st
}

func (r *Runner) runWatchdogLoop(ctx context.Context) {
	for {
		if !sleepWithContext(ctx, r.cfg.WatchdogInterval) {
			return
		}

		st := r.Status(time.Now().UTC())
		staleFeeds := staleFeedNames(st)
		if len(staleFeeds) > 0 {
			r.logger.Warn("watchdog heartbeat withheld due to stale feeds",
				slog.String("stale_feeds", strings.Join(staleFeeds, ",")),
				slog.Bool("siri_stale", st.SiriStale),
				slog.Bool("alerts_stale", st.AlertsStale),
				slog.Bool("gtfs_stale", st.GTFSStale),
			)
			continue
		}

		if r.cfg.WatchdogHeartbeatURL == "" || r.deps.WatchdogClient == nil {
			continue
		}
		r.sendHeartbeat(ctx)
	}
}

func (r *Runner) sendHeartbeat(ctx context.Context) {
	timeout := min(r.cfg.WatchdogInterval, maxHeartbeatTimeout)
	hbCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(hbCtx, http.MethodGet, r.cfg.WatchdogHeartbeatURL, nil)
	if err != nil {
		r.logger.Warn("watchdog heartbeat request build failed",
			slog.String("url", netbind.RedactURLHostOnly(r.cfg.WatchdogHeartbeatURL)),
			slog.String("error", sanitizeHeartbeatError(err, r.cfg.WatchdogHeartbeatURL)),
		)
		return
	}

	resp, err := r.deps.WatchdogClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		r.logger.Warn("watchdog heartbeat failed",
			slog.String("url", netbind.RedactURLHostOnly(r.cfg.WatchdogHeartbeatURL)),
			slog.String("error", sanitizeHeartbeatError(err, r.cfg.WatchdogHeartbeatURL)),
		)
		return
	}

	_, drainErr := io.Copy(io.Discard, io.LimitReader(resp.Body, maxHeartbeatBodyDrain))
	closeErr := resp.Body.Close()
	if cleanupErr := errors.Join(drainErr, closeErr); cleanupErr != nil {
		r.logger.Warn("watchdog heartbeat body close failed",
			slog.String("url", netbind.RedactURLHostOnly(r.cfg.WatchdogHeartbeatURL)),
			slog.String("error", sanitizeHeartbeatError(cleanupErr, r.cfg.WatchdogHeartbeatURL)),
		)
	}

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		r.logger.Warn("watchdog heartbeat unexpected status",
			slog.String("url", netbind.RedactURLHostOnly(r.cfg.WatchdogHeartbeatURL)),
			slog.Int("status_code", resp.StatusCode),
		)
	}
}

func (r *Runner) serveHealthz(ctx context.Context, ln net.Listener) {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", r.handleHealthz)

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: healthzReadHeaderTimeout,
	}

	serveDone := make(chan struct{})
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), healthzShutdownTimeout)
			defer cancel()
			if err := srv.Shutdown(shutdownCtx); err != nil {
				r.logger.Warn("healthz server shutdown failed", slog.String("error", err.Error()))
			}
		case <-serveDone:
		}
	}()

	err := srv.Serve(ln)
	close(serveDone)
	<-shutdownDone
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		r.logger.Warn("healthz server failed", slog.String("error", err.Error()))
	}
}

func (r *Runner) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	st := r.Status(time.Now().UTC())
	statusCode := http.StatusOK
	if st.SiriStale || st.AlertsStale || st.GTFSStale {
		statusCode = http.StatusServiceUnavailable
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(st); err != nil {
		r.logger.Warn("healthz response encode failed", slog.String("error", err.Error()))
	}
}

func staleFeedNames(st HealthStatus) []string {
	var names []string
	if st.SiriStale {
		names = append(names, "siri")
	}
	if st.AlertsStale {
		names = append(names, "alerts")
	}
	if st.GTFSStale {
		names = append(names, "gtfs")
	}
	return names
}

func loadTimeUnixNano(ns int64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

func sanitizeHeartbeatError(err error, heartbeatURL string) string {
	if err == nil {
		return ""
	}
	redacted := netbind.RedactURLHostOnly(heartbeatURL)

	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		if urlErr.Err == nil {
			return fmt.Sprintf("%s %s", urlErr.Op, redacted)
		}
		return fmt.Sprintf("%s %s: %s", urlErr.Op, redacted, sanitizeHeartbeatError(urlErr.Err, heartbeatURL))
	}

	msg := netbind.SafeError(err)
	if heartbeatURL == "" {
		return msg
	}
	msg = strings.ReplaceAll(msg, heartbeatURL, redacted)
	if u, parseErr := url.Parse(heartbeatURL); parseErr == nil {
		if u.Path != "" && u.Path != "/" {
			msg = strings.ReplaceAll(msg, u.Path, "/"+redactedToken)
			if trimmed := strings.TrimPrefix(u.Path, "/"); trimmed != "" {
				msg = strings.ReplaceAll(msg, trimmed, redactedToken)
			}
			if lastSeg := path.Base(u.Path); lastSeg != "." && lastSeg != "/" && len(lastSeg) >= 8 {
				msg = strings.ReplaceAll(msg, lastSeg, redactedToken)
			}
		}
		if u.RawPath != "" && u.RawPath != "/" {
			msg = strings.ReplaceAll(msg, u.RawPath, "/"+redactedToken)
		}
	}
	return msg
}
