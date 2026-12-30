// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package probe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/gtfs"
	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

const (
	defaultGTFSAttempts   = 3
	maxFallbackProbeBytes = 64 << 10
)

// GTFSAuditConfig configures RunGTFSAudit.
type GTFSAuditConfig struct {
	PrimaryURL  string
	FallbackURL string
	Attempts    int
}

// GTFSAttemptResult records measurements for a single streamed static GTFS download attempt.
type GTFSAttemptResult struct {
	Attempt         int     `json:"attempt"`
	StatusCode      int     `json:"status_code"`
	DurationMs      float64 `json:"duration_ms"`
	Bytes           int64   `json:"bytes"`
	SHA256          string  `json:"sha256,omitempty"`
	ETag            string  `json:"etag,omitempty"`
	LastModified    string  `json:"last_modified,omitempty"`
	HasETag         bool    `json:"has_etag"`
	HasLastModified bool    `json:"has_last_modified"`
	Error           string  `json:"error,omitempty"`
}

// GTFSAuditReport summarizes streamed static GTFS downloads, conditional 304
// behavior, and Mobility Database fallback reachability.
type GTFSAuditReport struct {
	PrimaryURL                string              `json:"primary_url"`
	FallbackURL               string              `json:"fallback_url,omitempty"`
	Attempts                  []GTFSAttemptResult `json:"attempts"`
	ETagPresent               bool                `json:"etag_present"`
	LastModifiedPresent       bool                `json:"last_modified_present"`
	ConditionalCheckAttempted bool                `json:"conditional_check_attempted"`
	ConditionalStatusCode     int                 `json:"conditional_status_code"`
	Conditional304Supported   bool                `json:"conditional_304_supported"`
	ConditionalError          string              `json:"conditional_error,omitempty"`
	FallbackAttempted         bool                `json:"fallback_attempted"`
	FallbackReachable         bool                `json:"fallback_reachable"`
	FallbackStatusCode        int                 `json:"fallback_status_code"`
	FallbackDurationMs        float64             `json:"fallback_duration_ms"`
	FallbackBytes             int64               `json:"fallback_bytes"`
	FallbackError             string              `json:"fallback_error,omitempty"`
}

// RunGTFSAudit streams the primary static GTFS zip through gtfs.Fetcher into
// io.Discard + SHA-256 (zero disk buffering), tests conditional 304 Not Modified
// re-checking when ETag/Last-Modified headers are returned, and checks optional
// fallback reachability via HEAD (falling back to a bounded ranged GET on
// 403/405/501).
func RunGTFSAudit(ctx context.Context, cfg GTFSAuditConfig, primaryClient, fallbackClient *http.Client) (GTFSAuditReport, error) {
	if ctx == nil {
		return GTFSAuditReport{}, errors.New("probe: context must not be nil")
	}
	if strings.TrimSpace(cfg.PrimaryURL) == "" {
		return GTFSAuditReport{}, errors.New("probe: PrimaryURL must not be empty")
	}
	if primaryClient == nil {
		return GTFSAuditReport{}, errors.New("probe: primaryClient must not be nil")
	}
	if cfg.Attempts < 0 {
		return GTFSAuditReport{}, errors.New("probe: Attempts must not be negative")
	}
	if strings.TrimSpace(cfg.FallbackURL) != "" && fallbackClient == nil {
		return GTFSAuditReport{}, errors.New("probe: fallbackClient must not be nil when FallbackURL is set")
	}

	attempts := cfg.Attempts
	if attempts == 0 {
		attempts = defaultGTFSAttempts
	}

	fetcher, err := gtfs.NewFetcher(primaryClient, cfg.PrimaryURL, "", 1)
	if err != nil {
		return GTFSAuditReport{}, err
	}

	report := GTFSAuditReport{
		PrimaryURL:  netbind.RedactURL(cfg.PrimaryURL),
		FallbackURL: netbind.RedactURL(cfg.FallbackURL),
		Attempts:    make([]GTFSAttemptResult, 0, attempts),
	}

	var lastETag, lastModified string
	for i := 1; i <= attempts; i++ {
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
		res := runSingleGTFSAttempt(ctx, fetcher, i)
		if res.HasETag {
			report.ETagPresent = true
			lastETag = res.ETag
		}
		if res.HasLastModified {
			report.LastModifiedPresent = true
			lastModified = res.LastModified
		}
		report.Attempts = append(report.Attempts, res)
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
	}

	if lastETag != "" || lastModified != "" {
		report.ConditionalCheckAttempted = true
		auditGTFSConditional(ctx, fetcher, lastETag, lastModified, &report)
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
	}

	if strings.TrimSpace(cfg.FallbackURL) != "" {
		report.FallbackAttempted = true
		auditGTFSFallback(ctx, fallbackClient, cfg.FallbackURL, &report)
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
	}

	return report, nil
}

func runSingleGTFSAttempt(ctx context.Context, fetcher *gtfs.Fetcher, attempt int) GTFSAttemptResult {
	out := GTFSAttemptResult{Attempt: attempt}
	start := time.Now()
	res, err := fetcher.Fetch(ctx, "", "")
	if err != nil {
		out.DurationMs = elapsedMs(start)
		out.StatusCode = extractGTFSStatusCode(err)
		out.Error = netbind.SafeError(err)
		return out
	}
	defer closeIgnore(res.Body)

	hasher := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(io.Discard, hasher), res.Body)
	out.DurationMs = elapsedMs(start)
	out.StatusCode = res.StatusCode
	out.Bytes = n
	out.ETag = strings.TrimSpace(res.ETag)
	out.LastModified = strings.TrimSpace(res.LastModified)
	out.HasETag = out.ETag != ""
	out.HasLastModified = out.LastModified != ""

	if copyErr != nil {
		out.Error = netbind.SafeError(copyErr)
		return out
	}
	out.SHA256 = hex.EncodeToString(hasher.Sum(nil))
	return out
}

func auditGTFSConditional(ctx context.Context, fetcher *gtfs.Fetcher, etag, lastModified string, report *GTFSAuditReport) {
	res, err := fetcher.Fetch(ctx, etag, lastModified)
	if err != nil {
		report.ConditionalStatusCode = extractGTFSStatusCode(err)
		report.ConditionalError = netbind.SafeError(err)
		return
	}
	if res.Body != nil {
		drainIgnore(res.Body)
		closeIgnore(res.Body)
	}
	report.ConditionalStatusCode = res.StatusCode
	report.Conditional304Supported = res.NotModified && res.StatusCode == http.StatusNotModified
}

func auditGTFSFallback(ctx context.Context, client *http.Client, fallbackURL string, report *GTFSAuditReport) {
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, fallbackURL, nil)
	if err != nil {
		report.FallbackDurationMs = elapsedMs(start)
		report.FallbackError = netbind.SafeError(err)
		return
	}

	resp, err := client.Do(req)
	if err != nil {
		report.FallbackDurationMs = elapsedMs(start)
		report.FallbackError = netbind.SafeError(err)
		return
	}
	drainIgnore(resp.Body)
	ignoreCloseErr(resp.Body.Close())

	if resp.StatusCode != http.StatusForbidden &&
		resp.StatusCode != http.StatusMethodNotAllowed &&
		resp.StatusCode != http.StatusNotImplemented {
		report.FallbackDurationMs = elapsedMs(start)
		report.FallbackStatusCode = resp.StatusCode
		report.FallbackReachable = resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices
		if !report.FallbackReachable {
			report.FallbackError = fmt.Sprintf("unexpected HTTP status %d", resp.StatusCode)
		}
		return
	}

	// Server rejected HEAD (403/405/501); confirm reachability with a bounded ranged GET.
	getReq, getErr := http.NewRequestWithContext(ctx, http.MethodGet, fallbackURL, nil)
	if getErr != nil {
		report.FallbackDurationMs = elapsedMs(start)
		report.FallbackError = netbind.SafeError(getErr)
		return
	}
	getReq.Header.Set("Range", "bytes=0-1023")
	getResp, getErr := client.Do(getReq)
	if getErr != nil {
		report.FallbackDurationMs = elapsedMs(start)
		report.FallbackError = netbind.SafeError(getErr)
		return
	}
	defer func() { ignoreCloseErr(getResp.Body.Close()) }()

	n, copyErr := io.Copy(io.Discard, io.LimitReader(getResp.Body, maxFallbackProbeBytes))
	report.FallbackDurationMs = elapsedMs(start)
	report.FallbackStatusCode = getResp.StatusCode
	report.FallbackBytes = n
	report.FallbackReachable = getResp.StatusCode >= http.StatusOK && getResp.StatusCode < http.StatusMultipleChoices && copyErr == nil
	if copyErr != nil {
		report.FallbackError = netbind.SafeError(copyErr)
	} else if getResp.StatusCode < http.StatusOK || getResp.StatusCode >= http.StatusMultipleChoices {
		report.FallbackError = fmt.Sprintf("unexpected HTTP status %d", getResp.StatusCode)
	}
}

func extractGTFSStatusCode(err error) int {
	var statusErr *gtfs.HTTPStatusError
	if errors.As(err, &statusErr) && statusErr != nil {
		return statusErr.StatusCode
	}
	return 0
}

// FormatMarkdown renders the static GTFS audit report as GitHub-flavored Markdown tables.
func (r GTFSAuditReport) FormatMarkdown() string {
	var buf []byte
	buf = fmt.Appendf(buf, "## Static GTFS Download Audit\n\n")
	buf = fmt.Appendf(buf, "Primary URL: `%s`\n\n", r.PrimaryURL)
	buf = fmt.Appendf(buf, "| Attempt | Status | Bytes | Duration (ms) | ETag | Last-Modified | SHA-256 | Error |\n")
	buf = fmt.Appendf(buf, "| ---: | :---: | ---: | ---: | :---: | :---: | :--- | :--- |\n")
	for _, a := range r.Attempts {
		shaShort := a.SHA256
		if len(shaShort) > 12 {
			shaShort = shaShort[:12]
		}
		buf = fmt.Appendf(buf, "| %d | %d | %d | %.1f | %t | %t | `%s` | %s |\n",
			a.Attempt, a.StatusCode, a.Bytes, a.DurationMs, a.HasETag, a.HasLastModified, markdownCell(shaShort), markdownCell(a.Error))
	}
	buf = fmt.Appendf(buf, "\n| Check | Attempted | Result | Status | Notes |\n")
	buf = fmt.Appendf(buf, "| :--- | :---: | :---: | :---: | :--- |\n")
	buf = fmt.Appendf(buf, "| Conditional `304 Not Modified` | %t | %t | %d | %s |\n",
		r.ConditionalCheckAttempted, r.Conditional304Supported, r.ConditionalStatusCode, markdownCell(r.ConditionalError))
	if r.FallbackAttempted || r.FallbackURL != "" {
		buf = fmt.Appendf(buf, "| Fallback Reachability (`%s`) | %t | %t | %d | bytes=%d duration=%.1fms %s |\n",
			markdownCell(r.FallbackURL), r.FallbackAttempted, r.FallbackReachable, r.FallbackStatusCode, r.FallbackBytes, r.FallbackDurationMs, markdownCell(r.FallbackError))
	}
	return string(buf)
}
