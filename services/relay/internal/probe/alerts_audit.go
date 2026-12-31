// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package probe

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/sibber5/catcher/services/relay/internal/alerts"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

const (
	// DailyAlertsLLMBudgetUSD is the daily LLM parsing cost ceiling for Gate-0.
	DailyAlertsLLMBudgetUSD = 0.25

	// Conservative estimation assumptions for daily alert turnover and Gemini
	// 3.5 Flash-Lite Paid Tier pricing (Tech-Stack §2.7.2 upper bound: 600 input
	// + 400 output = 1000 tokens/alert including JSON schema and
	// thinkingLevel="MINIMAL" headroom at $0.30/1M in, $2.50/1M out, or
	// $0.00118/alert).
	assumedDailyAlertTurnover   = 4
	assumedInputTokensPerAlert  = 600
	assumedOutputTokensPerAlert = 400
	inputCostPerMillionUSD      = 0.30
	outputCostPerMillionUSD     = 2.50
)

// AlertsAuditReport summarizes GTFS-RT Service Alerts completeness, wire
// compression, and projected daily LLM parsing cost.
type AlertsAuditReport struct {
	ContentEncoding             string              `json:"content_encoding"`
	GzipSupported               bool                `json:"gzip_supported"`
	CompressedBytes             int64               `json:"compressed_bytes"`
	UncompressedBytes           int64               `json:"uncompressed_bytes"`
	Summary                     alerts.AuditSummary `json:"summary"`
	FixturesExported            int                 `json:"fixtures_exported"`
	EstimatedDailyAlerts        int                 `json:"estimated_daily_alerts"`
	EstimatedDailyLLMParseCalls int                 `json:"estimated_daily_llm_parse_calls"`
	EstimatedDailyTokens        int                 `json:"estimated_daily_tokens"`
	EstimatedDailyCostUSD       float64             `json:"estimated_daily_cost_usd"`
	WithinDailyBudget           bool                `json:"within_daily_budget"`
}

// RunAlertsAudit fetches the live MOT GTFS-RT Service Alerts feed, decompresses
// it via siri.OpenDecodedBody, runs alerts.AuditFeed, and projects daily LLM
// parsing volume and cost against DailyAlertsLLMBudgetUSD.
func RunAlertsAudit(ctx context.Context, fetcher *alerts.Fetcher, maxFixtures int) (AlertsAuditReport, []alerts.SanitizedAlert, error) {
	if ctx == nil {
		return AlertsAuditReport{}, nil, errors.New("probe: context must not be nil")
	}
	if fetcher == nil {
		return AlertsAuditReport{}, nil, errors.New("probe: alerts fetcher must not be nil")
	}
	if maxFixtures < 0 {
		return AlertsAuditReport{}, nil, errors.New("probe: maxFixtures must not be negative")
	}

	res, err := fetcher.Fetch(ctx)
	if err != nil {
		return AlertsAuditReport{}, nil, err
	}
	defer closeIgnore(res.Body)

	enc := strings.ToLower(strings.TrimSpace(res.ContentEncoding))
	wireCounter := &countingReader{r: res.Body}
	decoded, err := siri.OpenDecodedBody(wireCounter, res.ContentEncoding, defaultMaxDecompressedBytes)
	if err != nil {
		drainIgnore(wireCounter)
		return AlertsAuditReport{}, nil, err
	}
	defer closeIgnore(decoded)

	rawProtobuf, err := io.ReadAll(decoded)
	if err != nil {
		return AlertsAuditReport{}, nil, fmt.Errorf("probe: read alerts protobuf: %w", err)
	}

	summary, fixtures, err := alerts.AuditFeed(rawProtobuf, maxFixtures)
	if err != nil {
		return AlertsAuditReport{}, nil, err
	}

	dailyAlerts := summary.TotalAlerts * assumedDailyAlertTurnover
	// Estimate conservatively using deduplicated UniqueMissingRouteID (matching
	// SHA-256 text deduplication in Tech-Stack §2.7.2, covering both text-only
	// and stop-only alerts missing route selectors).
	dailyLLMCalls := summary.UniqueMissingRouteID * assumedDailyAlertTurnover
	inputTokens := dailyLLMCalls * assumedInputTokensPerAlert
	outputTokens := dailyLLMCalls * assumedOutputTokensPerAlert
	dailyTokens := inputTokens + outputTokens
	dailyCost := (float64(inputTokens)/1_000_000.0)*inputCostPerMillionUSD + (float64(outputTokens)/1_000_000.0)*outputCostPerMillionUSD

	report := AlertsAuditReport{
		ContentEncoding:             enc,
		GzipSupported:               isGzipEncoding(enc),
		CompressedBytes:             wireCounter.n,
		UncompressedBytes:           int64(len(rawProtobuf)),
		Summary:                     summary,
		FixturesExported:            len(fixtures),
		EstimatedDailyAlerts:        dailyAlerts,
		EstimatedDailyLLMParseCalls: dailyLLMCalls,
		EstimatedDailyTokens:        dailyTokens,
		EstimatedDailyCostUSD:       dailyCost,
		WithinDailyBudget:           dailyCost <= DailyAlertsLLMBudgetUSD,
	}
	return report, fixtures, nil
}

// FormatMarkdown renders the GTFS-RT Service Alerts audit as Markdown tables.
func (r AlertsAuditReport) FormatMarkdown() string {
	var buf []byte
	buf = fmt.Appendf(buf, "## GTFS-RT Service Alerts Audit\n\n")
	buf = fmt.Appendf(buf, "| Metric | Value |\n")
	buf = fmt.Appendf(buf, "| :--- | ---: |\n")
	buf = fmt.Appendf(buf, "| Content-Encoding | `%s` (gzip=%t) |\n", markdownCell(r.ContentEncoding), r.GzipSupported)
	buf = fmt.Appendf(buf, "| Wire / Decoded Bytes | %d / %d |\n", r.CompressedBytes, r.UncompressedBytes)
	buf = fmt.Appendf(buf, "| Total Alerts (Unique) | %d (%d) |\n", r.Summary.TotalAlerts, r.Summary.UniqueAlerts)
	buf = fmt.Appendf(buf, "| Missing `route_id` (Unique) | %d (%.1f%%) / %d unique |\n",
		r.Summary.MissingRouteID, r.Summary.PctMissingRouteID, r.Summary.UniqueMissingRouteID)
	buf = fmt.Appendf(buf, "| Missing `stop_id` (Unique) | %d (%.1f%%) / %d unique |\n",
		r.Summary.MissingStopID, r.Summary.PctMissingStopID, r.Summary.UniqueMissingStopID)
	buf = fmt.Appendf(buf, "| Text-Only (missing both) | %d (%.1f%%) |\n", r.Summary.MissingBothRouteAndStop, r.Summary.PctTextOnly)
	buf = fmt.Appendf(buf, "| Fixtures Exported | %d |\n", r.FixturesExported)
	buf = fmt.Appendf(buf, "| Estimated Daily Alerts | %d |\n", r.EstimatedDailyAlerts)
	buf = fmt.Appendf(buf, "| Estimated Daily LLM Calls | %d |\n", r.EstimatedDailyLLMParseCalls)
	buf = fmt.Appendf(buf, "| Estimated Daily Tokens | %d |\n", r.EstimatedDailyTokens)
	buf = fmt.Appendf(buf, "| Estimated Daily Cost (USD) | $%.4f (budget <=$%.2f, within=%t) |\n",
		r.EstimatedDailyCostUSD, DailyAlertsLLMBudgetUSD, r.WithinDailyBudget)

	if len(r.Summary.LanguageCounts) > 0 {
		langs := make([]string, 0, len(r.Summary.LanguageCounts))
		for lang := range r.Summary.LanguageCounts {
			langs = append(langs, lang)
		}
		slices.Sort(langs)
		buf = fmt.Appendf(buf, "\n### Languages\n\n| Language | Count |\n| :--- | ---: |\n")
		for _, lang := range langs {
			buf = fmt.Appendf(buf, "| `%s` | %d |\n", markdownCell(lang), r.Summary.LanguageCounts[lang])
		}
	}

	if len(r.Summary.TranslationBlockCounts) > 0 || len(r.Summary.EmptyTranslationBlockCounts) > 0 {
		seen := make(map[string]struct{}, len(r.Summary.TranslationBlockCounts)+len(r.Summary.EmptyTranslationBlockCounts))
		for lang := range r.Summary.TranslationBlockCounts {
			seen[lang] = struct{}{}
		}
		for lang := range r.Summary.EmptyTranslationBlockCounts {
			seen[lang] = struct{}{}
		}
		langs := make([]string, 0, len(seen))
		for lang := range seen {
			langs = append(langs, lang)
		}
		slices.Sort(langs)
		buf = fmt.Appendf(buf, "\n### Translation Blocks (Per-Alert Presence)\n\n| Language | Non-Empty Alerts | Empty-Only Alerts |\n| :--- | ---: | ---: |\n")
		for _, lang := range langs {
			pop := r.Summary.TranslationBlockCounts[lang]
			emp := r.Summary.EmptyTranslationBlockCounts[lang]
			if r.Summary.TotalAlerts > 0 {
				pct := (float64(pop) / float64(r.Summary.TotalAlerts)) * 100
				buf = fmt.Appendf(buf, "| `%s` | %d (%.1f%%) | %d |\n", markdownCell(lang), pop, pct, emp)
			} else {
				buf = fmt.Appendf(buf, "| `%s` | %d | %d |\n", markdownCell(lang), pop, emp)
			}
		}
	}
	return string(buf)
}
