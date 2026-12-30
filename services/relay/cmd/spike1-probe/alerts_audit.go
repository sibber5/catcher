// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sibber5/catcher/services/relay/internal/alerts"
	"github.com/sibber5/catcher/services/relay/internal/probe"
)

const (
	defaultAlertsFixturesFile = "hebrew_alerts_30.json"
	defaultAlertsMaxFixtures  = 30
)

func newAlertsAuditCmd(rootOpts *rootOptions) *cobra.Command {
	var (
		alertsURL       string
		authHeaderName  string
		authHeaderValue string
		outFixtures     string
		maxFixtures     int
	)

	cmd := &cobra.Command{
		Use:   "alerts-audit",
		Short: "Audit MOT GTFS-RT Service Alerts completeness and export PII-scrubbed fixtures",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			alertsURL = resolveStringFlag(cmd, "alerts-url", alertsURL, "CATCHER_RELAY_ALERTS_URL")
			authHeaderName = resolveStringFlag(cmd, "auth-header-name", authHeaderName, "CATCHER_RELAY_ALERTS_AUTH_HEADER_NAME")
			authHeaderValue = resolveStringFlag(cmd, "auth-header-value", authHeaderValue, "CATCHER_RELAY_ALERTS_AUTH_HEADER_VALUE")

			if alertsURL == "" {
				return newUsageError(errors.New("--alerts-url (or CATCHER_RELAY_ALERTS_URL) is required"))
			}
			if maxFixtures <= 0 {
				return newUsageError(fmt.Errorf("--max-fixtures must be positive (got %d)", maxFixtures))
			}
			if trimmed := strings.TrimSpace(outFixtures); trimmed != "" && filepath.Clean(trimmed) == "." {
				return newUsageError(fmt.Errorf("invalid --out-fixtures path %q", outFixtures))
			}

			client, err := newUpstreamClient(rootOpts, false, rootOpts.timeout)
			if err != nil {
				return scrubError(err, authHeaderValue)
			}
			defer client.CloseIdleConnections()

			fetcher, err := alerts.NewFetcher(client, alertsURL, authHeaderName, authHeaderValue)
			if err != nil {
				return newUsageError(scrubError(err, authHeaderValue))
			}

			report, fixtures, err := probe.RunAlertsAudit(cmd.Context(), fetcher, maxFixtures)
			if err != nil {
				return scrubError(err, authHeaderValue)
			}

			if strings.TrimSpace(outFixtures) != "" {
				if fixtures == nil {
					fixtures = []alerts.SanitizedAlert{}
				}
				rawFixtures, marshalErr := json.MarshalIndent(fixtures, "", "  ")
				if marshalErr != nil {
					return fmt.Errorf("marshal sanitized alerts fixtures: %w", marshalErr)
				}
				rawFixtures = append(rawFixtures, '\n')
				if writeErr := writeFileAtomic(outFixtures, rawFixtures); writeErr != nil {
					return scrubError(writeErr, authHeaderValue)
				}
			} else {
				report.FixturesExported = 0
			}

			return writeReport(cmd.OutOrStdout(), rootOpts.outputFormat, report, report.FormatMarkdown)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&alertsURL, "alerts-url", "", "MOT GTFS-RT Service Alerts URL (env: CATCHER_RELAY_ALERTS_URL)")
	flags.StringVar(&authHeaderName, "auth-header-name", "", "optional auth header name (env: CATCHER_RELAY_ALERTS_AUTH_HEADER_NAME)")
	flags.StringVar(&authHeaderValue, "auth-header-value", "", "optional auth header value (env: CATCHER_RELAY_ALERTS_AUTH_HEADER_VALUE)")
	flags.StringVar(&outFixtures, "out-fixtures", defaultAlertsFixturesFile, "output path for sanitized alert fixtures JSON")
	flags.IntVar(&maxFixtures, "max-fixtures", defaultAlertsMaxFixtures, "maximum number of sanitized alert fixtures to export")

	return cmd
}
