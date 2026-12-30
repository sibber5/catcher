// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"errors"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sibber5/catcher/services/relay/internal/probe"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

func newCoverageAuditCmd(rootOpts *rootOptions) *cobra.Command {
	var (
		jsonURL          string
		apiKey           string
		detailLevelParam string
		gtfsZip          string
	)

	cmd := &cobra.Command{
		Use:   "coverage-audit",
		Short: "Audit live SIRI-SM coverage across Israeli transit modes against a static GTFS zip",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			jsonURL = resolveStringFlag(cmd, "json-url", jsonURL, "CATCHER_RELAY_SIRI_URL")
			apiKey = resolveStringFlag(cmd, "key", apiKey, "CATCHER_RELAY_SIRI_KEY")
			detailLevelParam = resolveStringFlag(cmd, "detail-level-param", detailLevelParam, "CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM")
			if detailLevelParam == "" {
				detailLevelParam = siri.DefaultDetailLevelParam
			}

			gtfsZip = strings.TrimSpace(gtfsZip)
			if jsonURL == "" {
				return newUsageError(errors.New("--json-url (or CATCHER_RELAY_SIRI_URL) is required"))
			}
			if apiKey == "" {
				return newUsageError(errors.New("--key (or CATCHER_RELAY_SIRI_KEY) is required"))
			}
			if gtfsZip == "" {
				return newUsageError(errors.New("--gtfs-zip is required"))
			}

			client, err := newUpstreamClient(rootOpts, false, rootOpts.timeout)
			if err != nil {
				return scrubError(err, apiKey)
			}
			defer client.CloseIdleConnections()

			transport, err := siri.NewJSONGetTransportWithConfig(siri.JSONGetConfig{
				Client:           client,
				BaseURL:          jsonURL,
				APIKey:           apiKey,
				DetailLevelParam: detailLevelParam,
			})
			if err != nil {
				return newUsageError(scrubError(err, apiKey))
			}

			report, err := probe.RunCoverageAudit(cmd.Context(), transport, gtfsZip)
			if err != nil {
				return scrubError(err, apiKey)
			}

			return writeReport(cmd.OutOrStdout(), rootOpts.outputFormat, report, report.FormatMarkdown)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&jsonURL, "json-url", "", "MOT SIRI-SM JSON GET base URL (env: CATCHER_RELAY_SIRI_URL)")
	flags.StringVar(&apiKey, "key", "", "MOT SIRI API key (env: CATCHER_RELAY_SIRI_KEY)")
	flags.StringVar(&detailLevelParam, "detail-level-param", "", "SIRI JSON GET detail-level query parameter name (env: CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM, default: StopVisitDetailLevel)")
	flags.StringVar(&gtfsZip, "gtfs-zip", "", "path to static MOT GTFS zip archive")
	if err := cmd.MarkFlagRequired("gtfs-zip"); err != nil {
		panic(err)
	}

	return cmd
}
