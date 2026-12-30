// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bufio"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/sibber5/catcher/services/relay/internal/gtfs"
	"github.com/sibber5/catcher/services/relay/internal/probe"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

type railMode string

const (
	railModeJSON    railMode = "json"
	railModeJSONGet railMode = "json_get"
	railModeSOAP    railMode = "soap"
)

const (
	defaultRailWindow = 90 * time.Second
	defaultRailPasses = 3
)

func newRailProbeCmd(rootOpts *rootOptions) *cobra.Command {
	var (
		modeRaw          string
		endpointURL      string
		apiKey           string
		requestorRef     string
		soapAction       string
		detailLevelParam string
		gtfsZip          string
		stopsFile        string
		window           time.Duration
		passes           int
	)

	cmd := &cobra.Command{
		Use:   "rail-probe",
		Short: "Probe staggered Israel Railways StopMonitoring ETAs under the 1.2 req/s safety cap",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			mode, err := parseRailMode(modeRaw)
			if err != nil {
				return newUsageError(err)
			}
			endpointURL = resolveStringFlag(cmd, "url", endpointURL, "CATCHER_RELAY_SIRI_URL")
			apiKey = resolveStringFlag(cmd, "key", apiKey, "CATCHER_RELAY_SIRI_KEY")
			requestorRef = resolveStringFlag(cmd, "requestor-ref", requestorRef, "")
			soapAction = resolveStringFlag(cmd, "soap-action", soapAction, "CATCHER_RELAY_SIRI_SOAP_ACTION")
			detailLevelParam = resolveStringFlag(cmd, "detail-level-param", detailLevelParam, "CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM")
			if detailLevelParam == "" {
				detailLevelParam = siri.DefaultDetailLevelParam
			}

			if endpointURL == "" {
				return newUsageError(errors.New("--url (or CATCHER_RELAY_SIRI_URL) is required"))
			}
			switch mode {
			case railModeJSON, railModeJSONGet:
				if apiKey == "" {
					return newUsageError(errors.New("--key (or CATCHER_RELAY_SIRI_KEY) is required for json/json_get mode"))
				}
			case railModeSOAP:
				if requestorRef == "" {
					requestorRef = apiKey
				}
				if requestorRef == "" {
					return newUsageError(errors.New("--requestor-ref or --key (or CATCHER_RELAY_SIRI_KEY) is required for soap mode"))
				}
			}
			if window <= 0 {
				return newUsageError(fmt.Errorf("--window must be positive (got %s)", window))
			}
			if passes <= 0 {
				return newUsageError(fmt.Errorf("--passes must be positive (got %d)", passes))
			}

			gtfsZip = strings.TrimSpace(gtfsZip)
			stopsFile = strings.TrimSpace(stopsFile)
			if cmd.Flags().Changed("gtfs-zip") && (gtfsZip == "" || filepath.Clean(gtfsZip) == ".") {
				return newUsageError(errors.New("--gtfs-zip must not be empty"))
			}
			if cmd.Flags().Changed("stops-file") && (stopsFile == "" || filepath.Clean(stopsFile) == ".") {
				return newUsageError(errors.New("--stops-file path must not be empty"))
			}

			stations, err := loadRailStations(gtfsZip, stopsFile)
			if err != nil {
				return scrubError(err, apiKey, requestorRef)
			}

			client, err := newUpstreamClient(rootOpts, false, rootOpts.timeout)
			if err != nil {
				return scrubError(err, apiKey, requestorRef)
			}
			defer client.CloseIdleConnections()

			transport, err := buildRailTransport(mode, client, endpointURL, apiKey, requestorRef, soapAction, detailLevelParam)
			if err != nil {
				return newUsageError(scrubError(err, apiKey, requestorRef))
			}

			report, err := probe.RunRailProbe(cmd.Context(), transport, stations, probe.RailProbeOptions{
				Window: window,
				Passes: passes,
			})
			if err != nil {
				scrubbed := scrubError(err, apiKey, requestorRef)
				if errors.Is(err, probe.ErrRailRateExceeded) {
					return newUsageError(scrubbed)
				}
				return scrubbed
			}
			for i := range report.Errors {
				report.Errors[i] = scrubSecrets(report.Errors[i], apiKey, requestorRef)
			}

			return writeReport(cmd.OutOrStdout(), rootOpts.outputFormat, report, report.FormatMarkdown)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&modeRaw, "mode", string(railModeJSON), "SIRI transport mode (json, json_get, or soap)")
	flags.StringVar(&endpointURL, "url", "", "MOT SIRI-SM endpoint URL (env: CATCHER_RELAY_SIRI_URL)")
	flags.StringVar(&apiKey, "key", "", "MOT SIRI API key (env: CATCHER_RELAY_SIRI_KEY)")
	flags.StringVar(&requestorRef, "requestor-ref", "", "SOAP RequestorRef (defaults to --key)")
	flags.StringVar(&soapAction, "soap-action", "", "optional SOAPAction HTTP header value (env: CATCHER_RELAY_SIRI_SOAP_ACTION)")
	flags.StringVar(&detailLevelParam, "detail-level-param", "", "SIRI JSON GET detail-level query parameter name (env: CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM, default: StopVisitDetailLevel)")
	flags.StringVar(&gtfsZip, "gtfs-zip", "", "path to static MOT GTFS zip archive to extract rail stops")
	flags.StringVar(&stopsFile, "stops-file", "", "path to newline-delimited rail stop codes file")
	flags.DurationVar(&window, "window", defaultRailWindow, "stagger window per full-station pass")
	flags.IntVar(&passes, "passes", defaultRailPasses, "number of full-station passes")
	cmd.MarkFlagsMutuallyExclusive("gtfs-zip", "stops-file")
	cmd.MarkFlagsOneRequired("gtfs-zip", "stops-file")

	return cmd
}

func parseRailMode(raw string) (railMode, error) {
	switch railMode(strings.ToLower(strings.TrimSpace(raw))) {
	case railModeJSON:
		return railModeJSON, nil
	case railModeJSONGet:
		return railModeJSONGet, nil
	case railModeSOAP:
		return railModeSOAP, nil
	default:
		return "", fmt.Errorf("invalid --mode %q (want json, json_get, or soap)", raw)
	}
}

func buildRailTransport(
	mode railMode,
	client *http.Client,
	endpointURL, apiKey, requestorRef, soapAction, detailLevelParam string,
) (siri.Transport, error) {
	switch mode {
	case railModeJSON, railModeJSONGet:
		return siri.NewJSONGetTransportWithConfig(siri.JSONGetConfig{
			Client:           client,
			BaseURL:          endpointURL,
			APIKey:           apiKey,
			DetailLevelParam: detailLevelParam,
		})
	case railModeSOAP:
		return siri.NewSOAPTransport(client, endpointURL, requestorRef, soapAction)
	}
	return nil, fmt.Errorf("unsupported rail mode %q", mode)
}

func loadRailStations(gtfsZip, stopsFile string) ([]gtfs.RailStation, error) {
	if strings.TrimSpace(gtfsZip) != "" {
		return gtfs.ExtractRailStops(gtfsZip)
	}
	return loadStopsFile(stopsFile)
}

func loadStopsFile(rawPath string) (stations []gtfs.RailStation, retErr error) {
	cleaned := filepath.Clean(strings.TrimSpace(rawPath))
	if cleaned == "" || cleaned == "." {
		return nil, errors.New("--stops-file path must not be empty")
	}

	f, err := os.Open(cleaned)
	if err != nil {
		return nil, fmt.Errorf("open stops file %q: %w", cleaned, err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("close stops file %q: %w", cleaned, closeErr)
		}
	}()

	seen := make(map[string]struct{})
	scanner := bufio.NewScanner(f)
	firstLine := true
	for scanner.Scan() {
		rawLine := scanner.Text()
		if firstLine {
			rawLine = strings.TrimPrefix(rawLine, "\xef\xbb\xbf")
			firstLine = false
		}
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if _, dup := seen[line]; dup {
			continue
		}
		seen[line] = struct{}{}
		stations = append(stations, gtfs.RailStation{
			StopID:   line,
			StopCode: line,
		})
	}
	if scanErr := scanner.Err(); scanErr != nil {
		return nil, fmt.Errorf("read stops file %q: %w", cleaned, scanErr)
	}
	if len(stations) == 0 {
		return nil, fmt.Errorf("stops file %q contained no stop codes", cleaned)
	}
	return stations, nil
}
