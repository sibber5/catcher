// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"errors"

	"github.com/spf13/cobra"

	"github.com/sibber5/catcher/services/relay/internal/probe"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

func newWireAuditCmd(rootOpts *rootOptions) *cobra.Command {
	var (
		jsonURL          string
		soapURL          string
		apiKey           string
		requestorRef     string
		soapAction       string
		detailLevelParam string
		httpsProbeURL    string
	)

	cmd := &cobra.Command{
		Use:   "wire-audit",
		Short: "Audit MOT SIRI-SM JSON/SOAP wire compatibility, gzip, field presence, and drop-oldest guard",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			jsonURL = resolveStringFlag(cmd, "json-url", jsonURL, "CATCHER_RELAY_SIRI_URL")
			apiKey = resolveStringFlag(cmd, "key", apiKey, "CATCHER_RELAY_SIRI_KEY")
			soapURL = resolveStringFlag(cmd, "soap-url", soapURL, "")
			requestorRef = resolveStringFlag(cmd, "requestor-ref", requestorRef, "")
			soapAction = resolveStringFlag(cmd, "soap-action", soapAction, "CATCHER_RELAY_SIRI_SOAP_ACTION")
			detailLevelParam = resolveStringFlag(cmd, "detail-level-param", detailLevelParam, "CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM")
			if detailLevelParam == "" {
				detailLevelParam = siri.DefaultDetailLevelParam
			}
			httpsProbeURL = resolveStringFlag(cmd, "https-probe-url", httpsProbeURL, "")

			if jsonURL == "" {
				return newUsageError(errors.New("--json-url (or CATCHER_RELAY_SIRI_URL) is required"))
			}
			if apiKey == "" {
				return newUsageError(errors.New("--key (or CATCHER_RELAY_SIRI_KEY) is required"))
			}
			if requestorRef == "" {
				requestorRef = apiKey
			}

			client, err := newUpstreamClient(rootOpts, false, rootOpts.timeout)
			if err != nil {
				return scrubError(err, apiKey, requestorRef)
			}
			defer client.CloseIdleConnections()

			jsonTransport, err := siri.NewJSONGetTransportWithConfig(siri.JSONGetConfig{
				Client:           client,
				BaseURL:          jsonURL,
				APIKey:           apiKey,
				DetailLevelParam: detailLevelParam,
			})
			if err != nil {
				return newUsageError(scrubError(err, apiKey, requestorRef))
			}

			opts := probe.WireAuditOptions{
				JSONTransport: jsonTransport,
				HTTPSProbeURL: httpsProbeURL,
			}
			if soapURL != "" {
				soapTransport, soapErr := siri.NewSOAPTransport(client, soapURL, requestorRef, soapAction)
				if soapErr != nil {
					return newUsageError(scrubError(soapErr, apiKey, requestorRef))
				}
				opts.SOAPTransport = soapTransport
			}
			if httpsProbeURL != "" {
				probeClient, probeErr := newUpstreamClientWithPlainHTTP(rootOpts, false, false, rootOpts.timeout)
				if probeErr != nil {
					return scrubError(probeErr, apiKey, requestorRef)
				}
				defer probeClient.CloseIdleConnections()
				opts.ProbeClient = probeClient
			}

			report, err := probe.RunWireAudit(cmd.Context(), opts)
			if err != nil {
				return scrubError(err, apiKey, requestorRef)
			}

			report.JSONError = scrubSecrets(report.JSONError, apiKey, requestorRef)
			report.SOAPError = scrubSecrets(report.SOAPError, apiKey, requestorRef)
			report.HTTPSProbeError = scrubSecrets(report.HTTPSProbeError, apiKey, requestorRef)

			return writeReport(cmd.OutOrStdout(), rootOpts.outputFormat, report, report.FormatMarkdown)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&jsonURL, "json-url", "", "MOT SIRI-SM JSON GET base URL (env: CATCHER_RELAY_SIRI_URL)")
	flags.StringVar(&soapURL, "soap-url", "", "optional MOT SIRI-SM SOAP 1.1 endpoint URL")
	flags.StringVar(&apiKey, "key", "", "MOT SIRI API key (env: CATCHER_RELAY_SIRI_KEY)")
	flags.StringVar(&requestorRef, "requestor-ref", "", "SOAP RequestorRef (defaults to --key)")
	flags.StringVar(&soapAction, "soap-action", "", "optional SOAPAction HTTP header value (env: CATCHER_RELAY_SIRI_SOAP_ACTION)")
	flags.StringVar(&detailLevelParam, "detail-level-param", "", "SIRI JSON GET detail-level query parameter name (env: CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM, default: StopVisitDetailLevel)")
	flags.StringVar(&httpsProbeURL, "https-probe-url", "", "optional HTTPS endpoint URL to probe")

	return cmd
}
