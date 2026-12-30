// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/sibber5/catcher/services/relay/internal/gtfs"
	"github.com/sibber5/catcher/services/relay/internal/netbind"
	"github.com/sibber5/catcher/services/relay/internal/probe"
)

const (
	defaultGTFSAttempts       = 3
	defaultGTFSAttemptTimeout = 5 * time.Minute
)

func validateHTTPSURL(flagName, rawURL string) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return fmt.Errorf("%s must not be empty", flagName)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid %s: %s", flagName, netbind.SafeError(err))
	}
	if !strings.EqualFold(parsed.Scheme, "https") || parsed.Host == "" || parsed.Hostname() == "" {
		return fmt.Errorf("%s must be a valid https URL with non-empty host", flagName)
	}
	return nil
}

func newGTFSAuditCmd(rootOpts *rootOptions) *cobra.Command {
	var (
		primaryURL     string
		fallbackURL    string
		attempts       int
		attemptTimeout time.Duration
	)

	cmd := &cobra.Command{
		Use:   "gtfs-audit",
		Short: "Audit streamed static GTFS downloads, conditional 304 support, and fallback reachability",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if attempts <= 0 {
				return newUsageError(fmt.Errorf("--attempts must be positive (got %d)", attempts))
			}
			if attemptTimeout <= 0 {
				return newUsageError(fmt.Errorf("--attempt-timeout must be positive (got %s)", attemptTimeout))
			}
			primaryURL = strings.TrimSpace(primaryURL)
			if err := validateHTTPSURL("--primary-url", primaryURL); err != nil {
				return newUsageError(err)
			}
			fallbackURL = strings.TrimSpace(fallbackURL)
			if fallbackURL != "" {
				if err := validateHTTPSURL("--fallback-url", fallbackURL); err != nil {
					return newUsageError(err)
				}
			}

			primaryClient, err := newUpstreamClientWithPlainHTTP(rootOpts, false, true, attemptTimeout)
			if err != nil {
				return err
			}
			defer primaryClient.CloseIdleConnections()

			var fallbackClient *http.Client
			if fallbackURL != "" {
				fallbackClient, err = newUpstreamClientWithPlainHTTP(rootOpts, false, true, attemptTimeout)
				if err != nil {
					return err
				}
				defer fallbackClient.CloseIdleConnections()
			}

			report, err := probe.RunGTFSAudit(cmd.Context(), probe.GTFSAuditConfig{
				PrimaryURL:  primaryURL,
				FallbackURL: fallbackURL,
				Attempts:    attempts,
			}, primaryClient, fallbackClient)
			if err != nil {
				return err
			}

			return writeReport(cmd.OutOrStdout(), rootOpts.outputFormat, report, report.FormatMarkdown)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&primaryURL, "primary-url", gtfs.DefaultPrimaryURL, "primary static GTFS zip URL")
	flags.StringVar(&fallbackURL, "fallback-url", "", "optional Mobility Database fallback GTFS zip URL")
	flags.IntVar(&attempts, "attempts", defaultGTFSAttempts, "number of streamed primary download attempts")
	flags.DurationVar(&attemptTimeout, "attempt-timeout", defaultGTFSAttemptTimeout, "timeout bounding each static GTFS download attempt independently")

	return cmd
}
