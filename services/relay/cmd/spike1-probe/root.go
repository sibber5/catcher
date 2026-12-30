// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/sibber5/catcher/services/relay/internal/netbind"
)

// OutputFormat selects the report serialization format written to stdout.
type OutputFormat string

const (
	// OutputFormatJSON emits indented JSON reports to stdout.
	OutputFormatJSON OutputFormat = "json"

	// OutputFormatMarkdown emits GitHub-flavored Markdown reports to stdout.
	OutputFormatMarkdown OutputFormat = "markdown"
)

const (
	defaultRequestTimeout      = 30 * time.Second
	defaultDialTimeout         = 10 * time.Second
	defaultTLSHandshakeTimeout = 10 * time.Second
	defaultIdleConnTimeout     = 90 * time.Second
	redactedToken              = "REDACTED"
)

type rootOptions struct {
	bindIP                string
	allowAnyBind          bool
	outputRaw             string
	outputFormat          OutputFormat
	timeout               time.Duration
	allowPlainHTTP        bool
	allowedPlainHTTPHosts []string
	rootCAs               *x509.CertPool
}

type usageError struct {
	err error
}

func (e *usageError) Error() string {
	return e.err.Error()
}

func (e *usageError) Unwrap() error {
	return e.err
}

func newUsageError(err error) error {
	if err == nil {
		return nil
	}
	return &usageError{err: err}
}

func isUsageError(err error) bool {
	if _, ok := errors.AsType[*usageError](err); ok {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"unknown command",
		"unknown flag",
		"unknown shorthand flag",
		"flag needs an argument",
		"required flag(s)",
		"if any flags in the group",
		"none of the others can be",
		"at least one of the flags in the group",
		"accepts ",
		"requires at least ",
		"requires at most ",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

// NewRootCmd constructs the spike1-probe root Cobra command with persistent
// flags, signal-only context propagation, silenced usage/error spam, and all
// Gate-0 audit subcommands.
func NewRootCmd() *cobra.Command {
	opts := &rootOptions{
		outputRaw: string(OutputFormatJSON),
		timeout:   defaultRequestTimeout,
	}

	rootCmd := &cobra.Command{
		Use:           "spike1-probe",
		Short:         "Gate-0 MOT audit probes and synthetic SIRI fixture generator",
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			format, err := parseOutputFormat(opts.outputRaw)
			if err != nil {
				return newUsageError(err)
			}
			if opts.timeout <= 0 {
				return newUsageError(fmt.Errorf("--timeout must be positive (got %s)", opts.timeout))
			}
			opts.outputFormat = format
			opts.bindIP = resolvePersistentStringFlag(cmd, "bind-ip", opts.bindIP, "CATCHER_RELAY_BIND_IP")
			allowAnyBind, envErr := resolvePersistentBoolFlag(cmd, "allow-any-bind", opts.allowAnyBind, "CATCHER_RELAY_ALLOW_ANY_BIND")
			if envErr != nil {
				return newUsageError(envErr)
			}
			opts.allowAnyBind = allowAnyBind
			opts.allowedPlainHTTPHosts = trimNonEmptySlice(opts.allowedPlainHTTPHosts)
			if opts.allowPlainHTTP && len(opts.allowedPlainHTTPHosts) == 0 {
				return newUsageError(errors.New("--allowed-plain-http-host is required when --allow-plain-http is set"))
			}
			return nil
		},
	}

	rootCmd.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return newUsageError(err)
	})

	pf := rootCmd.PersistentFlags()
	pf.StringVar(&opts.bindIP, "bind-ip", "", "source IP address to bind outbound sockets (env: CATCHER_RELAY_BIND_IP)")
	pf.BoolVar(&opts.allowAnyBind, "allow-any-bind", false, "allow binding outbound sockets to any interface when --bind-ip is empty (env: CATCHER_RELAY_ALLOW_ANY_BIND)")
	pf.StringVar(&opts.outputRaw, "output", string(OutputFormatJSON), "report output format (json or markdown)")
	pf.DurationVar(&opts.timeout, "timeout", defaultRequestTimeout, "per-HTTP-request timeout (never a total command deadline)")
	pf.BoolVar(&opts.allowPlainHTTP, "allow-plain-http", false, "allow plain HTTP only for hosts in --allowed-plain-http-host")
	pf.StringSliceVar(&opts.allowedPlainHTTPHosts, "allowed-plain-http-host", nil, "comma-separated host[:port] allowlist for plain HTTP")

	rootCmd.AddCommand(
		newWireAuditCmd(opts),
		newCoverageAuditCmd(opts),
		newRailProbeCmd(opts),
		newAlertsAuditCmd(opts),
		newGTFSAuditCmd(opts),
		newSynthSiriCmd(opts),
		newVersionCmd(),
	)

	return rootCmd
}

func parseOutputFormat(raw string) (OutputFormat, error) {
	switch OutputFormat(strings.ToLower(strings.TrimSpace(raw))) {
	case OutputFormatJSON:
		return OutputFormatJSON, nil
	case OutputFormatMarkdown:
		return OutputFormatMarkdown, nil
	default:
		return "", fmt.Errorf("invalid --output format %q (want json or markdown)", raw)
	}
}

func writeReport(w io.Writer, format OutputFormat, jsonVal any, markdownFn func() string) error {
	switch format {
	case OutputFormatJSON:
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		if err := enc.Encode(jsonVal); err != nil {
			return fmt.Errorf("encode json report: %w", err)
		}
		return nil
	case OutputFormatMarkdown:
		if _, err := fmt.Fprint(w, markdownFn()); err != nil {
			return fmt.Errorf("write markdown report: %w", err)
		}
		return nil
	}
	return fmt.Errorf("unsupported output format %q", format)
}

func newUpstreamClient(opts *rootOptions, allowCrossHostHTTPSRedirects bool, reqTimeout time.Duration) (*http.Client, error) {
	return newUpstreamClientWithPlainHTTP(opts, opts.allowPlainHTTP, allowCrossHostHTTPSRedirects, reqTimeout)
}

func newUpstreamClientWithPlainHTTP(
	opts *rootOptions,
	allowPlainHTTP bool,
	allowCrossHostHTTPSRedirects bool,
	reqTimeout time.Duration,
) (*http.Client, error) {
	if strings.TrimSpace(opts.bindIP) == "" && !opts.allowAnyBind {
		return nil, newUsageError(errors.New("--bind-ip (or CATCHER_RELAY_BIND_IP) is required unless --allow-any-bind (or CATCHER_RELAY_ALLOW_ANY_BIND=true) is set"))
	}

	var allowedHosts []string
	if allowPlainHTTP {
		allowedHosts = opts.allowedPlainHTTPHosts
	}

	client, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
		BindIP:                       opts.bindIP,
		AllowPlainHTTP:               allowPlainHTTP,
		AllowedPlainHTTPHosts:        allowedHosts,
		AllowCrossHostHTTPSRedirects: allowCrossHostHTTPSRedirects,
		RootCAs:                      opts.rootCAs,
		DialTimeout:                  min(defaultDialTimeout, reqTimeout),
		TLSHandshakeTimeout:          min(defaultTLSHandshakeTimeout, reqTimeout),
		ResponseHeaderTimeout:        reqTimeout,
		IdleConnTimeout:              defaultIdleConnTimeout,
	})
	if err != nil {
		if errors.Is(err, netbind.ErrInvalidBindIP) {
			return nil, newUsageError(err)
		}
		return nil, err
	}
	// Apply timeout per individual HTTP request instead of capping total command lifetime.
	client.Timeout = reqTimeout
	return client, nil
}

func resolveStringFlag(cmd *cobra.Command, flagName, current, envKey string) string {
	if cmd.Flags().Changed(flagName) {
		return strings.TrimSpace(current)
	}
	if trimmed := strings.TrimSpace(current); trimmed != "" {
		return trimmed
	}
	if envKey != "" {
		if val, ok := os.LookupEnv(envKey); ok {
			return strings.TrimSpace(val)
		}
	}
	return ""
}

func resolvePersistentBoolFlag(cmd *cobra.Command, flagName string, current bool, envKey string) (bool, error) {
	if cmd.Root().PersistentFlags().Changed(flagName) {
		return current, nil
	}
	if envKey != "" {
		if val, ok := os.LookupEnv(envKey); ok {
			trimmed := strings.TrimSpace(val)
			if trimmed != "" {
				parsed, err := strconv.ParseBool(trimmed)
				if err != nil {
					return false, fmt.Errorf("invalid boolean %s %q: %w", envKey, trimmed, err)
				}
				return parsed, nil
			}
		}
	}
	return current, nil
}

func resolvePersistentStringFlag(cmd *cobra.Command, flagName, current, envKey string) string {
	if cmd.Root().PersistentFlags().Changed(flagName) {
		return strings.TrimSpace(current)
	}
	if trimmed := strings.TrimSpace(current); trimmed != "" {
		return trimmed
	}
	if envKey != "" {
		if val, ok := os.LookupEnv(envKey); ok {
			return strings.TrimSpace(val)
		}
	}
	return ""
}

func trimNonEmptySlice(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for _, raw := range values {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func scrubSecrets(msg string, secrets ...string) string {
	cleaned := msg
	for _, secret := range secrets {
		if secret != "" {
			cleaned = strings.ReplaceAll(cleaned, secret, redactedToken)
		}
	}
	return cleaned
}

func scrubError(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	scrubbed := errors.New(scrubSecrets(netbind.SafeError(err), secrets...))
	if _, ok := errors.AsType[*usageError](err); ok {
		return newUsageError(scrubbed)
	}
	return scrubbed
}

func writeFileAtomic(rawPath string, data []byte) error {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return errors.New("output path must not be empty")
	}
	cleaned := filepath.Clean(trimmed)
	if cleaned == "." {
		return fmt.Errorf("invalid output path %q", rawPath)
	}
	dir := filepath.Dir(cleaned)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("create output directory %q: %w", dir, err)
	}

	tmp, err := os.CreateTemp(dir, ".spike1-probe-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file in %q: %w", dir, err)
	}
	tmpPath := tmp.Name()
	cleanupTmp := func() {
		if rmErr := os.Remove(tmpPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return
		}
	}

	if _, writeErr := tmp.Write(data); writeErr != nil {
		if closeErr := tmp.Close(); closeErr != nil {
			cleanupTmp()
			return fmt.Errorf("write temp file %q: %w (close: %w)", tmpPath, writeErr, closeErr)
		}
		cleanupTmp()
		return fmt.Errorf("write temp file %q: %w", tmpPath, writeErr)
	}
	// Non-secret public/sanitized fixtures use 0o644 so container mounts can read them.
	if chmodErr := tmp.Chmod(0o644); chmodErr != nil {
		if closeErr := tmp.Close(); closeErr != nil {
			cleanupTmp()
			return fmt.Errorf("chmod temp file %q: %w (close: %w)", tmpPath, chmodErr, closeErr)
		}
		cleanupTmp()
		return fmt.Errorf("chmod temp file %q: %w", tmpPath, chmodErr)
	}
	if syncErr := tmp.Sync(); syncErr != nil {
		if closeErr := tmp.Close(); closeErr != nil {
			cleanupTmp()
			return fmt.Errorf("sync temp file %q: %w (close: %w)", tmpPath, syncErr, closeErr)
		}
		cleanupTmp()
		return fmt.Errorf("sync temp file %q: %w", tmpPath, syncErr)
	}
	if closeErr := tmp.Close(); closeErr != nil {
		cleanupTmp()
		return fmt.Errorf("close temp file %q: %w", tmpPath, closeErr)
	}
	if renameErr := os.Rename(tmpPath, cleaned); renameErr != nil {
		cleanupTmp()
		return fmt.Errorf("replace output file %q: %w", cleaned, renameErr)
	}
	return nil
}
