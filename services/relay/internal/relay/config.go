// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

// Package relay implements the bounded drop-oldest transit feed scheduler,
// staleness watchdog, and environment configuration loader for catcher-relay.
package relay

import (
	"bufio"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/gtfs"
	"github.com/sibber5/catcher/services/relay/internal/netbind"
	"github.com/sibber5/catcher/services/relay/internal/siri"
)

// SiriMode selects the upstream MOT SIRI-SM transport protocol.
type SiriMode string

const (
	// SiriModeJSONGet selects the HTTPS GET JSON SIRI-SM v2.8 transport.
	SiriModeJSONGet SiriMode = "json_get"

	// SiriModeSOAP selects the SOAP 1.1 POST SIRI-SM v2.8 transport.
	SiriModeSOAP SiriMode = "soap"
)

// SinkMode selects the downstream payload sink implementation.
type SinkMode string

const (
	// SinkModeHTTPS pushes payloads to the Catcher ingest HTTPS endpoint.
	SinkModeHTTPS SinkMode = "https"

	// SinkModeDiscard drains payloads in memory for soak testing.
	SinkModeDiscard SinkMode = "discard"

	// SinkModeDir writes payloads atomically into a local rotating directory.
	SinkModeDir SinkMode = "dir"
)

const (
	// DefaultRegionID is the default Catcher region identifier.
	DefaultRegionID = "il"

	// DefaultSiriInterval is the default polling cadence for SIRI active trips.
	DefaultSiriInterval = 15 * time.Second

	// MinSiriInterval is the hard floor for SIRI polling intervals.
	MinSiriInterval = 15 * time.Second

	// DefaultSiriPushTimeout is the default timeout for pushing a SIRI snapshot.
	DefaultSiriPushTimeout = 25 * time.Second

	// DefaultSiriMaxAge is the maximum age allowed before a queued SIRI snapshot is dropped.
	DefaultSiriMaxAge = 30 * time.Second

	// DefaultSiriMaxInputBytes is the default 64 MiB uncompressed SIRI input limit.
	DefaultSiriMaxInputBytes int64 = 64 << 20

	// DefaultSiriMaxCompressedBytes is the default 16 MiB compressed SIRI output limit.
	DefaultSiriMaxCompressedBytes int64 = 16 << 20

	// DefaultRailWindow is the default full-cycle window for Israel Railways stop polling.
	DefaultRailWindow = 90 * time.Second

	// DefaultAlertsInterval is the default polling cadence for GTFS-RT service alerts.
	DefaultAlertsInterval = 5 * time.Minute

	// DefaultGTFSInterval is the default polling cadence for static GTFS archives.
	DefaultGTFSInterval = 24 * time.Hour

	// DefaultSinkMaxFiles is the default per-feed file retention count for dir sinks.
	DefaultSinkMaxFiles = 5

	// DefaultWatchdogInterval is the default cadence for staleness checks and heartbeats.
	DefaultWatchdogInterval = 15 * time.Minute

	railRateNumerator   = 6 // 6 / 5 = 1.2 req/s
	railRateDenominator = 5
	redactedToken       = "REDACTED"
)

// Config holds the validated runtime configuration for the relay daemon.
type Config struct {
	RegionID               string
	BindIP                 string
	AllowAnyBind           bool
	SiriMode               SiriMode
	SiriSOAPAction         string
	SiriDetailLevelParam   string
	SiriURL                string
	SiriKey                string
	AllowPlainHTTP         bool
	AllowedPlainHTTPHosts  []string
	SiriInterval           time.Duration
	SiriPushTimeout        time.Duration
	SiriMaxAge             time.Duration
	SiriMaxInputBytes      int64
	SiriMaxCompressedBytes int64
	EnableRailPoll         bool
	RailStopsFile          string
	RailStopCodes          []string
	RailWindow             time.Duration
	AlertsURL              string
	AlertsAuthHeaderName   string
	AlertsAuthHeaderValue  string
	AlertsInterval         time.Duration
	GTFSPrimaryURL         string
	GTFSFallbackURL        string
	GTFSInterval           time.Duration
	SinkMode               SinkMode
	SinkDir                string
	SinkMaxFiles           int
	IngestBaseURL          string
	IngestBearerToken      string
	WatchdogHeartbeatURL   string
	WatchdogInterval       time.Duration
	HealthzAddr            string
}

var _ slog.LogValuer = Config{}

// LogValue returns a structured slog representation with all secrets and
// path-embedded heartbeat credentials redacted.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("region_id", c.RegionID),
		slog.String("bind_ip", c.BindIP),
		slog.Bool("allow_any_bind", c.AllowAnyBind),
		slog.String("siri_mode", string(c.SiriMode)),
		slog.String("siri_soap_action", c.SiriSOAPAction),
		slog.String("siri_detail_level_param", c.SiriDetailLevelParam),
		slog.String("siri_url", netbind.RedactURL(c.SiriURL)),
		slog.String("siri_key", redactIfSet(c.SiriKey)),
		slog.Bool("allow_plain_http", c.AllowPlainHTTP),
		slog.Any("allowed_plain_http_hosts", c.AllowedPlainHTTPHosts),
		slog.Duration("siri_interval", c.SiriInterval),
		slog.Duration("siri_push_timeout", c.SiriPushTimeout),
		slog.Duration("siri_max_age", c.SiriMaxAge),
		slog.Int64("siri_max_input_bytes", c.SiriMaxInputBytes),
		slog.Int64("siri_max_compressed_bytes", c.SiriMaxCompressedBytes),
		slog.Bool("enable_rail_poll", c.EnableRailPoll),
		slog.String("rail_stops_file", c.RailStopsFile),
		slog.Int("rail_stop_count", len(c.RailStopCodes)),
		slog.Duration("rail_window", c.RailWindow),
		slog.String("alerts_url", netbind.RedactURLHostOnly(c.AlertsURL)),
		slog.String("alerts_auth_header_name", c.AlertsAuthHeaderName),
		slog.String("alerts_auth_header_value", redactIfSet(c.AlertsAuthHeaderValue)),
		slog.Duration("alerts_interval", c.AlertsInterval),
		slog.String("gtfs_primary_url", netbind.RedactURL(c.GTFSPrimaryURL)),
		slog.String("gtfs_fallback_url", netbind.RedactURL(c.GTFSFallbackURL)),
		slog.Duration("gtfs_interval", c.GTFSInterval),
		slog.String("sink_mode", string(c.SinkMode)),
		slog.String("sink_dir", c.SinkDir),
		slog.Int("sink_max_files", c.SinkMaxFiles),
		slog.String("ingest_base_url", netbind.RedactURL(c.IngestBaseURL)),
		slog.String("ingest_bearer_token", redactIfSet(c.IngestBearerToken)),
		slog.String("watchdog_heartbeat_url", redactHeartbeatURL(c.WatchdogHeartbeatURL)),
		slog.Duration("watchdog_interval", c.WatchdogInterval),
		slog.String("healthz_addr", c.HealthzAddr),
	)
}

// LoadConfigFromEnv loads and validates Config using lookup (typically os.LookupEnv).
func LoadConfigFromEnv(lookup func(string) (string, bool)) (Config, error) {
	if lookup == nil {
		return Config{}, errors.New("relay: env lookup function must not be nil")
	}

	var err error
	cfg := Config{
		RegionID:               envStringOrDefault(lookup, "CATCHER_RELAY_REGION_ID", DefaultRegionID),
		BindIP:                 envString(lookup, "CATCHER_RELAY_BIND_IP"),
		SiriSOAPAction:         envString(lookup, "CATCHER_RELAY_SIRI_SOAP_ACTION"),
		SiriDetailLevelParam:   envStringOrDefault(lookup, "CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM", siri.DefaultDetailLevelParam),
		SiriURL:                envString(lookup, "CATCHER_RELAY_SIRI_URL"),
		SiriKey:                envString(lookup, "CATCHER_RELAY_SIRI_KEY"),
		AllowedPlainHTTPHosts:  parseCSVList(envString(lookup, "CATCHER_RELAY_ALLOWED_PLAIN_HTTP_HOST")),
		RailStopsFile:          envString(lookup, "CATCHER_RELAY_RAIL_STOPS_FILE"),
		RailStopCodes:          parseCSVList(envString(lookup, "CATCHER_RELAY_RAIL_STOP_CODES")),
		AlertsURL:              envString(lookup, "CATCHER_RELAY_ALERTS_URL"),
		AlertsAuthHeaderName:   envString(lookup, "CATCHER_RELAY_ALERTS_AUTH_HEADER_NAME"),
		AlertsAuthHeaderValue:  envString(lookup, "CATCHER_RELAY_ALERTS_AUTH_HEADER_VALUE"),
		GTFSFallbackURL:        envString(lookup, "CATCHER_RELAY_GTFS_FALLBACK_URL"),
		SinkDir:                envString(lookup, "CATCHER_RELAY_SINK_DIR"),
		IngestBaseURL:          envString(lookup, "CATCHER_RELAY_INGEST_BASE_URL"),
		IngestBearerToken:      envString(lookup, "CATCHER_RELAY_INGEST_BEARER_TOKEN"),
		WatchdogHeartbeatURL:   envString(lookup, "CATCHER_RELAY_WATCHDOG_HEARTBEAT_URL"),
		HealthzAddr:            envString(lookup, "CATCHER_RELAY_HEALTHZ_ADDR"),
		SiriInterval:           DefaultSiriInterval,
		SiriPushTimeout:        DefaultSiriPushTimeout,
		SiriMaxAge:             DefaultSiriMaxAge,
		SiriMaxInputBytes:      DefaultSiriMaxInputBytes,
		SiriMaxCompressedBytes: DefaultSiriMaxCompressedBytes,
		RailWindow:             DefaultRailWindow,
		AlertsInterval:         DefaultAlertsInterval,
		GTFSInterval:           DefaultGTFSInterval,
		SinkMaxFiles:           DefaultSinkMaxFiles,
		WatchdogInterval:       DefaultWatchdogInterval,
	}

	if raw, ok := lookup("CATCHER_RELAY_GTFS_PRIMARY_URL"); ok {
		cfg.GTFSPrimaryURL = strings.TrimSpace(raw)
	} else {
		cfg.GTFSPrimaryURL = gtfs.DefaultPrimaryURL
	}

	if cfg.AllowAnyBind, err = envBool(lookup, "CATCHER_RELAY_ALLOW_ANY_BIND", false); err != nil {
		return Config{}, err
	}
	if cfg.AllowPlainHTTP, err = envBool(lookup, "CATCHER_RELAY_ALLOW_PLAIN_HTTP", false); err != nil {
		return Config{}, err
	}
	if cfg.EnableRailPoll, err = envBool(lookup, "CATCHER_RELAY_ENABLE_RAIL_POLL", false); err != nil {
		return Config{}, err
	}

	if cfg.SiriMode, err = parseSiriMode(envStringOrDefault(lookup, "CATCHER_RELAY_SIRI_MODE", string(SiriModeJSONGet))); err != nil {
		return Config{}, err
	}
	if cfg.SinkMode, err = parseSinkMode(envStringOrDefault(lookup, "CATCHER_RELAY_SINK_MODE", string(SinkModeHTTPS))); err != nil {
		return Config{}, err
	}

	if cfg.SiriInterval, err = envDuration(lookup, "CATCHER_RELAY_SIRI_INTERVAL", DefaultSiriInterval); err != nil {
		return Config{}, err
	}
	if cfg.SiriPushTimeout, err = envDuration(lookup, "CATCHER_RELAY_SIRI_PUSH_TIMEOUT", DefaultSiriPushTimeout); err != nil {
		return Config{}, err
	}
	if cfg.SiriMaxAge, err = envDuration(lookup, "CATCHER_RELAY_SIRI_MAX_AGE", DefaultSiriMaxAge); err != nil {
		return Config{}, err
	}
	if cfg.RailWindow, err = envDuration(lookup, "CATCHER_RELAY_RAIL_WINDOW", DefaultRailWindow); err != nil {
		return Config{}, err
	}
	if cfg.AlertsInterval, err = envDuration(lookup, "CATCHER_RELAY_ALERTS_INTERVAL", DefaultAlertsInterval); err != nil {
		return Config{}, err
	}
	if cfg.GTFSInterval, err = envDuration(lookup, "CATCHER_RELAY_GTFS_INTERVAL", DefaultGTFSInterval); err != nil {
		return Config{}, err
	}
	if cfg.WatchdogInterval, err = envDuration(lookup, "CATCHER_RELAY_WATCHDOG_INTERVAL", DefaultWatchdogInterval); err != nil {
		return Config{}, err
	}

	if cfg.SiriMaxInputBytes, err = envInt64(lookup, "CATCHER_RELAY_SIRI_MAX_INPUT_BYTES", DefaultSiriMaxInputBytes); err != nil {
		return Config{}, err
	}
	if cfg.SiriMaxCompressedBytes, err = envInt64(lookup, "CATCHER_RELAY_SIRI_MAX_COMPRESSED_BYTES", DefaultSiriMaxCompressedBytes); err != nil {
		return Config{}, err
	}
	if cfg.SinkMaxFiles, err = envInt(lookup, "CATCHER_RELAY_SINK_MAX_FILES", DefaultSinkMaxFiles); err != nil {
		return Config{}, err
	}

	if err = validateConfig(&cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func validateConfig(cfg *Config) error {
	if cfg.BindIP == "" {
		if !cfg.AllowAnyBind {
			return errors.New("relay: CATCHER_RELAY_BIND_IP is required unless CATCHER_RELAY_ALLOW_ANY_BIND=true")
		}
	} else {
		addr, err := netip.ParseAddr(cfg.BindIP)
		if err != nil {
			return fmt.Errorf("relay: invalid CATCHER_RELAY_BIND_IP %q: %w", cfg.BindIP, err)
		}
		if addr.Unmap().IsUnspecified() {
			return fmt.Errorf("relay: unspecified CATCHER_RELAY_BIND_IP %q is not allowed", cfg.BindIP)
		}
	}

	if cfg.AllowPlainHTTP && len(cfg.AllowedPlainHTTPHosts) == 0 {
		return errors.New("relay: CATCHER_RELAY_ALLOWED_PLAIN_HTTP_HOST is required when CATCHER_RELAY_ALLOW_PLAIN_HTTP=true")
	}

	if cfg.SiriDetailLevelParam == "" {
		cfg.SiriDetailLevelParam = siri.DefaultDetailLevelParam
	}
	if err := siri.ValidateDetailLevelParam(cfg.SiriDetailLevelParam); err != nil {
		return fmt.Errorf("relay: invalid CATCHER_RELAY_SIRI_DETAIL_LEVEL_PARAM: %w", err)
	}

	if cfg.SiriURL != "" {
		if err := validateHTTPURL(cfg.SiriURL, "CATCHER_RELAY_SIRI_URL", false, false); err != nil {
			return err
		}
		if cfg.SiriKey == "" {
			return errors.New("relay: CATCHER_RELAY_SIRI_KEY is required when CATCHER_RELAY_SIRI_URL is set")
		}
	}
	if cfg.SiriInterval < MinSiriInterval {
		return fmt.Errorf("relay: CATCHER_RELAY_SIRI_INTERVAL must be >= %s (got %s)", MinSiriInterval, cfg.SiriInterval)
	}
	if cfg.SiriPushTimeout <= 0 {
		return errors.New("relay: CATCHER_RELAY_SIRI_PUSH_TIMEOUT must be positive")
	}
	if cfg.SiriMaxAge <= 0 {
		return errors.New("relay: CATCHER_RELAY_SIRI_MAX_AGE must be positive")
	}
	if cfg.SiriMaxInputBytes <= 0 {
		return errors.New("relay: CATCHER_RELAY_SIRI_MAX_INPUT_BYTES must be positive")
	}
	if cfg.SiriMaxCompressedBytes <= 0 {
		return errors.New("relay: CATCHER_RELAY_SIRI_MAX_COMPRESSED_BYTES must be positive")
	}

	if cfg.EnableRailPoll {
		if cfg.SiriURL == "" {
			return errors.New("relay: CATCHER_RELAY_SIRI_URL is required when CATCHER_RELAY_ENABLE_RAIL_POLL=true")
		}
		stops, err := resolveRailStops(cfg.RailStopCodes, cfg.RailStopsFile)
		if err != nil {
			return err
		}
		if len(stops) == 0 {
			return errors.New("relay: CATCHER_RELAY_ENABLE_RAIL_POLL=true requires at least one stop code from CATCHER_RELAY_RAIL_STOPS_FILE or CATCHER_RELAY_RAIL_STOP_CODES")
		}
		if err = validateRailRate(len(stops), cfg.RailWindow); err != nil {
			return err
		}
		cfg.RailStopCodes = stops
	} else if cfg.RailWindow <= 0 {
		return errors.New("relay: CATCHER_RELAY_RAIL_WINDOW must be positive")
	}

	if (cfg.AlertsAuthHeaderName == "") != (cfg.AlertsAuthHeaderValue == "") {
		return errors.New("relay: CATCHER_RELAY_ALERTS_AUTH_HEADER_NAME and CATCHER_RELAY_ALERTS_AUTH_HEADER_VALUE must both be set or both be empty")
	}
	if cfg.AlertsURL != "" {
		if err := validateHTTPURL(cfg.AlertsURL, "CATCHER_RELAY_ALERTS_URL", false, false); err != nil {
			return err
		}
	}
	if cfg.AlertsInterval <= 0 {
		return errors.New("relay: CATCHER_RELAY_ALERTS_INTERVAL must be positive")
	}

	if cfg.GTFSPrimaryURL != "" {
		if err := validateHTTPURL(cfg.GTFSPrimaryURL, "CATCHER_RELAY_GTFS_PRIMARY_URL", false, true); err != nil {
			return err
		}
	}
	if cfg.GTFSFallbackURL != "" {
		if err := validateHTTPURL(cfg.GTFSFallbackURL, "CATCHER_RELAY_GTFS_FALLBACK_URL", false, true); err != nil {
			return err
		}
	}
	if cfg.GTFSInterval <= 0 {
		return errors.New("relay: CATCHER_RELAY_GTFS_INTERVAL must be positive")
	}

	switch cfg.SinkMode {
	case SinkModeHTTPS:
		if cfg.IngestBaseURL == "" {
			return errors.New("relay: CATCHER_RELAY_INGEST_BASE_URL is required when sink mode is https")
		}
		if err := validateHTTPURL(cfg.IngestBaseURL, "CATCHER_RELAY_INGEST_BASE_URL", false, true); err != nil {
			return err
		}
		if cfg.IngestBearerToken == "" {
			return errors.New("relay: CATCHER_RELAY_INGEST_BEARER_TOKEN is required when sink mode is https")
		}
	case SinkModeDiscard:
	case SinkModeDir:
		if cfg.SinkDir == "" {
			return errors.New("relay: CATCHER_RELAY_SINK_DIR is required when sink mode is dir")
		}
	}
	if cfg.SinkMaxFiles <= 0 {
		return errors.New("relay: CATCHER_RELAY_SINK_MAX_FILES must be positive")
	}

	if cfg.WatchdogHeartbeatURL != "" {
		if err := validateHTTPURL(cfg.WatchdogHeartbeatURL, "CATCHER_RELAY_WATCHDOG_HEARTBEAT_URL", true, true); err != nil {
			return err
		}
	}
	if cfg.WatchdogInterval <= 0 {
		return errors.New("relay: CATCHER_RELAY_WATCHDOG_INTERVAL must be positive")
	}

	if cfg.HealthzAddr != "" {
		if err := validateHealthzAddr(cfg.HealthzAddr); err != nil {
			return err
		}
	}

	return nil
}

func validateHealthzAddr(addr string) error {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("relay: invalid CATCHER_RELAY_HEALTHZ_ADDR %q: %w", addr, err)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.Unmap().IsLoopback() {
		return fmt.Errorf("relay: CATCHER_RELAY_HEALTHZ_ADDR %q must bind to loopback (127.0.0.1:<port> or [::1]:<port>)", addr)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("relay: invalid port in CATCHER_RELAY_HEALTHZ_ADDR %q", addr)
	}
	return nil
}

func validateRailRate(stopCount int, window time.Duration) error {
	if window <= 0 {
		return errors.New("relay: CATCHER_RELAY_RAIL_WINDOW must be positive")
	}
	// Exact comparison for stopCount/window <= 6/5 (1.2 req/s).
	lhs := float64(stopCount) * railRateDenominator * float64(time.Second)
	rhs := float64(window) * railRateNumerator
	if lhs > rhs {
		rate := float64(stopCount) / window.Seconds()
		return fmt.Errorf("relay: rail polling rate %.3f req/s (%d stops / %s) exceeds 1.2 req/s ceiling", rate, stopCount, window)
	}
	return nil
}

func resolveRailStops(inline []string, filePath string) ([]string, error) {
	seen := make(map[string]struct{}, len(inline))
	stops := make([]string, 0, len(inline))

	addStop := func(raw string) {
		code := strings.TrimSpace(raw)
		if code == "" {
			return
		}
		if _, exists := seen[code]; exists {
			return
		}
		seen[code] = struct{}{}
		stops = append(stops, code)
	}

	for _, code := range inline {
		addStop(code)
	}

	if strings.TrimSpace(filePath) != "" {
		fileStops, err := loadRailStopsFile(filePath)
		if err != nil {
			return nil, err
		}
		for _, code := range fileStops {
			addStop(code)
		}
	}

	return stops, nil
}

func loadRailStopsFile(rawPath string) (stops []string, retErr error) {
	cleaned := filepath.Clean(strings.TrimSpace(rawPath))
	f, err := os.Open(cleaned)
	if err != nil {
		return nil, fmt.Errorf("relay: open rail stops file %q: %w", cleaned, err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("relay: close rail stops file %q: %w", cleaned, closeErr)
		}
	}()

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
		stops = append(stops, line)
	}
	if scanErr := scanner.Err(); scanErr != nil {
		return nil, fmt.Errorf("relay: read rail stops file %q: %w", cleaned, scanErr)
	}
	return stops, nil
}

func parseSiriMode(raw string) (SiriMode, error) {
	switch SiriMode(strings.ToLower(strings.TrimSpace(raw))) {
	case SiriModeJSONGet:
		return SiriModeJSONGet, nil
	case SiriModeSOAP:
		return SiriModeSOAP, nil
	default:
		return "", fmt.Errorf("relay: invalid CATCHER_RELAY_SIRI_MODE %q (want json_get or soap)", raw)
	}
}

func parseSinkMode(raw string) (SinkMode, error) {
	switch SinkMode(strings.ToLower(strings.TrimSpace(raw))) {
	case SinkModeHTTPS:
		return SinkModeHTTPS, nil
	case SinkModeDiscard:
		return SinkModeDiscard, nil
	case SinkModeDir:
		return SinkModeDir, nil
	default:
		return "", fmt.Errorf("relay: invalid CATCHER_RELAY_SINK_MODE %q (want https, discard, or dir)", raw)
	}
}

func validateHTTPURL(rawURL, label string, hostOnlyRedact, requireHTTPS bool) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		msg := netbind.SafeError(err)
		if hostOnlyRedact {
			msg = netbind.RedactURLHostOnly(rawURL)
		}
		return fmt.Errorf("relay: invalid %s: %s", label, msg)
	}
	scheme := strings.ToLower(u.Scheme)
	if (scheme != "http" && scheme != "https") || u.Host == "" {
		return fmt.Errorf("relay: invalid %s: must be an http or https URL with host", label)
	}
	if requireHTTPS && scheme != "https" {
		return fmt.Errorf("relay: invalid %s: must use https scheme", label)
	}
	return nil
}

func envString(lookup func(string) (string, bool), key string) string {
	val, ok := lookup(key)
	if !ok {
		return ""
	}
	return strings.TrimSpace(val)
}

func envStringOrDefault(lookup func(string) (string, bool), key, def string) string {
	val := envString(lookup, key)
	if val == "" {
		return def
	}
	return val
}

func envBool(lookup func(string) (string, bool), key string, def bool) (bool, error) {
	val := envString(lookup, key)
	if val == "" {
		return def, nil
	}
	parsed, err := strconv.ParseBool(val)
	if err != nil {
		return false, fmt.Errorf("relay: invalid boolean %s %q: %w", key, val, err)
	}
	return parsed, nil
}

func envDuration(lookup func(string) (string, bool), key string, def time.Duration) (time.Duration, error) {
	val := envString(lookup, key)
	if val == "" {
		return def, nil
	}
	parsed, err := time.ParseDuration(val)
	if err != nil {
		return 0, fmt.Errorf("relay: invalid duration %s %q: %w", key, val, err)
	}
	return parsed, nil
}

func envInt(lookup func(string) (string, bool), key string, def int) (int, error) {
	val := envString(lookup, key)
	if val == "" {
		return def, nil
	}
	parsed, err := strconv.Atoi(val)
	if err != nil {
		return 0, fmt.Errorf("relay: invalid integer %s %q: %w", key, val, err)
	}
	return parsed, nil
}

func envInt64(lookup func(string) (string, bool), key string, def int64) (int64, error) {
	val := envString(lookup, key)
	if val == "" {
		return def, nil
	}
	parsed, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("relay: invalid integer %s %q: %w", key, val, err)
	}
	return parsed, nil
}

func parseCSVList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func redactIfSet(val string) string {
	if val == "" {
		return ""
	}
	return redactedToken
}

func redactHeartbeatURL(raw string) string {
	if raw == "" {
		return ""
	}
	return netbind.RedactURLHostOnly(raw)
}
