// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

// Command catcher-relay runs the outbound transit feed relay daemon.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/sibber5/catcher/services/relay/internal/alerts"
	"github.com/sibber5/catcher/services/relay/internal/gtfs"
	"github.com/sibber5/catcher/services/relay/internal/netbind"
	"github.com/sibber5/catcher/services/relay/internal/relay"
	"github.com/sibber5/catcher/services/relay/internal/sink"
	"github.com/sibber5/catcher/services/relay/internal/siri"
	"github.com/sibber5/catcher/services/relay/internal/version"
)

const (
	defaultDialTimeout             = 10 * time.Second
	defaultTLSHandshakeTimeout     = 10 * time.Second
	defaultHeaderTimeout           = 20 * time.Second
	defaultGTFSHeaderTimeout       = 60 * time.Second
	defaultDownstreamHeaderTimeout = 60 * time.Second
	defaultIdleConnTimeout         = 90 * time.Second
	defaultWatchdogHTTPTimeout     = 10 * time.Second
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.LookupEnv, os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, env func(string) (string, bool), stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("catcher-relay", flag.ContinueOnError)
	fs.SetOutput(stderr)

	sinkFlag := fs.String("sink", "", "override CATCHER_RELAY_SINK_MODE (https, discard, dir)")
	sinkDirFlag := fs.String("sink-dir", "", "override CATCHER_RELAY_SINK_DIR")
	versionFlag := fs.Bool("version", false, "print build version and exit")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		if _, err := fmt.Fprintf(stderr, "catcher-relay: unexpected positional arguments: %v\n", fs.Args()); err != nil {
			return 2
		}
		return 2
	}
	if *versionFlag {
		if _, err := fmt.Fprintln(stdout, version.Info()); err != nil {
			return 1
		}
		return 0
	}

	var (
		hasSinkOverride    bool
		hasSinkDirOverride bool
	)
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "sink":
			hasSinkOverride = true
		case "sink-dir":
			hasSinkDirOverride = true
		}
	})

	lookup := func(key string) (string, bool) {
		if hasSinkOverride && key == "CATCHER_RELAY_SINK_MODE" {
			return *sinkFlag, true
		}
		if hasSinkDirOverride && key == "CATCHER_RELAY_SINK_DIR" {
			return *sinkDirFlag, true
		}
		if env == nil {
			return "", false
		}
		return env(key)
	}

	logger := slog.New(slog.NewJSONHandler(stderr, nil))

	cfg, err := relay.LoadConfigFromEnv(lookup)
	if err != nil {
		logger.Error("invalid configuration", slog.String("error", err.Error()))
		return 1
	}

	deps, cleanup, err := buildDependencies(cfg)
	if err != nil {
		logger.Error("failed to initialize dependencies", slog.String("error", err.Error()))
		return 1
	}
	defer cleanup()

	runner, err := relay.NewRunner(cfg, deps, logger)
	if err != nil {
		logger.Error("failed to construct relay runner", slog.String("error", err.Error()))
		return 1
	}

	logger.Info("starting catcher-relay",
		slog.String("version", version.Version),
		slog.Any("config", cfg),
	)

	if runErr := runner.Run(ctx); runErr != nil {
		logger.Error("catcher-relay exited with error", slog.String("error", runErr.Error()))
		return 1
	}
	return 0
}

func buildDependencies(cfg relay.Config) (relay.Dependencies, func(), error) {
	var closers []func()
	cleanup := func() {
		for _, closeFn := range slices.Backward(closers) {
			closeFn()
		}
	}

	var deps relay.Dependencies

	if cfg.SiriURL != "" {
		siriClient, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			BindIP:                       cfg.BindIP,
			AllowPlainHTTP:               cfg.AllowPlainHTTP,
			AllowedPlainHTTPHosts:        cfg.AllowedPlainHTTPHosts,
			AllowCrossHostHTTPSRedirects: false,
			DialTimeout:                  defaultDialTimeout,
			TLSHandshakeTimeout:          defaultTLSHandshakeTimeout,
			ResponseHeaderTimeout:        defaultHeaderTimeout,
			IdleConnTimeout:              defaultIdleConnTimeout,
		})
		if err != nil {
			cleanup()
			return relay.Dependencies{}, nil, fmt.Errorf("create siri upstream client: %w", err)
		}
		closers = append(closers, siriClient.CloseIdleConnections)

		switch cfg.SiriMode {
		case relay.SiriModeJSONGet:
			tr, trErr := siri.NewJSONGetTransportWithConfig(siri.JSONGetConfig{
				Client:           siriClient,
				BaseURL:          cfg.SiriURL,
				APIKey:           cfg.SiriKey,
				DetailLevelParam: cfg.SiriDetailLevelParam,
			})
			if trErr != nil {
				cleanup()
				return relay.Dependencies{}, nil, fmt.Errorf("create siri json_get transport: %w", trErr)
			}
			deps.SiriTransport = tr
		case relay.SiriModeSOAP:
			tr, trErr := siri.NewSOAPTransport(siriClient, cfg.SiriURL, cfg.SiriKey, cfg.SiriSOAPAction)
			if trErr != nil {
				cleanup()
				return relay.Dependencies{}, nil, fmt.Errorf("create siri soap transport: %w", trErr)
			}
			deps.SiriTransport = tr
		}
	}

	if cfg.AlertsURL != "" {
		alertsClient, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			BindIP:                       cfg.BindIP,
			AllowPlainHTTP:               cfg.AllowPlainHTTP,
			AllowedPlainHTTPHosts:        cfg.AllowedPlainHTTPHosts,
			AllowCrossHostHTTPSRedirects: false,
			DialTimeout:                  defaultDialTimeout,
			TLSHandshakeTimeout:          defaultTLSHandshakeTimeout,
			ResponseHeaderTimeout:        defaultHeaderTimeout,
			IdleConnTimeout:              defaultIdleConnTimeout,
		})
		if err != nil {
			cleanup()
			return relay.Dependencies{}, nil, fmt.Errorf("create alerts upstream client: %w", err)
		}
		closers = append(closers, alertsClient.CloseIdleConnections)

		fetcher, fetchErr := alerts.NewFetcher(alertsClient, cfg.AlertsURL, cfg.AlertsAuthHeaderName, cfg.AlertsAuthHeaderValue)
		if fetchErr != nil {
			cleanup()
			return relay.Dependencies{}, nil, fmt.Errorf("create alerts fetcher: %w", fetchErr)
		}
		deps.AlertsFetcher = fetcher
	}

	if cfg.GTFSPrimaryURL != "" {
		gtfsClient, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			BindIP:                       cfg.BindIP,
			AllowPlainHTTP:               false,
			AllowCrossHostHTTPSRedirects: true,
			DialTimeout:                  defaultDialTimeout,
			TLSHandshakeTimeout:          defaultTLSHandshakeTimeout,
			ResponseHeaderTimeout:        defaultGTFSHeaderTimeout,
			IdleConnTimeout:              defaultIdleConnTimeout,
		})
		if err != nil {
			cleanup()
			return relay.Dependencies{}, nil, fmt.Errorf("create gtfs upstream client: %w", err)
		}
		closers = append(closers, gtfsClient.CloseIdleConnections)

		fetcher, fetchErr := gtfs.NewFetcher(gtfsClient, cfg.GTFSPrimaryURL, cfg.GTFSFallbackURL, gtfs.DefaultFallbackFailureThreshold)
		if fetchErr != nil {
			cleanup()
			return relay.Dependencies{}, nil, fmt.Errorf("create gtfs fetcher: %w", fetchErr)
		}
		deps.GTFSFetcher = fetcher
	}

	if cfg.WatchdogHeartbeatURL != "" {
		watchdogClient, err := netbind.NewUpstreamClient(netbind.UpstreamConfig{
			BindIP:                       cfg.BindIP,
			AllowPlainHTTP:               false,
			AllowCrossHostHTTPSRedirects: false,
			DialTimeout:                  defaultDialTimeout,
			TLSHandshakeTimeout:          defaultTLSHandshakeTimeout,
			ResponseHeaderTimeout:        defaultWatchdogHTTPTimeout,
			IdleConnTimeout:              defaultIdleConnTimeout,
		})
		if err != nil {
			cleanup()
			return relay.Dependencies{}, nil, fmt.Errorf("create watchdog client: %w", err)
		}
		closers = append(closers, watchdogClient.CloseIdleConnections)
		deps.WatchdogClient = watchdogClient
	}

	switch cfg.SinkMode {
	case relay.SinkModeHTTPS:
		downstreamClient, err := netbind.NewDownstreamClient(downstreamClientConfig(cfg))
		if err != nil {
			cleanup()
			return relay.Dependencies{}, nil, fmt.Errorf("create downstream client: %w", err)
		}
		closers = append(closers, downstreamClient.CloseIdleConnections)

		httpsSink, sinkErr := sink.NewHTTPSSink(downstreamClient, cfg.IngestBaseURL, cfg.IngestBearerToken)
		if sinkErr != nil {
			cleanup()
			return relay.Dependencies{}, nil, fmt.Errorf("create https sink: %w", sinkErr)
		}
		deps.Sink = httpsSink
	case relay.SinkModeDiscard:
		deps.Sink = sink.NewDiscardSink()
	case relay.SinkModeDir:
		dirSink, sinkErr := sink.NewDirSink(cfg.SinkDir, cfg.SinkMaxFiles)
		if sinkErr != nil {
			cleanup()
			return relay.Dependencies{}, nil, fmt.Errorf("create dir sink: %w", sinkErr)
		}
		deps.Sink = dirSink
	}

	return deps, cleanup, nil
}

func downstreamClientConfig(cfg relay.Config) netbind.DownstreamConfig {
	// Keep TLSHandshakeTimeout bounded by SiriPushTimeout so stalled handshakes
	// fail within the SIRI push window, while allowing up to 60s post-EOF for
	// streamed gtfs_static uploads; per-feed push contexts still cap siri (25s),
	// rail (15s), and alerts (30s).
	return netbind.DownstreamConfig{
		BindIP:                cfg.BindIP,
		DialTimeout:           defaultDialTimeout,
		TLSHandshakeTimeout:   cfg.SiriPushTimeout,
		ResponseHeaderTimeout: max(cfg.SiriPushTimeout, defaultDownstreamHeaderTimeout),
	}
}
