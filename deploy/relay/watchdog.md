# Watchdog & Dead-Man's-Switch Guide

`catcher-relay` participates in a unified freshness model covering both the pre-Hetzner soak phase and steady-state Hetzner ingestion.

## Freshness Thresholds

Both the relay-side watchdog (`services/relay/internal/relay/watchdog.go`) and Hetzner `catcher-api`'s `/internal/watchdog` enforce the same per-feed thresholds:

| Feed | Enabled When | Stale Threshold |
| --- | --- | --- |
| `siri` (`siri_snapshot`) | `CATCHER_RELAY_SIRI_URL` is non-empty | `> 60s` since last successful push |
| `alerts` (`gtfs_rt_alerts`) | `CATCHER_RELAY_ALERTS_URL` is non-empty | `> 20m` since last successful push (anchored to startup until first success) |
| `gtfs` (`gtfs_static`) | `CATCHER_RELAY_GTFS_PRIMARY_URL` is non-empty | `> 30h` since last successful `200` upload or `304` freshness ping (anchored to startup until first success) |

## Pre-Hetzner Phase (Relay Dead-Man's Switch)

1. Provision a free dead-man's-switch check (for example, Healthchecks.io) configured with a **1 hour period + 30 minute grace** (absorbing transient MOT blips, restarts, and planned Hetzner resizes while alerting on sustained outages).
2. Set `CATCHER_RELAY_WATCHDOG_HEARTBEAT_URL=<WATCHDOG_HEARTBEAT_URL>` in `/etc/catcher-relay/secrets.env` (`0600 root:root`). The relay evaluates staleness and sends heartbeats every `CATCHER_RELAY_WATCHDOG_INTERVAL` (default `15m`, first check after one interval; keep well below the Healthchecks.io period).
3. Heartbeat gating behavior:
   - Before the first successful SIRI push, `SiriStale` is `true`, so heartbeats are **withheld** from startup until the first SIRI push succeeds.
   - Whenever **any** enabled feed is stale (ping sent only when `!SiriStale && !AlertsStale && !GTFSStale`), `catcher-relay` withholds the heartbeat and emits a structured `slog.Warn` log (`"watchdog heartbeat withheld due to stale feeds"`) with `stale_feeds` naming the affected feed(s).
   - Heartbeat pings use HTTPS `GET` (no plain HTTP, no cross-host redirects), bind to `<RELAY_BIND_IP>`, and redact the secret path component (logging host only) on errors.

### Optional Local `/healthz`

Setting `CATCHER_RELAY_HEALTHZ_ADDR=127.0.0.1:9091` (loopback-only; `127.0.0.1:<port>` or `[::1]:<port>`) exposes `GET /healthz`:

- Returns `200 OK` when all enabled feeds are fresh, or `503 Service Unavailable` when any enabled feed is stale.
- JSON body includes `started_at`, `last_siri_ok`, `last_alerts_ok`, `last_gtfs_ok`, `siri_lag_sec`, `siri_stale`, `alerts_stale`, `gtfs_stale`, `dropped_replaced_siri`, `dropped_stale_siri`, and `consecutive_gtfs_failures`.

## Post-Hetzner Phase (`/internal/watchdog`)

- Hetzner `catcher-api`'s `/internal/watchdog` tracks the latest `X-Catcher-Fetched-At` header received per feed (`SIRI >60s`, `GTFS-RT alerts >20m`, `Static GTFS >30h`).
- On upstream HTTP `304 Not Modified`, `catcher-relay` sends an empty `POST /internal/ingest/gtfs_static` with `X-Catcher-Not-Modified: true` so `/internal/watchdog` advances `gtfs_static` freshness without re-downloading or swapping the archive.
- Keep `CATCHER_RELAY_WATCHDOG_HEARTBEAT_URL` configured alongside Hetzner-side alerting so both relay-host failures and Hetzner ingest outages trigger distinct signals.

## Relationship to Existing Shared-Host Monitoring

These feed watchdogs complement (and do not replace) the already-active shared-host safeguards on `A1.Flex`:

- **`desk-util-check` (`>=80%` root disk):** `catcher-relay` runs with zero disk buffering (`ProtectSystem=strict`, `PrivateTmp=true`); `desk-util-check` watches co-hosted services and journald growth.
- **`$1/mo` OCI Budget Alert:** Catches accidental PAYG drift, such as leftover failover `E2.1.Micro` boot volumes or unexpected egress charges.
