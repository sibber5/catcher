# Relay → Hetzner Ingest Contract

This document pins the downstream HTTPS ingest contract between `catcher-relay` (`il-jerusalem-1`) and the Hetzner Caddy + `catcher-api` stack so backend handlers match 1:1.

## Transport & Access Control

- **Protocol:** HTTPS with **TLS 1.3 minimum** (`tls.VersionTLS13` enforced in `services/relay/internal/netbind/transport.go`). HTTP/2 is attempted automatically when negotiated.
- **Redirects:** Strictly disabled on the downstream client; any `3xx` response fails the push (`ErrRedirectBlocked`) so bearer credentials are never forwarded.
- **Compression:** `http.Transport.DisableCompression` is `true`; payloads are explicitly gzip-compressed only where specified below.
- **Source binding:** All outbound requests bind to `<RELAY_BIND_IP>` and egress via `<RELAY_PUBLIC_IP>`.
- **Caddy allowlist:** Restrict `/internal/ingest/*` to `<RELAY_PUBLIC_IP>` and TLS 1.3:

```caddyfile
<INGEST_DOMAIN> {
    tls {
        protocols tls1.3
    }

    @relay_ingest {
        path /internal/ingest/*
        remote_ip <RELAY_PUBLIC_IP>
    }
    handle @relay_ingest {
        reverse_proxy <CATCHER_API_UPSTREAM>
    }
    handle /internal/ingest/* {
        respond 403
    }
}
```

## Endpoints

| Endpoint | Trigger | Body | Size Bounds (in / wire) |
| --- | --- | --- | --- |
| `POST /internal/ingest/siri_snapshot` | Every `CATCHER_RELAY_SIRI_INTERVAL` (default `15s`, floor `15s`) | Gzipped SIRI-SM active trips payload | `64 MiB` / `16 MiB` |
| `POST /internal/ingest/rail_stop_monitoring` | Optional (`CATCHER_RELAY_ENABLE_RAIL_POLL=true`, `<= 1.2 req/s`) | Gzipped SIRI StopMonitoring response for one station | `16 MiB` / `4 MiB` |
| `POST /internal/ingest/gtfs_rt_alerts` | Every `CATCHER_RELAY_ALERTS_INTERVAL` (default `5m`) | Gzipped GTFS-RT Service Alerts protobuf | `16 MiB` / `4 MiB` |
| `POST /internal/ingest/gtfs_static` | Every `CATCHER_RELAY_GTFS_INTERVAL` (default `24h`) | Streamed `israel-public-transportation.zip` on `200`, or empty body on `304` | Unbuffered stream / `0` bytes on `304` |

## Request Headers

| Header | Required On | Value & Semantics |
| --- | --- | --- |
| `Authorization` | All endpoints | `Bearer <RELAY_INGEST_TOKEN>` (verify in constant time in `catcher-api`). |
| `X-Catcher-Region` | All endpoints | Region ID from `CATCHER_RELAY_REGION_ID` (default `il`). |
| `X-Catcher-Fetched-At` | All endpoints | `RFC3339Nano` UTC timestamp marking when the upstream fetch began (`siri_snapshot`, `rail_stop_monitoring`, `gtfs_rt_alerts`), or response-header receipt falling back to cycle start if unset (`gtfs_static`). Used by `/internal/watchdog`. |
| `Content-Type` | All modified/non-empty uploads | `application/json` (`json_get` mode) or `text/xml` (`soap` mode) on `siri_snapshot` and `rail_stop_monitoring` (or upstream value when set); `application/x-protobuf` on `gtfs_rt_alerts` (default when upstream omits it); `application/zip` on modified `gtfs_static`. Omitted on `gtfs_static` `304` pings. |
| `Content-Encoding` | `siri_snapshot`, `rail_stop_monitoring`, `gtfs_rt_alerts` | `gzip` (passed through if upstream already gzip-encoded; otherwise gzip-compressed by `catcher-relay`). Omitted on `gtfs_static`. |
| `X-Catcher-SHA256` | `siri_snapshot`, `rail_stop_monitoring`, `gtfs_rt_alerts` | Lowercase hex SHA-256 of the bounded wire payload bytes. Sent via Go `http.Header.Set`, which canonicalizes the wire header name to `X-Catcher-Sha256` (HTTP header names are case-insensitive per RFC 9110). Intentionally omitted on unbuffered `gtfs_static` streams (hash is logged locally after streaming completes) and on `304` pings. |
| `X-Catcher-Stop-Code` | `rail_stop_monitoring` | Station stop code polled for this StopMonitoring request. |
| `X-Catcher-Not-Modified` | `gtfs_static` on HTTP `304` only | `true` with an empty body (`Content-Length: 0`). Instructs `catcher-api` to advance `/internal/watchdog`'s `gtfs_static` freshness timestamp without attempting to parse or swap an empty zip archive. |

## Response Semantics

- `2xx`: Accepted (`catcher-relay` drains up to `64 KiB` of the response body, closes it, and records feed freshness).
- Non-`2xx`: Rejected (`catcher-relay` drains up to `4 KiB`, logs status with bearer token redacted, and leaves feed freshness unchanged). Return `401` on invalid bearer token, `400` on malformed metadata/headers, and `413` on oversized payloads.
- For `gtfs_static` with `X-Catcher-Not-Modified: true`, return `2xx` after recording `X-Catcher-Fetched-At` without opening the body as a zip archive.
- **Post-EOF response-header timeout:** The shared downstream HTTP client sets `TLSHandshakeTimeout` to `CATCHER_RELAY_SIRI_PUSH_TIMEOUT` (default `25s`) and `ResponseHeaderTimeout` to `max(CATCHER_RELAY_SIRI_PUSH_TIMEOUT, 60s)`, giving `catcher-api` up to `60s` post-EOF to finalize a streamed `gtfs_static` archive while per-feed request contexts still cap `siri_snapshot` at `CATCHER_RELAY_SIRI_PUSH_TIMEOUT` (`25s`), `rail_stop_monitoring` at `15s`, `gtfs_rt_alerts` at `30s`, and `gtfs_static` end-to-end at `15m`.
