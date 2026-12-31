# Spike #1: Israel MOT Gate-0 Legal Checklist, Day-21 Tracker & Audit Report

> **Public-Repo Hygiene Notice:** This tracked report template uses placeholders ONLY (`<RELAY_PUBLIC_IP>`, `<RELAY_BIND_IP>`, `<MOT_SIRI_HOST_PORT>`, `<MOT_SIRI_JSON_URL>`, `<MOT_SIRI_SOAP_URL>`, `<MOT_SIRI_KEY>`, `<MOT_ALERTS_URL>`). Never commit real OCI IPs, hostnames, or MOT credentials to tracked files. Store real operational values exclusively in gitignored `.local/ops-config.md`.

**Spec Reference:** `docs/specs/tech-stack.md` (§2.7.1, §4.1, §4.2, §5 Spike #1)
**Relay Module & CLI:** `services/relay` (`catcher-relay` & `spike1-probe`)
**MOT Contact:** `ptsupport@mot.gov.il`
**Whitelisted Dedicated Relay IPv4:** `<RELAY_PUBLIC_IP>` *(dedicated secondary Reserved Public IPv4 on OCI `il-jerusalem-1` `A1.Flex`, bound via `<RELAY_BIND_IP>` — never the host's primary IPv4)*

---

## 1. Onboarding & Day-21 Gate-0 Tracker

| Field | Value / Status |
| :--- | :--- |
| **Onboarding Email Sent Date** | `<SUBMISSION_DATE>` |
| **Day-21 Gate-0 Deadline** | `<SUBMISSION_DATE + 21d>` |
| **Submitted Dedicated IPv4** | `<RELAY_PUBLIC_IP>` |
| **MOT Approval Status** | `[ ] Pending` / `[ ] Approved` / `[ ] Blocked / Escalated` |
| **`SIRI-SM` Provisioned Endpoint & Protocol** | `<MOT_SIRI_URL>` (`[ ] HTTPS` / `[ ] HTTP-only`) |
| **`GTFS-RT Service Alerts` Provisioned Endpoint** | `<MOT_ALERTS_URL>` (`[ ] HTTPS` / `[ ] HTTP-only`) |
| **Standby Static Israeli IP Pre-Whitelisting Answer** | `[ ] Allowed` / `[ ] Denied` / `[ ] Pending` — Notes: `<STANDBY_IP_NOTES>` |
| **Hard Gate-0 Sign-Off Status** | `[ ] Signed Off (v1 Israel live milestones unlocked)` / `[ ] Not Met` |

### Hard Day-21 Escalation Rule

- **Trigger:** If MOT credential approval is still pending on **`<SUBMISSION_DATE + 21d>`**, or if the signed MOT agreement blocks persisting derived aggregate arrival-time quantiles or fusing MOT live positions with crowdsourced rider GPS pings:
  - `[ ]` **Option A — NGO Sponsorship Escalation:** Escalate onboarding via Hasadna or another civic transit NGO sponsor.
  - `[ ]` **Option B — Open GTFS-RT Region Pack Pivot:** Pivot initial live pilot validation to an open GTFS-RT Region Pack while retaining Catcher's Israel Region Pack architecture cleanly behind `live_feed_status`.
  - *(Non-blocking dev fallback during wait: test `catcher-engine` ingestion/fusion against synthetic MOT SIRI-SM JSON fixtures generated via `spike1-probe synth-siri` from public static GTFS; use `openbus-mot-archive` replays only if Hasadna confirms non-SA status in writing.)*

---

## 2. Signed Agreement Legal Checklist (`טופס קבלת מידע בזמן אמת SIRI SM`)

Review the official `טופס קבלת מידע בזמן אמת SIRI SM` agreement and ICD SM documentation received from `ptsupport@mot.gov.il` before ingesting live MOT data into `catcher-engine` or PostgreSQL:

| Clause / Requirement | Pass | Fail | Escalate | Clause Citation & Notes |
| :--- | :---: | :---: | :---: | :--- |
| **(a) Derived Aggregate Quantiles Persistence:** Agreement permits persisting derived aggregate arrival-time quantiles (`p10`/`p20` earliness, `p50`/`p80`/`p90`/`p95` lateness) in Catcher's app-only backend for v1, with **zero public raw-feed redistribution** | `[ ]` | `[ ]` | `[ ]` | `<CLAUSE_REF_AND_NOTES>` |
| **(b) Crowdsourced GPS Fusion:** Agreement permits fusing MOT live `SIRI-SM` positions with anonymized crowdsourced rider GPS pings (`k >= 2` corroboration, plus gated `k = 1` delayed rollup) | `[ ]` | `[ ]` | `[ ]` | `<CLAUSE_REF_AND_NOTES>` |
| **(c) Mandatory MOT Attribution & No-Endorsement:** Exact required Ministry of Transport attribution and no-endorsement disclaimer text is captured for the app UI and documentation (covering English, Arabic, and Hebrew where officially published/applicable) | `[ ]` | `[ ]` | `[ ]` | `<ATTRIBUTION_TEXT_AND_PLACEMENT>` |
| **(d) Legal Escalation Trigger:** If **any** clause in (a), (b), or (c) is ambiguous or restrictive, halt live MOT ingestion and escalate to formal legal review before signing or enabling `catcher-relay` against production MOT endpoints | `[ ]` | `[ ]` | `[ ]` | `<ESCALATION_DECISION>` |

**Legal Checklist Reviewer & Date:** `<MAINTAINER_NAME>` — `<REVIEW_DATE>`

---

## 3. Gate-0 Exit Deliverable #1 — Wire & Transport Security Audit

### Audit Command

```bash
spike1-probe wire-audit \
  --bind-ip=<RELAY_BIND_IP> \
  --json-url=<MOT_SIRI_JSON_URL> \
  --key=<MOT_SIRI_KEY> \
  --soap-url=<MOT_SIRI_SOAP_URL> \
  --https-probe-url=<MOT_HTTPS_PROBE_URL> \
  --allow-plain-http \
  --allowed-plain-http-host=<MOT_SIRI_HOST_PORT> \
  --output=markdown
```

*(Omit `--allow-plain-http` / `--allowed-plain-http-host` if MOT provides HTTPS endpoints; pass `--soap-action` / `--requestor-ref` if required by `:8081`.)*

### 3.1 Protocol, Compression & Payload Metrics

| Metric | JSON GET (`/2.8/json`, `Key`, `StopVisitDetailLevel=normal`) | SOAP (`:8081/Siri/SiriServices`, `AllActiveTripsFilter`) |
| :--- | :--- | :--- |
| **Attempted / Supported** | `JSONGetOK`: `<true/false>` | `SOAPAttempted`: `<true/false>` / `SOAPAllActiveTripsSupported`: `<true/false>` |
| **HTTP Status Code** | `<JSONStatusCode>` | `<SOAPStatusCode>` |
| **Latency (ms)** | `<JSONLatencyMs>` | `<SOAPLatencyMs>` |
| **`Content-Encoding` / `GzipSupported`** | `<ContentEncoding>` (`<true/false>`) | N/A (not emitted by `wire-audit` for SOAP) |
| **Compressed Wire Size (bytes, rush hour)** | `<CompressedBytes>` | `<SOAPCompressedBytes>` |
| **Uncompressed Size (bytes, rush hour)** | `<UncompressedBytes>` | `<SOAPUncompressedBytes>` |
| **Compression Ratio (`compressed / uncompressed`)** | `<CompressionRatio>` | N/A (not emitted by `wire-audit`; derive from `SOAPCompressedBytes / SOAPUncompressedBytes` if needed) |
| **Total `MonitoredStopVisit` Records (`TotalVisits`)** | `<TotalVisits>` | N/A (not emitted by `wire-audit` for SOAP) |
| **Locked Production `SiriTransport`** | `[ ] Primary (json_get)` | `[ ] Fallback / Primary (soap)` |

### 3.2 `FieldPresence` Audit (`AllActiveTripsFilter` Snapshot)

| Field (`FieldPresence`) | Observed Presence (%) | Expected Role / Verification Note |
| :--- | ---: | :--- |
| `VehicleLocation` (`VehicleLocationPct`) | `<XX.X>%` | Required for `live_siri` kinematic `shape_dist_traveled` crossing interpolation |
| `Bearing` (`BearingPct`) | `<XX.X>%` | Heading sanity check / UI vehicle orientation |
| `Velocity` (`VelocityPct`) | `<XX.X>%` | Speed sanity / jitter rejection |
| `DataFrameRef` (`DataFrameRefPct`) | `<XX.X>%` | `FramedVehicleJourneyRef.DataFrameRef` service-date join key |
| `DatedVehicleJourneyRef` (`DatedVehicleJourneyRefPct`) | `<XX.X>%` | `FramedVehicleJourneyRef.DatedVehicleJourneyRef` trip join key |
| `OriginAimedDepartureTime` (`OriginAimedDepartureTimePct`) | `<XX.X>%` | Trip disambiguation join key |
| `VehicleRef` (`VehicleRefPct`) | `<XX.X>%` | Vehicle identity tracking across 15s snapshots |
| `ExpectedArrivalTime` (`ExpectedArrivalTimePct`) | `<XX.X>%` | Confirm expected absence (`~0%`) in `AllActiveTripsFilter` |

### 3.3 Transport Security & Plain-HTTP Compensating Controls

| Endpoint | `HTTPSProbeAttempted` | `HTTPSProbeOK` | `HTTPSProbeStatusCode` | `HTTPSProbeLatencyMs` | Decision |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **MOT `SIRI-SM`** | `<true/false>` | `<true/false>` | `<StatusCode>` | `<LatencyMs>` | `[ ] HTTPS` / `[ ] Plain-HTTP w/ Compensating Controls` |
| **MOT `GTFS-RT Service Alerts`** | `<true/false>` | `<true/false>` | `<StatusCode>` | `<LatencyMs>` | `[ ] HTTPS` / `[ ] Plain-HTTP w/ Compensating Controls` |

**Plain-HTTP Compensating-Controls Sign-Off** *(required if either MOT feed exposes no TLS endpoint)*:
- `[ ]` **IP-Bound Credentials:** MOT `Key` / `RequestorRef` is bound exclusively to `<RELAY_PUBLIC_IP>` (dedicated secondary Reserved Public IPv4 via `LocalAddr=<RELAY_BIND_IP>`).
- `[ ]` **Strict Outbound Egress Firewall (`egress-firewall.nft`):** `deploy/relay/egress-firewall.nft.example` applied and verified via `catcher-relay-egress-nft.service`, restricting plain-HTTP `:8081` egress strictly to `<MOT_SIRI_DEST_IP>` (blocking `:80` and all other plain-HTTP destinations by default; add explicit IP/port rules only if MOT requires `:80` or plain-HTTP `GTFS-RT Service Alerts`).
- `[ ]` **Locked Secret File Permissions (`0600 root:root`):** `/etc/catcher-relay/secrets.env` owned `0600` (loaded via `systemd` `EnvironmentFile=` per `deploy/relay/catcher-relay.service` & `deploy/relay/secrets.env.example`).
- `[ ]` **Zero Query-String Logging:** Verified `netbind.SafeError` / `netbind.RedactURL` scrubs `Key=` and auth tokens from all logs, metrics, and error messages.
- `[ ]` **Credential Rotation Runbook Verified:** Team reviewed and signed off on `deploy/relay/runbooks.md` §3 (`ptsupport@mot.gov.il` credential rotation runbook).

### 3.4 `>30s` Drop-Oldest Outage Guard Verification

| Check | Result | Details |
| :--- | :---: | :--- |
| `spike1-probe wire-audit` `DropOldestVerified` | `[ ] PASS` / `[ ] FAIL` | `DropOldestReplaced=<true/false>`, `DropOldestStaleRejected=<true/false>` |
| 2-Minute Simulated Hetzner Outage Drill (`--sink=https`) | `[ ] PASS` / `[ ] FAIL` | Verified per `deploy/relay/runbooks.md` §1 (`MemoryMax=384M` / `GOMEMLIMIT=256MiB`, stale `>30s` SIRI snapshots dropped, immediate recovery on sink restore) |

---

## 4. Gate-0 Exit Deliverable #2 — Locked Per-Mode `live_feed_status` Capability Matrix, Static GTFS Reliability & v1 Acceptance Sign-Off

### Audit Commands

```bash
# 1. Per-mode AllActiveTripsFilter coverage audit against static GTFS
spike1-probe coverage-audit \
  --bind-ip=<RELAY_BIND_IP> \
  --json-url=<MOT_SIRI_JSON_URL> \
  --key=<MOT_SIRI_KEY> \
  --gtfs-zip=<GTFS_ZIP_PATH> \
  --allow-plain-http \
  --allowed-plain-http-host=<MOT_SIRI_HOST_PORT> \
  --output=markdown

# 2. Staggered ~70-station Israel Railways StopMonitoring probe (<= 1.2 req/s)
spike1-probe rail-probe \
  --bind-ip=<RELAY_BIND_IP> \
  --mode=json \
  --url=<MOT_SIRI_JSON_URL> \
  --key=<MOT_SIRI_KEY> \
  --gtfs-zip=<GTFS_ZIP_PATH> \
  --window=90s \
  --passes=3 \
  --allow-plain-http \
  --allowed-plain-http-host=<MOT_SIRI_HOST_PORT> \
  --output=markdown

# 3. Streamed static GTFS reliability & Mobility Database fallback check
spike1-probe gtfs-audit \
  --bind-ip=<RELAY_BIND_IP> \
  --primary-url=<MOT_GTFS_PRIMARY_URL> \
  --fallback-url=<MOBILITY_DB_FALLBACK_URL> \
  --attempts=3 \
  --output=markdown
```

### 4.1 Per-Mode `live_feed_status` Capability Matrix

Allowed values for `live_feed_status`: `live_siri` | `stop_monitoring_poll` | `schedule_only_crowdsourced`.

| Mode (`mode`) | `TotalRoutes` | `MatchedRoutes` | `TotalVisits` | `VisitsWithGPS` | `VisitsWithExpectedArrival` | Locked `live_feed_status` | Notes |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- | :--- |
| **Scheduled Buses** (`buses`) | `<N>` | `<N>` | `<N>` | `<N>` | `<N>` | `<live_siri / ...>` | `<NOTES>` |
| **Metronit** (`metronit`) | `<N>` | `<N>` | `<N>` | `<N>` | `<N>` | `<live_siri / ...>` | `<NOTES>` |
| **Tel Aviv Light Rail (Dankal)** (`dankal`) | `<N>` | `<N>` | `<N>` | `<N>` | `<N>` | `<live_siri / schedule_only_crowdsourced>` | `<NOTES>` |
| **Jerusalem Light Rail (Cfir)** (`cfir`) | `<N>` | `<N>` | `<N>` | `<N>` | `<N>` | `<schedule_only_crowdsourced>` | `<NOTES>` |
| **Israel Railways** (`israel_railways`) | `<N>` | `<N>` | `<N>` | `<N>` | `<N>` | `<stop_monitoring_poll / schedule_only_crowdsourced>` | `<NOTES>` |

**Verification for Every `schedule_only_crowdsourced` Mode:**
- `[ ]` **Buses (`if schedule_only`):** Elevated conservative transfer-buffer floor, `k >= 2` crowdsourcing, explicit `"schedule-only / no official live feed"` UI caveat, and **zero false stale-feed watchdog alarms**.
- `[ ]` **Metronit (`if schedule_only`):** Elevated conservative transfer-buffer floor, `k >= 2` crowdsourcing, explicit `"schedule-only / no official live feed"` UI caveat, and **zero false stale-feed watchdog alarms**.
- `[ ]` **Tel Aviv Light Rail (Dankal):** Elevated conservative transfer-buffer floor, `k >= 2` crowdsourcing, explicit `"schedule-only / no official live feed"` UI caveat, and **zero false stale-feed watchdog alarms** *(check `N/A` only if `live_siri` locked above)*.
- `[ ]` **Jerusalem Light Rail (Cfir):** Elevated conservative transfer-buffer floor, `k >= 2` crowdsourcing, explicit `"schedule-only / no official live feed"` UI caveat, and **zero false stale-feed watchdog alarms**.
- `[ ]` **Israel Railways (`if schedule_only`):** Elevated conservative transfer-buffer floor, `k >= 2` crowdsourcing, explicit `"schedule-only / no official live feed"` UI caveat, and **zero false stale-feed watchdog alarms** *(check `N/A` only if `stop_monitoring_poll` promoted to v1 below)*.

### 4.2 Staggered ~70-Station Israel Railways `StopMonitoring` Metrics (`rail-probe --passes=3`)

| Metric | Observed Value | Gate / Budget Target |
| :--- | ---: | :--- |
| `StationsProbed` / `Passes` / `WindowSec` | `<N>` / `3` / `<90s>` | ~70 stations, 60–120s stagger |
| `EffectiveRatePerSec` | `<X.XXX> req/s` | Hard cap `<= 1.2 req/s` |
| `TotalRequests` / `SuccessCount` / `ErrorCount` | `<N>` / `<N>` / `<N>` | Zero HTTP 429 / rate-limit errors |
| `RateLimitCount` / `RateLimitViolations` | `<N>` / `<N>` | `0` / `0` |
| `TotalVisits` / `VisitsWithExpectedArrival` | `<N>` / `<N>` | — |
| `ExpectedArrivalCoveragePct` | `<XX.X>%` | Live `ExpectedArrivalTime` coverage |
| `ObservedVisitTransitions` | `<N>` | Multi-pass visit disappearances observed |
| `DisappearanceLagStats.Samples` | `<N>` | Sample size across passes 2..N |
| `DisappearanceLagStats.EarlyDisappearances` | `<N>` | Pre-arrival disappearances (`lag < 0`, e.g., early cancellations) |
| `DisappearanceLagStats.PassWindowSec` | `<XX.X>s` | Polling cadence / quantization window |
| `DisappearanceLagStats.MinSec` | `<XX.X>s` | Minimum disappearance lag |
| `DisappearanceLagStats.MedianSec` | `<XX.X>s` | Quantization decision input |
| `DisappearanceLagStats.P90Sec` | `<XX.X>s` | Quantization decision input |
| `TotalCompressedBytes` / `TotalUncompressedBytes` | `<N>` / `<N>` | — |
| `AvgBytesPerRequest` | `<N>` | — |
| `ProjectedMonthlyEgressGB` (`WithinEgressBudget`) | `<X.XXX> GB/mo` (`<true/false>`) | `< 2.0 GB/mo` |

**Israel Railways Promotion & Arrival-Inference Decision:**
- `[ ]` **Promote `RailStopMonitoringPoller` (`stop_monitoring_poll`) into v1** (`CATCHER_RELAY_ENABLE_RAIL_POLL=true` only after Gate-0 sign-off):
  - `[ ]` Use **quantization-widened visit-transition / ETA-disappearance arrival inference** for rail earliness & lateness quantiles (`DisappearanceLagStats` bounds acceptable).
  - `[ ]` Gate to **live-ETA-only** (disappearance intervals too coarse for earliness quantiles; use `StopMonitoring` `ExpectedArrivalTime` for live ETAs only).
- `[ ]` **Defer to `schedule_only_crowdsourced` for v1** (live rail ETAs unavailable or rate-limited; retain `CATCHER_RELAY_ENABLE_RAIL_POLL=false`).

### 4.3 Static GTFS Download Reliability (`gtfs-audit`)

| Attempt | HTTP `StatusCode` | `DurationMs` | Zip Size (`Bytes`) | `ETag` (`HasETag`) | `Last-Modified` (`HasLastModified`) | `SHA256` |
| :---: | :---: | ---: | ---: | :---: | :---: | :--- |
| `1` | `<200>` | `<ms>` | `<bytes>` | `<true/false>` | `<true/false>` | `<sha256>` |
| `2` | `<200>` | `<ms>` | `<bytes>` | `<true/false>` | `<true/false>` | `<sha256>` |
| `3` | `<200>` | `<ms>` | `<bytes>` | `<true/false>` | `<true/false>` | `<sha256>` |

| Check | Result | Details |
| :--- | :---: | :--- |
| **Conditional `304 Not Modified` Support** | `<true/false>` | `ConditionalCheckAttempted=<true/false>`, `ConditionalStatusCode=<304/...>` |
| **Mobility Database Fallback Reachability** | `<true/false>` | `FallbackAttempted=<true/false>`, `FallbackStatusCode=<200/...>`, `FallbackDurationMs=<ms>`, `FallbackBytes=<bytes>` *(production relay invokes fallback only after 3 consecutive primary failures)* |

#### Static GTFS `translations.txt` Schema & `ar` / `en` Coverage Spot-Check

Inspect `translations.txt` inside the downloaded `israel-public-transportation.zip` to lock `catcher-compiler` (Spike #2) and `il_mot_stops` search ETL (Spike #3) against the live MOT schema:

| Check | Observed Value | Notes |
| :--- | :--- | :--- |
| **`translations.txt` Presence & Schema Variant** | `[ ] Present` (`[ ] Standard table_name/field_name/record_id` / `[ ] Legacy trans_id/lang`) | Verify whether `trans_id` matches raw Hebrew field values (`stop_name`, `route_long_name`, `agency_name`, `trip_headsign`) or entity IDs |
| **Observed Language Tags & Casing** | `<e.g., AR / EN / HE or ar / en / he>` | Confirm case-normalization requirements in `catcher-compiler` |
| **Non-Empty `ar` Coverage (`stops` / `routes` / `agencies` / `trip_headsign`)** | `<XX%> / <XX%> / <XX%> / <XX%>` | Calibrates native Arabic display & `il_mot_stops` Arabic search recall |
| **Non-Empty `en` Coverage (`stops` / `routes` / `agencies` / `trip_headsign`)** | `<XX%> / <XX%> / <XX%> / <XX%>` | Calibrates English v1 display & fallback frequency |

### 4.4 Maintainer Sign-Off — v1 Israel Live-Coverage Acceptance Policy

Select **one** decision before locking v1 Israel live milestones:
- `[ ]` **Accept v1 bus + Metronit live bar with first-party rail/light-rail RT adapters as Priority #1 in v1.1** *(scheduled buses + Metronit on `live_siri`, plus `GTFS-RT Service Alerts`, plus `RailStopMonitoringPoller` if promoted above; unconfirmed rail/light-rail modes launch as `schedule_only_crowdsourced`)*.
- `[ ]` **Pull a first-party rail/light-rail RT adapter forward before v1 feature freeze** *(pause Israel v1 feature freeze until the selected operator adapter is implemented and verified)*.

- **Maintainer Sign-Off:** `<MAINTAINER_NAME>`
- **Date:** `<SIGN_OFF_DATE>`
- **Decision Rationale / Notes:** `<NOTES>`

---

## 5. Gate-0 Exit Deliverable #3 — `GTFS-RT Service Alerts` `informed_entity` Completeness Audit

### Audit Command

```bash
spike1-probe alerts-audit \
  --bind-ip=<RELAY_BIND_IP> \
  --alerts-url=<MOT_ALERTS_URL> \
  --auth-header-name=<ALERTS_AUTH_HEADER_NAME> \
  --auth-header-value=<ALERTS_AUTH_HEADER_VALUE> \
  --out-fixtures=hebrew_alerts_30.json \
  --max-fixtures=30 \
  --output=markdown
```

### 5.1 Completeness, Language Mix & LLM Cost Calibration

| Metric | Observed Value | Gate / Budget Target |
| :--- | ---: | :--- |
| `ContentEncoding` (`GzipSupported`) | `<encoding>` (`<true/false>`) | — |
| `CompressedBytes` / `UncompressedBytes` | `<N>` / `<N>` | — |
| `Summary.TotalAlerts` | `<N>` | — |
| `Summary.UniqueAlerts` | `<N>` | Deduplicated alerts (SHA-256 normalized text) |
| Missing `route_id` (`MissingRouteID` / `PctMissingRouteID`) | `<N>` (`<XX.X>%`) | Raw alerts missing `route_id` |
| Unique Missing `route_id` (`Summary.UniqueMissingRouteID`) | `<N>` | Deduplicated alerts driving LLM fallback parse volume |
| Missing `stop_id` (`MissingStopID` / `PctMissingStopID`) | `<N>` (`<XX.X>%`) | Raw alerts missing `stop_id` |
| Unique Missing `stop_id` (`Summary.UniqueMissingStopID`) | `<N>` | Deduplicated alerts missing stop-level selectors |
| Text-Only Alerts (`MissingBothRouteAndStop` / `PctTextOnly`) | `<N>` (`<XX.X>%`) | Alerts missing both `route_id` and `stop_id` |
| Canonical Language Mix (`LanguageCounts` — Hebrew `he`) | `<N>` (`<XX.X>%`) | Primary canonical text selected by `alerts-audit` (`he` prioritized first per MOT ICD) |
| Canonical Language Mix (`LanguageCounts` — Arabic `ar`) | `<N>` (`<XX.X>%`) | Arabic-only / Hebrew-absent alerts |
| Canonical Language Mix (`LanguageCounts` — English `en`) | `<N>` (`<XX.X>%`) | English-only / Hebrew-absent alerts |
| Canonical Language Mix (`LanguageCounts` — Other / Unknown) | `<N>` (`<XX.X>%`) | — |
| Non-Empty Optional `Translation` Blocks (`Summary.TranslationBlockCounts` — `ar` / `en`) | `<ar: N (XX.X%) / en: N (XX.X%)>` | Per-alert non-empty `ar`/`en` `Translation` blocks emitted alongside `he` (calibrates native display coverage; does not multiply LLM parse calls) |
| Empty-Only `Translation` Placeholders (`Summary.EmptyTranslationBlockCounts` — `ar` / `en`) | `<ar: N / en: N>` | Alerts carrying empty/whitespace-only `""` `ar`/`en` blocks per MOT ICD v2.1+ with no populated text for that language |
| `EstimatedDailyAlerts` | `<N>` | — |
| `EstimatedDailyLLMParseCalls` | `<N>` | Secondary safety cap `<= 500/day` |
| `EstimatedDailyTokens` | `<N>` | — |
| `EstimatedDailyCostUSD` (`WithinDailyBudget`) | `$<X.XXXX>/day` (`<true/false>`) | Hard circuit-breaker `<= $0.25/day` |

### 5.2 Spike #7 Fixture Export Confirmation

- `[ ]` **30 Sanitized Real Canonical Alerts Exported:** Confirmed `FixturesExported = 30` written to `hebrew_alerts_30.json` with PII scrubbed (stored outside tracked repo paths if raw external payloads require isolation, or sanitized per Spike #7 fixtures policy) for Gemini 3.5 Flash-Lite (`thinkingLevel: "MINIMAL"`) schema evaluation in Spike #7. *(Intentionally focused on canonical Hebrew MOT alerts—plus any Arabic-only alerts if present—because upstream MOT alerts mandate Hebrew and optional `ar`/`en` `Translation` blocks are preserved verbatim for display without duplicate LLM parsing or machine translation.)*
