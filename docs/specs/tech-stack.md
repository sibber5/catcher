# Catcher — Finalized Technology Stack & Architecture Specification

**Date:** 2026-12-26  
**Status:** Finalized for Implementation Planning & Architecture Review  
**Source of Truth:** [catcher-design.md](catcher-design.md)  
**Target License:** MPL 2.0 (pragmatic dependency policy: higher real-world quality and lower total cost take priority over strict FOSS purity, subject to MPL 2.0 and free-distribution compatibility)  
**Target Scale & Budget:** Dozens of active users at launch → 2,000–5,000 active users at growth on Israel's full transit network (~35k stops, ~8k routes, ~16M `stop_times`); **~$50/month all-in ceiling** (excluding store fees, leveraging ~$10/month in Google AI Pro / Google Developer Program GCP & Gemini credits)

---

## 1. Executive Summary & Selected Stack

### 1.1 Architectural Constraints & Design Drivers
Every technology selection below is anchored to five concrete project drivers:
1. **Core Product Differentiator:** Probabilistic, two-sided transfer-buffer routing (`walking_time(user_speed) + predicted_delay(leg_N) + predicted_earliness(leg_N+1)` + user overrides) with `depart-at`/`arrive-by`, three multi-objective ranking profiles, confidence caveats, live mid-trip re-routing, and `k ≥ 2` crowdsourced vehicle fusion.
2. **AI-Agent-Driven Maintenance Profile:** Development and ongoing maintenance will rely heavily on **second-tier AI coding agents** (e.g., Neon/Helium-class models) with twin priorities of **fast iteration** and **high safety / low bug rates**. This favors strict compile-time guardrails, explicit schema contracts, small well-scoped services, and fast test loops—while treating third-party community package breadth as a low-weight criterion.
3. **Pragmatic Quality-First Geo Policy:** Commercial-grade Israel maps and Hebrew/English POI search take priority over FOSS purity, while remaining strictly inside the ~$50/month budget and preserving unrestricted offline/Saved-Trip storage. Weekly CI-driven ETL pipelines are explicitly acceptable to achieve commercial-grade open-data search at $0 API cost.
4. **Platform Phasing & BiDi Readiness:** Android-only v1 ships first with iOS parity in a later phase from a single mobile codebase, requiring native Hebrew/Arabic BiDi rendering from day one and full RTL UI readiness later.
5. **Israel MOT Network Realities:** MOT real-time SIRI-SM (`AllActiveTripsFilter`) and GTFS-RT Service Alerts require formal registration (`ptsupport@mot.gov.il`) with static Israeli IP whitelisting, and even static GTFS downloads (`gtfs.mot.gov.il`) periodically suffer foreign-IP WAF timeouts.

### 1.2 Selected End-to-End Stack

| Architectural Layer | Selected Technology | Rationale | Launch Cost (Dozens) | Growth Cost (2k–5k Users) |
| :--- | :--- | :--- | :---: | :---: |
| **1. Mobile Client** | **Flutter (Dart)** (`minSdk = 36` / Android 16, `targetSdk = 37` / Android 17) + **`mapbox_maps_flutter` (Mapbox Maps SDK v11)** + **`drift` (SQLite)** + **`flutter_foreground_task`** (+ thin native Kotlin Android Foreground Service + **Android 16 Live Updates `Notification.ProgressStyle`**) + **`firebase_messaging`** / **`flutter_local_notifications`** | Mature single-codebase Android-first → iOS parity, strong BiDi/RTL typography, GPU `GeoJsonSource`/`SymbolLayer` live markers, native lock-screen/status-bar transit Live Updates on 100% of supported devices, and reliable background GPS with zero pre-Android-16 legacy branches. | $0/mo *(+$25 one-time Play fee)* | $0/mo *(+$99/yr Apple fee deferred to iOS phase)* |
| **2. Transit Routing Engine** | **Custom Lightweight SoA RAPTOR / McRAPTOR** inside **`catcher-engine` (Rust)** | Only approach supporting dynamic per-leg `delay(N) + earliness(N+1) + walk_speed + overrides`, `arrive-by`/`depart-at`, and probabilistic confidence caveats in ~150–300 MB RAM without maintaining a deep C++ or LGPLv3 JVM fork. | $0 (on VPS) | $0 (on VPS) |
| **3a. Pedestrian Routing** | **Self-Hosted Valhalla** (MIT, Geofabrik Israel OSM ~117 MB PBF) | Native per-request `walking_speed` (0.5–25 km/h) and `step_penalty` (Jerusalem hills / future step-free mode), ~1.5–2 GB runtime RAM, $0 API fees, unrestricted transfer-footpath precomputation. | $0 (on VPS) | $0 (on VPS) |
| **3b. Maps & Israel Search** | **Mapbox Mobile SDK (`mapbox_maps_flutter`, v11)** + **Self-Hosted Meilisearch** (merging MOT Stops + Overture Maps Places + OSM + `data.gov.il` Israel streets/synonyms) + **HERE Search API** tail fallback | Commercial-grade Mapbox basemap ($0 up to 25k MAU) paired with $0 self-hosted commercial-quality Israeli POIs (Meta/MS/Foursquare via Overture + official Israeli streets/stops) and unrestricted Saved Trips storage, backed by debounced HERE auto-fallback (<3 local hits, 14-day TTL) within HERE's 30k/mo free cap. | **$0/mo** | **$0/mo** *(up to 25k MAU & 30k fallback req/mo)* |
| **4. Local-First Split** | **Server-side routing/fusion/predictions + On-device SQLite (`drift`) cache** | Avoids shipping ~150 MB daily GTFS zips to phones while keeping saved trips, learned walk speed, frequent-route detection, active itineraries, and proximity reminders local-first. | $0 | $0 |
| **5a. Backend Services & ETL** | **Hybrid: Rust (`catcher-engine`) + Go (`catcher-api` & `catcher-relay`)** via **gRPC / Protobuf (`engine.proto`) over internal Docker TCP (`catcher-engine:50051`)** *(zero FFI)* + ephemeral **Python/DuckDB** weekly ETL on GitHub Actions | Optimizes for second-tier AI-agent velocity and safety: Rust protects bug-prone 16M-row RAPTOR math & live fusion concurrency (~200 MB RAM) with zero DB dependencies, while Go (`chi` + `pgx`) enables fast iteration on REST APIs, Postgres, LLM queue, FCM push, and the Tel Aviv relay (~15 MB static ARM64 binaries). | $0 (on VPS) | $0 (on VPS) |
| **5b. Database & Live State** | **PostgreSQL + PostGIS** (weekly native range partitioning, 13-month / 395-day raw retention, schema owned exclusively by `catcher-api`) + **in-process Rust live state (`ArcSwap`/`RwLock`)** in `catcher-engine` | Covers GTFS staging, PostGIS corridor indexing, full-year Jewish holiday/school-cycle partitioned arrivals, hash-cached alerts, and push descriptors without TimescaleDB TSL restrictions or an external Redis/Valkey service in v1. | $0 (on VPS) | $0 (on VPS) |
| **6. Arrival-Distribution Modeling** | **v1: Zero-GPU Hierarchical Empirical Bayes + Empirical Quantiles** (`p10`/`p20` earliness, `p50`/`p80`/`p90`/`p95` lateness), bootstrapped from raw `openbus-mot-archive` S3 Brotli archives *(CPU LightGBM explicitly deferred post-v1)* | Models asymmetric earliness & lateness tails directly, shrinks gracefully on sparse routes, enforces `k=1` down-weighting + `min_samples_for_bucket`, and runs in <100 MB RAM on CPU with zero ML serving stack in v1. | $0 (in engine) | $0 (in engine) |
| **7a. Hosting & Israel Static IP** | **Hetzner Cloud EU (`CAX21` 8 GB at launch → in-place resize to `CAX31` 16 GB at >75% sustained RAM or ~1.5k–2k MAU)** + **GCP `me-west1` (Tel Aviv) `e2-micro` static-IP relay** | Predictable ARM64 compute (20 TB traffic), avoids Oracle Cloud `il-jerusalem-1` capacity shortages and 2026 2-OCPU/12 GB limits, and provides a whitelisteable Israeli static IP covered 100% by the $10/mo Google AI Pro GCP credit. | **~$15.60/mo** *(after $10 GCP credit)* | **~$29.40/mo** *(after $10 GCP credit)* |
| **7b. LLM Alert Parser & Push** | **Gemini 3.5 Flash-Lite (`gemini-3.5-flash-lite`, Free Tier primary + Paid Tier fallback on `429`)** behind a single-method Go `AlertParser` interface (hash-cached, public alerts only) + **FCM / APNs** | Public MOT alerts (zero PII) run at $0 on Free Tier normally, preserving the remaining ~$3/mo GCP credit buffer for the Tel Aviv VM while falling back cleanly to Paid Tier during sudden nationwide disruption spikes; FCM & APNs have $0 per-message fees. | $0/mo | $0/mo *(Free Tier + credit-backed 429 burst fallback)* |
| **ALL-IN MONTHLY TOTAL** | — | Comfortably below the **~$50/month ceiling** at launch and 2,000–5,000 active users (**~$19–$33/mo safety margin**). | **~$16.85/mo** *(incl. domain)* | **~$30.65/mo** *(`CAX31` 16 GB)* |

---

## 2. Layer-by-Layer Trade-Off Analysis

### 2.1 Mobile Client Architecture

| Criterion | **Flutter (Dart)** *(Selected)* | **Kotlin Multiplatform + Compose Multiplatform (KMP/CMP)** *(Runner-Up)* | **React Native (TypeScript)** | **Dual-Native (Kotlin + Swift)** |
| :--- | :--- | :--- | :--- | :--- |
| **Android-First → iOS Parity** | Single UI & logic codebase; mature iOS parity (Impeller renderer) without rewrite | 100% native Android v1; CMP for iOS is **Stable**, though iOS plugin ecosystem is younger | Single JS/TS codebase; requires managing native modules for GPS & maps on both OSes | 2× UI/feature effort; unsustainable for small OSS team |
| **Background GPS Reliability** | Reliable via `flutter_foreground_task` + thin native Kotlin Android Foreground Service (`foregroundServiceType="location"`) to avoid Dart isolate cold-start latency; iOS `UIBackgroundModes: location` | **Best on Android** (direct `FusedLocationProviderClient` / `LocationManager` + Foreground Service); expect/actual wrapper for iOS CoreLocation | Moderate; headless JS background execution (`expo-task-manager`) is more sensitive to OEM battery killers & bridge overhead | Best native fidelity on both platforms, at 2× implementation cost |
| **Interactive Map & Live Markers** | Official **`mapbox_maps_flutter`** (Mapbox Maps SDK v11, BSD-3 wrapper) with GPU `GeoJsonSource` + `SymbolLayer` for high-frequency live vehicle markers, Ambient Cache (~1 GB), and 750 tile-pack `TileStore`; mature `maplibre`/`maplibre_gl` fallback available | `maplibre-compose` is currently **Beta** on Android/iOS; official Mapbox Android/iOS SDKs require expect/actual bridging | Community `@rnmapbox/maps` / `@maplibre/maplibre-react-native` wrappers; high-frequency live marker updates cross the JS/JSI bridge | Direct Mapbox/MapLibre Native Android/iOS SDKs (maximum control) |
| **BiDi / Hebrew / Arabic & Future RTL** | First-class BiDi text rendering (HarfBuzz/ICU), `Directionality` / logical padding (`EdgeInsetsDirectional`), and Mapbox Native Hebrew/Arabic/English basemap labels | Strong Compose BiDi/RTL layout | Solid RTL (`I18nManager`), occasional dynamic-toggle quirks | Native OS BiDi/RTL support |
| **Embedded Local-First DB** | **`drift`** (MIT): compile-time checked SQLite, reactive `.watch()` streams, migrations, multi-isolate safe when properly configured | **Room KMP** (Apache 2.0) or **SQLDelight** (Apache 2.0) | `op-sqlite` / WatermelonDB (MIT) | Room (Android) + GRDB/SQLite (iOS) |
| **Push Notifications (FCM/APNs)** | Official `firebase_messaging` (BSD-3) + `flutter_local_notifications` (BSD-3) | Official Android Firebase SDK + KMP/Swift wrapper for iOS | `@react-native-firebase/messaging` (Apache 2.0) | Native SDKs |
| **Cost (Launch / Scale)** | $0 / $0 *(+$25 Play one-time; $99/yr Apple when iOS ships)* | $0 / $0 | $0 / $0 | $0 / $0 (higher engineering time) |
| **Licensing / MPL 2.0 Fit** | Flutter (BSD-3), `mapbox_maps_flutter` (BSD-3 wrapper + Mapbox ToS for tiles), `drift` (MIT), `flutter_foreground_task` (MIT) — **compatible** | Apache 2.0 — **compatible** | MIT — **compatible** | Permissive — **compatible** |

**Selected Architecture:** **Flutter** targeting **`minSdk = 36` (Android 16)** and **`targetSdk = 37` (Android 17)**, paired with **`mapbox_maps_flutter` (v11)**, **`drift`** for local-first SQLite storage, **`firebase_messaging`** + **`flutter_local_notifications`** for remote and local alerts, and a **thin native Kotlin Android Foreground Service** (`foregroundServiceType="location"`). Setting `minSdk = 36` guarantees **Android 16 Live Updates (`Notification.ProgressStyle` + `POST_PROMOTED_NOTIFICATIONS` + `setRequestPromotedOngoing(true)`)** on 100% of supported Android devices—pinning active multi-leg transit progress, transfer countdowns, and live ETA directly to the lock screen and status bar without pre-16 compatibility branches—while targeting API 37 enforces responsive Flutter layouts (`LayoutBuilder`/`MediaQuery`) and strict memory hygiene. Live fused vehicle markers must be rendered exclusively through a single `GeoJsonSource` + `SymbolLayer` (never `PointAnnotationManager` or Flutter widget overlays) to maintain 60 fps. For offline maps, rely on Mapbox's automatic **Ambient Cache (~1 GB)** during passive browsing and explicitly pre-cache **only the active trip's bounding corridor** in `TileStore`, deleting expired corridor regions via `removeRegion` on trip end so devices stay far below the 750 tile-pack cap.

**Runner-Up:** **KMP + Compose Multiplatform** — strongest alternative for Kotlin-first teams prioritizing zero-bridge Android v1 background services over Flutter's more mature cross-platform plugin and map SDK ecosystem.

---

### 2.2 Transit Routing Engine

Catcher's core differentiator is **probabilistic, two-sided transfer-buffer routing**:
```text
recommended_buffer = walking_time(stop_out → stop_in, user_conservative_speed)
                   + predicted_delay(leg_N_at_transfer, percentile_by_profile)
                   + predicted_earliness(leg_N+1_at_transfer, percentile_by_profile)
```
combined with user overrides (`± X min` or fixed `Y min`), both `depart-at` and `arrive-by`, three multi-objective ranking profiles (**Balanced**, **Fastest**, **High confidence**) outputting explicit confidence caveats, live mid-trip re-routing from arbitrary GPS, and real-time disruption injection across Israel's ~35k stops / ~8k routes / ~16M `stop_times`.

| Criterion | **Custom SoA RAPTOR / McRAPTOR in Rust** *(Selected)* | **Extending MOTIS v2 / Nigiri (C++)** *(Runner-Up)* | **Extending OpenTripPlanner 2 (Java)** |
| :--- | :--- | :--- | :--- |
| **Dynamic Per-Leg Delay + Earliness Buffers** | **Native first-class:** during each RAPTOR round, leg `N` arrival shifts by `q_late(leg_N)` and leg `N+1` boarding cut-off shifts earlier by `q_early(leg_N+1)` + Valhalla/scaled walk time + user override | **Not native:** `/api/v2/plan` only supports global `minTransferTime`, `transferTimeFactor`, and `additionalTransferTime`; requires maintaining a **deep C++23 fork of Nigiri's core RAPTOR loop** | **Not native:** static `boardSlack`/`alightSlack` + deterministic GTFS-RT shifts; requires deep Java fork |
| **Probabilistic Multi-Objective Ranking & Caveats** | **Native first-class:** stores per-leg quantiles, computes joint connection survival probability & missed-connection penalty, emits structured caveats (early risk, sparse data, stale live feed, negative override) | Requires custom post-processing AND core Pareto-dominance changes (otherwise safer/slower itineraries get pruned before ranking) | Same pruning limitation unless core Range-RAPTOR dominance rules are forked |
| **Arrive-By & Mid-Trip Re-Routing** | Forward RAPTOR (`depart-at`) + symmetric backward/range RAPTOR (`arrive-by`); <20 ms live re-routing from arbitrary GPS + active leg | Native `arriveBy` and intermodal support | Native `arriveBy` and GTFS-RT support |
| **Memory Footprint (Israel ~16M `stop_times`)** | **~150–300 MB RSS** (dense SoA `u32` vectors: 16M × 8B = 128 MB + route/trip tables + CSR footpaths + live/quantile overlays) | **~200–400 MB RSS** (C++ `cista++` memory-mapped data-oriented structs) | **4–16+ GB JVM heap** (`-Xmx`), crowding or breaking an 8–16 GB VPS |
| **Daily GTFS Reload Downtime** | **Zero-downtime atomic swap** (`ArcSwap<Timetable>` in <100 ms after background binary build) | Fast reload via Nigiri binary build; C++ fork complicates upgrades | Slow graph build (tens of minutes, high peak RAM) |
| **Ops & Engineering Complexity** | ~2,000–3,000 LOC self-contained, strongly typed Rust crate inside `catcher-engine`; zero foreign C++/JVM toolchain | Heavy C++23/CMake toolchain + upstream merge conflicts on every Nigiri release | Heavy JVM tuning + separate Java runtime |
| **Cost (Launch / Scale)** | $0 (inside `catcher-engine`) | $0 (on VPS) | Forces larger VPS (+$20–$40/mo RAM) |
| **Licensing / MPL 2.0 Fit** | Own code (**MPL 2.0**) | **MIT** (compatible) | **LGPLv3** (modifications must remain LGPLv3; compatible via MPL 2.0 §3.3 Secondary License) |

**Selected Architecture:** **Custom lightweight SoA RAPTOR / McRAPTOR in Rust** inside **`catcher-engine`**. Storing Israel's daily GTFS in cache-friendly flat primitive vectors (`u32` arrival/departure seconds, zero-cost newtype indices `StopIdx(u32)` / `RouteIdx(u32)`, CSR walking transfer table precomputed via Valhalla footpaths) keeps the full country in **~150–300 MB RAM**, eliminates garbage-collector pauses and data races at compile time, and ensures high-confidence itineraries are never prematurely pruned by deterministic Pareto dominance.

**Runner-Up:** **MOTIS v2 / Nigiri** (MIT, C++) — viable fallback if a routing spike ever reveals unexpected Israel GTFS complexity; would require running 2–3 parallel queries across inflated global transfer factors and re-ranking the union (trading some Pareto optimality for faster MVP delivery).

---

### 2.3 Maps, Geocoding & Pedestrian Routing

#### 2.3.1 Pedestrian Routing
| Criterion | **Self-Hosted Valhalla** *(Selected)* | **Google Routes API** | **Mapbox Directions API** | **OSRM** |
| :--- | :--- | :--- | :--- | :--- |
| **Custom Walking Speed Override** | **Native per-request `walking_speed` (0.5–25 km/h)** in `pedestrian` costing model (default 5.1 km/h) + **`step_penalty`** (valuable for hilly cities like Jerusalem and future step-free routing) | **No native parameter** (manual distance rescaling ignores slope/intersection weighting) | No direct speed override; distance scaling workaround | Baked into profile at build time (cannot vary per user request) |
| **Israel Footprint & RAM** | ~117 MB Geofabrik Israel+Palestine `.osm.pbf`; **~1.5–2.0 GB runtime RAM** (4–8 GB peak during offline/CI tile build) | SaaS (0 GB VPS RAM) | SaaS (0 GB VPS RAM) | ~1–2 GB RAM |
| **Cost (Launch / 2k–5k Users)** | **$0 / $0** (co-hosted on VPS) | 10k free/mo, then $5/1k → **$50–$200+/mo** | 100k free/mo, then $2/1k → $0–$20/mo | $0 / $0 |
| **Caching & ToS** | **MIT** (engine) + **ODbL** (OSM attribution only); unrestricted caching & transfer-matrix precomputation | Prohibits caching route geometries & bans display on non-Google maps | Bans display on non-Mapbox maps | BSD-2 + ODbL |

**Selected Architecture:** **Self-hosted Valhalla** (MIT). Build Israel routing tiles weekly on GitHub Actions (free 7 GB RAM runners) and sync the compact tile archive (~300–500 MB) to the Hetzner VPS to keep server peak RAM low.

#### 2.3.2 Interactive Maps & Israel Geocoding
> **Disqualified Contender — Google Maps Platform:** Effective March 2025, Google eliminated its legacy $200/month pooled free credit and replaced it with per-SKU monthly free caps (**10,000 free Maps SDK loads/mo** under the unified Essentials `Maps SDK` SKU, then $7/1k; **10,000 free Places Autocomplete**; only **5,000 free Pro Place Details/Text Search**, then **$17–$32/1k**). At 3,000 active users (20 map opens + 15 place searches/mo = 60k map loads + 45k Place Details), Google Maps Platform would cost **~$350/mo for Maps SDK + ~$680–$1,280/mo for Places = >$1,000/mo**—exceeding the $50/mo ceiling by >20×. Furthermore, Google Maps Platform ToS (§3.2.3) strictly prohibits displaying Google Places/Geocoding results on a non-Google map and prohibits caching beyond 30 days.

| Criterion | **Mapbox Mobile SDK + Self-Hosted Multi-Source Search (Meilisearch + Overture + OSM + MOT + `data.gov.il`) + HERE Fallback** *(Selected)* | **MapLibre + Protomaps PMTiles (R2/Worker) + Same Multi-Source Search** *(Runner-Up)* | **MapLibre + Protomaps + Self-Hosted Photon (OSM-Only)** | **All-in-One Mapbox (Maps + Mapbox Geocoding)** |
| :--- | :--- | :--- | :--- | :--- |
| **Map Display & Basemap Polish** | **Best commercial polish:** Official `mapbox_maps_flutter` (v11), rich built-in basemap POIs, crisp Hebrew/English/Arabic labels, GPU `GeoJsonSource` + `SymbolLayer`; legally displays custom/third-party GeoJSON markers on top | Very good open basemap (Israel PMTiles ~30–70 MB on Cloudflare R2 + Worker edge cache); native MapLibre RTL shaping & custom `name:he`/`name:en` style control | Same as Runner-Up | Same commercial polish as Selected |
| **Offline Map Caching** | **Ambient Cache (~1 GB auto-evicting)** for organic panning/signal dropouts + **`TileStore` up to 750 tile packs** (~3–5 full metro areas at street zoom, e.g., Gush Dan + Jerusalem + Haifa); **100% unlimited SQLite storage for Catcher's own trips/routes/stops** | **Unlimited** MapLibre SQLite offline tile downloads (no pack cap) | **Unlimited** | Same Mapbox v11 `TileStore` rules |
| **Israel Hebrew/English Search & POI Quality** | **Commercial-grade:** Weekly CI ETL merges **MOT GTFS Stops (~35k)** + **Overture Maps Places** (Meta + Microsoft + Foursquare commercial POIs) + **OSM** streets/house numbers + **`data.gov.il` official Israel streets & Hebrew aliases** into **Meilisearch** (typo-tolerant, `_geo` proximity ranking). **HERE Search API** (30k free/mo) catches the ~10–20% obscure tail | Identical commercial-grade search quality | Fair: OSM-only misses small/colloquial Israeli shops & clinics | Strong commercial POIs, zero ETL |
| **Saved Trips / Caching ToS** | **Clean for Saved Trips:** All results from the self-hosted Meilisearch index have **zero caching/storage restrictions**. Only raw HERE fallback responses follow HERE's 30-day cache rule (HERE explicitly allows combining with third-party data & displaying on any map) | **100% clean** (zero vendor map/tile terms) | **100% clean** | **High friction:** Mapbox Temporary Geocoding forbids saving coordinates; saving trips requires Permanent Geocoding ($5/1k, $0 free) |
| **VPS RAM & ETL Ops** | **~0.5–1.0 GB RAM** (Meilisearch is memory-mapped) + weekly DuckDB/Python ETL on GitHub Actions | Same (~0.5–1.0 GB RAM) + R2 Worker | **~3–4 GB RAM** (Java/OpenSearch) + weekly index build | 0 GB RAM, zero ETL |
| **Cost: Launch (Dozens)** | **$0/mo** (Mapbox 25k MAU free; Meilisearch on VPS; HERE 30k req/mo free) | **$0/mo** (Workers Free 100k req/day + R2 Free) | **$0/mo** | **$0–$5/mo** |
| **Cost: Growth (2k–5k Users)** | **$0/mo** (25k MAU free covers 5× growth target; local index absorbs 80–90% of queries so HERE stays inside 30k free/mo) | **$5/mo** (Cloudflare Workers Paid 10M req/mo; scales past 25k MAU without per-user fees) | **$5/mo** *(plus forces 16 GB VPS sooner)* | **$10–$35/mo** (Temp overage + Perm saves; avoid Search Box API ~$488/mo) |
| **Licensing / MPL 2.0 Fit** | `mapbox_maps_flutter` (BSD-3 wrapper + Mapbox ToS/attribution), Meilisearch (MIT), Overture Places (**CDLA Permissive 2.0 / Apache 2.0**), OSM (ODbL attribution), HERE ToS — **compatible** | 100% permissive/open map & search (BSD-2/3, MIT, CDLA 2.0, ODbL) | 100% open | Proprietary Mapbox SDK + restrictive geocoding ToS |

**Selected Architecture:** **Mapbox Mobile SDK (`mapbox_maps_flutter`, v11)** for commercial-quality map rendering ($0 up to 25k MAU) paired with a **self-hosted multi-source Meilisearch index** (merging Israel MOT GTFS stops, Overture Maps Places [Meta/Microsoft/Foursquare], OpenStreetMap streets/house numbers, and Israel `data.gov.il` official streets & Hebrew synonyms via weekly GitHub Actions DuckDB ETL) plus **HERE Search API** as a strict tail fallback. Query **Meilisearch first** on every `/v1/search` call; automatically invoke **HERE Search API** (debounced) when Meilisearch returns fewer than 3 high-confidence results (or if the user explicitly expands search), caching raw HERE responses with a strict **14-day TTL** (well within HERE's 30-day maximum). This delivers the highest combined visual and search quality in Israel at **$0/month** through 5,000+ active users while keeping Saved Trips 100% ToS-compliant.

**Runner-Up:** **MapLibre Native + Protomaps PMTiles on Cloudflare R2** ($0 launch / $5/mo at 5k users) paired with the exact same Meilisearch multi-source search stack—the cleanest migration path if Catcher ever approaches Mapbox's 25,000 MAU free limit or requires full-country street-level offline downloads beyond Mapbox's 750 tile-pack cap. Because search lives behind the backend Region Pack API (`/v1/search`), swapping map renderers requires zero backend changes.

---

### 2.4 Local-First vs. Server-Side Split

Israel's static GTFS is **~140–153 MB zipped (~850–970 MB unzipped, ~16M `stop_times`)** and refreshes daily, while live routing requires nationwide 15-second SIRI snapshots, `k ≥ 2` crowdsourced rider fusion, and server-side LLM-parsed disruption alerts. Shipping full nationwide routing graphs to phones daily is impractical on mobile bandwidth/battery and cannot perform multi-rider fusion.

| Responsibility | **On-Device (Local-First — Flutter + `drift` SQLite)** | **Lightweight Shared Server** |
| :--- | :--- | :--- |
| **User Personal State** | Saved trips (recurring & one-off), preferences (priority mode, buffer overrides, alert toggles), raw walking-speed observations + learned scalar speed, frequent-route candidate history (never leaves device) | Stores *only* anonymous push token + minimal opt-in saved-trip alert descriptor (`origin`, `dest`, `arrive-by`/`depart-at`, target window, buffer override, scalar walk speed) |
| **Active Trip Resilience** | Caches active itinerary, route polylines, Valhalla walking paths, stop metadata, Mapbox Ambient Cache (~1 GB auto-evicting) + `TileStore` active corridor packs (up to 750 packs), compact corridor schedule/quantile snapshot (~50–200 KB), and buffered anonymous `leg_session_id` pings during signal dropouts | Authoritative multi-leg RAPTOR routing, live mid-trip re-route computation, Valhalla pedestrian geometry, and compact snapshot generation |
| **Live Tracking & Alerts** | Local on-device approaching-vehicle & upcoming-stop proximity reminders (using cached stop coordinates + last fused ETA), offline staleness indicator | MOT SIRI-SM + GTFS-RT Service Alerts ingestion, `k ≥ 2` vehicle fusion, LLM alert text parsing, pre-trip push scheduler (FCM/APNs) |
| **Data Flow Size** | Tiny (~10–50 KB per route query/refresh; ~200 B per anonymous GPS ping) | Full Israel GTFS + Valhalla + Meilisearch + prediction tables resident on VPS |

---

### 2.5 Backend Runtime, Data Ingestion & Storage

#### 2.5.1 Backend Language & Runtime
To optimize simultaneously for **fast iteration**, **high compile-time/static safety**, and **second-tier AI coding agent maintainability**, Catcher splits the backend cleanly along its natural computational seam using **gRPC / Protobuf over internal Docker TCP (`catcher-engine:50051` on an internal-only Docker bridge network; `127.0.0.1:50051` in local dev; `<0.2 ms` IPC, zero FFI)**. Internal TCP is explicitly chosen over Unix domain sockets to avoid stale socket files on crash, Docker volume UID/permission mismatches, and non-standard Rust/Go UDS dialer boilerplate that trips up second-tier AI agents, while allowing seamless multi-host scaling later without code changes.

- **Lower-Level Hot Core (`catcher-engine`, Rust):** Owns the custom 16M-row SoA **RAPTOR / McRAPTOR** router, atomic `ArcSwap` reload of binary GTFS/quantile snapshots from `/data/snapshots`, **15-second SIRI JSON + active-trip GPS live vehicle fusion** (`k ≥ 2` corroboration, corridor snapping, kinematic anti-spoof), and **Empirical Bayes quantile evaluation**. Holds **zero PostgreSQL dependencies** and stays small (~3k–5k LOC), mostly synchronous array math behind 7 stable gRPC RPCs (`tonic`/`prost`), giving second-tier AI agents Rust's full compile-time safety (`StopIdx`/`RouteIdx` newtypes, exhaustive `match`, `Send`/`Sync` race immunity) without async web/ORM borrow-checker friction.
- **Main App, Interface & Israel Relay (`catcher-api` + `catcher-relay`, Go):** Owns the Flutter-facing REST/JSON API using **`chi`** (lightweight, idiomatic `http.Handler`-compatible router with clean route groups and middleware chains) and **`pgx`**, **exclusive PostgreSQL + PostGIS schema migrations**, binary snapshot compilation to `/data/snapshots`, Meilisearch + HERE fallback search proxy, saved-trip pre-trip push scheduler (`firebase-admin-go`), Jewish/Shabbat calendar (`hebcal/hebcal-go`), Gemini LLM alert-parsing queue, and the tiny ~15 MB static ARM64 binary running on the GCP Tel Aviv `e2-micro` relay. Enforced in CI via strict **`golangci-lint`** (`exhaustive`, `nilerr`, `errorlint`, `govet`) and **`go test -race`**.

| Criterion | **Hybrid: Rust (`catcher-engine`) + Go (`catcher-api` & `relay`) via Internal TCP gRPC** *(Selected)* | **Hybrid: Rust (`catcher-engine`) + Strict TypeScript (`catcher-api`)** *(Runner-Up)* | **Single-Language Monolith: C# / .NET** | **Single-Language Monolith: Pure Rust Workspace** |
| :--- | :--- | :--- | :--- | :--- |
| **Second-Tier AI Agent Iteration Speed** | **High:** Go's tiny syntax + 1–2s builds maximize API/product iteration while Rust stays isolated to a small, DB-free engine crate | **Highest on API/JSON glue:** Strict TS + Zod has top second-tier agent fluency & instant tests; Node/Bun adds a non-static runtime | **High:** 1 language, 1–3s compiles, high agent fluency, zero borrow-checker walls | **Medium:** slower compile loops; mid-tier agents occasionally stall on Axum/SQLx async lifetime errors |
| **Safety & Bug Resistance** | **High–Very High:** Rust guarantees zero data races, nulls, or index swaps in RAPTOR/fusion; Protobuf codegen prevents contract drift; Go guarded via `golangci-lint` (`exhaustive`) + `-race` | **Very High:** Rust protects math/concurrency; TS strict mode + discriminated unions + Zod + single-threaded event loop protect API | **High:** `<Nullable>enable</Nullable>` + `WarningsAsErrors` + `struct[]` RAPTOR; lacks Rust's compile-time race immunity | **Highest:** end-to-end compile-time safety everywhere, zero IPC boundary |
| **RAM Footprint (16M RAPTOR + API)** | **~250–350 MB total** (Rust engine ~200 MB + Go API ~50–100 MB) | **~300–450 MB total** (Rust ~200 MB + Node/Bun ~100–150 MB) | **~400–700 MB** (`struct[]` + `Span<T>`) | **~150–300 MB total** |
| **Deployment & Tel Aviv Relay Fit** | **Cleanest ops for a hybrid:** Both compile to tiny static ARM64 binaries (~15–20 MB); Go builds the `e2-micro` Tel Aviv relay natively | Rust static binary + Node/Bun container; Rust builds Tel Aviv relay | Single ~60–80 MB self-contained container (or NativeAOT relay) | Single ~20 MB static binary |
| **Boundary & DB Ownership** | Explicit 7-RPC `engine.proto` contract (`catcher-engine:50051`); **`catcher-api` exclusively owns Postgres migrations** and writes versioned binary snapshots to `/data/snapshots` for `catcher-engine` | Same clean local RPC contract & DB ownership split | Zero cross-service boundary | Zero cross-service boundary |
| **Licensing / MPL 2.0 Fit** | Rust (MIT/Apache 2.0) + Go (BSD-3) + Protobuf (BSD-3) — **compatible** | MIT / Apache 2.0 | MIT | MIT / Apache 2.0 |

**Runner-Up:** **Hybrid Rust (`catcher-engine`) + Strict TypeScript (`catcher-api`)** for teams preferring TypeScript's discriminated unions and Zod runtime schemas over Go's static-binary operational simplicity—or **Pure C# / .NET** if a single-language monolith is preferred.

#### 2.5.2 Database & Live State Store
| Option | Role & Fit | RAM / Disk Footprint | Licensing & MPL 2.0 Fit |
| :--- | :--- | :--- | :--- |
| **PostgreSQL + PostGIS (Weekly Native Range Partitioning)** *(Selected)* | GTFS staging/archive, PostGIS stop/corridor spatial indexing, weekly-partitioned arrival observations (**13-month / 395-day** rolling retention via `DROP TABLE` to preserve a full annual Jewish holiday & school-calendar cycle; indefinite aggregate retention), hash-cached LLM alerts, anonymous saved-trip push descriptors | **~1.5–3.0 GB RAM**, 35–75 GB disk | **PostgreSQL License** (permissive) + **PostGIS (GPLv2+)** — server-side DB accessed over wire protocol does **not** trigger GPL copyleft on Catcher's backend/app code |
| **In-Process Rust State (`ArcSwap` + `RwLock`)** *(Selected — No External Cache in v1)* | Live fused vehicle positions (~3k–6k active vehicles × ~250 B < 5 MB), rolling `leg_session_id` GPS ping windows (strictly ephemeral—never persisted to disk), active timetable snapshot, and in-memory quantile lookup table | Inside `catcher-engine` (~150–300 MB total) | Zero external container overhead or license risk *(do not deploy Valkey/Redis in v1; Valkey BSD-3 is reserved strictly for future multi-node horizontal scaling past 10k+ concurrent users)* |
| **PostgreSQL + PostGIS + TimescaleDB** *(Not Selected)* | Hypertables & columnar compression for arrival time-series | ~2.5–3.5 GB RAM | Apache 2.0 core is clean; **TSL (Community)** bans offering a competing DBaaS (unnecessary given native PostgreSQL weekly partitioning) |

---

### 2.6 Arrival-Distribution Prediction Modeling

| Approach | Earliness + Lateness Distribution Quality | Cold-Start & Sparse Routes | Online Updating & `k=1` Gating | Inference Latency & RAM (No GPU) | Ops & Complexity |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Hierarchical Empirical Bayes + Empirical Quantiles (v1) + Optional CPU LightGBM Residuals (Phase 2)** *(Selected)* | **Direct non-parametric quantiles** (`p10`/`p20` earliness; `p50`/`p80`/`p90`/`p95` lateness) per `(route, dir, stop_seq, time_bucket, day_type)` — no Gaussian symmetry assumption | **Superior:** hierarchical shrinkage (`stop → segment → route → mode/agency`) borrows strength automatically and exposes sample count $n_{\text{eff}}$ directly for UI "sparse data" caveats | **Native:** weighted quantile bins (`official/k≥2 = 1.0`, `k=1 = 0.2`, gated behind `min_samples_for_bucket`) with exponential recency decay | **O(1) lookup** inside RAPTOR; **<100 MB RAM**; **$0 GPU cost** | **Low** (v1 pure stats in Postgres/Rust; optional Phase 2 nightly CPU LightGBM) |
| **LightGBM Quantile Regression Only** *(Runner-Up)* | **Very good** for non-linear feature interactions (headway bunching, traffic propagation) | Needs EB priors to avoid overfitting low-frequency routes | Batch/warm-start; harder to toggle `k=1` cleanly per bucket | Nightly CPU train (~2–4 GB peak); pre-materialized lookup or ONNX/C-FFI | **Moderate** |
| **Deep Learning (LSTM / GNN)** | Marginal gain on structured transit tabular data | Poor on sparse routes | Hard (catastrophic forgetting) | Requires GPU hosting (**breaches $50/mo budget**) | **Very High** |

**Selected Architecture (v1):** Ship **exclusively** with **Hierarchical Empirical Bayes + bucketed empirical quantiles** (`p10`/`p20` earliness, `p50`/`p80`/`p90`/`p95` lateness, exponential recency decay), conditioned on Israel's regional calendar day-types (`Sun–Thu workday`, `Fri pre-Shabbat`, `Sat Shabbat`, `Erev Chag`, `Chag`, `Chol HaMoed`, `School break`) and bootstrapped offline via DuckDB from raw **`openbus-mot-archive`** S3 Brotli archives. When a vehicle is already active (`SIRI` or fused `k ≥ 2`), combine its current observed delay $d_{\text{now}}$ with the learned **stop-to-stop incremental travel-time residual distribution** rather than relying on static schedule delay alone. Do **not** deploy a Python/ML inference stack in v1; CPU-trained **Quantile Regression LightGBM** is explicitly deferred post-v1 and only evaluated after ≥3 months of live telemetry if residual accuracy gains justify a nightly offline training job.

---

### 2.7 Hosting, Deployment, LLM Parsing & Push Architecture

#### 2.7.1 Compute Hosting & Israeli IP Strategy
| Provider & Tier | Specs & Headroom | Israel MOT Static IP Fit | Cost: Launch (Dozens) | Cost: Growth (2k–5k Users) | Key Trade-Offs |
| :--- | :--- | :--- | :---: | :---: | :--- |
| **Hetzner Cloud EU (`CAX21` launch → `CAX31` scale-up) + GCP `me-west1` (Tel Aviv) `e2-micro` Relay** *(Selected)* | Launch: `CAX21` (4 ARM vCPU, **8 GB RAM**, 80 GB NVMe, 20 TB traffic). Scale-up trigger (**>75% sustained RAM or ~1.5k–2k MAU**): in-place resize to `CAX31` (8 ARM vCPU, **16 GB RAM**, 160 GB NVMe, 20 TB). Relay: GCP `e2-micro` (2 shared vCPU, 1 GB RAM, static Israeli IP) | **Solved cleanly:** GCP `me-west1` (Tel Aviv) provides a dedicated **static Israeli IPv4** for MOT SIRI whitelisting; fetches SIRI (15s), GTFS-RT Alerts (5m), and daily static GTFS and pushes compressed payloads to Hetzner over **HTTPS (TLS 1.3 via Caddy + dedicated bearer token + Tel Aviv IP allowlist)** (~50 ms RTT; zero WireGuard kernel ops) | **~$15.60/mo** (`CAX21` €10.99 + €0.50 IPv4 + ~20% backups; GCP `e2-micro` ~$7/mo **100% covered by $10/mo Google AI Pro credit → $0**) | **~$29.40/mo** (`CAX31` €21.49 + IPv4 + backups; GCP relay still **$0** via credit) | Instant predictable provisioning, Docker Compose + Caddy (auto-TLS), clean `.env`/secrets separation for community self-hosting |
| **Oracle Cloud Always Free (`il-jerusalem-1`) PAYG** *(Runner-Up)* | **2 OCPU / 12 GB RAM** (halved from 4 OCPU / 24 GB in 2026), 200 GB block, 10 TB egress | Native Israeli IP on a single server | **$0/mo** *(within Always Free caps; PAYG upgrade disables 7-day idle VM reclamation)* | **$0/mo** (≤2 OCPU/12 GB) or ~$15–$20/mo (4 OCPU/16 GB) | Chronic `il-jerusalem-1` "Out of host capacity" provisioning friction; tight 2-OCPU ceiling |
| **GCP-Only (`me-west1` Tel Aviv Compute Engine)** | `e2-standard-4` (4 vCPU, 16 GB RAM) | Native Israeli IP | **~$100–$120/mo** *(breaches $50 ceiling)* | **~$110–$130/mo** | Cost-prohibitive for 8–16 GB RAM 24/7 |
| **Fly.io / Managed PaaS** | 8–16 GB RAM VMs + Postgres volumes | No Israeli region (still needs external Israeli relay) | **~$60–$100/mo** *(breaches $50 ceiling)* | **~$100+/mo** | Expensive for stateful GIS workloads |

#### 2.7.2 Server-Side LLM Alert Parser & Push Delivery
- **LLM Alert Text Parsing:** Use **Gemini 3.5 Flash-Lite (`gemini-3.5-flash-lite`)** via the native **Gemini REST API (`generateContent` with `responseMimeType: "application/json"`, `responseSchema`, and minimal/zero thinking budget for deterministic extraction)** behind a single-method Go `AlertParser` interface (`ParseAlert(ctx, rawText) (StructuredDisruption, error)`), allowing self-hosters to plug in an OpenAI-compatible provider if desired. Because Catcher sends **only public official alert texts** (zero user PII) and **hash-deduplicates** (`SHA-256`) each unique alert once across all users, expected volume is ~50–150 unique alerts/day (~0.9–2.7M input + ~0.3–0.9M output tokens/month). Configure **Gemini AI Studio Free Tier as the primary key** ($0/mo, privacy-safe since alerts are public) with **automatic failover to a Paid Tier key on HTTP `429`** ($0.30/1M input, $2.50/1M output, billed against the remaining ~$3/mo of the $10/mo Google AI Pro GCP credit). This preserves the ~$3/mo GCP credit cushion for the Tel Aviv `e2-micro` VM during normal operation while guaranteeing uninterrupted parsing during sudden nationwide disruption spikes. (Exponential backoff + raw unparsed alert fallback remains built-in when keys are absent or exhausted.)
- **Push Notifications:** **Firebase Cloud Messaging (FCM)** HTTP v1 API via official `firebase-admin-go` for Android (and as the unified relay to **APNs** when iOS launches). Both FCM and APNs charge **$0 per message** with no volume fees. Store fees are non-monthly: **Google Play Console ($25 one-time)** at Android v1 launch; **Apple Developer Program ($99/year)** deferred until iOS launch.

---

## 3. End-to-End Architecture, Contracts & Budget Rollup

### 3.1 System Topology

```mermaid
flowchart LR
    subgraph IL["Israel Static-IP Relay (GCP me-west1, Tel Aviv) — $0 via Google AI Pro Credit"]
        Poller["catcher-relay (Go static binary)\n• MOT SIRI-SM (15s JSON AllActiveTripsFilter)\n• MOT GTFS-RT Service Alerts (5m)\n• MOT Static GTFS (daily)"]
    end

    subgraph EU["Primary Server (Hetzner Cloud EU — CAX21 8GB → CAX31 16GB)"]
        Caddy["Caddy Reverse Proxy\n(Auto-TLS / HTTP3)"]
        API["catcher-api (Go — Main App & Interface)\n• Flutter REST/JSON API (chi router)\n• Exclusive Postgres Migrations & Snapshot Builder\n• Search Proxy (Meilisearch + HERE)\n• Disruption & Jewish Calendar (hebcal-go)\n• LLM Alert Queue (Hash-Cached)\n• Pre-Trip Push Scheduler (FCM)"]
        Snap["Shared Volume\n(/data/snapshots)\nImmutable GTFS & Quantile Bins"]
        Engine["catcher-engine (Rust — Hot Core, Zero DB)\n• Custom SoA RAPTOR (~150–300 MB)\n• Live Fusion (k≥2 + leg_session_id)\n• EB + Quantile Evaluator\n• Atomic ArcSwap Snapshot Reload"]
        PG["PostgreSQL + PostGIS\n(Weekly Partitioned Arrivals, 13-mo Retention,\nGTFS, Cached Alerts, Push Descriptors)"]
        Val["Valhalla Pedestrian Engine\n(Israel OSM, ~1.5–2 GB RAM)"]
        Meili["Meilisearch Multi-Source Search\n(MOT Stops + Overture POIs + OSM\n+ data.gov.il Streets, ~0.5–1 GB RAM)"]
    end

    subgraph Edge["Edge / Managed Services"]
        MB["Mapbox Vector Tiles\n(25k MAU Free, $0/mo)"]
        HERE["HERE Search API Fallback\n(30k Free/mo, <3 Local Hits, 14d TTL)"]
        LLM["Gemini 3.5 Flash-Lite API\n(Free Primary + Paid 429 Fallback, Hash-Cached)"]
        FCM["FCM / APNs\n($0/msg Anonymous Push)"]
    end

    subgraph Device["Flutter Mobile App (Android v1: minSdk 36 / targetSdk 37 → iOS)"]
        UI["Mapbox v11 Map + Trip Planner\n+ Confidence Labels + BiDi/RTL"]
        Drift["Local-First SQLite (drift)\nSaved Trips, Walk Speed,\nFrequent-Route Detector, Active Cache"]
        FGS["Native Android Foreground Service\n(Adaptive GPS, leg_session_id,\nAndroid 16 Live Updates ProgressStyle)"]
    end

    Poller -->|"Compressed SIRI JSON, Alerts & GTFS\n(HTTPS TLS 1.3 + Bearer + IP Allowlist)"| Caddy
    API <-->|"gRPC / Protobuf over Internal Docker TCP\n(catcher-engine:50051, <0.2 ms)"| Engine
    API <--> PG
    API -->|"Atomic write"| Snap
    Snap -.->|"Read-only load\non ReloadSnapshot RPC"| Engine
    Engine <--> Val
    API <--> Val
    API <--> Meili
    API -.->|"Fallback (<3 hits\nor user expand)"| HERE
    API -->|"Unique Public Alert Text"| LLM
    API -->|"Opt-In Saved Trip Alerts"| FCM
    FCM --> Device
    Device <-->|"HTTPS API"| Caddy
    Caddy <--> API
    Device <-->|"Map Tiles\n(Ambient + TileStore)"| MB
    FGS --> Drift
    UI <--> Drift
```

### 3.2 Service Boundaries, Internal Contracts & CI Guardrails (Handoff Invariants)

Architects and implementation planners must preserve four structural invariants:
1. **Strict Internal TCP gRPC Boundary (Zero FFI, Zero UDS):** `catcher-api` (Go) and `catcher-engine` (Rust) communicate exclusively via a single versioned **`engine.proto`** gRPC/Protobuf contract over an **internal-only Docker Compose network (`catcher-engine:50051`; `127.0.0.1:50051` in local dev)**. Never use `cgo`/FFI or Unix domain sockets across containers. Keep the surface fixed to 7 coarse-grained RPCs: `Plan`, `Reroute`, `ListVehicles`, `IngestPings`, `IngestSiriSnapshot`, `ReloadSnapshot`, and `Health`.
2. **Single Database Owner & Snapshot Volume Handoff:** **`catcher-api` (Go)** exclusively owns PostgreSQL + PostGIS schema migrations, DDL, and all SQL access. After daily GTFS ingestion or periodic quantile aggregation, `catcher-api` atomically writes versioned binary snapshots (`gtfs_<date>.bin`, `quantiles_<ts>.bin`) to a shared Docker volume (`/data/snapshots`, mounted read-only into `catcher-engine`) and calls `ReloadSnapshot(path)` over gRPC. **`catcher-engine` (Rust) holds zero PostgreSQL drivers, pools, or credentials.**
3. **Ephemeral CI-Offloaded Heavy ETL:** Weekly Valhalla tile builds, weekly Meilisearch index builds (DuckDB merging Overture GeoParquet + OSM + MOT stops + `data.gov.il` streets), and one-time `openbus-mot-archive` S3 Brotli bootstrap extraction run as ephemeral **Python + DuckDB** jobs on GitHub Actions runners (7 GB RAM) and upload compact binary artifacts to the Hetzner VPS, preventing peak build memory spikes in production.
4. **Mandatory CI Guardrails for Second-Tier AI Agents:**
   - **Rust (`catcher-engine`):** `cargo clippy --all-targets -- -D warnings`, `cargo test`, zero-cost index newtypes (`StopIdx`, `RouteIdx`, `TripIdx`), and simple owned-type service boundaries (avoid gratuitous lifetimes/complex async traits).
   - **Go (`catcher-api`, `catcher-relay`):** `golangci-lint` with **`exhaustive`**, **`nilerr`**, **`errorlint`**, and **`govet`** enforced as CI failures, plus `go test -race ./...`.
   - **Contracts:** Automated CI check confirming generated Rust (`tonic`/`prost`), Go (`protoc-gen-go`), and OpenAPI/Dart DTOs match committed schemas with zero drift.
   - **Flutter:** `dart analyze --fatal-infos` + `flutter test`.

### 3.3 Israel Full-Dataset Server Sizing (RAM, CPU, Disk & Bandwidth)

| Component | RAM (Launch / Growth) | Disk | CPU Profile | Notes |
| :--- | :---: | :---: | :--- | :--- |
| **`catcher-engine` (Rust — 16M RAPTOR + Fusion)** | 0.15–0.30 GB | 1 GB | Low baseline; bursts on queries & 15s SIRI ingest | Zero-GC SoA flat vectors (128 MB `stop_times` + overlays) + in-process live vehicle map |
| **`catcher-api` (Go — API, Scheduler, LLM Queue)** | 0.05–0.15 GB | 1 GB | Low (I/O-bound REST, gRPC client, Postgres, FCM) | Exclusive Postgres migration owner; ~15 MB static ARM64 binary |
| **PostgreSQL + PostGIS** | 1.5–3.0 GB | 35–75 GB | Moderate (GTFS daily ETL + arrival partitions) | 13-month (395-day) raw arrival retention for full holiday cycle; aggregates kept indefinitely |
| **Valhalla (Israel OSM)** | 1.5–2.0 GB | 1–2 GB | Low–Moderate (first/last mile + footpath matrix) | Routing tiles built weekly on GitHub Actions |
| **Meilisearch (MOT + Overture + OSM + `data.gov.il`)** | 0.5–1.0 GB | 2–4 GB | Low (memory-mapped index, sub-10 ms autocomplete) | Merged index built weekly on GitHub Actions |
| **Caddy + OS + Page Cache** | 1.0–2.0 GB | 10 GB | Minimal | Headroom for atomic GTFS swap & zero-OOM safety |
| **TOTAL** | **~4.7–8.5 GB** | **~50–93 GB** | **4–8 ARM vCPUs** | Fits **`CAX21` (8 GB / 80 GB NVMe)** at launch & early growth (first ~6–9 months of arrivals); resize to **`CAX31` (16 GB / 160 GB NVMe)** at >75% RAM, >75% disk, or ~1.5k–2k MAU |

**Bandwidth Estimate at 5,000 Active Users:** ~5,000 users × ~3 MB/day API + live updates ≈ ~450 GB/month on Hetzner (**2.2% of Hetzner's 20 TB included traffic**). Map tiles are served directly from Mapbox's global CDN within the 25,000 MAU free tier.

### 3.4 Line-Item Monthly Cost Rollup vs. $50/Month Ceiling

| Line Item | Launch (Dozens of Users) | Growth (2,000–5,000 Active Users) | Notes |
| :--- | :---: | :---: | :--- |
| **Hetzner Cloud EU (Primary VPS)** | **~$12.50** (`CAX21` 8 GB €10.99) | **~$24.00** (`CAX31` 16 GB €21.49) | Hourly-billed, monthly capped; excl. VAT; resize in-place at >75% RAM or ~1.5k–2k MAU |
| **Hetzner IPv4 + Automated Backups (20%)** | **~$3.10** | **~$5.40** | €0.50 IPv4 + 20% snapshots |
| **GCP `me-west1` (Tel Aviv) `e2-micro` Relay** | **$0.00** *(~$7.00 covered by $10/mo Google AI Pro credit)* | **$0.00** *(~$7.00 covered by $10/mo credit)* | Dedicated static regional IPv4 for MOT SIRI whitelisting |
| **Mapbox Mobile Maps SDK (`mapbox_maps_flutter`)** | **$0.00** | **$0.00** | Free up to **25,000 MAU** ($4/1k MAU only above 25k) |
| **Multi-Source Search (`Meilisearch` + `HERE` Fallback)** | **$0.00** | **$0.00** | Local index runs on VPS; HERE 30k free/mo covers ~10–20% tail ($1/1k only above 30k) |
| **Gemini 3.5 Flash-Lite Alert Parser (Free + 429 Paid Fallback)** | **$0.00** *(Free Tier primary; $0 on normal traffic)* | **$0.00** *(Free Tier primary; bursts covered by remaining ~$3 GCP credit)* | Hash-cached; $0.30/1M in, $2.50/1M out on Paid burst only; preserves ~$3/mo GCP buffer for `e2-micro` |
| **Push Notifications (FCM / APNs)** | **$0.00** | **$0.00** | Free unlimited downstream messages |
| **Domain Name (`.app` / `.org`) + DNS** | **~$1.25** | **~$1.25** | ~$15/year amortized; Cloudflare free DNS |
| **TOTAL ALL-IN** | **~$16.85 / mo** | **~$30.65 / mo** | **$19.35/mo safety margin below $50 ceiling at 2k–5k users** |

*Non-monthly store fees (excluded from monthly hosting ceiling): Google Play Console **$25 one-time** (v1 launch); Apple Developer Program **$99/year** (deferred until iOS phase).*

---

## 4. Israel Feed Access & Licensing Verification

### 4.1 Israel MOT & OpenBus/Stride Access Verification

| Data Source | Verified Access Terms, Protocol & Rate Limits | Geo-Blocking / IP Rules | Unverified Items Requiring Direct Check |
| :--- | :--- | :--- | :--- |
| **MOT Static GTFS** (`gtfs.mot.gov.il/gtfsfiles/israel-public-transportation.zip`) | **Public, no API key required**, updated daily (~140–153 MB zip, ~35k stops, ~8k routes, ~16M `stop_times`). Free for app development with attribution to Ministry of Transport & Road Safety (no endorsement; "as is"). | **Occasional foreign-IP timeouts / WAF drops reported** from overseas cloud ranges. **`catcher-relay` (`me-west1` Tel Aviv) is the primary daily fetcher**; Mobility Database mirror is used automatically only after 3 consecutive fetch failures. | Exact daily refresh timestamp & occasional transitional pilot-schema cadence. |
| **MOT Real-Time SIRI** (`http://siri.motrealtime.co.il:8081/Siri/SiriServices`, `SIRI-SM` v2.8) | **Requires formal registration & signed agreement** (`טופס קבלת מידע בזמן אמת SIRI SM`) emailed to **`ptsupport@mot.gov.il`** with project details and **static IP address(es)** to obtain a `RequestorRef`. `SIRI-VM` is operator-to-MOT only; developers receive **`SIRI-SM`**, which exposes **`MonitoringRef=AllActiveTripsFilter`** + `StopMonitoringDetailLevel=normal` as a **JSON-only** fleet-wide snapshot refreshed every **15 seconds** (returns `VehicleLocation`, `Bearing`, `Velocity`, `FramedVehicleJourneyRef`, `OriginAimedDepartureTime`, `LineRef`, `OperatorRef`, `VehicleRef`, `MonitoredCall` — *without* arrival predictions; must omit `LineRef`, `PreviewInterval`, `StartTime`, and `MaximumStopVisits*` in snapshot mode; recommended poll interval `≥ 15s`). | **Confirmed risk:** Static source IP whitelisting is mandatory and MOT real-time servers routinely geo-block non-Israeli IPs (Hasadna OpenBus uses an Israeli proxy). Mitigated via GCP `me-west1` Tel Aviv static IP. | **Approval lead time** for an individual OSS maintainer; whether non-Israeli static IPs are accepted; exact response payload size at rush hour. |
| **MOT GTFS-RT Service Alerts** (Protobuf) | Standard GTFS-RT Service Alerts Protobuf refreshed roughly every **5 minutes**. Endpoint URL & credentials are **not public**—must be requested via **`ptsupport@mot.gov.il`** alongside SIRI-SM onboarding. | Likely subject to the same MOT real-time gateway / Israeli IP policy as SIRI-SM. | Confirm whether free-text Hebrew alert bodies include partial `informed_entity` tags or frequently omit `route_id`/`stop_id` (calibrating LLM parser volume). |
| **Hasadna OpenBus / Stride** (`openbus-mot-archive` S3 & `open-bus-stride-api.hasadna.org.il`) | **Primary bootstrap path:** Direct DuckDB ingestion from Hasadna's **public S3 raw archives (`openbus-mot-archive`)** storing raw MOT SIRI Brotli files (`siri/YYYY/MM/DD/HH/MM/SS.br`) and daily GTFS (`gtfs/YYYY/MM/DD/`). **Fallback only if S3 is unavailable:** REST API HTTP JSON streaming via `open-bus-stride-client` (up to 500k rows/req). | Globally accessible. | Confirm exact `openbus-mot-archive` bucket license/README notice and S3 accessibility for 3–6 month DuckDB bootstrap pulls. |
| **Israel Streets & Aliases** (`data.gov.il`) | Official *"רשימת רחובות ישראל"* / *"עם סינונימיים"* CSVs (Population & Immigration Authority / MAPI), updated weekly, free government open data. Coordinates in MAPI layers use **ITM (EPSG:2039)** → convert to WGS84 (EPSG:4326). | Globally accessible. | Exact match rate between `data.gov.il` street codes and OSM `name:en` tags. |

### 4.2 MPL 2.0 & API Terms Compatibility Matrix

| Component / Dataset | License / Terms | MPL 2.0 & Free Distribution Compatibility | Mandatory Compliance Obligations |
| :--- | :--- | :--- | :--- |
| **Catcher App & Backend** | **MPL 2.0** (file-level weak copyleft) | Baseline | Include `LICENSE` and file-level MPL headers; modified MPL files must remain MPL 2.0 on distribution. |
| **Flutter, `drift`, `flutter_foreground_task`, `firebase_messaging`, Valhalla, Meilisearch, Rust (`tonic`/`prost`), Go (`chi`, `pgx`, `firebase-admin-go`, `hebcal-go`), PostgreSQL** | MIT / BSD-3 / Apache 2.0 / PostgreSQL License | **Fully compatible** (one-way permissive into MPL 2.0) | Preserve upstream copyright & license notices in app Open Source Licenses screen and repo. |
| **Mapbox Mobile SDK (`mapbox_maps_flutter`, v11)** | Wrapper: **BSD-3**; Map tiles/APIs: **Mapbox ToS** | **Compatible under pragmatic OSS policy** | Keep Mapbox logo/attribution visible on map views; inject access token via build/env config (so self-hosters supply their own token); respect v11 `TileStore` 750 tile-pack cap & no tile extraction/redistribution; do not use Mapbox Temporary Geocoding. |
| **Overture Maps Places** (Meta / Microsoft / Foursquare) | **CDLA Permissive 2.0** & **Apache 2.0** | **Fully compatible** (no ODbL ShareAlike trap) | Include CDLA Permissive 2.0 / Apache 2.0 license notices in repo & app About screen; unrestricted internal indexing & Saved Trips storage. |
| **HERE Geocoding & Search API** *(Tail Fallback Only)* | **HERE Platform Terms** | **Compatible as server-side fallback** (explicitly permits layering with third-party data & displaying on any map) | Display HERE attribution when HERE fallback results are shown; enforce a **≤30-day TTL** on any cached raw HERE fallback response (never build a permanent database from HERE payloads). |
| **PostGIS** | **GPLv2+** | **Compatible (separate process)** | Accessed strictly over PostgreSQL network wire protocol; do not statically link PostGIS C code into Catcher binaries. |
| **OpenStreetMap Data** (via Valhalla & Meilisearch addresses) | **ODbL 1.0** | **Compatible as data layer** (never mix ODbL into code license) | Display visible **"© OpenStreetMap contributors"** attribution on map & About screen. |
| **Israel MOT GTFS / SIRI / Service Alerts & `data.gov.il` Streets** | State of Israel MOT / `data.gov.il` open-data terms + signed SIRI-SM agreement | **Compatible for free app** | Attribute **Ministry of Transport and Road Safety (משרד התחבורה והבטיחות בדרכים)** (plus Population Authority / MAPI for street dataset) with no-endorsement disclaimer; keep credentials in server secrets. |
| **Hasadna OpenBus / Stride** | Code: **MIT**; Processed Stride Data: **CC BY-SA 4.0**; Raw MOT S3 Archives (`openbus-mot-archive`): MOT origin | **Nuanced — Flagged** | 1. Credit **The Public Knowledge Workshop (הסדנא לידע ציבורי)** + MOT in app credits.<br>2. **Bootstrap from raw MOT S3 archives (`openbus-mot-archive`)** rather than CC BY-SA 4.0 processed Stride tables, and verify the bucket's exact license notice with Hasadna.<br>3. Keep bootstrap priors **strictly server-side** and decay/sunset them over 4–8 weeks as Catcher's own directly-ingested MOT SIRI + crowdsourced observations replace them. |
| **Google Maps Platform** *(Disqualified)* | Google Maps Platform ToS | **Conflict** (bans non-Google map display + >30-day caching + cost cliff) | Do not use. |

---

## 5. Key Risks, Open Verifications & Pre-Implementation Spikes

Ranked by blast radius—complete Spikes #1–#2 before finalizing the implementation plan, and Spikes #3–#7 before entering production feature builds for their respective subsystems:

1. **[P0 — Access Blocker] Israel MOT SIRI-SM & GTFS-RT Service Alerts Onboarding (`ptsupport@mot.gov.il`)**
   - **Risk:** Government approval can take days to weeks and requires a static IP address; foreign-IP policy and rush-hour payload sizing are only confirmed once credentialed.
   - **Spike Action:** Provision the **GCP `me-west1` (Tel Aviv) `e2-micro`** VM with a reserved static IPv4 (covered by the $10/mo Google AI Pro credit), submit the signed `SIRI SM` + GTFS-RT Service Alerts request to `ptsupport@mot.gov.il`, and measure actual 15-second rush-hour JSON payload size, latency, and throttling behavior alongside static GTFS download reliability.

2. **[P0 — Core Architecture Validation] Rust `catcher-engine` SoA RAPTOR + Go `catcher-api` gRPC Contract Spike**
   - **Risk:** Validating Israel's ~16M `stop_times` memory footprint, sub-20 ms query latency, zero-downtime `ArcSwap` reload from `/data/snapshots`, and clean `engine.proto` codegen between Rust (`tonic`) and Go (`google.golang.org/grpc`) early establishes the exact architectural template for AI-agent feature development.
   - **Spike Action (1–2 days):** Define the 7-RPC `engine.proto` (`Plan`, `Reroute`, `ListVehicles`, `IngestPings`, `IngestSiriSnapshot`, `ReloadSnapshot`, `Health`), compile a real daily `israel-public-transportation.zip` (~16M rows) into a binary snapshot in `/data/snapshots`, benchmark 1,000 random intercity/intracity `depart-at` and `arrive-by` queries with synthetic earliness/lateness quantiles from a Go caller over internal Docker TCP (`catcher-engine:50051`), and verify CI guardrails (`cargo clippy -D warnings`, `golangci-lint` with `exhaustive`, `go test -race`).

3. **[P1 — Search Quality Calibration] Multi-Source Israel Search ETL & Ranking Spike (Meilisearch + Overture + OSM + MOT + `data.gov.il` + HERE Fallback)**
   - **Risk:** Merging 4 heterogeneous datasets (MOT stops, Overture GeoParquet POIs, OSM house numbers, and ITM-projected `data.gov.il` Hebrew streets/synonyms) requires clean deduplication, Hebrew prefix (`ה-`/`ב-`/`ל-`) normalization, and smart fallback triggering so HERE stays comfortably inside its 30k free/mo cap.
   - **Spike Action (1–2 days):** Run a DuckDB ETL script extracting Israel Overture Places + OSM + MOT stops + `data.gov.il` streets into Meilisearch, test a 50-query mixed Hebrew/English/typo benchmark across Tel Aviv, Jerusalem, Haifa, Be'er Sheva, and smaller towns, and measure local top-3 hit rate vs. HERE fallback trigger rate.

4. **[P1 — Mobile Reliability] Flutter `mapbox_maps_flutter` (v11) + Android 16/17 Foreground GPS & Live Updates Spike**
   - **Risk:** Aggressive OEM battery managers (Samsung, Xiaomi, OnePlus) terminate background Dart isolates; Android 16 promoted Live Updates enforce strict validation criteria (no `RemoteViews`, no `setColorized`, channel importance `> IMPORTANCE_MIN`), and Android 17 (`targetSdk = 37`) enforces strict `MemoryLimiter` thresholds and lock-free `MessageQueue` plugin compatibility.
   - **Spike Action (1 day):** Verify Hebrew/Arabic/English basemap labels, 50+ live GeoJSON bus markers updating every 5s at 60 fps via `GeoJsonSource` + `SymbolLayer`, `TileStore` active-corridor download + `removeRegion` cleanup, `Notification.ProgressStyle` lock-screen/status-bar promotion (`canPostPromotedNotifications()`), and a 30-minute screen-off transit ride using the native Kotlin Foreground Service (`foregroundServiceType="location"`) writing to `drift` SQLite on a physical Android 16/17 device.

5. **[P1 — Cold-Start Data & Licensing] `openbus-mot-archive` S3 Brotli Bootstrap & Prior-Sunset Verification**
   - **Risk:** Verifying direct DuckDB access and bucket licensing on `openbus-mot-archive` prevents slow HTTP streaming bottlenecks and eliminates CC BY-SA 4.0 processed-Stride ShareAlike ambiguity.
   - **Spike Action:** Verify direct DuckDB ingestion of 1 day of raw Brotli snapshots from Hasadna's `openbus-mot-archive` S3 archive, confirm the bucket README/license notice with Hasadna, and implement explicit exponential decay so bootstrap priors sunset to 0 weight after 4–8 weeks of direct Catcher MOT SIRI observations.

6. **[P1 — Domain Data Quality] SIRI-to-GTFS Mode Matching & Earliness Ground-Truth Validation**
   - **Risk:** `AllActiveTripsFilter` returns `FramedVehicleJourneyRef`, `OriginAimedDepartureTime`, and `LineRef`—not raw GTFS `trip_id`s—and 15-second GPS snapshots can produce false "early arrival" readings from GPS jitter if stop-pass inference is uncalibrated.
   - **Spike Action:** Sample 1 week of `openbus-mot-archive` SIRI + GTFS data in DuckDB to measure match rates per Israeli mode/operator (urban & intercity buses, Israel Railways, light rail, Metronit) and calibrate stop-pass arrival/earliness detection accuracy before building the live fusion and learner pipelines.

7. **[P2 — LLM Alert Schema Accuracy] Hebrew Official Alert Parsing Evaluation**
   - **Risk:** Israeli transit alerts use colloquial Hebrew line ranges, holiday names, and partial street-closure descriptions that could hallucinate route/stop IDs if not strictly graph-validated.
   - **Spike Action:** Run 30 real Hebrew MOT GTFS-RT / operator alert texts through **Gemini 3.5 Flash-Lite** (`gemini-3.5-flash-lite`) with strict JSON Structured Outputs + minimal thinking budget + GTFS graph ID validation to verify precision/recall and confirm token cost per 1,000 alerts.

---

## 6. Sources

*All primary documentation and pricing/policy pages consulted and verified on **2026-12-26**.*

### Mobile Client & SDKs
- Flutter Framework & Licensing: https://flutter.dev/ & https://github.com/flutter/flutter/blob/master/LICENSE
- Drift (Reactive SQLite for Dart/Flutter, MIT): https://drift.simonbinder.eu/
- `flutter_foreground_task` (MIT), Android Foreground Service Types & Android 16 Live Updates (`Notification.ProgressStyle`): https://pub.dev/packages/flutter_foreground_task, https://developer.android.com/develop/background-work/services/fgs/service-types & https://developer.android.com/develop/ui/views/notifications/live-update
- Kotlin & Compose Multiplatform iOS Stability (Runner-Up): https://www.jetbrains.com/compose-multiplatform/ & https://kotlinlang.org/docs/multiplatform.html
- MapLibre Native & MapLibre Flutter / Compose (Runner-Up): https://maplibre.org/maplibre-native/ & https://pub.dev/packages/maplibre & https://maplibre.org/maplibre-compose/

### Transit & Pedestrian Routing
- Microsoft Research RAPTOR / McRAPTOR Paper (Delling et al.): https://www.microsoft.com/en-us/research/publication/round-based-public-transit-routing/
- MOTIS v2 & Nigiri Routing Core (MIT, Runner-Up): https://github.com/motis-project/motis & https://github.com/felixguendling/nigiri
- OpenTripPlanner 2 (LGPLv3, Range-RAPTOR): https://docs.opentripplanner.org/
- Valhalla Routing Engine (MIT, Pedestrian `walking_speed` & `step_penalty`): https://valhalla.github.io/valhalla/api/turn-by-turn/api-reference/#pedestrian-costing-options

### Maps, Tiles & Geocoding
- Mapbox Official Flutter SDK (`mapbox_maps_flutter`, BSD-3) & Maps SDK v11 Offline `TileStore` / Ambient Cache Docs: https://pub.dev/packages/mapbox_maps_flutter & https://docs.mapbox.com/android/maps/guides/offline/
- Mapbox Pricing & Service Terms (25k MAU Free, Attribution, Caching): https://www.mapbox.com/pricing & https://www.mapbox.com/legal/tos
- Overture Maps Foundation (Places Theme, GERS, CDLA Permissive 2.0): https://docs.overturemaps.org/ & https://cdla.dev/permissive-2-0/
- Meilisearch (MIT, Memory-Mapped Geo Search): https://www.meilisearch.com/docs
- HERE Geocoding & Search API Pricing (30k Free/mo) & Platform Terms (Third-Party Map Display, 30-Day Cache): https://www.here.com/get-started/pricing & https://legal.here.com/en-gb/terms
- Protomaps & PMTiles Specification (BSD-3, Runner-Up): https://docs.protomaps.com/
- Cloudflare R2 & Workers Pricing (Runner-Up): https://developers.cloudflare.com/r2/pricing/ & https://developers.cloudflare.com/workers/platform/pricing/
- Komoot Photon Geocoder (Apache 2.0): https://github.com/komoot/photon
- Google Maps Platform Pricing (Post-March 2025 Per-SKU Free Caps & Unified Maps SDK) & Terms of Service (§3.2.3): https://developers.google.com/maps/billing-and-pricing/pricing & https://cloud.google.com/maps-platform/terms
- Geofabrik Israel & Palestine OSM Extract (~117 MB PBF): https://download.geofabrik.de/asia/israel-and-palestine.html
- Israel Official Streets & Synonyms Open Dataset (`data.gov.il`): https://data.gov.il/

### Backend, Database, Calendar & Prediction
- Rust (`tonic` gRPC, `prost` Protobuf, `arc-swap`) & Cargo Licensing: https://www.rust-lang.org/ & https://github.com/hyperium/tonic
- Go (`chi`, `pgx`, `google.golang.org/grpc`, `golangci-lint` + `exhaustive`): https://go.dev/, https://github.com/go-chi/chi & https://golangci-lint.run/
- Firebase Admin SDK for Go (Official FCM HTTP v1): https://firebase.google.com/docs/admin/setup
- PostgreSQL License & Partitioning Docs: https://www.postgresql.org/about/licence/
- PostGIS Licensing (GPLv2+): https://postgis.net/documentation/faq/
- TimescaleDB Licensing (Apache 2.0 vs. TSL): https://docs.timescale.com/about/latest/timescaledb-editions/
- Valkey (BSD-3-Clause): https://valkey.io/
- Hebcal Go (`hebcal/hebcal-go`) Jewish Calendar Library: https://github.com/hebcal/hebcal-go
- LightGBM Quantile Regression Documentation: https://lightgbm.readthedocs.io/

### Hosting, LLM & Push Notifications
- Hetzner Cloud Pricing & ARM64 (`CAX21`/`CAX31`) Specs: https://www.hetzner.com/cloud/
- Oracle Cloud Always Free Compute Limits (`VM.Standard.A1.Flex` 2 OCPU / 12 GB RAM, Idle Reclamation): https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm
- Google Cloud Compute Engine & Cloud Run Pricing (`me-west1` Tel Aviv): https://cloud.google.com/run/pricing & https://cloud.google.com/compute/vm-instance-pricing
- Google AI Pro / Google Developer Program Monthly Cloud & Gemini Credits: https://developers.google.com/program/plans-and-pricing
- Gemini API Pricing & Rate Limits (Free vs. Paid Tier): https://ai.google.dev/gemini-api/docs/pricing & https://ai.google.dev/gemini-api/docs/rate-limits
- Firebase Cloud Messaging (FCM) Pricing & Android SDK License: https://firebase.google.com/pricing
- Apple Developer Program & APNs: https://developer.apple.com/programs/

### Israel MOT Feeds, OpenBus/Stride & Licensing
- Israel Ministry of Transport (MOT) Static GTFS Feed: https://gtfs.mot.gov.il/gtfsfiles/
- Israel MOT Public Transportation Developer Portal (SIRI-SM, `AllActiveTripsFilter`, GTFS-RT Service Alerts, `ptsupport@mot.gov.il`): https://www.gov.il/he/departments/general/gtfs_general_transit_feed_specifications
- Mobility Database (Israel MOT GTFS Catalog): https://mobilitydatabase.org/
- Hasadna OpenBus / Stride API Docs & Repositories (MIT Code / CC BY-SA 4.0 Processed Data / `openbus-mot-archive` S3): https://open-bus-stride-api.hasadna.org.il/docs & https://github.com/hasadna/open-bus-stride-api & https://github.com/hasadna/open-bus-siri-requester
- Mozilla Public License 2.0 (MPL 2.0) FAQ & Compatibility: https://www.mozilla.org/en-US/MPL/2.0/FAQ/
- OpenStreetMap ODbL 1.0 Legal FAQ: https://wiki.osmfoundation.org/wiki/Licence/Licence_and_Legal_FAQ
