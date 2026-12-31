# Catcher — Public Transit App Design Document

**Status:** Finalized design brief (ready for independent tech-stack research)  
**Date:** 2026-12-26  
**License / Intent:** Free & open source app (**MPL 2.0**; pragmatic on dependencies: higher quality and/or lower cost take priority over strict FOSS purity)  
**Target Platforms:** Android and iOS (**Android-only v1 ships first**; iOS follows in a later phase while maintaining cross-platform readiness at all times; FCM / Google Play Services are acceptable — F-Droid / de-Googled Android is *not* a goal)  
**Initial Language:** English at v1 launch (no automatic translation or transliteration — official `ar`/`en`/`he` translations from feeds display natively where published, and missing names/texts display in their native published language, requiring first-class BiDi rendering and Arabic/Hebrew font support from day one; full **Arabic and Hebrew** RTL UI localizations share equal top-tier priority post-v1)  
**First Target Region:** Israel (on a city- and country-agnostic core)  
**Target Scale & Budget:** Dozens of users at launch, scaling cleanly and cost-efficiently to thousands; **~$50/month all-in ceiling** at launch (ideally holding when scaling to thousands; free-tier hosting preferred where practical, e.g., Oracle Cloud / GCP free tiers, plus **~$10/month** in Google Cloud/Gemini API credits via the maintainer's Google AI Pro plan)  
**Tech Stack:** Intentionally deferred for dedicated deep research before implementation

---

## 1. Intent & Why

Most public transit apps plan multi-leg trips as if vehicles stick to their printed timetables. In real life, a trip breaks in *both* directions:

- **Your current bus runs late**, shrinking or erasing your transfer window.
- **Your next bus arrives early**, leaving the transfer stop before you get there even if your first bus was on time.

**Catcher** is a free, open-source, minimalist mobile transit app built around real-world arrival reliability. Instead of trusting scheduled transfer times, it learns over time when each line tends to run late *and* when it tends to run early, then plans your trip so you reach each transfer stop before the next vehicle is actually likely to arrive.

---

## 2. Core Principles

1. **Minimalism with great UI/UX.** Keep the feature set strictly focused on the requirements — no clutter or bloat — while making the app feel fluid, fast, and first-class on both iOS and Android.
2. **City- and country-agnostic core.** Scheduling, delay learning, crowdsourcing, routing, maps/geocoding, disruptions, and localization live behind clean region boundaries so adding a new city or country means adding a Region Pack rather than rewriting core logic.
3. **Local-first where practical.** Push as much work as reasonable onto the user's phone to keep the server lightweight/low-cost *and* keep the app reliable when mobile internet is spotty on public transit. Reserve the server for tasks that genuinely require shared aggregation (official feed ingestion, crowdsourced fusion across riders, aggregate delay/earliness learning, and push delivery).
4. **Honest uncertainty.** Never pretend a schedule is a guarantee. Every route clearly communicates how likely the user is to make the trip as planned and what could go wrong.
5. **Control with smart defaults.** Automate the hard math by default (transfer buffers, routing priority, live re-routing), while letting users override preferences simply when they want to.
6. **Always optimize.** Continuously look for the best route to the destination even when no disruption is reported — without wasting compute monitoring trips the user hasn't chosen to save.

---

## 3. Goals, Non-Goals & Conditional Future Scope

### Goals (Core App)
- Plan multi-leg trips across all transit types ("modes") provided by a region's feeds (in Israel v1: scheduled buses, Israel Railways, light rail, Metronit, and any other mode published in MOT GTFS/SIRI).
- Provide an **interactive map** (live vehicle positions, route polylines, stops, map-pin selection), place/address search (geocoding), and realistic pedestrian walking routes whose durations adapt to the user's **learned, conservative walking speed**.
- Predict both **delays** and **early arrivals** per line/trip/stop/time context and improve predictions over time.
- Compute smart transfer buffers automatically and let users override them (`recommended ± X min` or constant `Y min`).
- Fuse official transit feed live locations with automatic background crowdsourced locations collected during active trips.
- Let users choose their routing priority (at least **Balanced** as default, **Fastest**, **High confidence**) and always show a clear **confidence label** on every route.
- Support **saved trips** (both recurring frequent origin→destination routes and saved one-off future trips like "tomorrow at 08:30"), supporting both **arrive-by** and **depart-at** modes (defaulting to **`depart-now`** for ad-hoc searches and **`arrive-by`** for saved trips) and prompting the user to save repeated trips before spending resources proactively optimizing them.
- Warn about confirmed and likely future disruptions — including **plain-text disruption messages from official feeds with no structured target fields** via lightweight **server-side LLM parsing** (public alerts only, hash-cached once across all users).
- Continuously re-route mid-trip when real-world timing shifts.
- Send proactive reminders and alerts: pre-trip leave-time adjustments, upcoming disruptions on saved/monitored trips, approaching-vehicle reminders, and upcoming-stop reminders.
- Provide an **external handoff link** to certified regional ticketing apps without processing payments inside Catcher.
- Support seamless travel **within any city and across different cities** inside a country (cross-country routing is out of scope for v1).
- Stay **account-free in v1** (device-local storage + anonymous push tokens) while keeping clean abstractions so optional cloud accounts and cross-device sync can be added easily later.
- Launch on **Android first** (Android-only v1 ship, with **iOS built in a later phase** while preserving cross-platform readiness throughout) in **English**, storing and displaying published `ar`/`en`/`he` feed translations natively from day one and engineered cleanly so full **Arabic and Hebrew** RTL UI localizations share equal top-tier priority.

### Non-Goals (Out of Scope for v1 — *our calls*)
- Driving, taxi, ride-hailing, or scooter/bike-rental booking and turn-by-turn navigation.
- Social features (chat, public profiles, leaderboards, gamification).
- Unscheduled/informal transit types without reliable timetables or live feeds (e.g., *monit sherut* shared minibuses in Israel) until usable feeds exist.
- Full step-free / wheelchair-specific routing in v1 (standard OS accessibility — screen reader, dynamic type, contrast — *is* baseline in v1; step-free routing is flagged for a later phase).
- Estimated **transit fare calculation/display** in v1 (left to the external regional ticketing app handoff).
- A **public/open third-party API or dataset** exposing fused live positions or historical delay archives (v1 backend is **app-only**).
- The **lines page** and **line search** (searching or selecting specific lines to highlight their route, stops, and live vehicles on the map) and richer line-detail/live-stop-board browsing (secondary functionality deferred past v1).

### Conditional / Later Scope: Built-In Ticketing & Payments
Ticketing and fare payment would be welcome *only* if they are not overly burdensome legally or technically.

- **Reality check for Israel (and most regions):** Built-in transit ticketing is not lightweight. In Israel, certified third-party apps (such as HopOn/Rav-Pass, Moovit, Pango, and Cello) must obtain authorization from the National Authority for Public Transport (Ministry of Transport), integrate with the national clearing/validation infrastructure (e.g., QR validation, retrospective daily/monthly fare capping, discount-profile document verification), and comply with payment/PCI and financial regulations.
- **Decision for v1:** **Exclude built-in ticketing and payment processing from v1.** Instead, include an **external handoff link** to existing certified regional ticketing apps (per Region Pack configuration). Built-in ticketing can be re-evaluated in a future phase if certification/partnership overhead becomes worthwhile.

### Explicitly Deferred
- **Tech stack & platform architecture** (mobile framework, map/tile provider, geocoder, backend language, database, routing engine, ML tooling, hosting). To be researched separately before implementation.
- **Rollout geography & phasing** (e.g., single pilot metro vs. nationwide Israel on day one, and internal milestone sequencing). To be decided during implementation planning.

---

## 4. Core Features & Behavior

### 4.1 Interactive Map, Search & Walking Legs
- **Interactive map:** Display nearby stops, live fused vehicle markers, route polylines, transfer points, and the user's position during trip planning and active trips. Allow picking origins/destinations directly on the map.
  - **Live marker scope:** When **zoomed out with no trip selected**, show **no live vehicle markers** (only stops). Show live markers for planned, candidate, or active routes when a trip is selected. When zoomed in tightly, show nearby-line live markers within a bounded viewport/marker cap. *(Post-v1 / secondary feature: a Moovit-style **lines page** where users select specific lines to highlight their full route polyline, stops, and live vehicle locations on the map — with richer line details, timetables, and live stop boards left for even later.)*
- **Search / geocoding:** Support searching stops, addresses, and places/POIs across multilingual regional datasets (Arabic, Hebrew, and English in Israel from day one), surfacing published/matched native names cleanly. *(Line search is deferred past v1 alongside the lines page.)*
- **Walking segments & learned conservative walking speed:** Calculate realistic walking routes and durations for first-mile, last-mile, and inter-stop transfers (feeding directly into `walking_time` inside the transfer buffer calculation).
  - **On-device speed learning (user decision):** Learn the user's typical walking speed over time from walking legs/transfers observed during active trips (raw observations stay locally on the device for privacy; only a single scalar conservative walking-speed value may be included in the anonymous pre-trip push descriptor so server-side leave-time alerts match in-app estimates).
  - **Conservative bias:** Intentionally *underestimate* walking speed (e.g., favoring a slower percentile or applying a conservative safety factor) — it is always safer to assume the user walks a bit slower than to assume they will rush and miss a transfer.
  - **Cold-start:** Start with a conservative default walking speed until enough personal observations accumulate.
- **Spotty-internet resilience:** Cache active trip polylines, stop details, and recent map area context locally so the map and trip view stay responsive during signal dropouts.

### 4.2 Delay & Early-Arrival Prediction Engine
The app learns historical timing behavior across all supported transit modes and continuously refines predictions.

- **What it predicts:** Expected arrival-time *distribution* (not just a single average) for each vehicle at each stop — specifically capturing both **lateness** (tail delay risk) and **earliness** (risk of departing/passing before scheduled time).
- **Context signals:** Line/route, direction, stop/segment, vehicle/trip ID (when available), time of day, day of week (respecting regional workweeks), holiday/special-calendar status, active disruptions, and live progress of the current run.
- **Cold-start strategy:**
  - When no historical data exists for a line/time window, fall back gracefully to schedule + live feed updates + conservative default buffers, and clearly indicate lower confidence in the UI.
  - When public historical archives exist (e.g., **OpenBus / Stride** in Israel), ingest them to bootstrap predictions from day one.
- **Continuous learning:** Compare scheduled times, official real-time observations, and verified crowdsourced observations against actual arrivals to keep updating aggregate line/stop distributions as routes, traffic patterns, or schedules change.

### 4.3 Smart Transfer Buffer & Overrides
For every transfer between leg `N` and leg `N+1`, the app targets arriving at the transfer stop *earlier* than leg `N+1`'s scheduled arrival.

- **Default formula (conceptual):**
  ```text
  recommended_buffer = walking_time(stop_out → stop_in)
                     + predicted_delay(leg_N_at_transfer)
                     + predicted_earliness(leg_N+1_at_transfer)
  ```
  - *How* the percentiles/safety margins for `predicted_delay` and `predicted_earliness` are chosen (e.g., median vs. 80th/90th percentile) depends on the selected routing priority mode (§4.4).
  - Exact statistical formulation and clamp limits (minimum walking safety floor, maximum sensible cap) are left to the builder.
- **User override modes:**
  1. **Auto (default):** Use the app's recommended buffer.
  2. **Relative offset:** `recommended_buffer ± X minutes` (e.g., "+3 min" for extra peace of mind, or "-2 min" for aggressive commuters). Warn clearly if the resulting buffer drops below the physical minimum walking time (*our call*).
  3. **Fixed constant:** Always require at least `Y minutes` at transfers (ignoring the recommendation for buffer sizing, while still displaying the true confidence label reflecting actual risk).
- **Scope of override:** Global default preference, with optional quick per-trip/per-saved-route override (*our call*: keep UI minimal).

### 4.4 Route Optimization & Priority Modes
Even when there are no disruptions, the app searches for the most optimal route across all supported transit modes rather than simply returning the first scheduled match.

- **Configurable routing priority (working names):**
  - **Balanced *(default)*:** Weighs total expected travel time (accounting for missed-connection penalties), transfer reliability, walking burden, and number of transfers.
  - **Prioritize fastest route:** Favors earliest expected arrival time; allows tighter transfers as long as they remain physically feasible and clearly labeled with their risk.
  - **Prioritize high confidence:** Favors routes with high probability of completing every transfer cleanly (and fewer fragile transfers), even if total travel time is somewhat longer.
- **Extensibility:** Keep ranking weights modular so additional priority presets can be added later without changing the core routing pipeline.

### 4.5 Always-Visible Confidence Label
Every suggested route — regardless of the chosen priority mode or buffer override — displays a clear **confidence label**.

- Must communicate in plain language:
  - How likely the user is to make the trip as planned (e.g., high / medium / low likelihood, optionally paired with an estimated success percentage when backed by sufficient data).
  - Key **caveats** affecting the score: tight transfer window, a specific leg known to arrive early, frequent delays on leg `N`, limited historical data ("new/sparse data"), active/possible disruption, stale live feed, or schedule-only fallback.
- Changing the routing priority or overriding the transfer buffer must update the displayed confidence honestly (e.g., setting a `-5 min` offset visibly lowers confidence rather than hiding the risk).

### 4.6 Live Data Fusion & Automatic Background Crowdsourcing
To achieve the highest possible location accuracy, the app fuses official transit API feeds with crowdsourced rider locations.

- **Crowdsourcing mode (user decision):** Collected **automatically in the background during an active trip** (not manual check-ins).
- **Trip-scoped lifecycle:**
  - Starts only when the user begins an active trip and **stops automatically** when the trip ends, is canceled, or goes inactive/off-route past a timeout.
  - Clear upfront consent and an easy setting to pause/opt out while still being able to use the app (*our call*: required for user trust and iOS/Android store approval).
- **Vehicle matching & fusion:**
  - Snap incoming anonymized rider location pings to transit corridors and match them to candidate vehicle trips (using motion patterns, speed, stop dwells, schedule, and official feed positions).
  - Fuse official API locations + matched crowdsourced clusters into a single **best-estimate vehicle state** with an accuracy/freshness score.
  - Prefer newer/corroborated signals when official feeds lag, freeze, or disappear, and down-weight/reject outliers, pedestrians, cars, and spoofed pings.
  - **Minimum corroboration floor (configurable, default `k = 2`):** Do not move or display a public vehicle marker based solely on a single uncorroborated rider ping (`k = 1`) by default. Require at least **`k ≥ 2` corroborated distinct sessions** (or corroboration with an official feed signal) before crowdsourced-only observations update public vehicle state, protecting lone riders on sparse night lines and limiting trivial spoofing. Expose `k` as an **easily configurable server-side parameter** (e.g., per deployment/region) so it can be tuned without code changes.
  - **Transient per-leg anonymous session IDs:** Active-trip pings carry a random, client-generated **`leg_session_id`** rotated on every new vehicle leg (and discarded when the leg/trip ends — never derived from device, IP, push token, or saved-trip IDs). Per-leg rotation enables `k ≥ 2` distinct-rider counting, trajectory/speed/stop-dwell matching, and kinematic anti-spoof checks while preventing raw telemetry from linking a rider's origin→destination transfer chain. Raw ping sequences are discarded after a short rolling TTL once fused/aggregated. *(Note: `leg_session_id` + `k ≥ 2` protects honest lone riders' privacy; active Sybil spoofing from an open-source client is mitigated separately via server-side plausibility checks and, optionally later, OS attestation.)*
  - **Uncorroborated `k = 1` pings in historical learning (delayed, gated & configurable):** `k = 1` pings never update public live markers. When corroborated by an official feed, they feed learning normally. When uncorroborated (`k = 1` with no official feed), they may feed **delayed, aggregate, bucketed** delay/earliness learning *only* if they pass strict server-side corridor + stop-dwell + speed-profile matching, receive a **lower statistical weight** than official or `k ≥ 2` observations, and are kept behind a configurable minimum distinct-sample threshold (`min_samples_for_bucket`) before influencing served stats or ETAs — raw arrival events are dropped after aggregation. Provide a server-side config flag to disable uncorroborated `k = 1` learning if abuse arises.
- **Graceful cold-start:** With zero or few crowdsourced riders on a vehicle, rely seamlessly on official live feeds, and fall back to learned predictions/schedules when live feeds are unavailable.

### 4.7 Saved Trips & Learned Frequent Routes
Catcher distinguishes between **candidate repeated trips** and **actively monitored saved trips** so it never wastes compute or notification noise on trips the user doesn't care about.

- **What a frequent route stores:** An **origin → destination** pair (not locked to a single pinned line), so Catcher always evaluates whichever lines and transfers are optimal today.
- **Time constraint modes:** Support both **arrive-by** and **depart-at** for trip planning and saved trips — defaulting to **`depart-now`** for ad-hoc live searches and **`arrive-by`** for saved trips (so Catcher can reliably compute dynamic leave-time alerts such as *"Leave 6 minutes earlier today"*).
- **Discovery prompt (user decision):** As the user takes trips, the device locally detects recurring origin→destination patterns (and approximate usual arrival/departure times). Catcher **only starts proactively optimizing and monitoring a learned route after showing a prompt/popup asking the user to save it** and getting their confirmation.
- **One-off saved future trips:** Users can also explicitly save a planned future trip (e.g., *"tomorrow at 08:30"*) to receive proactive disruption and departure-time monitoring for it. Alerts automatically expire once the trip passes.
- **Minimal management:** View saved trips, rename, adjust alert window/mute, or remove.

### 4.8 Disruption Warnings (Possible & Certain) & Unstructured Alert Parsing
Warn users about both **confirmed** and **likely** future disruptions affecting their planned or saved trips. **Fully ingesting real-world disruption alerts — including plain-text alert messages lacking complete structured target fields — is a high priority.**

- **Categories:** Street closures, construction, operator cancellations/detours, service outages, major events, holiday/event traffic jams, and scheduled regional service halts (e.g., Shabbat in Israel).
- **Certainty labeling:** Clearly distinguish *certain/confirmed* (e.g., official detour, street closure, holiday shutdown) vs. *possible/expected* (e.g., elevated traffic risk from a nearby holiday or historical congestion).
- **Impact linking:** Tie disruptions to affected stops, lines, trips, and saved routes — and automatically feed them into routing, delay predictions, and confidence labels.
- **Structured & official v1 sources:** Official national/agency alert feeds (in Israel v1: **MOT GTFS-RT Service Alerts** only; third-party social/web scraping is *not* part of v1), regional holiday/recurring-shutdown calendars, and live anomalies inferred from fleet slowdowns. Keep the Region Pack alert adapter pluggable so **first-party operator notice pages/feeds** (e.g., Israel Railways, Egged, Dan, Kavim, Dankal, Cfir, Metronit) and municipal GIS/roadwork/event feeds can be added and ingested in a later version without core changes.
- **Unstructured plain-text alerts via server-side LLM parsing:**
  - Official transit alerts often include human-readable text without complete machine-readable line/stop/time fields.
  - Because nationwide alert volume is low and every alert is **public information** (containing zero user PII), Catcher parses these alerts **once on the server** using a maintainer-/operator-supplied, provider-agnostic LLM API key (compatible with free-tier quotas such as Gemini's free tier via deduplication and rate-limit queuing/backoff — or a paid-tier key funded via the maintainer's Google AI Pro developer credits / inexpensive Flash-class pricing if needed).
  - **Shared, validated & cached:**
    - Hash and cache parsed results server-side so each unique alert is parsed once across *all* users, keeping API usage minimal whether there are dozens or thousands of riders.
    - Validate structured output strictly against the region's transit graph (route/stop IDs and time windows); malformed or low-confidence parses are surfaced as unverified caveats rather than silently altering routes.
    - Preserve all non-empty published official language variants (e.g., mandatory Hebrew plus optional Arabic and English `Translation` blocks in Israel MOT GTFS-RT alerts, ignoring empty/blank placeholder blocks so fallback to the primary published language never renders an empty alert) for native display without automatic translation, while running LLM structured-target extraction once per canonical alert regardless of app UI language (and handling Arabic-only alerts gracefully if an operator/feed ever omits Hebrew).
    - Validated structured disruptions feed **routing, delay predictions, confidence labels, and pre-trip push alerts** consistently across all users.
    - When no server API key is configured or rate limits/quotas are temporarily exhausted, queue retries and serve raw unparsed alert text clearly marked as unparsed — without blocking any other feature.

### 4.9 Proactive Notifications & Live Mid-Trip Re-Routing
- **Pre-trip alerts:** For saved recurring routes and saved future trips, notify users ahead of departure when delays, earliness, or disruptions change when they need to leave (e.g., *"Leave 6 minutes earlier today — line 48 is running behind"*, or *"Construction closes your usual stop tomorrow"*).
- **Approaching-vehicle reminders:** Alert the user when their next vehicle is getting close to the boarding or transfer stop (based on live fused ETA, not just the timetable).
- **Upcoming-stop reminders:** Alert the user before it is time to get off (both for transfers and the final destination).
- **Live mid-trip re-routing (offer-first, auto-switch only when broken/severely delayed):** Continuously monitor active trips.
  - **Default (`offer`):** Keep the current route active and propose meaningfully better alternatives (e.g., faster option opened up, or minor delay that still leaves transfers viable) with Accept / Dismiss actions, auto-expiring once the decision point passes.
  - **Exception (`auto-switch`):** Automatically switch the active route — with an immediate, prominent notification and a one-tap **Undo / keep original** option — *only* when the current route becomes **broken/infeasible** (e.g., missed transfer, buffer below physical minimum walking time, canceled leg, or closure blocking the remaining path) or **severely delayed** (past a configurable severity threshold while a substantially faster viable alternative exists). Never swap to an unboarded earlier leg once the user is already in motion; only reroute from the next feasible alighting/transfer point forward.
- **Restraint:** Bundle or suppress trivial shifts (builder tunes hysteresis thresholds), and let users toggle each reminder category.

---

## 5. Local-First Split, Accounts & Spotty Connectivity

Because mobile internet on buses and trains is frequently spotty — and hosting should stay lightweight and inexpensive for an open-source project — work is intentionally split between device and server:

### On-Device (Local-First)
- UI, interactive map rendering, and active trip guidance.
- Saved trips, preferences (priority mode, buffer overrides, reminder toggles), **learned conservative walking speed** (raw observations stay local), cached disruption alerts, and **frequent-route pattern detection** (so raw personal trip history never needs to leave the phone).
- Caching of active itineraries, recent stops/corridors, and compact downloaded schedule/prediction snapshots for regions/lines the user cares about.
- Spotty-signal resilience: keep an active trip usable through brief dropouts, buffer short sequences of anonymous crowdsourced pings locally, display data freshness clearly, and fall back to cached schedule + learned timing estimates when live updates pause.
- Note (*our call*): Full cold offline trip planning for arbitrary unknown routes across a whole country is *not* required in v1, though the local-first architecture keeps the door open if feasible after stack research.

### Lightweight Shared Server
- Ingest and normalize official static schedules (GTFS), live feeds (SIRI / GTFS-RT), alerts (including **GTFS-RT Service Alerts**), and historical archives (e.g., OpenBus/Stride).
- Parse unstructured text inside official **public** alerts once per unique alert hash using a server-configured, provider-agnostic LLM API key (free-tier compatible with queuing/backoff; zero user data sent to external LLM APIs).
- Receive anonymized active-trip pings and fuse them with official live positions across all riders.
- Aggregate arrival observations to maintain and serve compact delay/earliness prediction summaries.
- Provide routing/geocoding/map-tile backing where datasets are too large to ship fully on-device.
- Dispatch pre-trip push notifications using anonymous subscription tokens (only for trips the user explicitly saved/enabled).

### Account-Free v1 (Ready for Accounts Later)
- **v1:** No login or account required. User state lives on-device; server-side pre-trip alerts attach to an opaque, anonymous push token + minimal saved-trip alert descriptor (origin/destination, `arrive-by` or `depart-at` mode and target time/window, preferred locale `en`/`ar`/`he`, buffer override, and scalar conservative walking speed so push leave-time math and localized notifications match the app).
- **Future readiness:** Model all user-owned state (saved trips, preferences, alert subscriptions) behind a clean repository/storage interface with stable IDs and explicit sync metadata, so adding optional cloud accounts and cross-device sync later does not require re-architecting the client or notification system.

---

## 6. Region-Agnostic Architecture & Israel First Launch

### 6.1 Clean Core / Region Boundary
A **Region Pack** represents a **country** (or unified national/intercity transit network), not a single isolated city. Within a Region Pack, users can plan trips **inside any city and across different cities** seamlessly (e.g., Tel Aviv ↔ Jerusalem ↔ Haifa inside Israel). Catcher uses a single app and backend architecture capable of serving multiple Region Packs, partitioned cleanly by country (*our call*: cross-**country** routing between separate Region Packs is out of scope for v1).

If a future country lacks a single national feed and instead publishes separate city/agency feeds, that country's Region Pack merges them into one unified graph so intercity trips stay seamless.

| Capability | Region Pack Responsibility | Core Responsibility |
|---|---|---|
| Static schedules & topology | Parse/sync schedules, routes, stops, shapes, transfer links (e.g., GTFS) | Unified transit graph & routing |
| Real-time vehicle positions & ETAs | Normalize live feeds (e.g., SIRI, GTFS-RT, custom APIs) | Live fusion with crowdsourced pings |
| Historical reliability data | Optional archive bootstrap (e.g., OpenBus/Stride) | Ongoing delay/earliness learning |
| Maps, geocoding & walking | Region map bounds, multilingual place/stop search data, pedestrian network source | Unified map UI, search UX, walking-time calculation |
| Service alerts & disruptions | Agency alerts, calendars; optional municipal roadwork/event feeds later | Matching disruptions to routes & certainty labeling |
| Calendar & workweek | Workweek days, weekends, holidays, recurring shutdowns (e.g., Shabbat) | Time-context bucketing & future warnings |
| Localization & formatting | Language packs, RTL/LTR direction, stop/route/agency/alert translations, time/distance/numeral conventions | Accessible, locale-aware UI |
| Ticketing handoff | Links/deep links to certified regional ticketing apps (no payment processing) | Clean external handoff trigger |

Adding a new city or country should require implementing/configuring its Region Pack (data sources, calendar, locales, timezone) without modifying routing, prediction, buffer, crowdsourcing, or notification logic.

### 6.2 Localization Strategy
- **Launch language:** English only at v1 launch.
- **Native-script fallback (no auto-translation/transliteration):** Resolve transit names and alerts deterministically: use the published translation matching the user's selected locale (`en`/`ar`/`he`) when present in upstream feeds (e.g., GTFS `translations.txt` or GTFS-RT alert `Translation` blocks), and fall back directly to the primary published native language when absent — never auto-translating or transliterating. Because Israeli transit data spans Hebrew, Arabic, and English (with MOT alerts mandating Hebrew and optionally publishing Arabic/English), **proper BiDi/RTL text rendering, Arabic cursive-shaping hygiene, and complete Hebrew/Arabic font support inside the English UI are required in v1**.
- **Built for clean expansion:** Externalize all UI strings — including **server-rendered pre-trip/mid-trip notifications and native background-service notifications** — with full **CLDR pluralization support** (covering all 6 Arabic plural forms: `zero`, `one`, `two`, `few`, `many`, `other` for ETAs, buffers, and stop/transfer counts), keep layouts direction-agnostic (logical start/end spacing, mirrorable icons) so full **RTL** UI languages (**Arabic** and **Hebrew** — treated with **equal top-tier priority and equal-release parity post-v1**, never deferring Arabic behind Hebrew) can be added cleanly later without layout rewrites, follow regional numeral conventions (explicitly forcing Western digits `0–9` via `ar-IL-u-nu-latn` — since CLDR `ar-IL` defaults to Eastern Arabic-Indic digits — for Israeli Arabic times, ETAs, line numbers, and stop codes, while normalizing Eastern Arabic-Indic digits `٠–٩` in search queries), avoid Arabic cursive-shaping and clipping hazards (never applying positive letter-spacing or mid-word rich-text span splits to Arabic runs, and configuring Arabic/Hebrew font fallbacks with sufficient line-height clearance so tall Arabic glyphs and diacritics never clip vertically in compact chips/badges), tag mixed-script transit names with screen-reader locale metadata so TalkBack/VoiceOver pronounce Arabic and Hebrew stop/route names properly, and store multilingual stop/line/alert names cleanly in the domain model from day one (displaying `ar`/`en`/`he` translations natively whenever published by feeds). Invest in Arabic wherever upstream data exists or directly serves riders (UI/RTL/BiDi/fonts/plurals/numerals/a11y, maps, multilingual search, verbatim published feed translations, regional holidays/school breaks), without fabricating synthetic Arabic data where an upstream source is Hebrew-only.

### 6.3 Israel First Implementation Notes
- **Static schedules & approximate scale:** Official Ministry of Transport (MOT) **GTFS** feed (`israel-public-transportation.zip` via MOT / `data.gov.il`). Note: MOT periodically publishes transitional schema-pilot feeds ahead of updates. Approximate dimensions (fluctuate daily):
  - **Zip size:** ~140–153 MB (~850–970 MB unzipped)
  - **Routes:** ~7,800–8,100
  - **Stops:** ~35,000
  - **Stop times (`stop_times.txt`):** ~16 million rows
- **Real-time & alert data:** Official MOT **SIRI** web services for live vehicle/stop monitoring (not GTFS-RT, which is common elsewhere) plus official MOT **GTFS-RT Service Alerts** (Protobuf) for disruptions/detours. Implementing SIRI + GTFS-RT Service Alerts together immediately validates the feed-adapter abstraction.
- **Transit types ("modes") covered in v1 (*our call*):** All scheduled modes published in MOT GTFS/SIRI (city and intercity buses, Israel Railways, light rail, Metronit, and similar scheduled transit). Unscheduled/informal modes without reliable feeds (e.g., *monit sherut* shared minibuses) are excluded unless feeds become available.
- **Ticketing handoff:** Link out to certified regional payment apps (e.g., HopOn/Rav-Pass, Moovit, Pango, Cello) rather than processing payments directly.
- **Cold-start historical data:** The open-source **OpenBus / Stride** project (by Hasadna) archives historical Israeli GTFS + SIRI data. Bootstrapping the delay/earliness learner from OpenBus/Stride lets Israel launch with meaningful predictions rather than waiting months to collect data. *(Verify open-data licensing/attribution requirements during implementation research.)*
- **Calendar & service rules:** Sunday–Thursday workweek, Friday afternoon/Saturday **Shabbat** transit reductions/shutdowns, nationwide Jewish/national holidays (driving nationwide schedule changes and traffic spikes), and city/sector-scoped Islamic (including ~30-day Ramadan pre-Iftar evening congestion caveats plus Eid al-Fitr and Eid al-Adha), Druze, and Christian holidays plus all four Ministry of Education school-break calendars (`jewish`, `muslim`, `druze`, `christian`) for regional traffic caveats and advance warnings (while exact localized timetable/detour changes come from daily MOT GTFS `calendar_dates.txt` and Service Alerts).
- **Language & alert reality:** The app UI launches in English, while official MOT GTFS `translations.txt` provides Arabic and English stop/route names alongside Hebrew, and MOT plain-text disruption alerts mandate Hebrew with optional Arabic/English `Translation` blocks. In v1, catch-all fallback displays any missing translation in its native published language with no automatic translation or transliteration (requiring equal first-class BiDi rendering for both Hebrew and Arabic). Full **Hebrew and Arabic** RTL UI support share equal top-tier priority for localization.

---

## 7. High-Level System Architecture (Tech-Stack Agnostic)

```mermaid
flowchart LR
    subgraph Adapters["Region Packs / Adapters"]
        Static["Static Schedules\n(e.g. GTFS)"]
        RT["Official Live Feeds\n(e.g. SIRI, GTFS-RT)"]
        Hist["Historical Archives\n(e.g. OpenBus/Stride)"]
        Alerts["Disruptions & Calendars\n(alerts, holidays, Shabbat)"]
        Geo["Map, Geocoding &\nPedestrian Data"]
    end

    subgraph Server["Lightweight Shared Server"]
        Fusion["Live Fusion Engine\n(official + crowdsourced)"]
        Learner["Aggregate Delay &\nEarliness Learner"]
        Disrupt["Disruption &\nCalendar Matcher"]
        LLM["Server-Side LLM\nAlert Text Parser\n(public alerts only)"]
        API["Transit, Routing &\nGeo/Prediction API"]
        Push["Anonymous Push\nAlert Scheduler"]
    end

    subgraph Device["Mobile App (Local-First, Android First → iOS)"]
        UI["Map, Trip Planner,\nConfidence Labels & Guidance"]
        LocalStore["Local Saved Trips, Preferences,\nWalk Speed & Pattern Detector"]
        Cache["Active-Trip Cache &\nCompact Schedule/Stats"]
        BG["Trip-Scoped Background\nLocation Reporter"]
    end

    Static --> API
    Static --> Learner
    Hist --> Learner
    Geo --> API
    RT --> Fusion
    BG -->|"anonymized pings\n(active trip only)"| Fusion
    Fusion --> Learner
    Fusion --> API
    Fusion --> Push
    Learner --> API
    Learner --> Cache
    Alerts --> Disrupt
    Disrupt -->|"raw official\nplain-text alerts"| LLM
    LLM -->|"validated structured\ndisruption (cached)"| Disrupt
    Disrupt --> API
    Disrupt --> Learner
    Disrupt --> Push
    API --> UI
    API --> Cache
    Cache --> UI
    LocalStore --> UI
    LocalStore -->|"opt-in saved trip, scalar walk speed\n+ anon push token"| Push
    Push -->|"pre-trip / disruption\n/ re-route alerts"| UI
```

---

## 8. Privacy, Battery & Reliability Requirements

Because automatic background location sharing during active trips is a core feature, these constraints are non-negotiable:

- **Explicit consent & transparency:** Explain clearly before enabling background location what is collected, why, and that tracking only runs during active trips. Provide a clear opt-out toggle.
- **Privacy & anonymization:** Decouple crowdsourced location pings from device/push identities (and never log client IPs alongside them). Use random client-generated **`leg_session_id` tokens rotated per vehicle leg** with short raw-ping TTLs so raw telemetry cannot link a rider's transfer chain. Enforce a configurable minimum corroboration threshold (default **`k ≥ 2`** distinct sessions) or official-feed confirmation before crowdsourced-only pings update a public vehicle marker. Any uncorroborated `k = 1` input to historical learning is delayed, bucketed, down-weighted, gated behind `min_samples_for_bucket`, and toggleable off server-side. Keep personal trip history (used for frequent-route detection) and raw walking-speed observations strictly on-device in v1; only a single scalar conservative walking-speed value may accompany the anonymous pre-trip push descriptor.
- **Public-data-only LLM parsing & secret handling:** Store the server's LLM API key in server secret configuration and never log or expose it. Only **public** official alert texts may be sent to external LLM providers (never user trip data, locations, or tokens), making free-tier APIs safe to use even where provider terms permit training on unpaid prompts.
- **Battery efficiency:** Use adaptive sampling frequency (lower when stationary or on long uninterrupted stretches; higher near departures/transfers/turns) and enforce automatic shutoff when a trip ends or goes inactive. (Plan for OS-specific background execution requirements on both Android and iOS.)
- **Abuse & noise resistance:** Filter GPS jitter, stationary devices, personal-car speeds/paths off transit corridors, and anomalous/spoofed coordinates so bad clients cannot corrupt live vehicle locations or learned delay models.
- **Open-source security hygiene:** Avoid relying on secret client logic for anti-spoofing (since the app is open source); perform anomaly filtering and cluster validation server-side. Standard OS attestation (e.g., Play Integrity / App Attest) is acceptable if needed later, since de-Googled / F-Droid distribution is not a goal.
- **Degraded connectivity resilience:** Never crash or show falsely confident ETAs when live data is stale; clearly display data freshness and fall back to cached schedules + predictions.

---

## 9. Left to the Builder & Open Decisions

### Calls Made in This Document (Reviewable)
- **Non-goals:** Excluding driving/taxi/micromobility navigation & booking and social features in v1.
- **Ticketing:** Built-in payments deferred past v1 due to legal/clearinghouse complexity; **external handoff link** to certified regional apps included in v1 (approved by user).
- **Offline scope:** Online planning with strong local-first caching & active-trip resilience during spotty signal (full nationwide offline planning not required in v1).
- **License, platform phasing & API scope:** **MPL 2.0**; **Android-only v1** ships first with iOS in a later phase (maintaining cross-platform readiness throughout); FCM / Google Play Services are allowed (F-Droid / de-Googled Android is *not* a goal); backend API is **app-only in v1** (no public third-party API/dataset).
- **Budget & launch scale:** **~$50/month all-in ceiling** at launch (covering hosting, maps/geocoding/walking APIs, LLM fallback, and ops — ideally holding when scaling to thousands of users), preferring free tiers where viable (e.g., Oracle Cloud / GCP free tiers) plus **~$10/month** in Google Cloud/Gemini API credits via the maintainer's Google AI Pro plan. Dozens of users initially, scaling cleanly and cost-efficiently to thousands.
- **Disruption sources & parsing v1:** Official national/agency alert feeds (in Israel v1: **MOT GTFS-RT Service Alerts** only — no third-party social/web scraping in v1) + holiday/Shabbat calendars + live anomaly detection, **plus server-side LLM parsing of plain-text alert messages lacking complete structured target fields** (provider-agnostic, maintainer/operator key, free-tier compatible via hash-based deduping & queuing, public alerts only). **First-party operator notice pages/feeds** (e.g., Israel Railways, Egged, Dan, etc.) and external municipal GIS/roadwork feeds will be added/ingested in a later version via the pluggable Region Pack alert adapter.
- **Saved trip time modes & push descriptor:** Support both **arrive-by** and **depart-at** (**`depart-now`** default for ad-hoc searches; **`arrive-by`** default for saved trips); allow preferred locale (`en`/`ar`/`he`) and a single scalar conservative walking-speed value (plus buffer override) in the anonymous push descriptor so server-side alerts match in-app estimates and localization.
- **Fares excluded v1:** Do not calculate or display estimated transit fares in v1 (delegated to the external ticketing app handoff).
- **Localization fallback v1:** English UI at launch with **no automatic translation or transliteration** — published `ar`/`en`/`he` translations from MOT GTFS `translations.txt` and alert `Translation` blocks display natively, while unavailable names/texts render in their native published language (requiring first-class BiDi text, Arabic cursive-shaping hygiene, and Hebrew/Arabic font support in v1; full **Arabic and Hebrew** RTL UI localizations share equal top-tier priority).
- **Live marker scope & corroboration:** When zoomed out with no trip selected, show no live vehicle markers (only stops); show live markers for planned/candidate/active routes, or within a tight zoomed-in viewport cap. The **lines page** and **line search** (search/select specific lines to highlight route, stops, and live vehicles on the map) are secondary/post-v1. Crowdsourced-only updates to public vehicle markers require a **configurable minimum corroboration threshold** (default **`k ≥ 2`** distinct sessions) or official-feed confirmation, using random per-leg **`leg_session_id`** tokens (short TTL, unlinked from device/push/IP). Uncorroborated `k = 1` pings may feed **delayed, aggregate, down-weighted, gated** historical learning only (toggleable off server-side).
- **Mid-trip re-routing:** **Offer-first** for better alternatives while the current route remains viable; **auto-switch with notification + Undo** only when the current route becomes broken/infeasible or severely delayed (from the next feasible alighting/transfer point forward).
- **Israel transit types v1:** All scheduled MOT GTFS/SIRI modes; unscheduled/informal modes (e.g., *monit sherut*) excluded until reliable feeds exist.
- **Region boundary:** One Region Pack = one country (or unified intercity network). Trips within any city and across cities inside a country work seamlessly; cross-country routing is out of scope for v1.
- **Accessibility:** Standard OS accessibility in v1; **learned conservative walking speed** is in core v1 scope (user decision), while step-free/wheelchair-specific routing is flagged for a later phase.
- **Privacy UX:** Explicit background-location consent + opt-out toggle, and a warning when a negative buffer offset drops below minimum walking time.

### Left to the Builder (Implementation-Time Calls)
- Exact vehicle-matching and data-fusion algorithms (weighting official feeds vs. crowdsourced clusters by freshness and sample count).
- Exact statistical modeling approach for arrival-time distributions, retraining cadence, uncorroborated `k = 1` down-weighting factor, and `min_samples_for_bucket` threshold.
- Exact mathematical weights for **Balanced**, **Fastest**, and **High confidence** routing presets, hysteresis thresholds to prevent notification/re-route flapping, and the **severe-delay threshold** triggering mid-trip auto-switch (vs. offer).
- Exact heuristics for triggering the "save this repeated trip?" prompt (and cooldown if dismissed).
- Exact statistical method and conservative safety margin for learning each user's walking speed (and minimum/maximum sanity clamps so riding or standing still isn't mistaken for walking).
- Exact LLM prompt/schema validation rules, retry queue/backoff behavior, and fallback UX for unverified/unparsed official text disruption alerts.
- Exact UI layout, map styling, visual treatment of confidence labels, and copywriting.
- Caching, retry, and feed-outage handling strategies.

### Deferred for Dedicated Follow-Up Research
- **Tech stack & platform architecture** (see §10 below — intentionally left open and unbiased for independent deep research).
- **Open-data licensing & MOT feed access verification:** Confirm attribution and usage terms for Israel MOT feeds, OpenBus/Stride archives, map tiles, and geocoding data under **MPL 2.0**. Also verify **Israel MOT SIRI & GTFS-RT Service Alerts** access requirements directly: credential/approval process & lead time, whether **`VehicleMonitoring`** (fleet-wide) or only **`StopMonitoring`** (per-stop) is exposed, polling rate limits, and any **non-Israeli IP / geo-blocking** restrictions affecting free-tier cloud regions.
- **Rollout phasing & pilot area:** Decide during implementation planning whether initial testing/launch targets a single metro or nationwide Israel.
- **Final product names** for routing priority modes and confidence label tiers.
- **Post-v1 phases:** iOS app launch (preserving cross-platform readiness from day one), the **lines page** and **line search** (search/highlight selected lines' routes, stops, and live vehicles on the map) plus richer line-detail/stop-board views, **first-party operator notice pages/feeds** ingestion (e.g., Israel Railways, Egged, Dan, etc.) alongside municipal roadwork/event disruption feeds, **Arabic and Hebrew RTL UI localizations (equal top-tier priority)**, optional cloud accounts & cross-device sync, step-free accessibility routing, estimated fares, and evaluating ticketing/payment feasibility.

---

## 10. Tech-Stack Evaluation Brief (For Independent Research)

This document intentionally avoids naming or favoring any programming language, mobile framework, database, routing engine, cloud provider, or map vendor. An independent researcher reading only this document should evaluate candidate stacks neutrally against the requirements below.

### 10.1 Mobile Client Requirements
- **First-class UX on both Android and iOS (Android-only v1 ship):** Fluid animations, fast startup, responsive interactive map, native-feeling gestures and system integration. **Android-only v1 ships first**, with **iOS built in a later phase** — the chosen architecture must preserve cross-platform readiness so iOS can reach equal quality without a ground-up rewrite (or clearly document dual-native maintenance trade-offs).
- **Background execution & GPS:** Reliable trip-scoped background location tracking (respecting Android foreground service / battery-optimization rules and iOS background location modes) with adaptive sampling and automatic stop when the trip ends.
- **Local-first embedded storage:** Persist saved trips, preferences, active-trip caches, frequent-route pattern history, walking-speed observations, cached alerts, and compact schedule/prediction snapshots on-device.
- **Direct client networking:** Resilient HTTPS calls to the Catcher backend (handling flaky mobile networks and timeouts).
- **Notifications:** Both **local on-device reminders** (where feasible for active-trip stop/vehicle proximity, reducing server load) and **remote push notifications** (for pre-trip departure/disruption alerts tied to anonymous device tokens via **FCM / APNs** — Play Services dependency is explicitly acceptable).
- **Localization & accessibility:** English at launch with **BiDi text rendering, Arabic cursive-shaping & vertical-clearance hygiene, CLDR pluralization (including all 6 Arabic plural forms), `ar-IL-u-nu-latn` Western numeral formatting, and Hebrew/Arabic font fallback** for native names/alerts, rock-solid full **RTL / i18n** readiness treating **Arabic and Hebrew** with equal top-tier priority and equal-release parity for UI localization, and baseline OS accessibility (screen readers with per-script locale tagging for Arabic/Hebrew names, dynamic type, contrast).
- **Deep linking:** Outbound links/intents to external certified ticketing apps.

### 10.2 Maps, Geocoding & Pedestrian Routing Requirements
- **Interactive map rendering:** Smooth panning/zooming, route polylines, stops, tap-to-pick locations, and frequently updating **live vehicle markers**. Must support multilingual labels (English/Hebrew/Arabic) and spotty-signal caching.
- **Geocoding / search:** Stop, address, and POI search across a full country (Israel first), handling multilingual queries/names (especially Hebrew, Arabic, and English). *(Line search is deferred past v1.)*
- **Pedestrian routing:** Realistic walking path geometries and travel durations for first/last mile and transfers, supporting **custom per-user walking speed** overrides (for the learned conservative walking speed).
- **Cost & quality priority:** Higher quality and/or lower cost take clear priority over strict FOSS purity. Managed or proprietary map/geocoding/routing services (especially those with generous free tiers or superior Hebrew/Arabic/English quality and lower ops burden) should be evaluated fairly alongside open/self-hostable alternatives.

### 10.3 Transit Routing Engine Requirements
The routing engine is the core differentiator — standard off-the-shelf static-schedule routing is *not* sufficient unless it can be extended or configured for:
- **Country-wide intercity + intracity graph** (e.g., Israel: ~35k stops, ~8k routes, ~16M stop-time rows; updated daily/frequently without long downtime).
- **Arrive-by & depart-at queries:** Support both modes (**`depart-now`** default for ad-hoc live searches; **`arrive-by`** default for saved trips) alongside dynamic transfer buffers.
- **Dynamic per-leg transfer buffers:** Transfer feasibility and ranking must incorporate *both* leg `N` predicted delay *and* leg `N+1` predicted earliness *plus* the user's learned conservative walking speed *and* user overrides (`± X min` or constant `Y min`).
- **Probabilistic / multi-objective ranking:** Support at least three tunable ranking profiles (**Balanced**, **Fastest**, **High confidence**) considering expected arrival time with missed-connection penalties, transfer reliability, walking distance, and transfer count — and output per-route confidence factors/caveats.
- **Live mid-trip re-routing:** Compute updated itineraries quickly from arbitrary live GPS coordinates and current time mid-journey.
- **Disruption injection:** Exclude or penalize affected trips/stops/corridors dynamically based on structured alerts, calendars (e.g., Shabbat/holidays), and validated LLM-parsed text alerts.

### 10.4 Backend, Data Ingestion & Prediction Workloads
- **Feed ingestion protocols:**
  - Bulk **GTFS** zip/CSV (~150 MB zipped / ~900 MB unzipped for Israel alone), tolerant of periodic schema updates.
  - **SIRI** real-time feeds (Israel MOT web service format) *plus* **GTFS-RT Service Alerts** (Protobuf) and adapter readiness for GTFS-RT vehicle/trip feeds and custom JSON/REST feeds for future countries.
  - Historical archive ingestion/ETL (e.g., **OpenBus / Stride** API/data dumps for Israel).
  - Disruption/alert feeds, regional calendar engines (including lunisolar and lunar calendars such as the Hebrew and Islamic Hijri calendars), and a **provider-agnostic server-side LLM parsing queue** (hash-deduped, rate-limit/backoff tolerant for free-tier keys, public alerts only).
- **Real-time fusion & telemetry:** High-frequency ingestion of anonymous GPS pings from active riders, spatial map-matching to transit corridors/trips, outlier/anti-spoof filtering (server-side, since the client is open source), and merging with official live feeds into a current vehicle-state cache.
- **Arrival-distribution learning:** Lightweight statistical/ML pipeline producing *early and late quantiles/distributions* (not just single averages) indexed by route/stop/time/day-type/holiday context, updated continuously from observed arrivals. Must run affordably without requiring heavy GPU infrastructure unless clearly justified.
- **Lightweight alert scheduler:** Periodically re-evaluate only *explicitly saved* trips (recurring or one-off future) and dispatch anonymous push notifications when leave time or disruption status changes meaningfully (with hysteresis to avoid spam).
- **Account-free now, account-ready later:** Clean persistence boundary so optional auth + cloud sync can be layered in later without rewriting core APIs.

### 10.5 Operational, Licensing & Budget Constraints
- **Pragmatic OSS policy & license (MPL 2.0):** Catcher itself is released under **MPL 2.0**, **but higher quality and/or lower cost take priority over keeping every dependency or service strictly FOSS.** Do not penalize proprietary SDKs, managed cloud services, or closed-source APIs (including FCM / Google Play Services) when they offer better quality, lower total cost, or simpler maintenance than self-hosted FOSS equivalents. Still flag licensing/terms constraints that conflict with **MPL 2.0** or free distribution.
- **Self-hostability (nice-to-have, not a hard blocker):** Clean separation of config/secrets makes self-hosting easier for community deployments (optionally with their own server-side LLM key), without sacrificing quality or cost efficiency to force everything onto self-hosted infrastructure.
- **All-in budget & launch scale:** **~$50/month all-in ceiling** at launch (covering hosting, map tiles, geocoding, pedestrian routing, LLM fallback, and ops — **ideally holding when scaling to thousands of users**), preferring free tiers where realistic (e.g., Oracle Cloud Always Free / GCP free tiers). In addition, the maintainer has a **Google AI Pro** subscription (~**$10/month** in Google Cloud/Gemini API credits via the Google Developer Program, rolling over up to 12 months, usable for paid-tier Gemini API keys / Cloud billing). Launch load is **dozens of users**, with a clean, cost-efficient growth path to **thousands of users**. Evaluate memory/CPU/storage footprints realistically against Israel's GTFS/SIRI scale.
- **App-only API in v1:** The backend only serves the Catcher app in v1 (no public open-data API or external dataset redistribution SLA required).
- **Multi-region isolation:** Data schemas, IDs, caches, and configs must namespace cleanly by Region Pack (country) without code forks.
- **Security & privacy by design:** Easy to verify that raw crowdsourced pings are decoupled from push/device tokens, a configurable corroboration threshold (default `k ≥ 2`) guards public crowdsourced-only markers, and no user PII/location history is ever sent to external LLM providers.

### 10.6 Key Trade-Offs the Research Should Compare
1. **Mobile approach:** Cross-platform vs. dual-native — specifically weighing **Android-first → iOS parity**, background GPS reliability, map smoothness, RTL readiness, embedded DB/secure storage, and OSS contributor accessibility.
2. **Routing approach:** Extending an existing open-source transit router vs. building a custom lightweight router — specifically weighing support for **earliness+lateness dynamic transfer buffers**, custom conservative walk speeds, multi-objective confidence scoring, Israel-scale (~16M stop-times) memory footprint, and low-cost hosting.
3. **Map / geocoding / pedestrian stack:** Managed commercial/freemium services vs. self-hosted open-data stacks (e.g., OSM-derived) — prioritizing **Hebrew/Arabic/English quality, live-marker rendering performance, and total cost** over strict FOSS purity, alongside ops complexity.
4. **Local-first vs. server-side split:** Exactly how much routing/schedule/prediction data is practical to cache or execute on-device given Israel's ~150 MB zipped GTFS size vs. keeping routing on a lean server with compact per-user/corridor caching.
5. **Backend & storage footprint:** Languages/runtimes and databases suited for GTFS ETL, SIRI/GTFS-RT polling, geospatial matching, time-series observations, and low-RAM/low-cost self-hosting.
6. **Prediction modeling approach:** Lightweight statistical/quantile/Bayesian/gradient-boosted models vs. heavier ML — balancing early/late distribution accuracy, online updating, cold-start bootstrapping from OpenBus/Stride, and zero-GPU hosting cost.
7. **Deployment & push strategy:** Minimal ops self-hostable deployment + anonymous FCM/APNs push delivery architecture.
