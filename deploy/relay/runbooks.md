# Catcher Relay Operational Runbooks

All commands below use placeholders only (`<RELAY_BIND_IP>`, `<RELAY_PUBLIC_IP>`, `<FAILOVER_BIND_IP>`, `<GCP_RELAY_PUBLIC_IP>`, `<MOT_SIRI_DEST_IP>`, `<HETZNER_INGEST_URL>`, `<OLD_MOT_SIRI_KEY>`). Never commit real IPs, hostnames, interface names, or secrets.

---

## 1. Pre-Hetzner 24-Hour Soak Test & Simulated Outage Drill on `A1.Flex`

### Install & Verify Source-IP Binding

1. Create the dedicated unprivileged user **before** loading nftables rules:
   ```bash
   sudo useradd --system --no-create-home --shell /usr/sbin/nologin catcher-relay
   ```
2. Upload the statically linked `catcher-relay-linux-arm64` binary and install unit/config files:
   ```bash
   sudo install -m 0755 catcher-relay-linux-arm64 /usr/local/bin/catcher-relay
   sudo mkdir -p /etc/catcher-relay /etc/nftables.d
   sudo install -m 0600 -o root -g root secrets.env /etc/catcher-relay/secrets.env
   sudo install -m 0644 deploy/relay/catcher-relay.service /etc/systemd/system/catcher-relay.service
   sudo install -m 0644 deploy/relay/catcher-relay-egress-nft.service /etc/systemd/system/catcher-relay-egress-nft.service
   ```
3. If MOT requires plain HTTP `:8081`, copy `deploy/relay/egress-firewall.nft.example` to `/etc/nftables.d/catcher-relay-egress.nft`, replace `<MOT_SIRI_DEST_IP>`, validate with `sudo nft -c -f /etc/nftables.d/catcher-relay-egress.nft`, and enable `catcher-relay-egress-nft.service`:
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now catcher-relay-egress-nft.service
   ```
   For fail-closed boot enforcement when plain HTTP `:8081` is enabled, optionally add a systemd drop-in at `/etc/systemd/system/catcher-relay.service.d/egress-nft.conf`:
   ```ini
   [Unit]
   Requires=catcher-relay-egress-nft.service
   ```
4. Verify secondary source-IP egress isolation leaves the co-hosted `A1.Flex` primary IP untouched:
   ```bash
   curl --interface <RELAY_BIND_IP> https://ifconfig.me   # MUST equal <RELAY_PUBLIC_IP>
   curl https://ifconfig.me                                # MUST remain A1.Flex primary IP
   ```
5. Validate unit syntax:
   ```bash
   sudo systemd-analyze verify /etc/systemd/system/catcher-relay.service
   sudo systemd-analyze verify /etc/systemd/system/catcher-relay-egress-nft.service
   ```

### 24-Hour Soak Test (`--sink=discard`)

1. Configure `/etc/systemd/system/catcher-relay.service` with `ExecStart=/usr/local/bin/catcher-relay --sink=discard` (or apply a temporary systemd drop-in overriding `ExecStart`).
2. Start and enable the service:
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now catcher-relay.service
   ```
3. After 24 hours under `MemoryMax=384M` and `GOMEMLIMIT=256MiB`, capture memory stats and logs:
   ```bash
   systemctl show catcher-relay -p MemoryCurrent,MemoryPeak
   sudo journalctl -u catcher-relay --no-pager
   ```
4. Confirm zero OOM kills, zero secret leakage in journald, and steady RSS around `~30–50 MB`.

### 2-Minute Simulated Hetzner Outage Drill (`--sink=https`)

1. Start a local TCP-stalling listener — **do not** use a fast-refusing closed port, which fails in `~1 ms` without holding the pusher past the `15s` SIRI interval:
   ```bash
   nc -lk 127.0.0.1 9443
   ```
   > **Implementation note:** `services/relay/cmd/catcher-relay/main.go` sets `downstreamClient`'s `TLSHandshakeTimeout = cfg.SiriPushTimeout` (default `25s`) and `ResponseHeaderTimeout = max(cfg.SiriPushTimeout, 60s)` (matching `deploy/relay/ingest-contract.md`), so `nc -lk` stalls in the TLS handshake (bounded by `25s`) while per-feed contexts still cap `siri_snapshot` at `25s`. When `CATCHER_RELAY_BIND_IP=<RELAY_BIND_IP>` is non-loopback, Linux will not normally route `<RELAY_BIND_IP> -> 127.0.0.1`; either run the drill listener on `<RELAY_BIND_IP>:9443` (with a temporary firewall allow rule if `catcher_relay_egress` is active) or use a throwaway drill env with `CATCHER_RELAY_ALLOW_ANY_BIND=true` and empty `CATCHER_RELAY_BIND_IP`.
2. Enable `CATCHER_RELAY_HEALTHZ_ADDR=127.0.0.1:9091` for the drill and temporarily point `catcher-relay --sink=https` at `https://127.0.0.1:9443` (using a temporary override env file keeping `0600 root:root` permissions), then run for **90 seconds** on `A1.Flex`.
   - `dropped_replaced_siri` and `dropped_stale_siri` counters are exposed **only** via `GET /healthz` (journald logs only `"dropped stale siri snapshot"` and `"siri push failed"` warnings, not numeric counters).
   - With default `CATCHER_RELAY_SIRI_PUSH_TIMEOUT=25s`, `dropped_replaced_siri` triggers cleanly inside the `90s` drill (around `t=45s` as the `15s` SIRI fetcher overtakes the stalled `25s` pusher). To also exercise `dropped_stale_siri` even when upstream MOT fetches are fast, set `CATCHER_RELAY_SIRI_PUSH_TIMEOUT=35s` (with default `CATCHER_RELAY_SIRI_MAX_AGE=30s`).
3. Inspect `/healthz`, journald warnings, and cgroup memory:
   ```bash
   curl -s http://127.0.0.1:9091/healthz
   systemctl show catcher-relay -p MemoryCurrent,MemoryPeak
   sudo journalctl -u catcher-relay --since "3 minutes ago" --no-pager
   ```
   Confirm `dropped_replaced_siri` / `dropped_stale_siri` increment on `/healthz` (with `"dropped stale siri snapshot"` / `"siri push failed"` warnings in journald) while `MemoryCurrent` stays flat well below `384M`.
4. Stop `nc`, restore healthy sink delivery (`<HETZNER_INGEST_URL>` or `--sink=discard` pre-Hetzner), remove any temporary drill drop-in/firewall rule, and confirm immediate recovery with zero restart when the healthy sink comes back.

---

## 2. Tier-1 Drop-In Failover (`E2.1.Micro` Reserved-IPv4 Remap) & Tier-2 GCP Pointer

### Tier-1 Provisioning & Failover (OCI `VM.Standard.E2.1.Micro`)

1. Provision a dedicated `VM.Standard.E2.1.Micro` (`x86_64`) in `il-jerusalem-1` with a `47–50 GB` boot volume. Confirm cost before creating: `+$1.98–$2.13/mo` (Balanced PAYG) or `+$1.19–$1.28/mo` (0-VPU Lower Cost).
2. On `E2.1.Micro`, create the system user and install the `x86_64` binary and units:
   ```bash
   sudo useradd --system --no-create-home --shell /usr/sbin/nologin catcher-relay
   sudo install -m 0755 catcher-relay-linux-amd64 /usr/local/bin/catcher-relay
   sudo mkdir -p /etc/catcher-relay /etc/nftables.d
   sudo install -m 0644 deploy/relay/catcher-relay.service /etc/systemd/system/catcher-relay.service
   ```
   If plain HTTP `:8081` is active, also install `/etc/nftables.d/catcher-relay-egress.nft` (replacing `<MOT_SIRI_DEST_IP>`) and `catcher-relay-egress-nft.service`, then `sudo systemctl enable --now catcher-relay-egress-nft.service`.
3. Copy `/etc/catcher-relay/secrets.env` (`chown root:root`, `chmod 0600`) to `E2.1.Micro` and **update `CATCHER_RELAY_BIND_IP` to `E2.1.Micro`'s private IP `<FAILOVER_BIND_IP>`**.
4. In OCI Networking, **unassign `<RELAY_PUBLIC_IP>` strictly from `A1.Flex`'s secondary private IP `<RELAY_BIND_IP>`** — leaving `A1.Flex`'s primary IP untouched and all co-hosted services uninterrupted.
5. Reassign `<RELAY_PUBLIC_IP>` to `E2.1.Micro`'s VNIC private IP `<FAILOVER_BIND_IP>`.
6. Enable and start `catcher-relay.service` on `E2.1.Micro`:
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now catcher-relay.service
   sudo journalctl -u catcher-relay --since "2 minutes ago" --no-pager
   ```
7. Confirm MOT polling resumes with zero MOT re-whitelisting delay and **zero change needed on Hetzner's Caddy `<RELAY_PUBLIC_IP>` allowlist**.

### Pre-v1 Dry-Run & Rollback-to-`A1.Flex` Checklist

Run this end-to-end test once before full v1 release:

- [ ] Complete steps 1–7 above and verify fresh SIRI ingestion + egress IP equals `<RELAY_PUBLIC_IP>`.
- [ ] Stop `catcher-relay.service` on `E2.1.Micro`.
- [ ] Reverse-remap `<RELAY_PUBLIC_IP>` from `E2.1.Micro` back to `A1.Flex`'s secondary private IP `<RELAY_BIND_IP>`.
- [ ] Confirm `catcher-relay.service` on `A1.Flex` resumes SIRI polling with healthy freshness.
- [ ] Terminate the test `E2.1.Micro` instance **and delete its boot volume** so zero PAYG charges linger.

### Tier-2 Fallback Pointer (GCP `me-west1` Tel Aviv `e2-micro`)

Use **only** if the entire OCI tenancy is unavailable:

- Region/shape: GCP `me-west1` (Tel Aviv), `e2-micro` (`x86_64`), `10 GB pd-standard` boot disk.
- Networking: **MUST** select **`Standard Network Tier`** (`200 GiB/mo` free egress).
- Binary: `catcher-relay-linux-amd64` with `CATCHER_RELAY_BIND_IP` set to the VM's internal IP.
- Approvals/allowlists: Requires either a pre-whitelisted standby IP or MOT re-approval via `ptsupport@mot.gov.il`, **and** updating Hetzner Caddy's `remote_ip` allowlist to `<GCP_RELAY_PUBLIC_IP>`.

---

## 3. MOT Credential Rotation Runbook (`ptsupport@mot.gov.il`)

1. Request a replacement `Key` / `RequestorRef` from `ptsupport@mot.gov.il`.
2. Stage the updated secrets file with strict permissions before editing:
   ```bash
   sudo install -m 0600 -o root -g root /etc/catcher-relay/secrets.env /etc/catcher-relay/secrets.env.new
   sudo editor /etc/catcher-relay/secrets.env.new   # replace CATCHER_RELAY_SIRI_KEY (and alerts auth header if shared)
   sudo chown root:root /etc/catcher-relay/secrets.env.new
   sudo chmod 0600 /etc/catcher-relay/secrets.env.new
   ```
3. Atomically replace the live env file and restart `catcher-relay`:
   ```bash
   sudo mv /etc/catcher-relay/secrets.env.new /etc/catcher-relay/secrets.env
   sudo systemctl restart catcher-relay.service
   ```
4. Verify fresh `SIRI` ingestion:
   ```bash
   sudo journalctl -u catcher-relay --since "1 minute ago" --no-pager
   curl -s http://127.0.0.1:9091/healthz   # if enabled; expect siri_stale: false
   ```
5. Confirm zero references to the retired key remain on disk or in journald (`bash`; store `<OLD_MOT_SIRI_KEY>` temporarily in a `0600 root:root` file rather than shell history).
   - Ensure `/root/.old-key-check` contains **no blank lines** (a trailing or empty line in `grep -f` matches every line!).
   - Run **both** `grep` commands under `sudo` (an unprivileged `grep` after a pipe fails with exit `2` `Permission denied`), and check exit codes explicitly (`0` = match found / leak, `1` = no match / clean, `>=2` = grep error — never mask errors with `|| echo clean`):
   ```bash
   sudo install -m 0600 -o root -g root /dev/null /root/.old-key-check
   sudo editor /root/.old-key-check   # single line: <OLD_MOT_SIRI_KEY>, NO blank lines

   sudo grep -rlF -f /root/.old-key-check /etc/catcher-relay/
   rc=$?
   case "$rc" in
     0) echo "LEAK FOUND in /etc/catcher-relay/ — remove or rotate immediately" ;;
     1) echo "clean: /etc/catcher-relay/" ;;
     *) echo "ERROR: grep failed (exit $rc) — investigate, do NOT treat as clean" ;;
   esac

   sudo journalctl -u catcher-relay --no-pager | sudo grep -qF -f /root/.old-key-check
   jrc=${PIPESTATUS[0]}; grc=${PIPESTATUS[1]}
   if [ "$grc" -eq 0 ]; then
     echo "LEAK FOUND in journald — investigate and rotate logs"
   elif [ "$jrc" -ne 0 ]; then
     echo "ERROR: journalctl failed (exit $jrc) — investigate, do NOT treat as clean"
   elif [ "$grc" -eq 1 ]; then
     echo "clean: journald"
   else
     echo "ERROR: grep failed (exit $grc) — investigate, do NOT treat as clean"
   fi

   sudo rm -f /root/.old-key-check
   ```
   Also delete any obsolete ad-hoc operator env files containing the old key.
