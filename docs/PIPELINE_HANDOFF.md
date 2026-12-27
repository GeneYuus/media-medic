# Media Medic — Automated Media Pipeline Handoff & Portability Architecture

**Repository:** `GeneYuus/media-medic`  
**Verified Baseline Commit:** `2a50d27` (`main`, 53/53 unit tests passing)  
**Last Updated:** 2026-12-27  

---

## 1. Executive Summary

Media Medic acts as the **single quality & compatibility gatekeeper** between automated download/organization tools (`Prowlarr`, `SABnzbd`, `RDT-Client` / qBittorrent, `Sonarr`, `Radarr`) and playback servers (`Jellyfin`, Roku, browsers, AVR/Control4 clients).

The core architectural guarantee is the **Jellyfin Gatekeeper Invariant**:

> **Jellyfin must never index an intermediate, un-remuxed download.**  
> Every newly imported movie or episode is inspected by Media Medic first. If the file already meets playback compatibility (`DIRECT_PLAY_READY`), Media Medic refreshes Jellyfin immediately. If audio remuxing or track-ordering is required, Media Medic holds the Jellyfin refresh until staged FFmpeg remuxing, post-copy verification, and atomic swap complete.

---

## 2. Current Verified End-to-End Pipeline (Baseline `2a50d27`)

```text
[Manual Release Approval: nzb360 / Seerr / *Arr UI]
        │
        ├── Usenet (NZB) ──► SABnzbd (:8080) ──► Instant RefreshMonitoredDownloads
        └── Torrent/Debrid ─► RDT-Client (:6500) ─► Instant RefreshMonitoredDownloads
                                     │
                                     ▼
                       Sonarr (:8989) / Radarr (:7878)
                   (Import & normalize into /data/TV or /data/Movies)
                   (Jellyfin Connect: onDownload=False, onUpgrade=False;
                    onRename=True, onDelete=True)
                                     │
                     POST /api/webhooks/{sonarr|radarr}
                                     ▼
                           Media Medic (:3090)
                ┌────────────────────┴────────────────────┐
                │                                         │
       [DIRECT_PLAY_READY]                     [REMUX_AUDIO_ONLY / NEEDS_FIX]
                │                                         │
                ▼                                         ▼
   Immediate Jellyfin Refresh              Staged FFmpeg Remux (/staging)
   (scope: movies | tv, HTTP 204)          + Live-Editing Telegram Card
                                           + SSE Stream (/api/webhooks/live)
                                           + Backup Move → Verified .tmp Copy
                                           + Atomic Replace + Loop Guard
                                                          │
                                                          ▼
                                           Post-Swap Jellyfin Refresh
                                           (Authorization: MediaBrowser Token)
```

### Verified Capabilities in `main` (`2a50d27`)

| Area | Status | Implementation |
| --- | --- | --- |
| **Media Medic Webhook Intake** | Verified | `backend/arr_client.py` (`/api/webhooks/sonarr`, `/api/webhooks/radarr`) with post-swap mtime loop guard |
| **Docker Path Translation** | Verified | `DEFAULT_ARR_PATH_MAPS` in `backend/config.py` (`/data/Movies=/media/movies`, `/data/TV=/media/tv`, `/movies=/media/movies`, `/tv=/media/tv`) + `ARR_PATH_MAPS` env override |
| **Jellyfin Gatekeeper** | Verified | `_maybe_refresh_jellyfin_direct_play()` in `backend/arr_client.py` + post-remux refresh in `backend/video_worker.py`; Sonarr/Radarr Jellyfin Connect set to `onDownload=False`, `onUpgrade=False` |
| **Jellyfin v12.4+ Auth** | Verified | Canonical `Authorization: MediaBrowser Token="<key>"` header in `backend/sync.py` (line 96), verified HTTP `204` for both `movies` and `tv` scopes |
| **Staged Cross-Drive Atomic Swap** | Verified | `safe_cross_drive_swap()` in `backend/video_worker.py`: backup move off media drive → verified `.tmp` copy (exact byte size, 12-slice nonzero check, `ffprobe` validation) → atomic `os.replace` |
| **Restart-Safe Runtime Settings** | Verified | `.env` defaults + `/data/runtime_settings.json` persistence (`ARR_AUTO_REMUX_ON_IMPORT`, `KEEP_LOSSLESS_AUDIO_DEFAULT`, `FOREIGN_DEFAULT_AUDIO`, `ALWAYS_USE_STAGING`) |
| **Headless Live Tracking** | Verified | `backend/webhook_tracker.py`: SSE stream (`GET /api/webhooks/live`), JSON snapshot (`GET /api/webhooks/status`), live-editing Telegram progress cards |
| **Automated Test Suite** | Verified | **53/53 passing** (`fail=0`, `err=0`) including `tests/test_jellyfin_gate.py`, `tests/test_mm_pass4.py`, `tests/test_mm_pass5.py`, `tests/test_webhook_tracker.py` |

---

## 3. Portability Audit: Is This Limited to One Home Network?

**Short answer: No—the core Media Medic application is already container-native, and Passes 9–13 remove every remaining host-specific script so anyone on any OS or network can deploy it.**

### What Was Host-Specific During Initial Setup vs. How Passes 9–13 Make It Universal

| Component | Previous Host-Specific Form | Portable Integrated Form (Passes 9–13) |
| --- | --- | --- |
| **Prowlarr Hanging-Tracker Watchdog** | Windows PowerShell script (`prowlarr-watchdog.ps1`) + Windows Task Scheduler | **Pass 10:** Native cross-platform `asyncio` scheduler inside Media Medic (`backend/prowlarr_watchdog.py`) with SQLite history and Web UI controls |
| **Instant Download Completion Trigger** | Container-mounted shell/Python scripts (`refresh_arr.sh`, `refresh_arr.py`) with static URLs/API keys | **Pass 11:** Native `DownloadBridge` (`backend/download_bridge.py`) polling/bridging SABnzbd & RDT-Client/qBittorrent APIs + optional auto-generated portable script export |
| **Sonarr/Radarr/Jellyfin Wiring** | Ad-hoc PowerShell REST calls run manually from a terminal | **Pass 9:** Built-in `StackProvisioner` (`backend/stack_provisioner.py`) with one-click **Auto-Wire** & drift audit from Media Medic's API/UI |
| **Network Addressing** | Mixed localhost/LAN/Tailscale hostnames | **Pass 9 & 13:** Standard Docker DNS defaults (`http://sonarr:8989`, `http://radarr:7878`, `http://prowlarr:9696`, `http://jellyfin:8096`) overridable to any LAN IP, Tailscale MagicDNS, or reverse-proxy HTTPS URL |
| **Media Mount Paths** | Windows bind mounts (`D:/Media/...`) | **Pass 9:** Arbitrary host mounts via `.env` (`HOST_MOVIES_DIR`, `HOST_TV_DIR`, `HOST_MUSIC_DIR`, `HOST_STAGING_DIR`) + interactive `ARR_PATH_MAPS` validator |
| **Linux vs. Windows `inotify`** | Windows Docker Desktop drops cross-container `inotify` events | **Baseline + Pass 9:** API-driven Jellyfin refresh works identically on Linux, Windows Docker Desktop, macOS, Unraid, TrueNAS Scale, and Synology |

---

## 4. Five-Agent Architectural Synthesis

To design the cleanest path from baseline `2a50d27` to a turnkey, open-source-ready Media Medic platform, five specialist viewpoints shaped Passes 9–13:

1. **Agent 1 — Portability & Network-Agnostic Systems Architect:** Eliminates all OS-specific scripts, hardcoded IPs, and host paths; introduces `.env.example`, multi-profile `docker-compose.example.yml`, strict secret redaction, and cross-platform volume/path validation.
2. **Agent 2 — Backend Pipeline & Module Consolidation Architect:** Pulls external operational scripts (Prowlarr Watchdog, SABnzbd/RDT-Client completion hooks, `*Arr`/Jellyfin API wiring) directly into Media Medic's FastAPI + SQLite WAL core as cohesive, testable modules.
3. **Agent 3 — Notification, Observability & Live Telemetry Architect:** Unifies webhook intake, download tracking, FFmpeg progress, Jellyfin refreshes, and watchdog events onto one `Last-Event-ID`-capable SSE bus (`/api/pipeline/live`) and multi-channel notifier (live-editing Telegram, ntfy, Discord, generic webhooks).
4. **Agent 4 — Frontend UX & `loc.al` Design System Architect:** Preserves 100% visual parity with `loc.al` / `@aredotna/tokens` (`areal.woff2`, 4 palettes `light`/`dark`/`dawn`/`dusk`, 1px hairline borders, `tabular-nums`, stationary opacity-only motion, 2-Layer Progressive Disclosure) while adding mobile/nzb360-friendly Pipeline Live, Setup Wizard, Indexer Watchdog, and Settings panels.
5. **Agent 5 — Open-Source Packaging, Security & CI/QA Architect:** Enforces zero-secret hygiene, GitHub Actions CI (Python unit tests + Vite TypeScript build + secret-pattern lint), and dedicated pass test suites (`test_mm_pass9.py` through `test_mm_pass13.py`) preserving 100% pass rate across all prior tests.

---

## 5. Roadmap: Passes 9–13

| Pass | File | Primary Scope | Key Modules & Deliverables |
| --- | --- | --- | --- |
| **Pass 9** | `docs/passes/pass_09_portable_config_and_stack_provisioner.md` | Portability, Config & Auto-Wiring | `backend/stack_provisioner.py`, `ARR_PATH_MAPS` probe, Jellyfin Gatekeeper drift audit, `.env.example`, `docker-compose.example.yml`, `tests/test_mm_pass9.py` |
| **Pass 10** | `docs/passes/pass_10_native_prowlarr_indexer_watchdog.md` | Native Prowlarr Watchdog | `backend/prowlarr_watchdog.py`, SQLite `indexer_watchdog_*` tables, asyncio scheduler, timeout suspension + `ApplicationIndexerSync`, one-click re-enable, `tests/test_mm_pass10.py` |
| **Pass 11** | `docs/passes/pass_11_download_bridge_and_unified_pipeline_tracer.md` | Download Bridge & E2E Tracer | `backend/download_bridge.py`, `backend/pipeline_tracer.py`, SABnzbd + RDT-Client/qBittorrent connectors, `RefreshMonitoredDownloads` dispatch, correlated `pipeline_traces`, `tests/test_mm_pass11.py` |
| **Pass 12** | `docs/passes/pass_12_multi_channel_notifications_and_sse_hub.md` | Multi-Channel Alerts & SSE Hub | `backend/notifications.py`, upgraded `backend/webhook_tracker.py`, Telegram live-edit cards, ntfy, Discord, generic webhook, `/api/pipeline/live` with `Last-Event-ID`, `tests/test_mm_pass12.py` |
| **Pass 13** | `docs/passes/pass_13_arena_pipeline_ui_setup_wizard_and_github_ci.md` | `loc.al` UI, Setup Wizard & CI | React tabs (`PipelineLive`, `SetupWizard`, `IndexerWatchdog`, `NotificationsSettings`), nzb360 mobile responsiveness, `.github/workflows/ci.yml`, `README.md`, `tests/test_mm_pass13.py` |

---

## 6. Environment Variable Reference (Portable)

All secrets must remain in `.env` (gitignored) or local `/data/runtime_settings.json` (persistent volume). Never commit real tokens or private IPs.

```dotenv
# --- Core Paths (Container Defaults) ---
TZ=UTC
MEDIA_MEDIC_DB_PATH=/data/media_medic.db
MUSIC_ROOT=/media/music
MOVIES_ROOT=/media/movies
TV_ROOT=/media/tv
STAGING_ROOT=/staging
ALWAYS_USE_STAGING=true

# --- Path Translation (*Arr container path -> Media Medic container path) ---
ARR_PATH_MAPS=/data/Movies=/media/movies,/data/TV=/media/tv,/movies=/media/movies,/tv=/media/tv

# --- Automatic Remux Policy ---
ARR_AUTO_REMUX_ON_IMPORT=true
KEEP_LOSSLESS_AUDIO_DEFAULT=true
FOREIGN_DEFAULT_AUDIO=original
ARR_WEBHOOK_SECRET=

# --- Downstream & Upstream Service Connectors (Docker DNS or any reachable URL) ---
JELLYFIN_URL=http://jellyfin:8096
JELLYFIN_API_KEY=
SONARR_URL=http://sonarr:8989
SONARR_API_KEY=
RADARR_URL=http://radarr:7878
RADARR_API_KEY=
PROWLARR_URL=http://prowlarr:9696
PROWLARR_API_KEY=
SABNZBD_URL=http://sabnzbd:8080
SABNZBD_API_KEY=
QBIT_URL=http://rdtclient:6500
QBIT_USERNAME=
QBIT_PASSWORD=

# --- Prowlarr Watchdog (Pass 10) ---
PROWLARR_WATCHDOG_ENABLED=true
PROWLARR_WATCHDOG_INTERVAL_MINUTES=360
PROWLARR_WATCHDOG_TIMEOUT_SECONDS=15
PROWLARR_WATCHDOG_PROTECTED_INDEXERS=NZBgeek

# --- Notifications (Pass 12) ---
TELEGRAM_BOT_TOKEN=
TELEGRAM_CHAT_ID=
NTFY_URL=
NTFY_TOPIC=
NTFY_TOKEN=
DISCORD_WEBHOOK_URL=
MM_STATUS_WEBHOOK_URL=
```

---

## 7. Quick-Start Verification Commands

Run the full unit test suite inside the built container from the repository root:

```bash
docker run --rm -w /work -e PYTHONPATH=/work \
  -v "$(pwd):/work:ro" jellyserve-media-medic \
  python3 -m unittest discover -s /work/tests -t /work/tests -p "test_*.py"
```

Verify live runtime configuration and Jellyfin gatekeeper health:

```bash
curl -fsS http://127.0.0.1:3090/api/health
curl -fsS http://127.0.0.1:3090/api/settings/runtime
curl -fsS http://127.0.0.1:3090/api/webhooks/status
```
