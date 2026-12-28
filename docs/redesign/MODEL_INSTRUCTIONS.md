# Media Medic — Master Model Instructions & Pass One-Liners (Passes 12–16)

**Repository:** `GeneYuus/media-medic` (`https://github.com/GeneYuus/media-medic`)  
**Local Host Path:** `D:\Jellyserve\music-curator\src`  
**Verified Baseline Commit:** `9f89027` (`main`, includes `docs/redesign/` from `bf45420` and Seerr profile-gated auto-search)  
**GitHub Redesign Docs:** `https://github.com/GeneYuus/media-medic/tree/main/docs/redesign`

---

## Quick Copy-Paste One-Liners (By Pass)

Use these one-liners in any coding session to kick off a pass immediately using the files already pushed to `docs/redesign/` on `main`:

- **Pass 12 (State Machine & Idempotent Webhooks):**  
  `Read docs/redesign/00-shared-preamble.md and implement Pass 12 (Sections 12.1-12.4) in docs/redesign/pass-12-pipeline-state-machine.md on GeneYuus/media-medic (baseline 9f89027): add the canonical stage enum + fallback mapper, idempotent Sonarr/Radarr/Seerr webhook deduplication with Test ping normalization, stale-trace reconciler, and passing tests/test_mm_pass12.py without breaking existing tests.`

- **Pass 13 (Pipeline Doctor & Zero-Drift Wiring):**  
  `Read docs/redesign/00-shared-preamble.md and implement Pass 13 (Sections 13.1-13.4) in docs/redesign/pass-13-pipeline-doctor.md on GeneYuus/media-medic: add GET /api/doctor parity/mount/heartbeat checks, idempotent POST /api/doctor/sync-arr-webhooks (dry_run support, preserving Jellyfin), optional MM_WEBHOOK_SECRET auth + hook script sync, and passing tests/test_mm_pass13.py.`

- **Pass 14 (C: SSD Staging, Disk-Guard & Wipe Staging Fix):**  
  `Read docs/redesign/00-shared-preamble.md and implement Pass 14 (Sections 14.1-14.4) in docs/redesign/pass-14-staging-disk-guard.md on GeneYuus/media-medic: add C:/D: disk-space circuit breaker, atomic .mm.part cross-volume move helper, fix Wipe All Staging Backups to recursively clear leftovers while preserving /staging/sabnzbd and /staging/rdtclient, add /api/staging/status + /api/staging/cleanup, and passing tests/test_mm_pass14.py.`

- **Pass 15 (Downloader Completion Bus & Real-Time Pipeline):**  
  `Read docs/redesign/00-shared-preamble.md and implement Pass 15 (Sections 15.1-15.4) in docs/redesign/pass-15-downloader-bus-and-ui.md on GeneYuus/media-medic: add unified POST /api/hooks/download-complete with Arr RefreshMonitoredDownloads + trace correlation, read-only /hooks:ro-safe hook generators, unified SSE streaming (/api/webhooks/live + /api/pipeline/stream) + Are.na-style pipeline timeline UI, and passing tests/test_mm_pass15.py.`

- **Pass 16 (Telegram Card Sync, Simulator & Regression Harness):**  
  `Read docs/redesign/00-shared-preamble.md and implement Pass 16 (Sections 16.1-16.4) in docs/redesign/pass-16-telegram-simulator-and-tests.md on GeneYuus/media-medic: add stateful SQLite-backed @MedicMediaBot #active card editing/auto-close + POST /api/telegram/reconcile-active, dry-run POST/DELETE /api/pipeline/simulate, hardened GET /api/health + curl Docker HEALTHCHECK, and passing tests/test_mm_pass16.py.`

### Optional Single-Section Surgical One-Liner (Hotfix Example)
- **Section 14.3 Only (Wipe All Staging Backups Fix):**  
  `Read docs/redesign/00-shared-preamble.md and implement ONLY Section 14.3 from docs/redesign/pass-14-staging-disk-guard.md: fix Wipe All Staging Backups to recursively remove leftover files/dirs in /staging while preserving /staging/sabnzbd, /staging/rdtclient, and active job files, return deleted_files/deleted_dirs/freed_bytes/skipped_active/errors, and add unit tests.`

---

## Shared System Preamble (Always Enforce)

### 0.1 Application Identity & Stack
- **Container & Port:** `media-medic` on port `3090` (protected by `dev.quenary.tugtainer.protected: "true"`).
- **Backend:** Python 3.12 + FastAPI.
- **Frontend:** React + Vite + TypeScript static bundle served directly by FastAPI (no Next.js, Node SSR, Redis, or Postgres).
- **Database:** Single SQLite WAL database resolved via `get_db_path()` (`MEDIA_MEDIC_DB_PATH` -> `MUSIC_CURATOR_DB_PATH` -> `/data/music_curator.db` / `/data/media_medic.db`).

### 0.2 Storage & Mount Architecture
- **Host OS:** Windows running Docker Desktop; operator scripts target **PowerShell 5.1**.
- **Hot `C:` SSD Staging & Remux Mounts:**
  - `/staging` (`rw`) -> `C:/Temp/media-medic` (shared with `sabnzbd` at `/staging/sabnzbd` and `rdtclient` at `/staging/rdtclient`)
  - `/remux-work` (`rw`) -> `C:/Jellyserve/RemuxWork`
  - `/remux-out` (`rw`) -> `C:/Jellyserve/RemuxOut` (shared with `sonarr` and `radarr`)
- **Permanent `D:` Media Library Mounts:**
  - `/media/movies` (`rw`) -> `D:/Jellymedia/Movies`
  - `/media/tv` (`rw`) -> `D:/Jellymedia/TV`
  - `/media/music` (`rw`) & `/music/jellyfin` (`rw`) -> `D:/Jellymedia/Music`
- **Read-Only Downloader Hooks:**
  - `/hooks` (`ro`) -> `D:/Jellyserve/jellyserve-stack/scripts/hooks` (mounted into `sabnzbd` and `rdtclient`). Scripts **must never** write temp files or `__pycache__` into `/hooks`.
- **Backups:** `/control4` (`rw`) -> `D:/Control4/Backups`.

### 0.3 Preservation & Safety Rules
1. **Sonarr (`8989`) & Radarr (`7878`) Parity:** Identical stage progression, webhook handling, and error reporting.
2. **Preserve Existing Functionality:**
   - Music Curator (`/music/jellyfin`, `/data/rollback_art`)
   - Seerr webhook (`POST /api/webhooks/seerr`) and profile-gated auto-search (`_maybe_trigger_seerr_profile_search`, `MEDIA_MEDIC_SEERR_AUTO_MOVIE_PROFILES`, `MEDIA_MEDIC_SEERR_AUTO_TV_PROFILES`, default `{4, 6}`)
   - Jellyfin refresh (`http://jellyfin:8096`)
   - Control4 backup paths (`/control4`)
   - Live CLI SSE feed (`GET /api/webhooks/live`)
   - Tugtainer protection labels (`dev.quenary.tugtainer.protected: "true"`)
3. **Zero Destructive DB Migrations:** Every SQLite change must be strictly additive (`CREATE TABLE IF NOT EXISTS` + `_add_column_if_missing()`).

### 0.4 Testing & CI Discipline
- Keep all existing unit tests green and add `tests/test_mm_pass{N}.py` for every pass.
- Keep GitHub Actions (`ci.yml` frontend build + backend pytest, and `docker-publish.yml`) green.
- Never commit `*.bak.*` files or temporary artifacts.

---

## Pass 12 — Canonical Pipeline State Machine & Idempotent Webhook Ingestion
*Reference: `docs/redesign/pass-12-pipeline-state-machine.md`*

- **12.1 Canonical Stage Schema & Fallback Mapper:** Define one authoritative stage enum (`requested`, `grabbed`, `downloading`, `downloaded`, `importing`, `imported`, `remuxing`, `indexed`, `complete`, `stalled`, `failed`) shared by backend, SSE, and UI. Normalize all null/legacy/unknown DB stage values through `normalize_stage()` so the UI never receives `undefined`. Record structured `stage_reason` on `stalled`/`failed`.
- **12.2 Idempotent Webhook Ingestion & Test Ping Normalization:** Deduplicate `POST /api/webhooks/{sonarr,radarr,seerr}` via deterministic key `(source, eventType, mediaId_or_episodeId, filePath_or_downloadId)` within `WEBHOOK_DEDUPE_SECONDS` (default `120`), returning `200 OK` + `{"status": "duplicate_ignored"}` on duplicates. Record `Test` webhooks as health pings without creating active traces.
- **12.3 Stale-Trace Reconciliation Worker:** Background reconciler every 5 minutes inspects active traces older than `STALE_TRACE_MINUTES` (default `30`), cross-checks Sonarr/Radarr + Jellyfin, auto-completes indexed items, or transitions stuck items to `stalled` with root-cause reasons.
- **12.4 Verification:** Add `tests/test_mm_pass12.py` verifying deduplication, `Test` ping isolation, legacy stage normalization, and stale-trace reconciliation.

---

## Pass 13 — Self-Healing "Pipeline Doctor" & Zero-Drift Wiring Engine
*Reference: `docs/redesign/pass-13-pipeline-doctor.md`*

- **13.1 Diagnostics (`GET /api/doctor`):** Audit and return `pass`/`warn`/`fail` checks for Sonarr/Radarr reachability + API keys, webhook parity (single `Media Medic` webhook with `onDownload`/`onUpgrade`/`onRename`, zero duplicates), Jellyfin reachability, downloader hook heartbeats (`sabnzbd`, `rdtclient`), and mount writability (`/staging`, `/remux-work`, `/remux-out`, `/media/*`, `/music/jellyfin`).
- **13.2 One-Click Arr Webhook Repair (`POST /api/doctor/sync-arr-webhooks`):** Idempotently create/update `Media Medic` webhooks on Sonarr and Radarr, delete duplicate `media-medic` entries while leaving `Jellyfin` untouched, fire test pings, and support `?dry_run=true`.
- **13.3 Optional Shared Secret Hardening (`MM_WEBHOOK_SECRET`):** When set, enforce `X-Media-Medic-Secret` header or `?secret=` query param (`401` on mismatch); when unset, allow local network traffic with a `warn` check in Doctor. Reflect secret handling dynamically in `/api/pipeline/hook-scripts/{client}`.
- **13.4 Verification:** Add `tests/test_mm_pass13.py` covering Doctor audits, repair diffs, and secret enforcement.

---

## Pass 14 — `C:` SSD Staging Orchestrator, Disk-Guard & Wipe Staging Fix
*Reference: `docs/redesign/pass-14-staging-disk-guard.md`*

- **14.1 Disk-Space Telemetry & Circuit Breaker:** Monitor free/used space on `C:` (`/staging`, `/remux-work`, `/remux-out`) and `D:` (`/media/*`). Enforce `C_MIN_FREE_GB` (default `25`) and `D_MIN_FREE_GB` (default `50`), plus `1.2x` source-size preflight on `C:`. Pause jobs (`paused_low_disk`) and alert via SSE + Telegram before risking partial writes.
- **14.2 Atomic Cross-Volume Handoff (`backend/staging_fs.py`):** Copy `C:` <-> `D:` via `<target>.mm.part`, verify byte size + fast head/tail hash, atomically rename into place, then remove `C:` source. Clean up `.mm.part` on error without touching source.
- **14.3 Fix "Wipe All Staging Backups" & Orphan Sweeper:** Recursively remove leftover backup files, nested dirs, and stale artifacts in `/staging` (and `/remux-work` when requested), clearing read-only attributes where needed, while **strictly preserving** `/staging/sabnzbd`, `/staging/rdtclient`, and files owned by active jobs. Return `deleted_files`, `deleted_dirs`, `freed_bytes`, `skipped_active`, and `errors`. Add `GET /api/staging/status` and `POST /api/staging/cleanup?dry_run=true|false` (`STAGING_ORPHAN_HOURS`, default `24`).
- **14.4 Verification:** Add `tests/test_mm_pass14.py` covering low-disk circuit breaker, interrupted copy cleanup, and thorough staging wipe behavior.

---

## Pass 15 — Instant Downloader Completion Bus & Real-Time Pipeline
*Reference: `docs/redesign/pass-15-downloader-bus-and-ui.md`*

- **15.1 Unified Downloader Hook (`POST /api/hooks/download-complete`):** Accept standardized payloads from `sabnzbd` and `rdtclient` (`client`, `category`, `title`, `download_id`, `path`, `status`, `size_bytes`), advance trace to `downloaded`, trigger targeted `RefreshMonitoredDownloads` on Sonarr/Radarr with short exponential retry, and correlate the incoming Arr `Download` webhook to the same trace ID.
- **15.2 Read-Only Safe Hook Generators (`/hooks:ro`):** Update `GET /api/pipeline/hook-scripts/{sabnzbd,rdtclient}` to emit zero-dependency scripts (Python stdlib / POSIX `sh`) that never write to `/hooks`, honor optional `MM_WEBHOOK_SECRET`, log one-line outcomes, and exit `0` on transient network errors so good downloads aren't flagged as failed.
- **15.3 Live SSE & Unified TV/Movie Timeline UI:** Keep `GET /api/webhooks/live` intact for Termius `curl.exe -N`, add structured `GET /api/pipeline/stream` with polling fallback, and upgrade the Are.na-style Pipeline view with filter chips (`Active`, `Stalled`, `Completed`, `TV`, `Movies`, `Music`), stage progress bars, downloader badges, and inline operator actions (**Trigger Arr Refresh**, **Trigger Jellyfin Scan**, **View Raw Payloads**, **Dismiss**).
- **15.4 Verification:** Add `tests/test_mm_pass15.py` verifying downloader-to-Arr trace correlation, `:ro`-safe script syntax (`py_compile` to `/tmp`, `sh -n`), and SSE payloads.

---

## Pass 16 — Stateful Telegram Cards, Synthetic Simulator & Regression Harness
*Reference: `docs/redesign/pass-16-telegram-simulator-and-tests.md`*

- **16.1 Stateful Telegram `#active` Card Lifecycle (`@MedicMediaBot`):** Persist `(trace_id, telegram_chat_id, telegram_message_id, card_state)` in SQLite. Edit one card in place per item with debounced progress updates, auto-close with final summary on `complete`, add `POST /api/telegram/reconcile-active` to clear orphaned `#active` cards (e.g., stuck `#20`), and add inline buttons on stalled/failed cards (**Retry Arr Refresh**, **Scan Jellyfin**, **Dismiss**).
- **16.2 Synthetic End-to-End Simulator (`POST /api/pipeline/simulate`):** Walk dry-run TV (`sonarr` + `sabnzbd`) or Movie (`radarr` + `rdtclient`) traces through every stage without modifying `/media/*`, tagged `is_synthetic = 1`, with `DELETE /api/pipeline/simulate` cleanup.
- **16.3 Regression Suite & Docker `HEALTHCHECK`:** Add `tests/test_mm_pass16.py` covering full offline E2E regression flows, harden `GET /api/health` (DB read/write + mount checks), and ensure `Dockerfile` runs `curl -fsS http://127.0.0.1:3090/api/health || exit 1`.
- **16.4 Verification:** Confirm `docker exec media-medic pytest` passes 100%, `docker inspect --format '{{.State.Health.Status}}' media-medic` reports `healthy`, and GitHub Actions (`ci.yml`, `docker-publish.yml`) pass on `main`.
