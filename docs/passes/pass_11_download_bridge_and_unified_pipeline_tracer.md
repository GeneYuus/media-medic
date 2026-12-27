# Pass 11: Download Client Bridge & Unified End-to-End Pipeline Tracer

**Goal:** Integrate **SABnzbd** and **RDT-Client / qBittorrent** directly into Media Medic so download completion triggers (`RefreshMonitoredDownloads`) work automatically on any host without hand-edited container scripts, and correlate the entire journey (**Download → *Arr Import → FFprobe → Remux → Atomic Swap → Jellyfin Refresh**) into a single unified **Pipeline Trace**.

**Prerequisite:** Passes 9–10 completed and all tests passing.

---

## 1. Architectural Problem Solved
Previously, instant completion handoff relied on two separate external scripts:
- `SABnzbd/scripts/refresh_arr.py` (mounted inside SABnzbd)
- `/data/db/refresh_arr.sh` (mounted inside RDT-Client with hardcoded Sonarr/Radarr API keys)

That worked on one machine, but required manual script installation, hardcoded credentials, and left Media Medic blind to downloads until Sonarr/Radarr eventually fired an import webhook.

**Pass 11 solves both:**
1. **Native Download Bridge (`backend/download_bridge.py`):** Polls configured SABnzbd and RDT-Client/qBittorrent APIs on a lightweight adaptive interval (fast 5s when downloads are active, relaxed 30s when idle). The moment a download transitions to completed/finished, Media Medic waits a configurable settle delay (default 2s) and POSTs `RefreshMonitoredDownloads` to Sonarr and/or Radarr (with deduplication so each completed hash/nzo_id fires once).
2. **Optional Portable Hook Exporter:** For users who still want OS-level zero-poll triggers inside SABnzbd or RDT-Client, Media Medic exposes a single webhook receiver (`POST /api/pipeline/download-complete`) plus a one-click generator for tiny secret-bearing shell/Python stub scripts that simply ping Media Medic—never embedding Sonarr/Radarr API keys in download clients.
3. **Unified Pipeline Tracer (`backend/pipeline_tracer.py`):** Correlates a release from download queue → `*Arr` webhook intake → FFmpeg remux job → Jellyfin Gatekeeper refresh into one cohesive timeline row (`pipeline_traces`) with stage timestamps and elapsed durations.

---

## 2. Subagent Breakdown

### Subagent A — SQLite Schema (`backend/db.py`)
Add idempotent SQLite tables:
1. `download_bridge_seen (client_type, external_id, title, category, state, arr_refresh_sent_at, first_seen_at, updated_at, PRIMARY KEY (client_type, external_id))`
2. `pipeline_traces (id, trace_key, title, media_type, source_client, external_download_id, arr_source, arr_event_id, video_file_id, remux_job_id, file_path, current_stage, status, progress_pct, roku_status, jellyfin_refreshed, jellyfin_status_code, started_at, updated_at, completed_at, error_message, stages_json)`
   - Canonical stages in order:
     `downloading` → `downloaded` → `arr_refresh_triggered` → `imported` → `probing` → `remux_queued` → `remuxing` → `swapping` → `jellyfin_refreshing` → `ready` (or `failed` / `skipped_loop`).

### Subagent B — Download Client Connectors & Bridge (`backend/download_bridge.py`)
1. **SABnzbd Connector:**
   - Queries `mode=queue` and `mode=history&limit=20` via `SABNZBD_URL` + `SABNZBD_API_KEY`.
   - Maps categories (`tv`, `sonarr` → Sonarr; `movies`, `radarr` → Radarr; unknown → both).
   - Detects newly `Completed` history items not yet marked `arr_refresh_sent_at` in `download_bridge_seen`.
2. **RDT-Client / qBittorrent Connector:**
   - Authenticates via qBittorrent WebUI v2 cookie session (`/api/v2/auth/login`), auto-reauthenticating on `403`.
   - Queries `/api/v2/torrents/info` to track active downloads (`downloading`, `metaDL`, progress %) and completed states (`uploading`, `stalledUP`, `pausedUP`, `stoppedUP`, `forcedUP`, `progress >= 1.0`).
   - Gracefully tolerates RDT-Client quirks (empty auth when auth is disabled, Premiumize cloud-caching states).
3. **Instant `*Arr` Dispatcher:**
   - Sends `POST /api/v3/command` with `{"name": "RefreshMonitoredDownloads"}` to the target `*Arr` service(s) after settle delay (default `2s`), throttled with a 5-second coalesce window so multi-episode packs don't spam Sonarr.
4. **Adaptive Background Loop:**
   - Registered in FastAPI `lifespan` when either `SABNZBD_URL` or `QBIT_URL` is configured.
   - Polls every `5s` when active downloads exist; backs off to `30s` when queues are empty.

### Subagent C — Unified Pipeline Tracer & Wiring (`backend/pipeline_tracer.py`, `backend/arr_client.py`, `backend/video_worker.py`, `backend/main.py`)
1. **Correlation Engine (`backend/pipeline_tracer.py`):**
   - Creates/updates a `pipeline_traces` entry when a download starts or completes in `DownloadBridge`.
   - Matches incoming Sonarr/Radarr webhooks (`arr_client.py`) to an open trace by normalized title/episode token or recent download window (or creates a new trace starting at `imported` for manual/untracked imports).
   - Updates the trace through `probing`, `remux_queued`, `remuxing` (with live `progress_pct`), `swapping`, and `jellyfin_refreshing` → `ready` (recording `jellyfin_status_code` from both the `DIRECT_PLAY_READY` fast-path and post-remux swap path).
2. **API Routes (`backend/main.py`):**
   - `GET /api/pipeline/traces` — paginated unified timeline traces (filterable by `status`, `media_type`, `active_only`).
   - `GET /api/pipeline/traces/{trace_id}` — full trace detail with `stages_json` timestamps, download client info, webhook record, video metadata, and remux job details.
   - `GET /api/pipeline/downloads` — live combined queue snapshot from SABnzbd + RDT-Client/qBittorrent (plus connector health).
   - `POST /api/pipeline/download-complete` — optional instant webhook trigger (protected by `ARR_WEBHOOK_SECRET` when set) that immediately marks a download completed and dispatches `RefreshMonitoredDownloads`.
   - `GET /api/pipeline/hook-scripts/{client}` (`sabnzbd` | `rdtclient`) — returns ready-to-use, secret-free portable completion stub scripts pointing to `<public_media_medic_url>/api/pipeline/download-complete`.

### Subagent E — Automated QA (`tests/test_mm_pass11.py`)
Write `tests/test_mm_pass11.py` covering:
1. SABnzbd queue → history completion triggers `RefreshMonitoredDownloads` to the right `*Arr` app exactly once (idempotent across subsequent polls).
2. RDT-Client / qBittorrent cookie auth + completed torrent triggers `RefreshMonitoredDownloads` once and handles `403` re-login cleanly.
3. End-to-end correlated trace test (path A — `DIRECT_PLAY_READY`): `downloading` → `downloaded` → `arr_refresh_triggered` → `imported` → `jellyfin_refreshing` → `ready` with `jellyfin_refreshed=True` and zero remux job.
4. End-to-end correlated trace test (path B — `REMUX_AUDIO_ONLY`): holds `jellyfin_refreshed=False` during `imported` / `remuxing` / `swapping` and flips to `ready` + `jellyfin_refreshed=True` only after swap completes.
5. `POST /api/pipeline/download-complete` validates optional `ARR_WEBHOOK_SECRET` and triggers `*Arr` refresh.
6. Portable hook script generator outputs valid scripts containing zero Sonarr/Radarr API keys.

---

## 3. Acceptance Criteria
- All tests in `tests/test_mm_pass11.py` + all prior passes pass (`fail=0`, `err=0`).
- Zero hardcoded `*Arr` keys are needed inside SABnzbd or RDT-Client containers.
- Every download through Jellyfin refresh is traceable end-to-end under a single `pipeline_traces` record.
