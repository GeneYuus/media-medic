# Pass 10: Native Cross-Platform Prowlarr Indexer Watchdog

**Goal:** Absorb the Windows-only `prowlarr-watchdog.ps1` + Windows Scheduled Task directly into **Media Medic** as a cross-platform `asyncio` module (`backend/prowlarr_watchdog.py`) so hanging torrent trackers are automatically suspended and synced to Sonarr/Radarr on **any OS** (Linux, Windows, macOS, NAS) with full history, latency telemetry, and one-click recovery.

**Prerequisite:** Pass 9 completed and all tests passing.

---

## 1. Why This Belongs Inside Media Medic
- Prowlarr's default indexer timeout (~100s) exceeds mobile clients like `nzb360` (~60s), causing interactive manual searches to hang whenever a single public torrent tracker stalls behind Cloudflare or goes offline.
- When indexers are configured for **Interactive / Manual Search only** (`enableRss=False`, `enableAutomaticSearch=False`), Prowlarr never background-tests them.
- Moving the watchdog inside Media Medic removes the Windows Scheduled Task dependency, works on any network pointing to `PROWLARR_URL`, logs every test latency in SQLite, and emits alerts through Media Medic's notification hub (Pass 12).

---

## 2. Subagent Breakdown

### Subagent A — SQLite Schema & Persistent Config (`backend/db.py`, `backend/config.py`)
1. Add persistent watchdog settings (env defaults + `/data/runtime_settings.json` overrides):
   - `prowlarr_watchdog_enabled` (bool, default `True` when `PROWLARR_URL` + `PROWLARR_API_KEY` are set)
   - `prowlarr_watchdog_interval_minutes` (int, default `360` [6 hours], min `15`)
   - `prowlarr_watchdog_timeout_seconds` (float, default `15.0`, range `3.0`–`60.0`)
   - `prowlarr_watchdog_protect_usenet` (bool, default `True` — never suspends Usenet indexers)
   - `prowlarr_watchdog_protected_names` (list[str], default `["NZBgeek"]` — case-insensitive substring/exact pin list)
   - `prowlarr_watchdog_auto_reenable_probe` (bool, default `False` — optional periodic recovery check for previously watchdog-suspended trackers)
2. Add idempotent SQLite tables in `backend/db.py`:
   - `indexer_watchdog_runs (id, trigger_source, started_at, finished_at, tested_count, healthy_count, suspended_count, skipped_count, synced_to_arrs, status, error_message)`
   - `indexer_watchdog_events (id, run_id, indexer_id, indexer_name, protocol, outcome, latency_ms, http_status, reason, action_taken, created_at)`
     - `outcome`: `ok` | `timeout` | `error` | `skipped_protected` | `skipped_disabled` | `reenabled`
     - `action_taken`: `none` | `suspended` | `reenabled` | `would_suspend` (dry-run)

### Subagent B — Watchdog Engine & Scheduler (`backend/prowlarr_watchdog.py`)
1. Implement `run_prowlarr_watchdog_sweep(*, db_path, settings, trigger_source="manual", dry_run=False, client=None)`:
   - Calls `GET {PROWLARR_URL}/api/v1/indexer` with `X-Api-Key`.
   - Filters indexers:
     - Skips already disabled indexers (`enable == False`) unless `auto_reenable_probe` is explicitly requested for a tracker previously suspended by Media Medic.
     - Skips protected indexers (`protocol == "usenet"` when `protect_usenet=True`, or name matching `protected_names`).
   - Tests each eligible tracker sequentially (or bounded concurrency `<= 3`) via `POST {PROWLARR_URL}/api/v1/indexer/test` with a strict per-request timeout (`prowlarr_watchdog_timeout_seconds`).
   - Records exact wall-clock `latency_ms`.
   - On timeout, HTTP >= 400 (e.g., Cloudflare 525/502/403), or connection error:
     - If `dry_run=False`, sets `indexer["enable"] = False` and sends `PUT {PROWLARR_URL}/api/v1/indexer/{id}`.
     - Marks `changed = True`.
   - If any indexer was suspended or re-enabled and `dry_run=False`:
     - Triggers `POST {PROWLARR_URL}/api/v1/command` with `{"name": "ApplicationIndexerSync"}` so Sonarr and Radarr drop the dead tracker immediately.
   - Emits a structured watchdog summary event (consumed by SSE + Telegram/ntfy in Pass 12).
2. Implement `reenable_prowlarr_indexer(indexer_id, *, test_first=True, db_path, settings, client=None)`:
   - Fetches indexer from Prowlarr, optionally tests it first with `timeout_seconds`, sets `enable = True` via `PUT`, triggers `ApplicationIndexerSync`, and logs a `reenabled` event in SQLite.
3. Implement `ProwlarrWatchdogScheduler` hooked cleanly into FastAPI `lifespan`:
   - Runs in background `asyncio.Task` with jittered startup delay (60s) and clean cancellation on shutdown.
   - Prevents overlapping sweeps with an `asyncio.Lock`.

### Subagent C — FastAPI Routes (`backend/main.py`, `backend/models.py`)
Expose REST endpoints under `/api/watchdog/prowlarr`:
- `GET /api/watchdog/prowlarr/status` — current config, next scheduled run, last run summary, and current indexer list with last known latency & status.
- `POST /api/watchdog/prowlarr/run` — body `{ dry_run: bool = false }`; triggers an immediate sweep and returns the run summary + per-indexer outcomes.
- `GET /api/watchdog/prowlarr/history` — paginated recent runs and suspension events.
- `POST /api/watchdog/prowlarr/indexers/{indexer_id}/reenable` — body `{ test_first: bool = true }`; re-enables a suspended tracker and syncs to Sonarr/Radarr.
- `PATCH /api/watchdog/prowlarr/config` — updates interval, timeout, enabled flag, and protected indexers (persisted to `/data/runtime_settings.json`).

### Subagent E — Automated QA (`tests/test_mm_pass10.py`)
Write `tests/test_mm_pass10.py` with mocked `httpx` transports covering:
1. Fast torrent tracker passes (`outcome="ok"`, latency recorded) and remains enabled.
2. Hanging tracker exceeding `timeout_seconds` is auto-suspended (`PUT enable=False`), logged in `indexer_watchdog_events`, and triggers `ApplicationIndexerSync` exactly once per sweep.
3. Cloudflare HTTP `525` tracker is auto-suspended with reason captured.
4. Usenet indexers and pinned names (`NZBgeek`, case-insensitive) are strictly skipped (`outcome="skipped_protected"`) even if configured alongside torrents.
5. `dry_run=True` records `would_suspend` without calling `PUT` or `ApplicationIndexerSync`.
6. `reenable_prowlarr_indexer(test_first=True)` aborts re-enable if the tracker still times out, and succeeds + triggers `ApplicationIndexerSync` when healthy.
7. Missing `PROWLARR_URL`/`PROWLARR_API_KEY` returns graceful `unconfigured` status without crashing scheduler startup.

---

## 3. Acceptance Criteria
- All tests in `tests/test_mm_pass10.py` + prior 53+ tests pass (`fail=0`, `err=0`).
- Zero OS-specific shell commands or Windows Task Scheduler dependencies remain; Media Medic manages tracker health natively across Linux, Windows, macOS, and NAS hosts.
