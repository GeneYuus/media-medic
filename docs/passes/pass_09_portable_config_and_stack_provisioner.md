# Pass 9: Portable Config, Path-Map Verifier & One-Click Stack Provisioner

**Goal:** Eliminate every host-specific manual wiring step so **anyone on any OS or network** (Docker Compose on Linux, Windows Docker Desktop, macOS, Unraid, TrueNAS, Synology, LAN, or Tailscale) can connect Media Medic to `Jellyfin`, `Sonarr`, `Radarr`, `Prowlarr`, `SABnzbd`, and `RDT-Client`/`qBittorrent`, validate path translations, and enforce the **Jellyfin Gatekeeper Invariant** in one click.

**Prerequisite:** Baseline `2a50d27` (53/53 unit tests passing).

---

## 1. Architectural Scope

### What This Pass Replaces / Completes
- Replaces manual PowerShell REST scripts used to register Media Medic webhooks in Sonarr/Radarr.
- Replaces manual Jellyfin Connect edits (`onDownload=False`, `onUpgrade=False`, `onRename=True`).
- Replaces manual checks for Sonarr `seasonFolderFormat` (`Season {season:00}`), remote path mapping conflicts, and Jellyfin v12.4+ `MediaBrowser` token authentication.
- Adds portable open-source deployment templates (`.env.example`, `docker-compose.example.yml`).

---

## 2. Subagent Breakdown

### Subagent A — Portable Config & Secret-Safe Runtime Settings (`backend/config.py`, `backend/webhook_tracker.py`)
1. Extend `Settings` and `/data/runtime_settings.json` persistence to store non-secret and optional connector URLs/settings cleanly:
   - `prowlarr_url`, `prowlarr_api_key`
   - `sabnzbd_url`, `sabnzbd_api_key`
   - `qbit_url`, `qbit_username`, `qbit_password`, `qbit_flavor` (`rdtclient` | `qbittorrent` | `auto`)
   - `public_media_medic_url` (default `http://media-medic:3090`, used when provisioning webhooks in Sonarr/Radarr across non-default Docker networks or split-host installs).
2. Add a centralized secret-redaction helper `redact_settings_for_api(settings)` so `GET /api/settings/runtime` and `GET /api/stack/status` NEVER return raw API keys, passwords, or bot tokens—only `*_configured: bool` and masked hints (e.g., `****a91f`).
3. Ensure `ARR_PATH_MAPS` supports runtime updates persisted to `/data/runtime_settings.json` and merges cleanly with `DEFAULT_ARR_PATH_MAPS`.

### Subagent B — Stack Provisioner & Drift Auditor (`backend/stack_provisioner.py`)
Create `backend/stack_provisioner.py` with async/sync `httpx` support and injectable HTTP clients for testing:
1. **`audit_stack_health(settings, db_path)`** — runs read-only checks against every configured service (gracefully returning `"unconfigured"` if URL/key missing):
   - **Jellyfin:** `GET /System/Info` using canonical `Authorization: MediaBrowser Token="..."`; verifies reachability, version, and Movies/TV virtual folder discovery.
   - **Sonarr & Radarr:**
     - Checks `/api/v3/system/status`.
     - Inspects `/api/v3/notification`: verifies a `"Media Medic"` Webhook exists with `onDownload=True`, `onUpgrade=True`, `onRename=False`, pointing to `<public_media_medic_url>/api/webhooks/{sonarr|radarr}` (with `X-MM-Webhook-Secret` header if configured).
     - Inspects `/api/v3/notification` for `implementation == "MediaBrowser"`: verifies **Gatekeeper compliance** (`onDownload=False`, `onUpgrade=False`, `onRename=True`). Flags drift as `GATEKEEPER_VIOLATION` if `onDownload` or `onUpgrade` is `True`.
     - Inspects Sonarr `/api/v3/config/naming`: warns if `seasonFolderFormat` does not zero-pad (`Season {season:00}`).
     - Inspects `/api/v3/rootfolder` and maps each root through `map_arr_path()` to verify the translated directory actually exists and is writable inside Media Medic (`PATH_MAP_OK` vs `PATH_MAP_UNREACHABLE`).
   - **Prowlarr:** `GET /api/v1/system/status` + count of enabled/disabled indexers.
   - **SABnzbd:** `GET /api?mode=version&output=json` + auth check via `mode=queue`.
   - **RDT-Client / qBittorrent:** `POST /api/v2/auth/login` + `GET /api/v2/app/version`.
2. **`provision_stack(settings, db_path, *, dry_run=True, enforce_gatekeeper=True, enforce_webhooks=True, normalize_sonarr_seasons=False)`**:
   - Computes exact diff of changes needed across Sonarr & Radarr.
   - When `dry_run=True`, returns the planned actions without mutating anything.
   - When `dry_run=False`, applies updates idempotently (creates or updates `"Media Medic"` webhook; disables `onDownload`/`onUpgrade` on Jellyfin Connect; optionally sets Sonarr `seasonFolderFormat` to `Season {season:00}`), and records an audit entry in SQLite (`stack_provision_events`).

### Subagent C — API Endpoints & SQLite Migration (`backend/db.py`, `backend/models.py`, `backend/main.py`)
1. Add idempotent SQLite table `stack_provision_events (id, created_at, dry_run, actor, summary_json, status, error_message)` in `backend/db.py`.
2. Expose endpoints in `backend/main.py`:
   - `GET /api/stack/audit` — full read-only health, path-map reachability, and Jellyfin Gatekeeper compliance report.
   - `POST /api/stack/provision` — body `{ dry_run: bool = true, enforce_webhooks: bool = true, enforce_gatekeeper: bool = true, normalize_sonarr_seasons: bool = false }`.
   - `POST /api/stack/path-maps/test` — tests an arbitrary `*Arr` path (e.g., `/data/TV/Show/Season 01/ep.mkv`) against active `ARR_PATH_MAPS` and reports translated path, confinement check, and writability.
   - `GET /api/stack/history` — recent provisioning/audit runs.

### Subagent D — Portable Deployment Artifacts
1. Create `.env.example` at repository root with documented, secret-free defaults for all connectors.
2. Create `docker-compose.example.yml` at repository root with:
   - Default profile: standalone `media-medic` attaching to an existing external Docker network (`MEDIA_NETWORK`, default `media_net`).
   - Optional `full-stack` Compose profile demonstrating how `media-medic` connects via Docker DNS to `jellyfin`, `sonarr`, `radarr`, `prowlarr`, `sabnzbd`, and `rdtclient` on any OS.

### Subagent E — Automated QA (`tests/test_mm_pass9.py`)
Write `tests/test_mm_pass9.py` covering:
1. Secret redaction guarantees across `/api/settings/runtime` and `/api/stack/audit` (no plaintext tokens/keys leaked).
2. Unconfigured services gracefully return `status="unconfigured"` without raising exceptions.
3. Gatekeeper drift detection flags `MediaBrowser` with `onDownload=True` as `GATEKEEPER_VIOLATION`.
4. `provision_stack(dry_run=True)` performs zero `POST`/`PUT` requests; `dry_run=False` creates missing webhooks, disables `onDownload`/`onUpgrade` on Jellyfin Connect, preserves `onRename=True`, and logs to `stack_provision_events`.
5. `POST /api/stack/path-maps/test` accepts valid mapped paths and rejects path-traversal escapes (`../etc/passwd`).
6. Jellyfin audit sends `Authorization: MediaBrowser Token="..."` and handles `401` cleanly.

---

## 3. Acceptance Criteria
- `tests/test_mm_pass9.py` passes 100% alongside all 53 existing tests.
- Running `GET /api/stack/audit` against a live stack accurately verifies webhooks, Jellyfin Gatekeeper compliance, Jellyfin `204`/auth health, and `ARR_PATH_MAPS` writability.
- `.env.example` and `docker-compose.example.yml` pass `docker compose -f docker-compose.example.yml config --quiet` with zero hardcoded personal paths or IPs.
