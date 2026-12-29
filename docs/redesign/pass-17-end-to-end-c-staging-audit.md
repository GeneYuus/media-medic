# Pass 17 — End-to-End `C:` Staging Enforcement, RemuxWork Auto-Cleanup & Staging Audit

> **Prerequisite:** Include [00-shared-preamble.md](./00-shared-preamble.md) at the top of the model prompt. Run directly after **Pass 16**.

## Goal

Guarantee that **100% of active downloads, completed download staging, and remux scratch work** run on `C:` SSD (`/staging`, `/remux-work`, `/remux-out`), that `video_worker.py` never abandons multi-gigabyte folders in `/remux-work` after a completed swap (preventing incidents like the 57 GB leftover `Home.Alone...` folder), and that **Pipeline Doctor** + **Wipe All Staging Backups** audit and clean every `C:` staging surface safely.

---

## Section 17.1 — Strict `C:` Staging Topology & Path Validator

1. Define a single canonical staging configuration model (with env overrides and defaults matching the live Jellyserve stack):
   - `STAGING_ROOT=/staging` (`C:/Temp/media-medic`)
   - `SABNZBD_INCOMPLETE_DIR=/staging/sabnzbd/incomplete`
   - `SABNZBD_COMPLETE_DIR=/staging/sabnzbd/complete`
   - `RDTCLIENT_STAGING_DIR=/staging/rdtclient`
   - `REMUX_WORK_ROOT=/remux-work` (`C:/Jellyserve/RemuxWork`)
   - `REMUX_OUT_ROOT=/remux-out` (`C:/Jellyserve/RemuxOut`)
   - `ALWAYS_USE_STAGING=true`
2. On startup and on demand, verify that `/staging`, `/remux-work`, and `/remux-out` are mounted, writable, and on a distinct fast staging mount (or explicitly match `STAGING_ROOT`), ensuring `sabnzbd/incomplete`, `sabnzbd/complete`, and `rdtclient` directories exist without throwing permission errors.
3. Add a helper `is_under_staging(path)` that resolves symlinks/realpaths so no staging cleanup or move can ever escape `/staging` or `/remux-work` into `/media/*`.

---

## Section 17.2 — `video_worker.py` Guaranteed `/remux-work` Post-Swap Cleanup

Root cause addressed: A completed 49.7 GB remux (`Home.Alone.1990.mkv`) was successfully written to `/media/movies`, yet its 57 GB scratch directory remained behind in `/remux-work`.

1. Wrap every remux/transcode job directory under `/remux-work/<job_id_or_release>` in a deterministic lifecycle:
   - Record the active work directory path in SQLite (`remux_work_dir` via `_add_column_if_missing()`) when a job starts.
   - In a `try ... finally` block after the atomic swap to `/media/*` succeeds (or after a non-recoverable failure when `KEEP_FAILED_REMUX_WORK` is `false`), delete the job's `/remux-work/<job_dir>` completely and log `freed_bytes`.
   - Never delete a `/remux-work/<job_dir>` if the destination verification failed and rollback is still needed.
2. On container startup, scan `/remux-work` for orphaned directories whose job ID is already `complete`, `failed`, or unknown (no running ffmpeg/mkvmerge PID), and surface them immediately in `GET /api/staging/status` (and optionally auto-sweep if older than `STAGING_ORPHAN_HOURS`, default `24`).

---

## Section 17.3 — Upgrade "Wipe All Staging Backups" to Cover Both `/staging` & Abandoned `/remux-work`

1. Extend the **Wipe All Staging Backups** endpoint and UI button to support cleaning:
   - Leftover files, `.bak` backups, temp DBs, and non-downloader subdirectories in `/staging`.
   - Abandoned (non-active) scratch folders in `/remux-work` (default `include_remux_work=true`) and stale files in `/remux-out` (`include_remux_out=false` by default, opt-in toggle).
2. **Strict Preservation Guardrails:**
   - Never remove the directory structure of `/staging/sabnzbd`, `/staging/sabnzbd/incomplete`, `/staging/sabnzbd/complete`, or `/staging/rdtclient`.
   - Never delete files inside active downloader folders unless an explicit `include_downloader_temp=true` flag is passed AND no active download is in progress.
   - Never delete any `/remux-work/<dir>` referenced by a currently running job in SQLite or active worker memory.
3. Return a complete per-root breakdown:
   ```json
   {
     "ok": true,
     "staging": {"deleted_files": 0, "deleted_dirs": 0, "freed_bytes": 0, "skipped_active": [], "errors": []},
     "remux_work": {"deleted_files": 0, "deleted_dirs": 0, "freed_bytes": 0, "skipped_active": [], "errors": []},
     "total_freed_bytes": 0
   }
   ```

---

## Section 17.4 — Pipeline Doctor End-to-End `C:` Staging Audit (`GET /api/doctor`)

Extend `GET /api/doctor` (from Pass 13) with a dedicated **`staging_topology`** check group:
1. Verify `ALWAYS_USE_STAGING` is `"true"`.
2. Verify `/staging`, `/remux-work`, and `/remux-out` are writable and report free GB vs `C_MIN_FREE_GB`.
3. Detect stale/abandoned GB sitting in `/remux-work` or `/staging` root (flag `warn` if > 1 GB orphaned, with a one-click **Wipe Staging & Orphaned RemuxWork** action in the UI).
4. Inspect recent downloader hook payloads (from SABnzbd & RdtClient) and flag `warn` if any completed download path starts with `/data/Downloads` or `/data/downloads` instead of `/staging/` — catching any future drift back to `D:` immediately.
5. Check Sonarr & Radarr remote path mappings via API (when keys are present) and warn if a stale mapping points to `<MEDIA_DRIVE>:\Media\Downloads` while RdtClient is reporting `/staging/rdtclient`.

---

## Section 17.5 — Acceptance Criteria & Verification

- [ ] A completed remux job in `video_worker.py` leaves **0 bytes** behind in `/remux-work` after the atomic swap to `/media/*` completes.
- [ ] Running **Wipe All Staging Backups** removes both stray `/staging` backups and abandoned `/remux-work` folders while preserving `/staging/sabnzbd/{incomplete,complete}`, `/staging/rdtclient`, and any active job directory.
- [ ] `GET /api/doctor` flags a downloader hook path on `/data/downloads` as a `C:` staging drift warning and passes cleanly when paths are under `/staging/sabnzbd` and `/staging/rdtclient`.
- [ ] New unit test suite `tests/test_mm_pass17.py` passes alongside all prior passes (`pytest`).
