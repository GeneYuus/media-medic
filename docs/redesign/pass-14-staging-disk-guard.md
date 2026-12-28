# Pass 14 — `C:` SSD Staging Orchestrator, Disk-Guard & Wipe Staging Fix

> **Prerequisite:** Include [00-shared-preamble.md](./00-shared-preamble.md) at the top of the model prompt.

## Goal

Make `ALWAYS_USE_STAGING="true"` on `C:` (`/staging`, `/remux-work`, `/remux-out`) resilient against disk exhaustion, cross-volume copy failures, and leftover staging backup files that currently survive **"Wipe All Staging Backups"**.

---

## Section 14.1 — Disk-Space Telemetry & Circuit Breaker

1. Expose real-time free/used space for `C:` (`/staging`, `/remux-work`, `/remux-out`) and `D:` (`/media/movies`, `/media/tv`, `/media/music`).
2. Add configurable safety floors via env/runtime settings:
   - `C_MIN_FREE_GB` (default `25`)
   - `D_MIN_FREE_GB` (default `50`)
3. Before launching any remux or staged copy job, run a preflight check:
   - If free space is below the threshold (or less than `1.2x` source file size on `C:`), pause job dispatch, mark status clearly (`paused_low_disk`), emit an SSE + Telegram alert, and never write partial files into `/media/*`.

---

## Section 14.2 — Atomic Cross-Volume Handoff Helper (`C:` ↔ `D:`)

1. Centralize every `C:` ↔ `D:` move in a single utility module (e.g., `backend/staging_fs.py`):
   - Stream/copy to `<target>.mm.part` inside the destination directory.
   - Verify exact byte size (and fast head/tail hash check).
   - Atomically rename `.mm.part` into the final target filename.
   - Remove the `C:` source file only after rename verification succeeds.
2. On any I/O error or cancellation, delete the `.mm.part` file cleanly and preserve the untouched source file.

---

## Section 14.3 — Fix "Wipe All Staging Backups" & Orphan Sweeper

Root cause addressed: The existing **"Wipe All Staging Backups"** action leaves behind files/directories inside `/staging` (nested folders, hidden/temp files, remux artifacts, or non-matching backup patterns).

1. **Audit & Fix the Wipe Endpoint:**
   - Make the wipe action inspect **all** staging targets (`/staging` root artifacts, backup subdirs, and stale remux files in `/remux-work` when requested), recursively removing leftover backup files and empty subdirectories using `shutil.rmtree` / `unlink` with explicit error collection per path.
   - **Strictly preserve** active downloader mount subdirectories (`/staging/sabnzbd`, `/staging/rdtclient`) as directories (never delete the directories themselves, and never delete files currently locked/owned by an active remux or download job).
   - Return a transparent JSON report: `deleted_files`, `deleted_dirs`, `freed_bytes`, `skipped_active`, and `errors` (so the UI never silently claims success if anything remained).
2. **Staging Explorer & Orphan Sweeper:**
   - Add `GET /api/staging/status` listing per-directory disk usage, file counts, and oldest file age across `/staging`, `/staging/sabnzbd`, `/staging/rdtclient`, `/remux-work`, and `/remux-out`.
   - Add `POST /api/staging/cleanup?dry_run=true|false` to preview or purge orphaned files older than `STAGING_ORPHAN_HOURS` (default `24`) that are not referenced by any active job.

---

## Section 14.4 — Acceptance Criteria & Verification

- [ ] Running **Wipe All Staging Backups** removes nested backup folders, `.bak`/`.part`/orphaned remux leftovers in `/staging`, preserves `/staging/sabnzbd` and `/staging/rdtclient`, and reports exact `freed_bytes` + any `skipped_active` or `errors`.
- [ ] Simulated low-disk condition triggers the circuit breaker cleanly without corrupting `/media/*`.
- [ ] Simulated mid-copy failure cleans up `.mm.part` and keeps the original file intact.
- [ ] New unit test suite `tests/test_mm_pass14.py` passes alongside all prior tests.
