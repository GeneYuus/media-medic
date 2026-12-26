# MM Pass 7: Music Tag Pipeline Hardening, Unified DB Sync & Orphaned Batch Recovery

## Objective
Harden the music apply/rollback pipeline (`backend/rollback.py`, `backend/proposals.py`, `backend/main.py`) so tag corruption, DB table drift between `music_tracks` and `tracks`, and interrupted container-restart batches are structurally impossible.

## Deliverables

### 1. Universal Tag-Unwrap Guard (`backend/rollback.py`)
- Enforce `_unwrap_tag_value()` across **every** tag write entry point:
  - `_extract_tags_from_diff()`
  - `_merge_work()`
  - `execute_music_apply_batch()`
  - `execute_approved_batch()`
  - Right before the `mutagen` file tag writer executes
- Recursively unwrap any dict (`{"from": ..., "to": ...}`, `"value"`, `"target"`) or stringified dict containing `'from'`/`"from"` and `'to'`/`"to"` (capped at 30 iterations).
- Reject any remaining `dict` or `list` value rather than calling `str(...)` on it, ensuring raw diff dicts can never be written to audio files or SQLite.

### 2. Unified `music_tracks` + `tracks` DB Sync (`backend/rollback.py`)
- Whenever a track's tags (`artist`, `album_artist`, `album`, `title`, `track_no`, `disc_no`, `year`) are updated or rolled back in `music_tracks`, update the matching row by `path` in `tracks` (if the `tracks` table exists in `/data/media_medic.db`) inside the same transaction.
- Guarantees that `backend/build_c4_mm.py` (Control4 Music DB builder) and the Media Medic web UI always read identical, clean metadata.

### 3. Orphaned Batch Auto-Recovery & Resume Endpoint (`backend/rollback.py`, `backend/main.py`)
- On FastAPI startup/lifespan, inspect `music_rollback_batches` for any row stuck in `status = 'in_progress'` with no live worker thread, and transition it to `status = 'interrupted'` with a clear `error_message` (e.g., `"Interrupted by container restart at X/Y"`).
- Add `POST /api/music/rollback/{batch_id}/resume`:
  - Computes remaining unprocessed tracks/findings from an `interrupted` or `failed` batch (skipping items already marked `completed` or `skipped`).
  - Launches a fresh background worker for only the remaining work and returns the new batch status payload.

### 4. Unified Live Batch Telemetry (`GET /api/batches/live`)
- Return a single consistent JSON schema covering both `music_rollback_batches` (Anomaly Auditor apply) and `execution_batches` (Atomic Proposal apply):
  ```json
  {
    "active": true,
    "kind": "music_apply",
    "batch_id": 19,
    "processed": 42,
    "total": 120,
    "progress_pct": 35.0,
    "current_file": "04-Alice In Wonderland.dsf",
    "status": "in_progress"
  }
  ```
- When no batch is running, return `{"active": false, "kind": null, "batch_id": null, "processed": 0, "total": 0, "progress_pct": 0.0, "current_file": null, "status": "idle"}`.

## Verification
- `python3 -m py_compile backend/rollback.py backend/proposals.py backend/main.py`
- Verify `_unwrap_tag_value` recursively unwraps multi-nested `"{'from': [\"{'from': ['A'], 'to': 'B'}\"], 'to': 'B'}"` cleanly to `'B'`.
- Verify `GET /api/batches/live` reports `active: true` for both anomaly-apply batches and atomic proposal batches.
- Verify restarting the app cleanly transitions any simulated stuck `in_progress` row to `interrupted`.
