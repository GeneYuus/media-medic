# MM Pass 8: Control4 Native Rebuild Polish, Auto-Clear Sync Lifecycle & Jellyfin Refresh Diagnostics

## Objective
Finalize the native Control4 Music DB rebuild workflow (`backend/c4_rebuild.py`, `backend/main.py`, `src/App.tsx`, `src/components/C4RebuildToast.tsx`, `src/components/SyncStatusBar.tsx`, `src/pages/SettingsIntegrations.tsx`) so the top sync indicator clears automatically on completion and surfaces clear build & Jellyfin diagnostics.

## Deliverables

### 1. Control4 Rebuild Pre-Flight & Persistent Build Metadata (`backend/c4_rebuild.py`)
- Before starting extraction, run a pre-flight check verifying:
  - `/control4/Sincavage_Greenville.c4p` exists and is readable.
  - `/control4` is writable for atomic replacement of `/control4/MM_Clean_Music.c4p`.
  - `/data/media_medic.db` exists and is readable.
- Persist the latest build summary to `/data/c4_last_build.json` (`completed_at`, `albums`, `songs`, `art_kept`, `dups`, `size_mb`, `output_path`, `status`, `error`) so `GET /api/sync/control4/rebuild/status` retains the last completed build metrics even after a container restart.
- Execute `on_complete()` (`mark_control4_scanned(db_path=get_db_path())`) **before** setting `_STATE["status"] = "completed"`, and log any callback exception to stderr rather than silently swallowing it.

### 2. Guaranteed Top-Bar Auto-Clear (`src/App.tsx`, `src/components/C4RebuildToast.tsx`, `src/components/SyncStatusBar.tsx`)
- Ensure `App.tsx` listens for `mm:c4-rebuild-finished` and immediately calls `loadSystemAndSync()` to refresh `syncStatus`.
- Also re-fetch `fetchSyncStatus()` on window `visibilitychange` (when tab becomes visible) so the top bar never remains stale if a rebuild finished while the tab was backgrounded.
- Ensure `C4RebuildToast.tsx` displays stage progress (`extracting` -> `building` -> `packaging` -> `completed`), dispatches `mm:c4-rebuild-finished` exactly once per completed run, and auto-dismisses cleanly after completion (with a manual close button).

### 3. Last Build Summary in Settings (`src/pages/SettingsIntegrations.tsx`)
- Inside the Control4 integration card, display a concise tabular-nums summary row from `GET /api/sync/control4/rebuild/status`:
  - Last rebuilt timestamp
  - Albums / Songs / Art Kept / Duplicates
  - Output `.c4p` file size (MB)
- Keep a single primary **Rebuild Control4 Music DB** action button (no redundant manual-checkbox clutter).

### 4. Jellyfin Refresh Feedback & Diagnostics (`backend/sync.py`, `src/components/SyncStatusBar.tsx`)
- Surface clear, plain-spoken status feedback when triggering Jellyfin refresh:
  - `Refresh triggered` (200/204)
  - `Jellyfin scan already running` (if active)
  - Actionable auth/connection message if Jellyfin returns `401` (invalid API key) or `503` (busy/unreachable), without breaking the sync bar layout.

## Verification
- `python3 -m py_compile backend/c4_rebuild.py backend/main.py`
- `npx tsc --noEmit && npm run build`
- Trigger `POST /api/sync/control4/rebuild` and confirm `/data/c4_last_build.json` is written, `/api/sync/status` marks Control4 clean, and the top sync indicator clears automatically without a manual reload.
