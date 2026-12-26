# MM Pass 10: Unified Fluent 2 Toast Stack, UI Consistency & Automated Regression Suite

## Objective
Eliminate visual overlap across background progress toasts, unify multi-select and collapsible-queue ergonomics across all workspaces, audit Static Fluent 2 compliance, and add an automated backend regression test suite.

## Deliverables

### 1. Coordinated Bottom-Right Toast Stack (`src/App.tsx`, `src/components/*Toast.tsx`)
- Refactor `MusicBatchToast`, `C4RebuildToast`, `VideoQueueToast`, and `ScanProgressToast` so they render inside a single shared stack container in `App.tsx`:
  - `fixed bottom-4 right-4 z-50 flex flex-col gap-2.5 items-end pointer-events-none` (with `pointer-events-auto` on each individual toast card).
  - Remove hardcoded per-toast `fixed bottom-... right-...` positioning that could collide when music, video, scan, and Control4 rebuild jobs run concurrently.

### 2. Cross-Page Multi-Select & Queue Consistency
- Audit and align interaction patterns across:
  - `src/pages/MusicAnomalyAuditor.tsx` (header Select All + cross-page Select All + direct Apply Tags)
  - `src/pages/TriageQueue.tsx` (one-click `Approve All` with `min_confidence: 0` + `Apply Approved`)
  - `src/pages/ExecuteBatch.tsx` (collapsible `Queued Proposals` list capped at `max-h-72` with clean scroll)
  - `src/pages/VideoHubOverview.tsx` (header Select All + indeterminate state + `Shift+Click` range select + `Queue Selected`)
- Ensure uniform checkbox sizing (`h-5 w-5 rounded-[5px]`), consistent `tabular-nums` counters, and minimal command-bar buttons with zero clutter.

### 3. Static Fluent 2 & Mobile Responsive Audit
- Confirm **zero** cursor-following / pointer-tracking specular or glow effects anywhere in `src/`.
- Verify clean contrast in both Mica Dark (`#202020`) and Mica Light (`#F3F3F3`) themes.
- Verify mobile layout (`<= 768px`): bottom tab bar fits cleanly, command bars wrap gracefully without horizontal page overflow, and tables scroll horizontally inside their `.fluent-card` wrapper.

### 4. Automated Backend Regression Suite (`backend/tests/test_mm_core.py`)
- Add focused `pytest` unit tests covering every critical invariant introduced in Passes 7–9:
  1. `_unwrap_tag_value()` — single dict, deeply nested stringified `"{'from': ..., 'to': ...}"`, JSON dict strings, plain strings, integers, and malformed dicts.
  2. `batch_approve_proposals()` with `min_confidence=0` approving all pending candidates.
  3. Startup orphaned `in_progress` batch recovery (`status -> 'interrupted'`).
  4. `check_file_nonzero_slices()` returning `True` for intact binary files and `(False, offset)` for zero-tailed/sparse corrupt files.
  5. `get_auto_wipe_backup_pref()` / `set_auto_wipe_backup_pref()` persistence round-trip.

## Verification
- `pytest backend/tests/test_mm_core.py -v` (all tests green)
- `npx tsc --noEmit && npm run build` (zero TypeScript or Vite build errors)
- Confirm Docker image builds cleanly via `docker compose -f D:\Jellyserve\docker-compose.yml build media-medic`.
