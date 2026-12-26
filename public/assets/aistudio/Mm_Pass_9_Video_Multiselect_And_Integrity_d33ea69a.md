# MM Pass 9: Video Hub Multi-Select Queue, Zero-Fill Corruption Detector & Double-Verified Cross-Drive Swap

## Objective
Complete the Movies & TV remux workflow (`src/pages/VideoHubOverview.tsx`, `src/pages/JobsAndRollback.tsx`, `backend/video_auditor.py`, `backend/video_worker.py`) with full multi-select ergonomics and strict file-integrity verification so zero-filled or truncated MKVs are flagged immediately and never swapped onto `D:\Jellymedia`.

## Deliverables

### 1. Complete Multi-Select UX (`src/pages/VideoHubOverview.tsx`)
- Maintain and refine the multi-select controls on the Movies & TV inspector table:
  - Header **Select All** checkbox with three visual states: unchecked, indeterminate dash (when partially selected), and checked (when all remuxable rows in the current view are selected).
  - Compact `Select All (N)` / `Clear Selection` command-bar button next to `Queue Selected (M)`.
  - `Shift+Click` range selection across visible remuxable rows.
  - `Escape` key handler to clear selection quickly.
  - Automatic pruning of `selectedIds` whenever a file enters `queued`/`running` or leaves the active filter.

### 2. Fast Zero-Fill & Truncation Detector (`backend/video_auditor.py`)
- Implement `check_file_nonzero_slices(path: str, slices: int = 12) -> tuple[bool, Optional[int]]`:
  - Samples 4KB at 12 evenly spaced byte offsets from 5% to 99.5% of file size (completes in <20ms even on 50+ GB 4K remuxes).
  - Returns `(False, bad_offset)` if any sampled 4KB block is 100% `0x00` zero bytes.
- Run `check_file_nonzero_slices()` during video library inspection:
  - Flag corrupt/sparse files with status `CORRUPT_FILE` and record the detected zero-fill offset in the video record metadata.
  - Render a rose `Corrupt File` badge in `VideoHubOverview.tsx` (disabled for remux queueing) with a concise tooltip showing where null bytes begin.

### 3. Double-Verified Cross-Drive Swap (`backend/video_worker.py`)
- Upgrade `safe_cross_drive_swap()` so every remuxed video passes two independent integrity gates:
  1. **Pre-Swap Gate (on `/staging` / `C:`)**:
     - `check_file_nonzero_slices(staged_output, slices=12)` must pass.
     - `ffprobe` must succeed and match source duration within `±5.0` seconds.
  2. **Post-Copy Gate (on `/media/movies` or `/media/tv` / `D:`)**:
     - Copy staged output to `<dest>.tmp`.
     - Verify exact byte-size equality with staged output, `check_file_nonzero_slices(<dest>.tmp, slices=12)`, and `ffprobe` header readability **before** atomic `os.replace(<dest>.tmp, <dest>)`.
     - If any check fails, delete `<dest>.tmp`, preserve the original file untouched, and mark the job `failed` with the exact verification error.
  3. **Safe Backup Auto-Wipe**:
     - Only unlink `/staging/backups/<job_id>` when `auto_wipe_swap_backups` is enabled in `/data/video_swap_prefs.json` **and** post-swap verification succeeded.

### 4. Backup Storage Controls & Verification Badges (`src/pages/JobsAndRollback.tsx`)
- Display live `/staging/backups` disk usage in GB (tabular-nums).
- Keep the persisted **Auto-Wipe Swap Backups** Fluent toggle (`GET/PUT /api/video/backups/prefs`) and **Wipe All Backups** action (`DELETE /api/video/backups/purge`) with confirmation.
- Show a crisp `Verified` emerald badge on completed jobs that passed double-verification.

## Verification
- `python3 -m py_compile backend/video_auditor.py backend/video_worker.py`
- `npx tsc --noEmit && npm run build`
- Verify `check_file_nonzero_slices()` passes on a valid media file and catches a synthetic file whose tail is zero-filled.
