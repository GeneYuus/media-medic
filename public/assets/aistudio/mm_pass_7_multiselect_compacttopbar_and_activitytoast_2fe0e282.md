# MM Pass 7: Multi-Select Bulk Actions, Compact TopBar Status Strip & Unified Stacked Activity Toast

## Objective
Refine the **MM — Media Medic** Fluent 2 Web UI (`src/`) with three high-impact usability upgrades:
1. **Multi-Select & Bulk Actions** across Movies & TV, Music, and Staging Backups (with `Shift+Click` range selection and a contextual Fluent Bulk Action Bar).
2. **Compact TopBar Status Indicators** (single-line micro-pills with click/hover Fluent flyouts for details and actions).
3. **Unified Stacked Progress Toast** (`ActivityToastStack.tsx`) that tracks every in-progress operation anywhere in the app (FFmpeg remuxes, dropzone uploads, library scans, Arr sync, Jellyfin refresh, Music batch applies) inside **one** bottom-right Acrylic toast card with live percentages.

> **Build Invariant:** Keep `RUN npm install --no-audit --no-fund --legacy-peer-deps` in `Dockerfile`.

---

## 1. Multi-Select & Contextual Bulk Actions (`src/hooks/useMultiSelect.ts`, `src/components/BulkActionBar.tsx`)

### 1.1 Reusable Selection Hook (`useMultiSelect.ts`)
- Manage `selectedIds: Set<string>` with:
  - `toggle(id, shiftKey)` — supports **`Shift+Click` range selection** across the current filtered list order.
  - `selectAll(visibleIds)`, `clear()`, and `Escape` key to clear selection.
- **Fluent Selection Control:** Use clean, DPI-scaled `18px × 18px` custom Fluent rounded selection boxes (`border-radius: 4px`, `#60CDFF` accent fill + crisp checkmark when selected) — never tiny default browser `<input type="checkbox">` controls.

### 1.2 Multi-Select Surfaces & Contextual Bulk Action Bar
When `selectedIds.size > 0`, slide in a compact **Fluent Acrylic Bulk Action Bar** (`height: 44px`, anchored cleanly above the table/list) showing `N selected` + `Select All` + `Clear`:
- **Movies & TV (`VideoHubOverview.tsx`):**
  - **Queue Remux (N):** Batch-enqueues all selected remuxable items via `POST /api/video/jobs` (skipping `Review Required` items with a concise count notice).
  - **Confirm Origin (N):** Concise inline language selector to batch-confirm origin language on selected `Review Required` items.
  - **Re-Inspect (N):** Triggers targeted `ffprobe` refresh on selected files.
- **Music (`MusicAnomalyAuditor.tsx`, `FoldersExplorer.tsx`, `TriageQueue.tsx`):**
  - **Apply Selected (N):** Runs batch tag apply for all selected findings/clusters (creating one atomic rollback batch).
  - **Dismiss Selected (N):** Batch-dismisses selected anomalies.
- **Jobs & Rollback (`JobsAndRollback.tsx`):**
  - Multi-select completed `/staging/backups` rows → **Delete Selected Backups (N · X.X GB)** with a single concise confirmation dialog to reclaim `C:` space in one click.

---

## 2. Compact TopBar Status Indicators (`src/components/TopBar.tsx`)

Reduce the vertical and horizontal footprint of the top status indicators so they never crowd the header or wrap onto two lines:
- **Pill Sizing:** `height: 24px`, `padding: 0 8px`, `font-size: 11px`, `gap: 5px`, `border-radius: 999px`, `6px` status dot, `white-space: nowrap`.
- **Compact Labels (with Full Details in Fluent Click/Hover Flyout):**
  - `● JF` (click opens compact flyout: version, scan state, 1-click **Refresh Music** / **Refresh Movies & TV**)
  - `● Radarr` / `● Sonarr` (click opens compact flyout: version, status, 1-click **Sync Arr**)
  - `● C4` (or `● C4 (N)` in amber when music changes are pending Composer Pro scan; click shows 1-click **Mark Scanned**)
  - `D: 56.8G` · `C: 522G` (single compact tabular monospace drive pill; turns amber only if free space drops below threshold).
- **Responsive Mobile (`<= 768px`):** Hide text labels on narrow viewports or collapse into a single `● 3/3 · D:57G` summary pill that opens the full status flyout on tap.

---

## 3. Unified Stacked Progress Toast (`src/context/ActivityContext.tsx` & `src/components/ActivityToastStack.tsx`)

Track **every** in-progress background or foreground task globally so navigating between tabs never hides live progress—and stack all concurrent tasks cleanly inside **one single Acrylic toast container** (bottom-right, `width: 340px`, max-width `calc(100vw - 24px)`, `z-index: 60`):

### 3.1 Tracked Activity Sources (`ActivityContext.tsx`)
Unify into a single `ActivityItem[]` list (`id`, `kind`, `label`, `stage`, `percent: number | null`, `detail`, `status: 'running' | 'done' | 'error'`, `cancellable`):
1. **Video FFmpeg Jobs:** Automatically synced from `GET /api/video/jobs` (1-second polling only while any job is active/queued, slowing to 10s when idle) — displays exact `progress_pct` (`0–100%`), `stage` (`Remuxing` / `Verifying` / `Swapping` / `Notifying`), `speed`, and `ETA`.
2. **Media Dropzone Uploads:** Wired to `XMLHttpRequest.upload.onprogress` in `MediaDropzone.tsx` — displays live upload `%` and `MB/s`.
3. **Library Scans, Arr Sync, Jellyfin Refresh & Music Batch Applies:** Registered by `ActivityContext` whenever triggered from any page or TopBar button; displays exact `%` (e.g. `14/28 · 50%`) when track/item counts exist, or a smooth Fluent indeterminate shimmer bar when the backend task is uncounted.

### 3.2 Single-Toast Stacking Behavior (`ActivityToastStack.tsx`)
- **Zero Duplicate Toasts:** Never spawn separate floating boxes per task. Render **one** Fluent Acrylic card (`rgba(36, 36, 36, 0.88)`, `backdrop-filter: blur(24px)`, `1px solid rgba(255,255,255,0.10)`, `border-radius: 10px`).
- **Header (when `>= 2` tasks are active):** Shows `N tasks in progress · XX%` (average of known percentages) with a compact collapse/expand chevron (`▾`/`▴`).
- **Stacked Task Rows (inside the single toast):**
  - Each row (`~42px` height): concise title + stage on the left, tabular percentage (`42%`) + optional `×` cancel button on the right, and a sleek `3px` Fluent accent progress bar (`#60CDFF`) underneath.
  - Max height `260px` with subtle internal scroll if `> 5` tasks are running simultaneously.
- **Auto-Dismiss & Error Persistence:**
  - Completed rows turn Emerald (`✓ 100%`) and auto-remove after `4s` (toast disappears completely once empty).
  - Failed rows stay pinned with a Rose indicator and concise 1-line error until the user clicks dismiss (`×`).

---

## 4. Pass 7 Verification Checklist
- Verify `Shift+Click` multi-select and bulk actions work in Movies & TV, Music Auditor, and Staging Backups without breaking single-item drawers.
- Verify TopBar status indicators stay on a single compact row (`<= 24px` pill height) on both desktop and `390px` mobile.
- Verify starting a scan + uploading a file + running an FFmpeg remux stacks all three inside **one** bottom-right toast with live percentages across tab switches.
- Verify `npm run build` and Docker build succeed cleanly with `--legacy-peer-deps`.
