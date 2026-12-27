# Pass 13: `loc.al`-Parity Pipeline UI, Guided Setup Wizard & Open-Source GitHub CI

**Goal:** Connect every backend module from Passes 9–12 into **Media Medic's React + Vite frontend** with strict `loc.al` / `@aredotna/tokens` visual parity (mobile & `nzb360`-tab ready), add a guided **Network-Agnostic Setup Wizard** so anyone can configure their stack from the browser, and ship production GitHub Actions CI + turnkey open-source documentation.

**Prerequisite:** Passes 9–12 completed and all backend unit tests passing.

---

## 1. Design System & UX Mandates
Strictly adhere to `docs/MEDIA_MEDIC_MODEL_INSTRUCTIONS.md` Section 3:
- **Stack:** React + Vite + TypeScript + Tailwind v4 CSS-first (`@theme inline`, no `tailwind.config.*`), `@aredotna/tokens`, `@aredotna/icons`, `lucide-react`, `areal.woff2`, `motion/react` (stationary opacity-only `FADE_EASE = [0.22, 1, 0.36, 1]`).
- **Themes:** Full compatibility across all 4 themes (`light`, `dark`, `dawn`, `dusk`) + `prefers-reduced-motion` / `prefers-reduced-transparency`.
- **Density & Rhythm:** Monochrome archival surfaces, `1px` hairline borders, `tabular-nums` for every metric/timestamp/progress percentage, and strict **2-Layer Progressive Disclosure** (zero 3rd-layer modals).
- **Mobile & `nzb360` Custom Web Tab Ergonomics:** Clean single-column stack at `360px–640px` viewport widths with touch-friendly (`>= 40px`) controls and no horizontal table overflow.

---

## 2. Subagent Breakdown

### Subagent A — Typed Frontend API & SSE Client (`src/lib/pipelineApi.ts`, `src/hooks/usePipelineStream.ts`)
1. Create `src/lib/pipelineApi.ts` covering all Pass 9–12 endpoints:
   - Stack audit, provision (`dry_run` + apply), path-map tester
   - Prowlarr watchdog status, manual sweep, history, indexer re-enable, config update
   - Pipeline traces list/detail, active downloads snapshot, portable hook script export
   - Notification config, delivery log, live test trigger
2. Create `src/hooks/usePipelineStream.ts`:
   - Connects to `/api/pipeline/live` via `EventSource` (with automatic reconnect and connection-state badge: `Live` / `Reconnecting` / `Offline`).
   - Merges incoming trace updates, download queue ticks, and watchdog events directly into React state without full-page reloads.

### Subagent B — Pipeline Live View & Download Bridge UI (`src/components/pipeline/PipelineLiveView.tsx`)
1. **Top Status Rail:** Compact monochrome metric strip in `tabular-nums` showing `Active Downloads`, `Remux Queue`, `Gatekeeper Status` (`Protected` vs `Drift Detected`), `Watchdog Health`, and `SSE Connection` indicator.
2. **Unified Trace Cards (Layer 1):**
   - Each card displays Title, Media Type (`Movie` / `TV`), Source Client (`SABnzbd` / `RDT-Client` / `*Arr`), horizontal stage step-pills (`Download → Import → Probe → Remux → Jellyfin`), live progress bar (`tabular-nums`), and Roku/Direct-Play status badge.
3. **In-Place Trace Inspector (Layer 2):**
   - Clicking a trace card expands smoothly in place (`opacity`-only fade) to show exact stage timestamps, translated file path, audio stream plan, FFmpeg elapsed time, Jellyfin refresh HTTP status (`204`), and error trace (if failed) with a one-click retry button.

### Subagent C — Guided Setup Wizard, Watchdog & Notifications Panels
1. **`src/components/pipeline/SetupWizard.tsx` (Network-Agnostic Onboarding):**
   - Step-by-step 12-column settings grid (matching `loc.al` form primitives) allowing any new user to enter service URLs & API keys (with Docker DNS quick-fill presets like `http://sonarr:8989`, `http://jellyfin:8096` OR custom LAN/Tailscale/HTTPS URLs).
   - **Interactive Path-Map Tester:** Enter a sample Sonarr/Radarr path and verify translated Media Medic path + writability live.
   - **Auto-Wire Pipeline Preview & Apply:** Runs `POST /api/stack/provision` with `dry_run=true`, displays an exact 1px-hairline diff of changes (Media Medic webhooks + Jellyfin Connect Gatekeeper enforcement + Sonarr `Season {season:00}` check), and uses a restrained frosted-scrim `glassModalVariants` dialog to confirm before applying (`dry_run=false`).
   - **Optional Hook Script Drawer (Layer 2):** Copy/download portable SABnzbd/RDT-Client stub scripts if desired.
2. **`src/components/pipeline/IndexerWatchdogPanel.tsx`:**
   - Archival table of Prowlarr indexers with protocol badge, enabled/suspended state, last tested latency (`ms`, `tabular-nums`), protected-indexer pin toggle, and inline **Test & Re-Enable** button for suspended trackers.
   - Controls for interval, timeout slider (`15s` default), **Run Check Now** button, and expandable Layer-2 suspension history log.
3. **`src/components/pipeline/NotificationsPanel.tsx`:**
   - Clean toggle cards for **Telegram (Live-Edit)**, **ntfy**, **Discord**, and **Generic Webhook**, event subscription checkboxes, **Send Live Test Card** button, and Layer-2 expandable delivery log.
   - Includes a compact persistent **Runtime Remux Policy** card (`ARR_AUTO_REMUX_ON_IMPORT`, `KEEP_LOSSLESS_AUDIO_DEFAULT`, `FOREIGN_DEFAULT_AUDIO`, `ALWAYS_USE_STAGING`).

### Subagent D — Navigation Integration (`src/App.tsx`)
1. Integrate a top-level **Pipeline** workspace alongside existing **Music** and **Video** views (with sub-tabs: `Live`, `Watchdog`, `Setup & Stack`, `Alerts & Settings`) without breaking any existing routes or keyboard shortcuts.
2. Add a subtle Gatekeeper Drift warning badge on the `Pipeline` nav item if `GET /api/stack/audit` detects a Jellyfin Connect `onDownload=True` violation.

### Subagent E — Open-Source Packaging, GitHub Actions CI & E2E QA
1. **Root `README.md` Refresh:**
   - Clear architecture diagram, 5-minute cross-platform Docker Quick Start (Linux, Windows Docker Desktop, Unraid, TrueNAS, Synology), Jellyfin Gatekeeper explanation, `nzb360` embedding guide, and links to `docs/PIPELINE_HANDOFF.md` and `docs/MEDIA_MEDIC_MODEL_INSTRUCTIONS.md`.
2. **GitHub Actions CI (`.github/workflows/ci.yml`):**
   - **Job 1 (`backend-tests`):** Python 3.12 setup → install `backend/requirements.txt` → run full `unittest discover -s tests -t tests -p "test_*.py"`.
   - **Job 2 (`frontend-build`):** Node 22 setup → `npm ci` → `tsc --noEmit` + `npm run build`.
   - **Job 3 (`hygiene-and-compose`):** Validate `docker-compose.example.yml` syntax + run regex guard ensuring zero committed API tokens, Telegram tokens (`\d{8,10}:AA[A-Za-z0-9_-]{30,}`), or hardcoded private IPs (`192\.168\.`, `100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.`) in tracked source/docs.
3. **Final Regression Suite (`tests/test_mm_pass13.py`):**
   - Verifies SPA index serving alongside all `/api/stack/*`, `/api/watchdog/*`, `/api/pipeline/*`, and `/api/notifications/*` routes.
   - Verifies `.env.example`, `docker-compose.example.yml`, and `.github/workflows/ci.yml` exist and contain zero secret patterns or personal paths.
   - Runs a full simulated E2E lifecycle test (Watchdog sweep → Download complete → Sonarr webhook → Staged remux → Post-swap Jellyfin `204` refresh → Live Telegram edit → Unified trace `ready`).

---

## 3. Acceptance Criteria
- `npm run build` and `tsc --noEmit` succeed with zero errors.
- Full backend suite (Passes 1–13 + `test_jellyfin_gate.py` + `test_webhook_tracker.py`) passes 100% (`fail=0`, `err=0`).
- Docker multi-stage build completes cleanly and serves the new `Pipeline` workspace on `:3090` across all 4 `loc.al` themes and at `360px` mobile width.
- GitHub Actions CI workflow passes green on `GeneYuus/media-medic` (`main`).
