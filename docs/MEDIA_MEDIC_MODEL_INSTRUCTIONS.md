# Media Medic — Model Instructions (Passes 9–13: Portable Pipeline Integration)

Use these instructions as the authoritative system/project guide when implementing **Passes 9 through 13** on `GeneYuus/media-medic`. Follow them strictly across every coding pass and subagent.

---

## 1. Project Identity & Stack Architecture

- **Project:** **Media Medic** (`GeneYuus/media-medic`) — self-hosted Music & Video Media Quality Gatekeeper, Remux Orchestrator, and `*Arr` Pipeline Control Plane.
- **Architecture:** **React + Vite + TypeScript** static bundle compiled during Docker multi-stage build and served directly by **Python 3.12 FastAPI** on port `3090`. Do **not** introduce Next.js, Node runtime servers, Redis, Postgres, or external message brokers.
- **Database:** Single **SQLite (WAL mode)** database located via `get_db_path()` (`MEDIA_MEDIC_DB_PATH` → fallback `MUSIC_CURATOR_DB_PATH` → `/data/media_medic.db`). All schema changes MUST be idempotent (`CREATE TABLE IF NOT EXISTS` + `_add_column_if_missing()`).
- **Baseline Guarantee:** Commit `2a50d27` has **53/53 passing unit tests**. Every new pass MUST keep all prior tests passing and add its own dedicated test suite (`tests/test_mm_pass9.py` … `tests/test_mm_pass13.py`).

---

## 2. Hard Invariants (Never Violate)

### 2.1 Network & OS Portability (Public Open-Source Standard)
1. **Zero Hardcoded Host Paths, IPs, or Domains:** Never hardcode Windows drive letters (`C:\`, `D:\`), private LAN IPs (`192.168.x.x`), Tailscale IPs (`100.x.y.z`), or personal hostnames inside Python, TypeScript, YAML, or tests.
2. **Zero Hardcoded Secrets:** Never commit API keys, bot tokens, chat IDs, passwords, or `.env` files. All secrets come from environment variables or `/data/runtime_settings.json` (mounted on a persistent volume) and MUST be masked/redacted in all API responses (`***` or boolean `configured: true`), logs, and SSE payloads.
3. **Cross-Platform Native Execution:** Replace all host-OS scripts (e.g., Windows PowerShell scheduled tasks, container-side bash scripts) with pure Python `asyncio` services inside FastAPI's `lifespan` context so the container runs identically on Linux, Windows Docker Desktop, macOS, Unraid, TrueNAS Scale, and Synology.
4. **Optional Integrations Never Crash Startup:** If `PROWLARR_URL`, `SABNZBD_URL`, `QBIT_URL`, `SONARR_URL`, `RADARR_URL`, `JELLYFIN_URL`, or notification tokens are unset or unreachable, Media Medic MUST boot cleanly, report `"status": "unconfigured"` or `"unreachable"` for that connector, and never block the rest of the app.

### 2.2 Jellyfin Gatekeeper Invariant
1. **Never index intermediate downloads:** Sonarr and Radarr's Jellyfin (`MediaBrowser`) Connect integrations MUST have `onDownload=False` and `onUpgrade=False` (retaining `onRename` and file-delete hooks).
2. **Media Medic is the single refresh authority for imports/upgrades:**
   - If a newly imported file probes as `DIRECT_PLAY_READY` and no remux job is queued → `backend/arr_client.py` calls `trigger_jellyfin_video_refresh(scope="movies"|"tv")`.
   - If a remux job is queued → intake holds the Jellyfin refresh; `backend/video_worker.py` calls `trigger_jellyfin_video_refresh(...)` **only after** staged FFmpeg remux, post-copy verification, and atomic swap succeed.
3. **Jellyfin v12.4+ Authentication:** Always send `Authorization: MediaBrowser Token="<api_key>"` (canonical header in `backend/sync.py`). Never rely solely on legacy `X-Emby-Token`.

### 2.3 File & Media Safety Boundaries
1. **Path Confinement:** Every file operation MUST pass through `_assert_path_confined()` against configured roots (`MOVIES_ROOT`, `TV_ROOT`, `MUSIC_ROOT`, `STAGING_ROOT`). Reject path traversal (`..`, symlink escapes) with HTTP `400`.
2. **Staging & Atomic Swap:** Preserve `safe_cross_drive_swap()` order: move original to `/staging/backups/<job_id>/` first → copy remuxed output to `<target>.tmp` → verify exact byte size + 12-slice nonzero check + `ffprobe` stream/duration sanity → atomic `os.replace()`.
3. **Post-Swap Loop Guard:** Preserve mtime-based post-swap suppression so Media Medic never re-triggers itself on files it just swapped.
4. **Non-Destructive Default for External Services:** Any mutation against Sonarr, Radarr, Prowlarr, or Jellyfin (such as Auto-Wiring webhooks or suspending a hanging tracker) MUST support a `dry_run=True` preview mode and log every mutation to SQLite.

---

## 3. Frontend Design System (`loc.al` / Are.na Parity — React + Vite)

All new UI modules introduced in Pass 13 (and any UI polish in earlier passes) MUST strictly match the existing `loc.al` design language:

- **CSS-First Tailwind v4:** Use `@import "tailwindcss";`, `@custom-variant dark (&:where(.dark, .dark *));`, and `@theme inline` in `src/index.css`. Do **not** add `tailwind.config.*`.
- **Theme Tokens (`@aredotna/tokens`):** Support all 4 palettes (`light`, `dark`, `dawn`, `dusk`) plus system/solar twilight with FOUC-free initialization. Never hardcode hex colors when a CSS token exists.
- **Typography:** Use `--font-areal` (`@aredotna/tokens/fonts/areal.woff2`) and apply `tabular-nums` to all numeric counters, latencies (`ms`), bitrates, file sizes, progress percentages, timestamps, and job IDs.
- **Surfaces & Borders:** Monochrome archival surfaces, `1px` hairline borders, subtle semantic status dots/pills (never neon gradients or heavy drop shadows), and opt-in specular sheen (`specular-fx.ts`).
- **Motion (`motion/react`):** Stationary opacity-only fades (`FADE_EASE = [0.22, 1, 0.36, 1]`, `0.14s–0.22s`). Respect `prefers-reduced-motion` and `prefers-reduced-transparency`.
- **2-Layer Progressive Disclosure:**
  - **Layer 1:** Compact summary card/row with primary actions inline.
  - **Layer 2:** In-place expandable drawer/table for diffs, FFmpeg plans, API payloads, or error logs.
  - **Zero 3rd-layer nested modals.** Use restrained frosted-scrim confirmation dialogs (`glassModalVariants`) only for destructive or external-mutation confirmations (never `window.confirm` or `window.alert`).
- **Accessibility & Mobile/nzb360 Readiness:** WCAG AA contrast (`>= 4.5:1`), full keyboard navigation, and responsive single-column layouts down to `360px` width so Media Medic embeds cleanly as a Custom Web Tab inside **nzb360** or mobile browsers.

---

## 4. Coding, Testing & Subagent Execution Protocol

### 4.1 Execution Discipline (Per Pass)
When executing any pass (`Pass 9` through `Pass 13`), decompose work cleanly across **5 specialist subagent tracks**:
1. **Subagent A (Config, Schema & Portability):** Environment parsing, `/data/runtime_settings.json` persistence, idempotent SQLite migrations, secret redaction.
2. **Subagent B (Core Service & Integrations):** Async HTTP clients (`httpx`), business logic, background schedulers with clean FastAPI `lifespan` start/stop.
3. **Subagent C (API & Live Telemetry):** FastAPI routes, Pydantic v2 models (`backend/models.py`), SSE event emission, structured error handling.
4. **Subagent D (Frontend / UX — Pass 13 or UI hooks):** TypeScript API client, `loc.al`-parity React components, responsive mobile/nzb360 layout, zero TypeScript warnings.
5. **Subagent E (QA, Security & CI):** Comprehensive `unittest` suite using mocked HTTP transports (zero live network calls in tests), temp SQLite DBs, edge-case coverage, and secret-leak checks.

### 4.2 Mandatory Verification Gate Before Completing Any Pass
Every pass is considered **incomplete** until ALL of the following pass with exit code `0`:
1. **Full Python Test Suite:**
   ```bash
   python3 -m unittest discover -s tests -t tests -p "test_*.py"
   ```
2. **Frontend TypeScript & Production Build (when `src/` is touched):**
   ```bash
   npm run build
   ```
3. **Docker Build & Healthcheck:**
   ```bash
   docker compose build media-medic
   ```
4. **Zero-Secret Check:** Verify `git diff` contains no real API keys, Telegram tokens, chat IDs, private IPs (`192.168.`, `100.`), or personal host paths (`C:\`, `D:\`).

### 4.3 Git & Shell Conventions
- Use LF line endings (`\n`) for Python, TypeScript, YAML, Markdown, and Shell files.
- Any Windows helper scripts MUST remain PowerShell 5.1 compatible (no `&&`, UTF-8 without BOM).
- Keep commits atomic per pass with clear messages referencing the pass number (e.g., `Pass 10: Add native cross-platform Prowlarr indexer watchdog`).
