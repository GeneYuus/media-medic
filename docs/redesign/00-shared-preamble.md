# Media Medic - Shared System Preamble (Always Enforce)

## 0.1 Identity & Stack
- Container `media-medic` on port `3090`. Do NOT add `dev.quenary.tugtainer.protected`
  labels (Tugtainer is unused; services rely on `restart: unless-stopped`).
- Backend: Python 3.12 + FastAPI + SQLite WAL (`get_db_path()`; additive migrations).
- Frontend: React + Vite + TypeScript bundle served by FastAPI (no Next.js/Redis/PG).

## 0.2 Storage & Mounts
- `/staging` (`rw`): shared by media-medic, sonarr, radarr, sabnzbd, rdtclient.
- `/remux-work` & `/remux-out` (`rw`): SSD remux dirs; wipe `/remux-work/<job_id>`
  to 0 bytes after verified swap.
- `/media/{movies,tv,music}` & `/music/jellyfin` (`rw`); `/control4` (`rw`).
- `/hooks` (`ro`): read-only downloader hooks; never write temp files or `__pycache__`.

## 0.3 Canonical 10-Step Order of Detection (Every Service)
1. Seerr (:5055) -> `POST /api/webhooks/seerr` (1/6 requested): opens trace;
   `_maybe_trigger_seerr_profile_search()` fires search only for
   `MEDIA_MEDIC_SEERR_AUTO_{MOVIE,TV}_PROFILES` (default `{4, 6}`).
2. Prowlarr (:9696) + FlareSolverr (:8191) + `extto-torznab-proxy`: indexer layer;
   native Watchdog suspends hanging torrent trackers (15s) while protecting Usenet.
3. Radarr (:7878) / Sonarr (:8989) Grab (1/6 grabbed): correlates `downloadId`
   and `tmdbId`/`tvdbId` onto the existing trace.
4. SABnzbd (:8080) / RDT-Client (:6500) (2/6 downloading -> downloaded): writes to
   `/staging/{sabnzbd,rdtclient}`; Bridge polls live %; `/hooks/*` fires
   `POST /api/hooks/download-complete` -> `RefreshMonitoredDownloads` (3/6).
5. Radarr / Sonarr Import (3/6 importing -> imported): moves `/staging/*` ->
   `/media/*`, fires `POST /api/webhooks/{radarr,sonarr}`. Invariants: Media Medic
   webhook has `onDownload=True, onUpgrade=True, onRename=False`; native Jellyfin
   Connect keeps `onDownload=False, onUpgrade=False, onRename=True`.
6. Media Medic (:3090) Probe & Remux (3/6 probing -> 4/6 remuxing): translates
   `ARR_PATH_MAPS`, runs `ffprobe`, enforces `mtime_ns` loop guard and
   `C_MIN_FREE_GB` (25) / `D_MIN_FREE_GB` (env override, 10.0 live).
   `DIRECT_PLAY_READY` (eac3 native, LOW-only decoupled) skips Step 7.
7. Media Medic Atomic Swap (5/6 swapping): pre-swap gate -> Backup off media drive
   -> `.mm.part` SHA-256 copy + atomic replace -> wipe `/remux-work/<job_id>` ->
   stamp `mtime_ns`. `_on_swap_progress` streams Backup/Write % + MB/s into
   `record_remux_stage()`; `reconcile_stale_traces()` skips active `video_jobs`.
8. Jellyfin (:8096) Gatekeeper Refresh (6/6 ready): triggered only by Media Medic
   via `Authorization: MediaBrowser Token="..."` + `prune_missing_video_files_safe()`.
9. Bazarr (:6767) Subtitles: `fetch_bazarr_subtitle_line()` reads `BAZARR_URL` +
   `BAZARR_API_KEY` from env (`/api/movies` or `/api/episodes?seriesid[]={id}`) ONLY
   on `remux_complete` (omitted on `direct_play_ready`). Bazarr Telegram stays off.
10. Telegram (`@MedicMediaBot`), Tracearr, Control4: single live-editing card per
    `trace_id` with 1/6-6/6 step badges and stage-transition throttle bypass.
    Tracearr is passive; Music Curator (`superseded` status) + Control4 isolated.

## 0.4 Frontend Design System (loc.al / Are.na Parity)
- Tailwind v4 CSS-first (`src/styles/arena.css` ported from `GeneYuus/loc.al`,
  `@aredotna/tokens` light/dark/dawn/dusk/system/twilight), `--font-areal`,
  `tabular-nums`, flat 1px hairlines, 3px radii, stationary opacity-only
  `motion/react` fades (`src/lib/motion.ts`), 2-layer disclosure, 360px nzb360.

## 0.5 Verification Gate
- Full Python tests, `npx tsc --noEmit && npm run build`, zero secrets/IPs in diff.
