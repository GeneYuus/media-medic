# Pass 15 — Instant Downloader Completion Bus & Real-Time Pipeline

> **Prerequisite:** Include [00-shared-preamble.md](./00-shared-preamble.md) at the top of the model prompt.

## Goal

Upgrade `sabnzbd` and `rdtclient` completion hooks into a unified, zero-polling event bus correlated with Sonarr/Radarr imports, while keeping `/hooks:ro` scripts read-only safe and enhancing live pipeline visibility.

---

## Section 15.1 — Unified Downloader Hook Contract (`POST /api/hooks/download-complete`)

1. Standardize payload ingestion from both `sabnzbd` and `rdtclient`:
   ```json
   {
     "client": "sabnzbd | rdtclient",
     "category": "tv | movies | ...",
     "title": "Release Name",
     "download_id": "optional-id",
     "path": "/data/...",
     "status": "completed | failed",
     "size_bytes": 123456789
   }
   ```
2. On receipt:
   - Record/advance the matching pipeline trace to `downloaded` (with `downloader_client` badge).
   - Dispatch a targeted `RefreshMonitoredDownloads` command to Sonarr (TV categories) or Radarr (Movie categories)—or both if category is ambiguous—with short exponential retry if Arr returns 5xx/busy.
   - Store a correlation hint so the incoming Arr `Download` webhook attaches cleanly to the **same** trace ID instead of spawning a second trace.

---

## Section 15.2 — Read-Only Safe Hook Script Generators (`/hooks:ro`)

1. Update `GET /api/pipeline/hook-scripts/sabnzbd` and `GET /api/pipeline/hook-scripts/rdtclient`:
   - Zero third-party Python dependencies (stdlib only for Python; POSIX `sh` + `curl`/`wget` for shell).
   - **Strictly read-only safe:** Never write temp files, logs, or `__pycache__` into `/hooks` (always write temp data to `/tmp` or memory only).
   - Support optional `MM_WEBHOOK_SECRET` header from environment.
   - Emit concise, structured one-line status output to stdout for downloader logs.
   - Always exit `0` on transient network hiccups (after brief retry) so downloader post-processing never falsely marks a good download as failed.

---

## Section 15.3 — Live SSE Stream & Unified TV/Movie Timeline UI

1. Unify real-time streaming across `/api/webhooks/live` (CLI/Termius friendly `curl.exe -N` feed) and `/api/pipeline/stream` (structured JSON SSE events for the frontend, with polling fallback).
2. Enhance the Pipeline view (keeping the clean Are.na-style monochrome / 1px hairline visual language):
   - Filter chips: `Active`, `Stalled`, `Completed`, `TV`, `Movies`, `Music`.
   - Stage progress bar (`Grab → Download → Import → Remux → Jellyfin`) with per-stage elapsed time and source badge (`SABnzbd` / `RdtClient`).
   - Inline operator controls per trace: **Trigger Arr Refresh**, **Trigger Jellyfin Scan**, **View Raw Payloads**, and **Dismiss / Archive**.

---

## Section 15.4 — Acceptance Criteria & Verification

- [ ] A simulated `sabnzbd` completion hook followed by a Sonarr `Download` webhook links into **one** trace record; same for `rdtclient` + Radarr.
- [ ] Generated hook scripts pass `py_compile` (compiled into `/tmp`, never `/hooks`) and `sh -n` inside read-only `/hooks` containers.
- [ ] Live SSE feed emits real-time stage transitions without breaking `curl.exe -N http://127.0.0.1:3090/api/webhooks/live`.
- [ ] New unit test suite `tests/test_mm_pass15.py` passes alongside all prior tests.
