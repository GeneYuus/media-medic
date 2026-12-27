# MM — Media Medic

All-in-one self-hosted media conversion, pipeline orchestration, metadata auditing, and library hygiene hub for **Movies**, **TV**, and **Music** — engineered for **Jellyfin**, **Radarr**, **Sonarr**, **Prowlarr**, **SABnzbd**, **RDTClient / qBittorrent**, and **Roku** Direct Play.

---

## Architecture Overview

```text
   ┌─────────────────────────────────────────────────────────────────────────┐
   │  Request / Indexer Layer                                                │
   │  Jellyseerr / Overseerr  ──▶  Radarr / Sonarr  ◀──▶  Prowlarr           │
   │                                    │                   ▲                │
   │                                    ▼                   │ Watchdog Probe │
   │                         SABnzbd / RDTClient            │ (Auto-Suspend) │
   └────────────────────────────────────┼───────────────────┼────────────────┘
                                        │ Download Hook     │
                                        ▼                   │
   ┌─────────────────────────────────────────────────────────────────────────┐
   │  MM — Media Medic  (Port 3090, Single Container + SQLite WAL)           │
   │                                                                         │
   │  [1] Download Bridge ──▶ Targeted Arr Refresh + Unified Trace Timeline  │
   │  [2] Import Webhook  ──▶ ffprobe Roku Matrix + Foreign Film Shield      │
   │  [3] Lossless Remux  ──▶ -c:v copy + AC3 5.1 + AAC 2.0 via /staging     │
   │  [4] Atomic Swap     ──▶ Byte/Duration/Origin-Lang Check + .orig Backup │
   │  [5] Gatekeeper      ──▶ Targeted Jellyfin Refresh (HTTP 204)           │
   │  [6] Live Alerts     ──▶ Telegram Live-Edit / ntfy / Discord / Webhook  │
   └────────────────────────────────────┬────────────────────────────────────┘
                                        │
                                        ▼
               Jellyfin 12+  ·  Roku 4K/1080p Direct Play  ·  Control4 SMB
```

---

## Core Capabilities

- **Lossless-First Roku Compatibility Engine**: Never re-encodes compatible H.264/HEVC video (`-c:v copy`). Strips embedded MJPEG covers, synthesizes or copies **AC3/EAC3 5.1** plus **AAC 2.0 stereo**, and preserves clean English SRT/Forced subtitles.
- **Auto Foreign-Film Protection**: Resolves authoritative `originalLanguage` from Radarr/Sonarr (`1.0` confidence), Jellyfin/NFO (`0.95`), and stream forensics (`0.70–0.90`). Refuses to strip original-language audio and locks low-confidence files as `REVIEW_REQUIRED`.
- **Jellyfin Gatekeeper**: Media Medic audits and enforces that Radarr and Sonarr notify **only Media Medic** on download/upgrade rather than pushing un-remuxed files directly to Jellyfin. Media Medic triggers the Jellyfin library refresh only after remux verification and atomic swap succeed.
- **Prowlarr Indexer Watchdog**: Periodically probes public torrent indexers, automatically suspends hanging/failing hosts above your timeout threshold, protects Usenet and pinned indexers, and provides 1-click **Test & Re-Enable**.
- **Unified Live Pipeline & Setup Wizard**: Stream live download-to-ready traces over SSE (`/api/pipeline/live`), test container path mappings interactively, generate portable `curl` hooks for SABnzbd/RDTClient/qBittorrent, and auto-wire your `*arr` stack with dry-run diffs.
- **Safe Archive-Before-Clear Queue Maintenance**: Clearing old video jobs, pipeline traces, intake lists, watchdog history, or notification logs **always flushes a secret-redacted JSON snapshot** to `/data/logs/archives/` first before deleting SQLite rows, while protecting actively running jobs and live `.orig` rollback backups.
- **Music Folder Sovereignty & Tag Auditor**: Treats your folder hierarchy under `/media/music` as the authoritative album boundary, enforces ID3v2.3 compatibility for Control4 SMB, normalizes multi-disc layouts, and journals every batch for 1-click rollback.
- **4-Theme Studio UI & 360px Mobile / `nzb360` Parity**: Built with `@aredotna/tokens` (`light`, `dark`, `dawn`, `dusk`, `system`, and solar `twilight`) and responsive down to 360px mobile viewports.

---

## 5-Minute Docker Quick Start

Works identically on **Linux**, **macOS**, **Windows Docker Desktop (WSL2)**, **Unraid**, **TrueNAS Scale**, and **Synology DSM**.

1. **Copy the example environment and Compose files**:

   ```bash
   cp .env.example .env
   cp docker-compose.example.yml docker-compose.yml
   ```

2. **Configure host volume paths in `.env`**:

   ```env
   # Linux / macOS / Unraid / TrueNAS examples
   MEDIA_MUSIC_HOST_PATH=/mnt/media/music
   MEDIA_MOVIES_HOST_PATH=/mnt/media/movies
   MEDIA_TV_HOST_PATH=/mnt/media/tv
   STAGING_HOST_PATH=/mnt/cache/media-medic-staging
   DATA_HOST_PATH=./data
   TZ=UTC
   ```

   > **Windows Docker Desktop (WSL2):** Use forward-slash host paths inside `.env` (for example `/path/to/movies` or Docker Desktop drive mounts configured in your local `.env`, never committed to Git).
   >
   > **Unraid / TrueNAS Scale / Synology:** Point `/media/music`, `/media/movies`, and `/media/tv` at your shared media dataset, and mount `/staging` onto fast local SSD/NVMe cache storage.

3. **Start Media Medic**:

   ```bash
   docker compose up -d --build
   ```

4. **Open the Setup Wizard**:

   Navigate to `http://localhost:3090`, open the **Pipeline → Setup & Stack** tab, enter your Jellyfin, Radarr, Sonarr, Prowlarr, and download client URLs/API keys, verify path mappings with the **Path-Map Tester**, and run **Dry Run Preview** before applying **Auto-Wire Stack**.

---

## Embedding in `nzb360` (Custom Web Tab)

Media Medic is tuned for narrow `360px` mobile viewports with compact bottom navigation, stacked indexer cards, and >= 40px touch targets:

1. In `nzb360`, open **Settings → Add Service → Custom Web Tab**.
2. Set the URL to your Media Medic LAN or VPN address (port `3090`).
3. Optional: switch the theme in Media Medic's top bar to **Dark**, **Dusk**, or **Twilight** to match your `nzb360` palette.

---

## Safe Queue Clearing & Archive Logs

Whenever you refresh stale lists in the UI (**Pipeline**, **Jobs & Rollback**, **Intake & Hub**, **Indexer Watchdog**, or **Alerts & Policy**):

1. Media Medic fetches every eligible row and scrubs any secret tokens/keys.
2. An atomic JSON snapshot is flushed (`fsync` + `os.replace`) into `/data/logs/archives/<timestamp>_<scope>_<id>.json`.
3. Only after the archive file is safely on disk are the cleared rows removed in a `BEGIN IMMEDIATE` SQLite transaction.
4. Actively running FFmpeg jobs and jobs with active `.orig` staging rollback backups are automatically skipped.
5. Expand **Saved Archive Logs** in any view to preview or download the archived JSON snapshots at any time.

---

## Local Development & Verification

```bash
# Backend Python test suite
python3 -m unittest discover -s tests -t tests -p "test_*.py"

# Frontend typecheck & production bundle
npm ci
npx tsc --noEmit
npm run build
```

---

## Documentation

- [Pipeline Handoff & Architecture Contract](docs/PIPELINE_HANDOFF.md)
- [Model Instructions & Safety Invariants](docs/MEDIA_MEDIC_MODEL_INSTRUCTIONS.md)
- [Example Compose Stack](docker-compose.example.yml)
- [Environment Reference](.env.example)
