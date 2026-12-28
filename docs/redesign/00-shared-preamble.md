# Shared System Preamble (Include in Every Pass)

Copy and paste this block at the top of any coding-model prompt when working on **Passes 12–16**.

---

## Section 0.1 — Application Identity & Stack

- **Repository:** `GeneYuus/media-medic` (local host path: `D:\Jellyserve\music-curator\src`)
- **Container & Port:** `media-medic` on port `3090` (protected with `dev.quenary.tugtainer.protected: "true"`)
- **Backend:** Python 3.12 + FastAPI
- **Frontend:** React + Vite + TypeScript static bundle served directly by FastAPI (no Next.js, Node SSR, Redis, or Postgres)
- **Database:** Single SQLite WAL database resolved via `get_db_path()` (`MEDIA_MEDIC_DB_PATH` → `MUSIC_CURATOR_DB_PATH` → `/data/music_curator.db` / `/data/media_medic.db`)

## Section 0.2 — Storage & Mount Architecture

- **Host OS:** Windows running Docker Desktop; operators execute commands in **PowerShell 5.1**.
- **Hot `C:` SSD Staging & Remux Mounts:**
  - `/staging` (`rw`) → `C:/Temp/media-medic` (shared with `sabnzbd` at `/staging/sabnzbd` and `rdtclient` at `/staging/rdtclient`)
  - `/remux-work` (`rw`) → `C:/Jellyserve/RemuxWork`
  - `/remux-out` (`rw`) → `C:/Jellyserve/RemuxOut` (shared with `sonarr` and `radarr`)
- **Permanent `D:` Media Library Mounts:**
  - `/media/movies` (`rw`) → `D:/Jellymedia/Movies`
  - `/media/tv` (`rw`) → `D:/Jellymedia/TV`
  - `/media/music` (`rw`) & `/music/jellyfin` (`rw`) → `D:/Jellymedia/Music`
- **Read-Only Downloader Hooks:**
  - `/hooks` (`ro`) → `D:/Jellyserve/jellyserve-stack/scripts/hooks` (mounted into `sabnzbd` and `rdtclient`). Hook scripts **must never** write temp files or `__pycache__` into `/hooks`.

## Section 0.3 — Pipeline Parity & Preservation Rules

1. **Sonarr (`8989`) and Radarr (`7878`) are symmetrical first-class citizens:** identical stage progression, webhook semantics, and error handling.
2. **Preserve existing features:** Never break Music Curator (`/music/jellyfin` + `/data/rollback_art`), `POST /api/webhooks/seerr`, Jellyfin refresh (`http://jellyfin:8096`), Control4 backups (`/control4`), or live SSE tracking (`/api/webhooks/live`).
3. **Zero destructive DB migrations:** Every SQLite schema change must be strictly additive (`CREATE TABLE IF NOT EXISTS` + `_add_column_if_missing()`).

## Section 0.4 — Testing & CI Requirements

- Keep all prior unit tests green (`pytest`) and add `tests/test_mm_pass{N}.py` for each pass.
- Ensure GitHub Actions workflows (`ci.yml` frontend build + backend pytest, and `docker-publish.yml`) remain green.
- Never commit `.bak.*` files or untracked temporary artifacts.
