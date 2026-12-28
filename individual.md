# Media Medic — Tomorrow's Pass Runbook (`individual.md`)

Execute these passes in order inside `D:\Jellyserve\music-curator\src` (branch `main`). Keep existing unit tests green at every step, preserve `safe_cross_drive_swap()` and post-swap `mtime` loop guards, and keep `Authorization: MediaBrowser Token="..."` for Jellyfin 12.4+.

## Pass 1 — Disk-Space & Swap Gate Audit
- Verify `MIN_FREE_SPACE_MULTIPLIER` (e.g., `1.15`) and `D_MIN_FREE_GB` are wired and honored before staging/remuxing.
- Confirm post-swap hooks only trigger after atomic file moves settle and strip stale/0-byte sidecar artwork.
- Verification: unit tests pass + staging/swap dry-run check exits 0.

## Pass 2 — Post-Swap ProviderIds Healing & Primary Image Verification
- After `trigger_jellyfin_video_refresh` runs in `backend/sync.py` / `backend/video_worker.py`, query `/Items?Ids=...&Fields=ProviderIds,ImageTags` (avoiding bare `GET /Items/{id}`).
- If `Tmdb` / `Imdb` is missing, backfill from Radarr/Sonarr metadata or sibling `.nfo` and re-run refresh with `ImageRefreshMode=FullRefresh` and `ReplaceAllImages=true` once if `ImageTags.Primary` is still missing.
- Verification: targeted tests cover ID backfill, single retry, and warning output without manual UI `Identify`.

## Pass 3 — Notifications Deduplication & Failure Isolation
- Review `backend/notifications.py` changes and ensure duplicate/retry alerts are coalesced to a single actionable warning.
- Keep notification errors isolated so webhook/remux jobs never fail on delivery errors.
- Verification: notification unit tests pass with zero secret leakage.

## Pass 4 — Rebuild, Smoke Test & Hygiene Gate
- Run `python3 -m unittest discover -s tests -t tests -p "test_*.py"`.
- Run `docker compose config --quiet` in `D:\Jellyserve` and rebuild/recreate `media-medic`.
- Run a zero-secret / zero-private-IP check on `git diff` before pushing.
