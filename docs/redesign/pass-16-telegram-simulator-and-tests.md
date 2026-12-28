# Pass 16 — Stateful Telegram Cards, Synthetic Simulator & Regression Harness

> **Prerequisite:** Include [00-shared-preamble.md](./00-shared-preamble.md) at the top of the model prompt.

## Goal

Close the loop on day-to-day operability by eliminating stuck Telegram `#active` cards, adding a zero-risk synthetic end-to-end simulator, and locking in a full regression suite plus Docker healthcheck.

---

## Section 16.1 — Stateful Telegram `#active` Card Lifecycle (`@MedicMediaBot`)

1. Persist `(trace_id, telegram_chat_id, telegram_message_id, card_state)` in SQLite (additive table/columns).
2. **Single Live-Edited Card Per Item:**
   - Edit the existing Telegram message in place as the trace moves through `requested → grabbed → downloading → downloaded → imported → remuxing → indexed → complete`.
   - Rate-limit/debounce rapid edits (e.g., remux progress ticks) to respect Telegram API limits without dropping terminal states (`complete` / `failed` / `stalled`).
3. **Auto-Close & Orphan Cleanup:**
   - When a trace reaches `complete`, edit the card with a concise final summary (total elapsed time, downloader source, remux/audio track outcome, Jellyfin refresh result) and remove it from `#active`.
   - Add an operator command/endpoint (`POST /api/telegram/reconcile-active`) and bot action to auto-clear orphaned `#active` cards (preventing stuck cards like `#20`).
   - Include inline buttons on stalled/failed cards: **Retry Arr Refresh**, **Scan Jellyfin**, **Dismiss**.

---

## Section 16.2 — Synthetic End-to-End Pipeline Simulator (`POST /api/pipeline/simulate`)

1. Add `POST /api/pipeline/simulate` supporting `{"kind": "tv" | "movie", "with_telegram": false}`:
   - Walks a synthetic item through Seerr/Grab → Downloader Hook (`sabnzbd` or `rdtclient`) → Arr Import Webhook → Staging/Remux step (dry-run, zero disk writes to `/media/*`) → Jellyfin check → `complete`.
   - Verifies state transitions, SSE streaming, deduplication, and Telegram card formatting in under 5 seconds.
   - Tags synthetic traces with `is_synthetic = 1` and includes a one-click purge (`DELETE /api/pipeline/simulate`) so test rows never clutter real history.

---

## Section 16.3 — Regression Test Suite & Docker `HEALTHCHECK`

1. Add `tests/test_mm_pass16.py` covering end-to-end flows with zero external network dependencies:
   - Sonarr & Radarr webhook parity + deduplication
   - Legacy/null stage sanitization
   - Pipeline Doctor audit & one-click repair
   - `C:` disk-guard + atomic `.mm.part` move + **Wipe All Staging Backups**
   - Downloader hook bus + correlation
   - Telegram card edit/auto-close lifecycle + synthetic simulator cleanup
2. Harden `GET /api/health` to verify SQLite read/write access and required mount availability (`/staging`, `/media/movies`, `/media/tv`, `/music/jellyfin`).
3. Ensure `Dockerfile` includes an explicit `curl`-based healthcheck (avoiding `wget` mismatches on `bookworm-slim`):
   ```dockerfile
   HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
     CMD curl -fsS http://127.0.0.1:3090/api/health || exit 1
   ```

---

## Section 16.4 — Acceptance Criteria & Release Verification

- [ ] `POST /api/pipeline/simulate` completes both TV and Movie synthetic lifecycles cleanly and purges cleanly afterward.
- [ ] Telegram `#active` cards update in place and auto-close on completion; `reconcile-active` clears any orphaned active cards.
- [ ] `docker exec media-medic pytest` passes 100% (all prior passes + Passes 12–16).
- [ ] `docker inspect --format '{{.State.Health.Status}}' media-medic` reports `healthy`.
- [ ] GitHub Actions (`ci.yml` and `docker-publish.yml`) pass on `GeneYuus/media-medic` (`main`).
