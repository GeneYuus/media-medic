# Pass 13 — Self-Healing "Pipeline Doctor" & Zero-Drift Wiring Engine

> **Prerequisite:** Include [00-shared-preamble.md](./00-shared-preamble.md) at the top of the model prompt.

## Goal

Eliminate silent configuration drift between Sonarr, Radarr, SABnzbd, RdtClient, Jellyfin, and Media Medic by introducing an automated Pipeline Doctor audit API, one-click webhook repair, and optional shared-secret hardening.

---

## Section 13.1 — Diagnostics Endpoint (`GET /api/doctor`)

Build `GET /api/doctor` returning structured `pass` / `warn` / `fail` checks with actionable remediation text for:

1. **Arr Connectivity & Auth:** Sonarr (`http://sonarr:8989`) and Radarr (`http://radarr:7878`) reachability and API key validation.
2. **Webhook Parity Audit:** Verify both Sonarr and Radarr have:
   - Exactly **one** `Media Medic` webhook pointing to `http://media-medic:3090/api/webhooks/{sonarr|radarr}` (`POST`).
   - Required triggers enabled (`onDownload`, `onUpgrade`, `onRename`; plus `onImportComplete` on Sonarr).
   - **Zero** duplicate `media-medic` webhooks.
3. **Jellyfin Check:** Reachability at `JELLYFIN_URL` (`http://jellyfin:8096`) and valid API key.
4. **Downloader Hook Heartbeat:** Last-seen completion hook timestamp for `sabnzbd` and `rdtclient`, plus auth status.
5. **Mount & Writability Check:** Confirm `/staging`, `/remux-work`, `/remux-out`, `/media/movies`, `/media/tv`, `/media/music`, and `/music/jellyfin` exist and are writable.

---

## Section 13.2 — One-Click Arr Webhook Repair (`POST /api/doctor/sync-arr-webhooks`)

1. Idempotently synchronize `Media Medic` webhooks on both Sonarr and Radarr:
   - Update existing `Media Medic` webhook or create it from `/api/v3/notification/schema` if absent.
   - Remove any duplicate webhooks pointing to `*media-medic*` while leaving non-Media-Medic connections (such as `Jellyfin`) completely untouched.
   - Trigger a verification test ping on both apps and return a structured JSON diff of all changes made.
2. Support `?dry_run=true` so operators can preview changes before applying them.

---

## Section 13.3 — Optional Shared Secret Hardening (`MM_WEBHOOK_SECRET`)

1. When `MM_WEBHOOK_SECRET` is configured in `media-medic`:
   - Accept either `X-Media-Medic-Secret` header or `?secret=` query parameter on `/api/webhooks/*` and `/api/hooks/*`.
   - Reject missing/invalid secrets with `401 Unauthorized`.
2. When `MM_WEBHOOK_SECRET` is unset:
   - Keep endpoints open for local Docker-network use, and surface a non-blocking `warn` check in `GET /api/doctor`.
3. Update `/api/pipeline/hook-scripts/{client}` so generated scripts automatically read `MM_WEBHOOK_SECRET` from container env if present.

---

## Section 13.4 — Acceptance Criteria & Verification

- [ ] `GET /api/doctor` accurately flags a missing Sonarr webhook, a duplicate `media-medic` webhook, an unwritable staging path, and an unreachable Jellyfin server in mocked tests.
- [ ] `POST /api/doctor/sync-arr-webhooks` leaves Sonarr and Radarr with identical single `Media Medic` webhooks without modifying `Jellyfin`.
- [ ] `MM_WEBHOOK_SECRET` enforcement works in both enabled (`401` on mismatch, `200` on match) and disabled modes.
- [ ] New unit test suite `tests/test_mm_pass13.py` passes alongside all prior tests.
