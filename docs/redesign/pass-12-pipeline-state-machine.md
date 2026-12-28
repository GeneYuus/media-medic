# Pass 12 — Canonical Pipeline State Machine & Idempotent Webhook Ingestion

> **Prerequisite:** Include [00-shared-preamble.md](./00-shared-preamble.md) at the top of the model prompt.

## Goal

Eliminate duplicate webhook rows, stalled pipeline traces, and `undefined`-stage UI crashes by enforcing a single canonical pipeline state machine, deterministic webhook deduplication, and background stale-trace reconciliation.

---

## Section 12.1 — Canonical Stage Schema & Fallback Mapper

1. Define a single authoritative stage enum shared across backend models, SSE payloads, and frontend components:
   - `requested`
   - `grabbed`
   - `downloading`
   - `downloaded`
   - `importing`
   - `imported`
   - `remuxing`
   - `indexed`
   - `complete`
   - `stalled`
   - `failed`
2. Route all legacy, null, or unrecognized stage strings read from SQLite through a single `normalize_stage(value)` helper so the API and UI **never** emit or crash on `undefined` stages.
3. Enforce valid forward transitions while allowing explicit transitions to `stalled` or `failed` with a structured `stage_reason` field.

---

## Section 12.2 — Idempotent Webhook Ingestion & Test Ping Normalization

1. Update `POST /api/webhooks/sonarr`, `POST /api/webhooks/radarr`, and `POST /api/webhooks/seerr` to compute a deterministic idempotency key from:
   - `(source, eventType, mediaId_or_episodeId, filePath_or_downloadId)`
2. Apply a configurable deduplication window (`WEBHOOK_DEDUPE_SECONDS`, default `120`).
   - Duplicate deliveries inside the window return `200 OK` with `{"status": "duplicate_ignored", "dedupe_key": "..."}` instead of inserting duplicate `/api/arr/events` rows or firing duplicate remux/Jellyfin jobs.
3. Normalize `Test` webhook payloads cleanly:
   - Record a lightweight health ping / `last_test_at` timestamp per source (`sonarr`, `radarr`, `seerr`).
   - Never create or pollute active `pipeline_traces` rows for `Test` pings.

---

## Section 12.3 — Stale-Trace Reconciliation Worker

1. Add a lightweight background reconciler (default interval: every 5 minutes) that scans active traces older than `STALE_TRACE_MINUTES` (default `30`).
2. Cross-check Sonarr/Radarr queue + history and Jellyfin library status:
   - If the file is already imported and indexed in Jellyfin, auto-advance the trace to `complete`.
   - If the item is missing or stuck in queue/import, transition to `stalled` and populate a clear `stage_reason` (e.g., `"Waiting on Arr import"`, `"Missing Arr webhook"`, `"Not yet indexed in Jellyfin"`).
3. Persist reconciliation timestamps and reasons via additive SQLite columns (`_add_column_if_missing()`).

---

## Section 12.4 — Acceptance Criteria & Verification

- [ ] Posting the exact same Sonarr or Radarr `Download` payload twice within 1 second creates exactly **one** `/api/arr/events` row and **one** pipeline transition.
- [ ] Sending a `Test` webhook returns `200 OK` and does not create a fake active trace.
- [ ] Rendering a trace with a `NULL` or unknown legacy stage value returns a normalized fallback stage with zero frontend console errors.
- [ ] New unit test suite `tests/test_mm_pass12.py` passes alongside all existing tests (`pytest`).
