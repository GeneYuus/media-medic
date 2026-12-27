# Pass 12: Multi-Channel Notifications & Unified SSE Live Telemetry Hub

**Goal:** Upgrade `backend/webhook_tracker.py` into a clean, extensible **Multi-Channel Notification & SSE Hub** (`backend/notifications.py` + `backend/webhook_tracker.py`) covering the entire pipeline lifecycle (Download → Import → Remux → Jellyfin Refresh + Prowlarr Watchdog alerts), supporting live-editing Telegram cards, ntfy, Discord, generic webhooks, and resumable `Last-Event-ID` SSE streams.

**Prerequisite:** Passes 9–11 completed and all tests passing.

---

## 1. Architectural Improvements Over Baseline `webhook_tracker.py`
Baseline `webhook_tracker.py` already delivers SSE (`/api/webhooks/live`) and live-editing Telegram cards for remux jobs. Pass 12 unifies and hardens it:
1. **Single Message Per Media Item Across Full Lifecycle (Telegram):** When a download finishes, imports, remuxes, and refreshes Jellyfin, Telegram edits **one card in place** (`sendMessage` once → throttled `editMessageText` every 3–5s or on stage transition) instead of sending fragmented messages per subsystem.
2. **Pluggable Multi-Channel Adapters (`backend/notifications.py`):**
   - **Telegram:** Live-editing progress bar (`[█████░░░░░] 48%`), silent edits after initial alert, MarkdownV2/HTML-safe escaping, automatic retry on `429 Retry-After`.
   - **ntfy:** Configurable server (`NTFY_URL`, `NTFY_TOPIC`, optional Bearer `NTFY_TOKEN`), priority mapping (`default` for progress/ready, `high` for failures/watchdog suspensions), tags/emoji, and optional `X-Sequence-ID` in-place replacement where supported.
   - **Discord:** Rich color-coded embeds (monochrome/slate for in-progress, emerald for ready, amber for watchdog suspension, crimson for failure).
   - **Generic Outbound Webhook (`MM_STATUS_WEBHOOK_URL`):** Clean versioned JSON envelope (`schema_version: 2`) with optional HMAC-SHA256 signature header (`X-MM-Signature-256`) when `ARR_WEBHOOK_SECRET` is configured.
3. **Unified Resumable SSE Hub (`/api/pipeline/live`):**
   - Ring buffer (last 200 events) with sequential integer event `id:` fields so reconnecting mobile browsers / `nzb360` tabs / Termius sessions sending `Last-Event-ID` never miss events across brief Wi-Fi/Tailscale handoffs.
   - Keeps `/api/webhooks/live` as a backwards-compatible alias so existing clients never break.

---

## 2. Subagent Breakdown

### Subagent A — SQLite Notification Ledger & Settings (`backend/db.py`, `backend/config.py`)
1. Persist notification channel configs in `/data/runtime_settings.json` (with env var defaults and strict secret redaction in API outputs):
   - Channel enable flags (`telegram_enabled`, `ntfy_enabled`, `discord_enabled`, `webhook_enabled`)
   - Event subscriptions (`notify_on_download`, `notify_on_direct_play_ready`, `notify_on_remux_progress`, `notify_on_remux_complete`, `notify_on_failure`, `notify_on_watchdog_suspend`)
   - Telegram edit throttle (`telegram_edit_interval_sec`, default `4.0`).
2. Add idempotent SQLite tables:
   - `notification_deliveries (id, created_at, channel, event_type, trace_id, external_message_id, status, http_status, error_message, payload_summary)`
   - `telegram_trace_messages (trace_id PRIMARY KEY, chat_id, message_id, last_edited_at, last_text_hash)` — persists Telegram `message_id` across container restarts so in-progress cards keep editing cleanly even after a restart!

### Subagent B — Notification Dispatcher & Adapters (`backend/notifications.py`)
1. Define a clean `NotificationEvent` dataclass (`event_type`, `trace_id`, `title`, `stage`, `progress_pct`, `detail`, `severity`, `metadata`, `created_at`).
2. Implement individual adapters (`TelegramAdapter`, `NtfyAdapter`, `DiscordAdapter`, `GenericWebhookAdapter`) with:
   - Strict HTML/Markdown escaping (no crashes on titles with `[1080p]`, `_`, `*`, `&`, `<`, `>`).
   - Non-blocking async dispatch via a bounded worker queue so slow external APIs NEVER stall FFmpeg remuxing or webhook HTTP responses.
   - Deduplication hash (`last_text_hash`) so Telegram never throws `400 Bad Request: message is not modified`.
   - Graceful `429 Too Many Requests` backoff honoring `retry_after`.
3. Wire events from:
   - `backend/pipeline_tracer.py` (download complete, imported, `DIRECT_PLAY_READY` + Jellyfin refreshed, remux progress ticks, remux completed + Jellyfin refreshed, failures).
   - `backend/prowlarr_watchdog.py` (tracker suspended / re-enabled summary).

### Subagent C — Unified SSE Hub & API Endpoints (`backend/webhook_tracker.py`, `backend/main.py`)
1. Upgrade `EventHub` in `backend/webhook_tracker.py` with monotonic event IDs, 200-event replay deque, 15s keepalive comments, and `Last-Event-ID` replay.
2. Expose endpoints in `backend/main.py`:
   - `GET /api/pipeline/live` — unified SSE stream (`?once=true` supported for snapshot/health checks, honors `Last-Event-ID`).
   - `GET /api/webhooks/live` — preserved backwards-compatible alias to the unified SSE stream.
   - `GET /api/notifications/config` — secret-redacted channel configuration & subscription flags.
   - `PATCH /api/notifications/config` — persists channel toggles, subscription preferences, and optional credentials to `/data/runtime_settings.json`.
   - `POST /api/notifications/test` — body `{ channel: "all" | "telegram" | "ntfy" | "discord" | "webhook", animate: bool = true }`; runs a safe live-animating test (e.g., `40% → 100% Ready`) and returns per-channel delivery status.
   - `GET /api/notifications/deliveries` — paginated delivery audit log for troubleshooting failed pushes.

### Subagent E — Automated QA (`tests/test_mm_pass12.py`)
Write `tests/test_mm_pass12.py` with mocked HTTP transports covering:
1. Telegram adapter sends `sendMessage` once for a trace, stores `message_id` in `telegram_trace_messages`, throttles rapid progress ticks, skips identical text (`last_text_hash`), and uses `editMessageText` for completion—even after simulating a fresh adapter instance reading from SQLite.
2. Special characters in episode titles (`Show [S01E05] <1080p> & More_Stuff`) are safely escaped without breaking Telegram HTML formatting.
3. ntfy, Discord, and generic webhook (with HMAC-SHA256 signature verification) dispatch expected payloads and record rows in `notification_deliveries`.
4. Prowlarr Watchdog suspension triggers an amber/warning alert when `notify_on_watchdog_suspend=True` and stays silent when `False`.
5. `GET /api/pipeline/live` replays missed events when `Last-Event-ID` is supplied, and `/api/webhooks/live?once=true` remains backwards-compatible.
6. Notification adapter exceptions/timeouts never propagate to or fail `handle_sonarr_webhook`, `handle_radarr_webhook`, or `video_worker`.

---

## 3. Acceptance Criteria
- All tests in `tests/test_mm_pass12.py` + all prior passes pass (`fail=0`, `err=0`).
- Zero plaintext notification secrets appear in `GET /api/notifications/config`, SSE streams, or `notification_deliveries`.
