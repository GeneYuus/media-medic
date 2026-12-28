# Media Medic — 5-Pass Redesign Roadmap (Passes 12–16)

This folder breaks the **Media Medic** (`GeneYuus/media-medic`) redesign into **5 focused passes** with numbered subsections so you can reference exact targets during development (for example: *"Let's work on Pass 14 / Section 14.3"* or link directly to a file/anchor on GitHub).

## Shared Constraints

Read **[00-shared-preamble.md](./00-shared-preamble.md)** before starting any pass. Include it at the top of every coding-model prompt so stack rules, `C:` staging mounts, read-only `/hooks:ro` safety, and additive SQLite migration requirements stay locked across passes.

---

## Pass Index & Progress Tracker

| Pass | File | Focus | Sections | Target Test File | Status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Shared** | [00-shared-preamble.md](./00-shared-preamble.md) | Stack, mounts, CI, safety rules | `0.1`–`0.4` | All prior tests | Reference |
| **Pass 12** | [pass-12-pipeline-state-machine.md](./pass-12-pipeline-state-machine.md) | Canonical state machine, idempotent webhooks, stale-trace reconciler | `12.1`–`12.4` | `tests/test_mm_pass12.py` | `[ ]` |
| **Pass 13** | [pass-13-pipeline-doctor.md](./pass-13-pipeline-doctor.md) | Self-healing Pipeline Doctor, zero-drift Arr webhook sync, `MM_WEBHOOK_SECRET` | `13.1`–`13.4` | `tests/test_mm_pass13.py` | `[ ]` |
| **Pass 14** | [pass-14-staging-disk-guard.md](./pass-14-staging-disk-guard.md) | `C:` SSD staging orchestrator, disk-guard, atomic moves, **Wipe All Staging Backups** fix | `14.1`–`14.4` | `tests/test_mm_pass14.py` | `[ ]` |
| **Pass 15** | [pass-15-downloader-bus-and-ui.md](./pass-15-downloader-bus-and-ui.md) | Unified downloader completion bus (`sabnzbd`/`rdtclient`), `:ro` hook generators, live SSE + UI | `15.1`–`15.4` | `tests/test_mm_pass15.py` | `[ ]` |
| **Pass 16** | [pass-16-telegram-simulator-and-tests.md](./pass-16-telegram-simulator-and-tests.md) | Stateful `@MedicMediaBot` `#active` cards, synthetic simulator, regression harness & healthcheck | `16.1`–`16.4` | `tests/test_mm_pass16.py` | `[ ]` |

---

## Quick Section Directory

### Pass 12 — Canonical Pipeline State Machine & Idempotent Webhooks
- [Section 12.1 — Canonical Stage Schema & Fallback Mapper](./pass-12-pipeline-state-machine.md#section-121-canonical-stage-schema--fallback-mapper)
- [Section 12.2 — Idempotent Webhook Ingestion & Test Ping Normalization](./pass-12-pipeline-state-machine.md#section-122-idempotent-webhook-ingestion--test-ping-normalization)
- [Section 12.3 — Stale-Trace Reconciliation Worker](./pass-12-pipeline-state-machine.md#section-123-stale-trace-reconciliation-worker)
- [Section 12.4 — Acceptance Criteria & Verification](./pass-12-pipeline-state-machine.md#section-124-acceptance-criteria--verification)

### Pass 13 — Self-Healing Pipeline Doctor & Zero-Drift Wiring
- [Section 13.1 — Diagnostics Endpoint (`GET /api/doctor`)](./pass-13-pipeline-doctor.md#section-131-diagnostics-endpoint-get-apidoctor)
- [Section 13.2 — One-Click Arr Webhook Repair (`POST /api/doctor/sync-arr-webhooks`)](./pass-13-pipeline-doctor.md#section-132-one-click-arr-webhook-repair-post-apidoctorsync-arr-webhooks)
- [Section 13.3 — Optional Shared Secret Hardening (`MM_WEBHOOK_SECRET`)](./pass-13-pipeline-doctor.md#section-133-optional-shared-secret-hardening-mm_webhook_secret)
- [Section 13.4 — Acceptance Criteria & Verification](./pass-13-pipeline-doctor.md#section-134-acceptance-criteria--verification)

### Pass 14 — `C:` SSD Staging Orchestrator, Disk-Guard & Wipe Fix
- [Section 14.1 — Disk-Space Telemetry & Circuit Breaker](./pass-14-staging-disk-guard.md#section-141-disk-space-telemetry--circuit-breaker)
- [Section 14.2 — Atomic Cross-Volume Handoff Helper (`C:` ↔ `D:`)](./pass-14-staging-disk-guard.md#section-142-atomic-cross-volume-handoff-helper-c--d)
- [Section 14.3 — Fix "Wipe All Staging Backups" & Orphan Sweeper](./pass-14-staging-disk-guard.md#section-143-fix-wipe-all-staging-backups--orphan-sweeper)
- [Section 14.4 — Acceptance Criteria & Verification](./pass-14-staging-disk-guard.md#section-144-acceptance-criteria--verification)

### Pass 15 — Instant Downloader Completion Bus & Real-Time Pipeline
- [Section 15.1 — Unified Downloader Hook Contract (`POST /api/hooks/download-complete`)](./pass-15-downloader-bus-and-ui.md#section-151-unified-downloader-hook-contract-post-apihooksdownload-complete)
- [Section 15.2 — Read-Only Safe Hook Script Generators (`/hooks:ro`)](./pass-15-downloader-bus-and-ui.md#section-152-read-only-safe-hook-script-generators-hooksro)
- [Section 15.3 — Live SSE Stream & Unified TV/Movie Timeline UI](./pass-15-downloader-bus-and-ui.md#section-153-live-sse-stream--unified-tvmovie-timeline-ui)
- [Section 15.4 — Acceptance Criteria & Verification](./pass-15-downloader-bus-and-ui.md#section-154-acceptance-criteria--verification)

### Pass 16 — Telegram Card Sync, Synthetic Simulator & Regression Harness
- [Section 16.1 — Stateful Telegram `#active` Card Lifecycle (`@MedicMediaBot`)](./pass-16-telegram-simulator-and-tests.md#section-161-stateful-telegram-active-card-lifecycle-medicmediabot)
- [Section 16.2 — Synthetic End-to-End Pipeline Simulator (`POST /api/pipeline/simulate`)](./pass-16-telegram-simulator-and-tests.md#section-162-synthetic-end-to-end-pipeline-simulator-post-apipipelinesimulate)
- [Section 16.3 — Regression Test Suite & Docker `HEALTHCHECK`](./pass-16-telegram-simulator-and-tests.md#section-163-regression-test-suite--docker-healthcheck)
- [Section 16.4 — Acceptance Criteria & Release Verification](./pass-16-telegram-simulator-and-tests.md#section-164-acceptance-criteria--release-verification)
