# Media Medic - Master Model Instructions & Individual Pass One-Liners

Always read `docs/redesign/00-shared-preamble.md` first.
Passes 1-15 are complete on `main`; remaining passes are 16, 17, and 18.

## Pass 16 - Stateful Telegram Cards, Simulator & Regression Harness
```text
Read docs/redesign/00-shared-preamble.md and docs/redesign/pass-16-telegram-simulator-and-tests.md on GeneYuus/media-medic. Audit git log and existing backend/frontend/tests first so you preserve all completed Pass 12-15 work plus recent live swap-progress streaming, stale-watchdog active-job immunity, stage-transition throttle bypass, Bazarr env-key lookup, and models.py superseded rollback status. Finish only the remaining Pass 16 items (16.1-16.4): SQLite-backed @MedicMediaBot #active card lifecycle + POST /api/telegram/reconcile-active, dry-run POST/DELETE /api/pipeline/simulate, hardened GET /api/health + curl Docker HEALTHCHECK, and passing tests/test_mm_pass16.py. Run full pytest and npm run build.
```

## Pass 17 - Canonical C: Staging, /remux-work Cleanup & Doctor Audit
```text
Read docs/redesign/00-shared-preamble.md and docs/redesign/pass-17-end-to-end-c-staging-audit.md on GeneYuus/media-medic and implement all of Pass 17 (Sections 17.1-17.5): enforce canonical /staging topology (flagging /data/Downloads drift), guarantee video_worker.py removes /remux-work/<job_id> after verified swap, upgrade Wipe All Staging Backups to clear abandoned /remux-work while preserving /staging/sabnzbd, /staging/rdtclient, and active jobs, align GET /api/doctor with the 10-step service detection order (onRename=False on Media Medic Arr webhooks, Jellyfin Gatekeeper onDownload=False/onUpgrade=False, Bazarr/Prowlarr checks), and add passing tests/test_mm_pass17.py. Run full pytest and npm run build.
```

## Pass 18 - Are.na / loc.al Design Parity & Complete De-Fluentification
```text
Read docs/redesign/00-shared-preamble.md and docs/redesign/pass-18-arena-design-parity.md on GeneYuus/media-medic and implement all of Pass 18 (Sections 18.1-18.4): delete src/styles/fluent.css, src/styles/motion.css, FluentNavShell.tsx, and FluentControls.tsx; replace every fluent-* class across src/ with our ported loc.al Are.na design system (src/styles/arena.css, @aredotna/tokens 4 palettes light/dark/dawn/dusk, @aredotna/icons, --font-areal + tabular-nums, flat 1px hairline surfaces, stationary opacity-only motion/react fades from src/lib/motion.ts, and loc.al breadcrumb topbar + <=520px nzb360 mobile bar); preserve all APIs/workflows; verify grep fluent- src/ is empty, tsc --noEmit + npm run build pass, and full backend tests pass green before committing.
```
