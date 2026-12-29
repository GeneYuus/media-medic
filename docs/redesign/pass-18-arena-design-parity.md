# Pass 18 - Are.na / loc.al Design Parity & Complete De-Fluentification

## 18.1 Delete Legacy Fluent Styles & Shell
1. Delete `src/styles/fluent.css`, `src/styles/motion.css`,
   `src/components/FluentNavShell.tsx`, and `src/components/FluentControls.tsx`.
   Remove all imports from `src/index.css` and `.tsx` files.
2. Replace `FluentNavShell` + `TopBar` with flat monochrome `loc.al`-style
   `src/components/ArenaShell.tsx` + `TopBar.tsx`: 1px hairline breadcrumb nav
   (`media-medic / Pipeline - Video - Music - Doctor - Settings`), SSE live dot,
   4-theme switcher (`mm-theme`), and <=520px 5-slot mobile bottom bar for nzb360.
3. Add `src/components/ArenaControls.tsx` (`ArenaButton`, `ArenaInput`, `ArenaSelect`,
   `ArenaSwitch`, `ArenaCard`, `ArenaBadge`, `ArenaDisclosure`) built strictly on
   `--arena-*` variables and `@aredotna/icons` / `lucide-react`.

## 18.2 Refactor All Pages & Components (Zero `fluent-*` Classes)
1. Replace every `fluent-*` class and `--fluent-*`/`--mc-*` variable across all
   `src/pages/*` and `src/components/*` with `--arena-*` tokens and `.arena-*`
   classes from `src/styles/arena.css`.
2. Enforce `tabular-nums` on percentages, swap speeds, GB telemetry, bitrates,
   timestamps, and IDs.
3. Replace sliding Fluent toast/drawer CSS with stationary opacity-only
   `motion/react` variants from `src/lib/motion.ts` (`glassToastVariants`,
   `settingsPanelVariants`, `glassModalVariants`, `viewCrossfadeVariants`).
4. Enforce 2-layer progressive disclosure and surface the 10-step service detection
   flow in `PipelineLiveView` (including live Backup/Write swap % and Bazarr subs).

## 18.3 Extended Doctor Detection Checks
- Extend `GET /api/doctor` with read-only checks for Bazarr (`BAZARR_URL`/
  `BAZARR_API_KEY` + `/api/system/status`), Prowlarr reachability, and Arr webhook
  parity (Media Medic `onRename=False`, Jellyfin Connect `onDownload/onUpgrade=False`).

## 18.4 Acceptance Criteria
- `grep -rn "fluent-" src/` returns 0 matches.
- `npx tsc --noEmit`, `npm run build`, and full Python tests (`test_mm_pass18.py`)
  pass across all 4 themes and 360px viewport width.
