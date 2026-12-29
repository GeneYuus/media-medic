import {
  Check,
  HardDrive,
  Monitor,
  Moon,
  Radio,
  RefreshCw,
  Search,
  Server,
  Sun,
  Sunrise,
  Sunset,
  X,
} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import {useEffect, useRef, useState, type FormEvent} from 'react';
import type {ResolvedTheme, ThemeMode} from '../hooks/use-theme';
import type {SseConnectionState} from '../hooks/usePipelineStream';
import type {SyncStatusResponse, SystemInfoResponse} from '../lib/api';
import {glassPopoverVariants} from '../lib/motion';
import {cn} from '../lib/utils';
import {
  ARENA_NAV_ITEMS,
  type HubSection,
  type NavBadgeCounts,
} from './ArenaShell';
import {MmLogo} from './MmLogo';

type OpenFlyout = 'search' | 'status' | 'theme' | null;

const THEME_CHOICES: Array<{
  id: ThemeMode;
  label: string;
  hint: string;
  icon: typeof Sun;
}> = [
  {id: 'light', label: 'Light', hint: 'Are.na crisp daylight', icon: Sun},
  {id: 'dark', label: 'Dark', hint: 'Are.na neutral obsidian', icon: Moon},
  {id: 'dawn', label: 'Dawn', hint: 'Warm morning paper', icon: Sunrise},
  {id: 'dusk', label: 'Dusk', hint: 'Deep twilight slate', icon: Sunset},
  {id: 'system', label: 'System', hint: 'Match OS preference', icon: Monitor},
  {id: 'twilight', label: 'Twilight', hint: 'Solar dawn/dusk cycle', icon: Sunrise},
];

export interface JellyfinDiagnosticNotice {
  tone: 'success' | 'info' | 'danger';
  text: string;
}

export interface TopBarProps {
  activeSection: HubSection;
  onSelectSection: (section: HubSection) => void;
  badges: NavBadgeCounts;
  gatekeeperDrift?: boolean;
  sseState: SseConnectionState;
  searchQuery: string;
  onSearchChange: (next: string) => void;
  onInspectServerPath: (path: string) => Promise<void>;
  inspectingPath: boolean;
  themeMode: ThemeMode;
  resolvedTheme: ResolvedTheme;
  onSelectTheme: (next: ThemeMode) => void;
  systemInfo: SystemInfoResponse | null;
  syncStatus: SyncStatusResponse | null;
  jellyfinDiagnostic?: JellyfinDiagnosticNotice | null;
  refreshingJellyfin: boolean;
  syncingArr: boolean;
  markingControl4: boolean;
  onRefreshJellyfin: (scope: 'music' | 'video') => void;
  onSyncArr: () => void;
  onRebuildControl4: () => void;
}

function formatMicroGb(val: number | null | undefined, decimals = 1): string {
  if (val === null || val === undefined) return '—';
  if (val >= 100) return `${val.toFixed(0)}G`;
  return `${val.toFixed(decimals)}G`;
}

function statusDotClass(
  state: 'connected' | 'unreachable' | 'not_configured' | 'unconfigured' | 'warning' | undefined,
): string {
  if (state === 'connected') return 'bg-[var(--arena-green-3)]';
  if (state === 'warning') return 'bg-[var(--arena-alert)]';
  if (state === 'unreachable') return 'bg-[var(--arena-red-3)]';
  return 'bg-[var(--arena-fg-subtle)]';
}

export function TopBar({
  activeSection,
  onSelectSection,
  badges,
  gatekeeperDrift = false,
  sseState,
  searchQuery,
  onSearchChange,
  onInspectServerPath,
  inspectingPath,
  themeMode,
  resolvedTheme,
  onSelectTheme,
  systemInfo,
  syncStatus,
  jellyfinDiagnostic,
  refreshingJellyfin,
  syncingArr,
  markingControl4,
  onRefreshJellyfin,
  onSyncArr,
  onRebuildControl4,
}: TopBarProps) {
  const [openFlyout, setOpenFlyout] = useState<OpenFlyout>(null);
  const stripRef = useRef<HTMLDivElement>(null);
  const searchInputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (openFlyout === 'search') {
      window.setTimeout(() => searchInputRef.current?.focus(), 20);
    }
  }, [openFlyout]);

  useEffect(() => {
    if (!openFlyout) return;
    const handleOutside = (event: MouseEvent) => {
      if (stripRef.current && !stripRef.current.contains(event.target as Node)) {
        setOpenFlyout(null);
      }
    };
    const handleEsc = (event: KeyboardEvent) => {
      if (event.key === 'Escape') setOpenFlyout(null);
    };
    document.addEventListener('mousedown', handleOutside);
    document.addEventListener('keydown', handleEsc);
    return () => {
      document.removeEventListener('mousedown', handleOutside);
      document.removeEventListener('keydown', handleEsc);
    };
  }, [openFlyout]);

  const toggleFlyout = (target: Exclude<OpenFlyout, null>) => {
    setOpenFlyout((prev) => (prev === target ? null : target));
  };

  const trimmed = searchQuery.trim();
  const looksLikeServerPath =
    trimmed.startsWith('/media/') || trimmed.startsWith('/staging/');

  const handleSubmit = (e: FormEvent) => {
    e.preventDefault();
    if (looksLikeServerPath) {
      void onInspectServerPath(trimmed).then(() => setOpenFlyout(null));
    }
  };

  const jfStatus = systemInfo?.integrations.jellyfin.status;
  const jfScanning = syncStatus?.jellyfin_scan_state === 'Running';
  const radarrStatus = systemInfo?.integrations.radarr.status;
  const sonarrStatus = systemInfo?.integrations.sonarr.status;
  const c4Pending = syncStatus?.control4_dirty_count ?? 0;
  const c4Dirty = Boolean(syncStatus?.control4_dirty || c4Pending > 0);

  const dDriveFree =
    systemInfo?.roots.movies.free_space_gb ??
    systemInfo?.roots.music.free_space_gb ??
    systemInfo?.roots.tv.free_space_gb;
  const cDriveFree = systemInfo?.roots.staging.free_space_gb;

  const dLow = dDriveFree !== null && dDriveFree !== undefined && dDriveFree < 25;
  const cLow = cDriveFree !== null && cDriveFree !== undefined && cDriveFree < 40;
  const drivesWarning = dLow || cLow;

  const connectedCount =
    (jfStatus === 'connected' ? 1 : 0) +
    (radarrStatus === 'connected' ? 1 : 0) +
    (sonarrStatus === 'connected' ? 1 : 0);

  const activeNavLabel =
    ARENA_NAV_ITEMS.find((item) => item.id === activeSection)?.label ?? 'Pipeline';

  const sseDotColor =
    sseState === 'live'
      ? 'bg-[var(--arena-green-3)]'
      : sseState === 'reconnecting'
        ? 'bg-[var(--arena-alert)]'
        : 'bg-[var(--arena-red-3)]';

  const sseText =
    sseState === 'live' ? 'Live' : sseState === 'reconnecting' ? 'Poll' : 'Off';

  return (
    <header className="sticky top-0 z-30 arena-topbar">
      <div className="w-full max-w-[1440px] mx-auto px-[var(--arena-topbar-px)] min-h-[48px] flex items-center justify-between gap-3">
        {/* Left Zone: loc.al Monochrome Breadcrumb Navigation */}
        <div className="flex items-center gap-2 min-w-0">
          <button
            type="button"
            onClick={() => onSelectSection('pipeline')}
            className="inline-flex items-center gap-2 text-[13.5px] font-semibold tracking-tight text-[var(--arena-fg)] hover:opacity-80 arena-transition cursor-pointer whitespace-nowrap shrink-0"
          >
            <MmLogo variant="mark" size={17} label="Media Medic" />
            <span>media-medic</span>
          </button>

          <span className="text-[var(--arena-fg-subtle)] select-none shrink-0" aria-hidden="true">
            /
          </span>

          {/* Desktop & Tablet Breadcrumb Links (> 520px) */}
          <nav
            aria-label="Primary navigation"
            className="hidden min-[521px]:flex items-center gap-1 overflow-x-auto"
          >
            {ARENA_NAV_ITEMS.map((item, idx) => {
              const active = activeSection === item.id;
              const count = item.badgeKey ? badges[item.badgeKey] : undefined;
              const showDrift = item.id === 'doctor' && gatekeeperDrift;
              return (
                <div key={item.id} className="inline-flex items-center gap-1 shrink-0">
                  {idx > 0 && (
                    <span
                      className="text-[var(--arena-border-strong)] select-none text-[12px] px-0.5"
                      aria-hidden="true"
                    >
                      –
                    </span>
                  )}
                  <button
                    type="button"
                    aria-current={active ? 'page' : undefined}
                    onClick={() => onSelectSection(item.id)}
                    className={cn(
                      'inline-flex items-center gap-1.5 px-1.5 py-1 rounded-[3px] text-[13px] whitespace-nowrap shrink-0 cursor-pointer arena-transition border-b',
                      active
                        ? 'text-[var(--arena-fg)] font-semibold border-[var(--arena-fg)] rounded-b-none'
                        : 'text-[var(--arena-fg-muted)] hover:text-[var(--arena-fg)] border-transparent',
                    )}
                  >
                    <span>{item.label}</span>
                    {showDrift && (
                      <span
                        title="Gatekeeper drift detected"
                        className="h-1.5 w-1.5 rounded-full bg-[var(--arena-alert)] shrink-0"
                        aria-label="Gatekeeper drift"
                      />
                    )}
                    {typeof count === 'number' && count > 0 && (
                      <span className="arena-tabular text-[11px] text-[var(--arena-fg-muted)]">
                        {count}
                      </span>
                    )}
                  </button>
                </div>
              );
            })}
          </nav>

          {/* Compact Mobile Active Section Breadcrumb (<= 520px) */}
          <span className="min-[521px]:hidden text-[13px] font-medium text-[var(--arena-fg)] truncate">
            {activeNavLabel}
          </span>
        </div>

        {/* Right Zone: SSE Live Dot + Collapsible Search + Status Drawer + 4-Theme Switcher */}
        <div ref={stripRef} className="flex items-center gap-1.5 shrink-0">
          {/* Live SSE Connection Indicator */}
          <button
            type="button"
            onClick={() => onSelectSection('pipeline')}
            title={`Pipeline SSE stream: ${sseText}`}
            className="arena-status-trigger"
          >
            <span className={cn('h-[6px] w-[6px] rounded-full shrink-0', sseDotColor)} aria-hidden="true" />
            <span className="hidden sm:inline">{sseText}</span>
          </button>

          {/* Collapsible Search & Path Inspector Trigger */}
          <div className="relative">
            <button
              type="button"
              onClick={() => toggleFlyout('search')}
              aria-expanded={openFlyout === 'search'}
              data-open={openFlyout === 'search' ? 'true' : 'false'}
              aria-label="Filter library or inspect server path"
              title="Filter library or inspect /media/... path"
              className="arena-status-trigger px-2"
            >
              <Search className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
              {searchQuery && (
                <span className="hidden md:inline max-w-[96px] truncate text-[var(--arena-fg)]">
                  {searchQuery}
                </span>
              )}
            </button>

            <AnimatePresence>
              {openFlyout === 'search' && (
                <motion.div
                  variants={glassPopoverVariants}
                  initial="hidden"
                  animate="visible"
                  exit="exit"
                  role="dialog"
                  aria-label="Library search and path inspector"
                  className="arena-panel absolute right-0 mt-1.5 w-[310px] max-w-[calc(100vw-24px)] p-2.5 z-50 space-y-2"
                >
                  <div className="flex items-center justify-between text-[11px] text-[var(--arena-fg-muted)] border-b border-[var(--arena-border)] pb-1.5">
                    <span className="font-semibold text-[var(--arena-fg)]">Filter &amp; Path Probe</span>
                    <span>/media/ or /staging/</span>
                  </div>
                  <form onSubmit={handleSubmit} className="space-y-2">
                    <div className="relative flex items-center">
                      <Search
                        className="pointer-events-none absolute left-2.5 h-3.5 w-3.5 text-[var(--arena-fg-muted)]"
                        aria-hidden="true"
                      />
                      <input
                        ref={searchInputRef}
                        type="text"
                        value={searchQuery}
                        onChange={(e) => onSearchChange(e.target.value)}
                        placeholder="Filter library or paste /media/... path"
                        aria-label="Filter library or inspect server path"
                        className="arena-input w-full h-[34px] pl-8 pr-7 text-[12px]"
                      />
                      {searchQuery && (
                        <button
                          type="button"
                          onClick={() => onSearchChange('')}
                          aria-label="Clear search"
                          className="absolute right-1.5 p-1 text-[var(--arena-fg-muted)] hover:text-[var(--arena-fg)] cursor-pointer"
                        >
                          <X className="h-3.5 w-3.5" aria-hidden="true" />
                        </button>
                      )}
                    </div>
                    {looksLikeServerPath && (
                      <button
                        type="submit"
                        disabled={inspectingPath}
                        className="arena-btn-primary w-full min-h-[32px] px-3 text-[12px] cursor-pointer disabled:opacity-50"
                      >
                        {inspectingPath ? 'Probing Server Path…' : 'Inspect Server Path'}
                      </button>
                    )}
                  </form>
                </motion.div>
              )}
            </AnimatePresence>
          </div>

          {/* Consolidated Services & Storage Status Drawer Trigger */}
          <div className="relative">
            <button
              type="button"
              onClick={() => toggleFlyout('status')}
              aria-expanded={openFlyout === 'status'}
              data-open={openFlyout === 'status' ? 'true' : 'false'}
              aria-label="Service status, drives, and quick actions"
              title="Jellyfin, Radarr, Sonarr, Control4, and storage headroom"
              className="arena-status-trigger"
            >
              <Server className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
              <span className="arena-tabular">
                {connectedCount}/3
                <span className="hidden lg:inline text-[var(--arena-fg-muted)]">
                  {' '}· D:{formatMicroGb(dDriveFree, 0)} · C:{formatMicroGb(cDriveFree, 0)}
                </span>
              </span>
              {(c4Dirty || drivesWarning || jfScanning) && (
                <span
                  className={cn(
                    'h-[6px] w-[6px] rounded-full shrink-0',
                    c4Dirty || drivesWarning
                      ? 'bg-[var(--arena-alert)]'
                      : 'bg-[var(--arena-green-3)]',
                  )}
                  aria-hidden="true"
                />
              )}
            </button>

            <AnimatePresence>
              {openFlyout === 'status' && (
                <motion.div
                  variants={glassPopoverVariants}
                  initial="hidden"
                  animate="visible"
                  exit="exit"
                  role="dialog"
                  aria-label="Service status and quick actions"
                  className="arena-panel absolute right-0 mt-1.5 w-[280px] max-w-[calc(100vw-24px)] p-3 z-50 space-y-2.5 text-[12px]"
                >
                  <div className="flex items-center justify-between border-b border-[var(--arena-border)] pb-1.5">
                    <span className="font-semibold text-[var(--arena-fg)]">Stack &amp; Storage</span>
                    <span className="text-[11px] text-[var(--arena-fg-muted)] arena-tabular">
                      {connectedCount}/3 online
                    </span>
                  </div>

                  {/* Service Matrix */}
                  <div className="grid grid-cols-2 gap-1.5 text-[11.5px]">
                    <div className="flex items-center justify-between px-2 py-1 rounded-[3px] bg-[var(--arena-surface)] border border-[var(--arena-border)]">
                      <span className="flex items-center gap-1.5 text-[var(--arena-fg)]">
                        <span className={cn('h-1.5 w-1.5 rounded-full', statusDotClass(jfStatus))} />
                        Jellyfin
                      </span>
                      <span className="text-[10.5px] text-[var(--arena-fg-muted)] arena-tabular">
                        {jfScanning
                          ? syncStatus?.jellyfin_scan_progress_pct != null
                            ? `${syncStatus.jellyfin_scan_progress_pct.toFixed(0)}%`
                            : 'Scan'
                          : jfStatus === 'connected'
                            ? 'OK'
                            : jfStatus || '—'}
                      </span>
                    </div>
                    <div className="flex items-center justify-between px-2 py-1 rounded-[3px] bg-[var(--arena-surface)] border border-[var(--arena-border)]">
                      <span className="flex items-center gap-1.5 text-[var(--arena-fg)]">
                        <span className={cn('h-1.5 w-1.5 rounded-full', statusDotClass(radarrStatus))} />
                        Radarr
                      </span>
                      <span className="text-[10.5px] text-[var(--arena-fg-muted)]">
                        {radarrStatus === 'connected' ? 'OK' : radarrStatus || '—'}
                      </span>
                    </div>
                    <div className="flex items-center justify-between px-2 py-1 rounded-[3px] bg-[var(--arena-surface)] border border-[var(--arena-border)]">
                      <span className="flex items-center gap-1.5 text-[var(--arena-fg)]">
                        <span className={cn('h-1.5 w-1.5 rounded-full', statusDotClass(sonarrStatus))} />
                        Sonarr
                      </span>
                      <span className="text-[10.5px] text-[var(--arena-fg-muted)]">
                        {sonarrStatus === 'connected' ? 'OK' : sonarrStatus || '—'}
                      </span>
                    </div>
                    <div className="flex items-center justify-between px-2 py-1 rounded-[3px] bg-[var(--arena-surface)] border border-[var(--arena-border)]">
                      <span className="flex items-center gap-1.5 text-[var(--arena-fg)]">
                        <span
                          className={cn(
                            'h-1.5 w-1.5 rounded-full',
                            statusDotClass(c4Dirty ? 'warning' : 'connected'),
                          )}
                        />
                        Control4
                      </span>
                      <span
                        className={cn(
                          'text-[10.5px] arena-tabular',
                          c4Dirty ? 'text-[var(--arena-alert)] font-medium' : 'text-[var(--arena-fg-muted)]',
                        )}
                      >
                        {c4Dirty ? `${c4Pending || 1} dirty` : 'Synced'}
                      </span>
                    </div>
                  </div>

                  {/* Drive Headroom */}
                  <div className="flex items-center justify-between gap-2 px-2 py-1.5 rounded-[3px] bg-[var(--arena-surface)] border border-[var(--arena-border)] text-[11px] arena-tabular">
                    <span className="inline-flex items-center gap-1.5 text-[var(--arena-fg-muted)]">
                      <HardDrive className="h-3 w-3 shrink-0" aria-hidden="true" />
                      <span>/media</span>
                      <strong className={cn('font-semibold', dLow ? 'text-[var(--arena-alert)]' : 'text-[var(--arena-fg)]')}>
                        {dDriveFree != null ? `${dDriveFree.toFixed(1)} GB` : '—'}
                      </strong>
                    </span>
                    <span className="text-[var(--arena-fg-muted)]">
                      /staging{' '}
                      <strong className={cn('font-semibold', cLow ? 'text-[var(--arena-alert)]' : 'text-[var(--arena-fg)]')}>
                        {cDriveFree != null ? `${cDriveFree.toFixed(1)} GB` : '—'}
                      </strong>
                    </span>
                  </div>

                  {(jellyfinDiagnostic || syncStatus?.jellyfin_error) && (
                    <p
                      role={
                        jellyfinDiagnostic?.tone === 'danger' ||
                        (!jellyfinDiagnostic && syncStatus?.jellyfin_error)
                          ? 'alert'
                          : 'status'
                      }
                      className={cn(
                        'px-2 py-1.5 text-[11px] leading-snug rounded-[3px] border break-words',
                        jellyfinDiagnostic
                          ? jellyfinDiagnostic.tone === 'danger'
                            ? 'text-[var(--arena-red-3)] bg-[var(--arena-red-1)] border-[var(--arena-red-2)]'
                            : jellyfinDiagnostic.tone === 'success'
                              ? 'text-[var(--arena-green-3)] bg-[var(--arena-green-1)] border-[var(--arena-green-2)]'
                              : 'text-[var(--arena-fg-muted)] bg-[var(--arena-surface)] border-[var(--arena-border)]'
                          : 'text-[var(--arena-red-3)] bg-[var(--arena-red-1)] border-[var(--arena-red-2)]',
                      )}
                    >
                      {jellyfinDiagnostic?.text || syncStatus?.jellyfin_error}
                    </p>
                  )}

                  {/* Quick Actions */}
                  <div className="space-y-1 pt-1.5 border-t border-[var(--arena-border)]">
                    <button
                      type="button"
                      disabled={refreshingJellyfin}
                      onClick={() => {
                        setOpenFlyout(null);
                        onRefreshJellyfin('video');
                      }}
                      className="arena-btn-ghost w-full justify-between px-2 py-1.5 text-[12px] flex items-center cursor-pointer disabled:opacity-50"
                    >
                      <span>Refresh Jellyfin Movies &amp; TV</span>
                      <RefreshCw
                        className={cn('h-3 w-3 text-[var(--arena-fg-muted)]', refreshingJellyfin && 'animate-spin')}
                        aria-hidden="true"
                      />
                    </button>
                    <button
                      type="button"
                      disabled={refreshingJellyfin}
                      onClick={() => {
                        setOpenFlyout(null);
                        onRefreshJellyfin('music');
                      }}
                      className="arena-btn-ghost w-full justify-between px-2 py-1.5 text-[12px] flex items-center cursor-pointer disabled:opacity-50"
                    >
                      <span>Refresh Jellyfin Music</span>
                      <RefreshCw
                        className={cn('h-3 w-3 text-[var(--arena-fg-muted)]', refreshingJellyfin && 'animate-spin')}
                        aria-hidden="true"
                      />
                    </button>
                    <button
                      type="button"
                      disabled={syncingArr}
                      onClick={() => {
                        setOpenFlyout(null);
                        onSyncArr();
                      }}
                      className="arena-btn-ghost w-full justify-between px-2 py-1.5 text-[12px] flex items-center cursor-pointer disabled:opacity-50"
                    >
                      <span>{syncingArr ? 'Syncing Arr…' : 'Sync Radarr & Sonarr'}</span>
                      <RefreshCw
                        className={cn('h-3 w-3 text-[var(--arena-fg-muted)]', syncingArr && 'animate-spin')}
                        aria-hidden="true"
                      />
                    </button>
                    <button
                      type="button"
                      disabled={markingControl4}
                      onClick={() => {
                        setOpenFlyout(null);
                        onRebuildControl4();
                      }}
                      className="arena-btn-ghost w-full justify-between px-2 py-1.5 text-[12px] flex items-center cursor-pointer disabled:opacity-50"
                    >
                      <span>Rebuild Control4 DB</span>
                      <Radio className="h-3 w-3 text-[var(--arena-fg)]" aria-hidden="true" />
                    </button>
                  </div>
                </motion.div>
              )}
            </AnimatePresence>
          </div>

          {/* 4-Theme + System/Twilight Switcher (mm-theme) */}
          <div className="relative">
            <button
              type="button"
              onClick={() => toggleFlyout('theme')}
              aria-expanded={openFlyout === 'theme'}
              data-open={openFlyout === 'theme' ? 'true' : 'false'}
              aria-label={`Theme: ${themeMode} (active ${resolvedTheme})`}
              title={`Theme: ${themeMode} (${resolvedTheme})`}
              className="arena-status-trigger px-2"
            >
              {resolvedTheme === 'dark' ? (
                <Moon className="h-3.5 w-3.5 text-[var(--arena-fg)]" aria-hidden="true" />
              ) : resolvedTheme === 'dusk' ? (
                <Sunset className="h-3.5 w-3.5 text-[var(--arena-fg)]" aria-hidden="true" />
              ) : resolvedTheme === 'dawn' ? (
                <Sunrise className="h-3.5 w-3.5 text-[var(--arena-fg)]" aria-hidden="true" />
              ) : (
                <Sun className="h-3.5 w-3.5 text-[var(--arena-fg)]" aria-hidden="true" />
              )}
            </button>

            <AnimatePresence>
              {openFlyout === 'theme' && (
                <motion.div
                  variants={glassPopoverVariants}
                  initial="hidden"
                  animate="visible"
                  exit="exit"
                  role="dialog"
                  aria-label="Select theme palette"
                  className="arena-panel absolute right-0 mt-1.5 w-[220px] p-1.5 z-50 space-y-0.5"
                >
                  <div className="px-2 py-1 border-b border-[var(--arena-border)] flex items-center justify-between text-[11px]">
                    <span className="font-semibold text-[var(--arena-fg)]">Palette</span>
                    <span className="text-[var(--arena-fg-muted)] capitalize">{resolvedTheme}</span>
                  </div>
                  {THEME_CHOICES.map((choice) => {
                    const Icon = choice.icon;
                    const selected = themeMode === choice.id;
                    return (
                      <button
                        key={choice.id}
                        type="button"
                        onClick={() => {
                          onSelectTheme(choice.id);
                          setOpenFlyout(null);
                        }}
                        className={cn(
                          'w-full text-left px-2 py-1.5 rounded-[3px] flex items-center justify-between gap-2 text-[12px] arena-transition cursor-pointer',
                          selected
                            ? 'bg-[var(--arena-surface-subtle)] text-[var(--arena-fg)] font-medium'
                            : 'text-[var(--arena-fg)] hover:bg-[var(--arena-surface-hover)]',
                        )}
                      >
                        <span className="flex items-center gap-2 min-w-0">
                          <Icon
                            className="h-3.5 w-3.5 text-[var(--arena-fg-muted)] shrink-0"
                            aria-hidden="true"
                          />
                          <span className="min-w-0">
                            <span className="block leading-tight">{choice.label}</span>
                            <span className="block text-[10px] text-[var(--arena-fg-muted)] truncate">
                              {choice.hint}
                            </span>
                          </span>
                        </span>
                        {selected && (
                          <Check className="h-3.5 w-3.5 text-[var(--arena-fg)] shrink-0" aria-hidden="true" />
                        )}
                      </button>
                    );
                  })}
                </motion.div>
              )}
            </AnimatePresence>
          </div>
        </div>
      </div>
    </header>
  );
}
