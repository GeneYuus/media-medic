import {
  Check,
  HardDrive,
  Monitor,
  Moon,
  Radio,
  RefreshCw,
  Search,
  Sun,
  Sunrise,
  Sunset,
  X,
} from 'lucide-react';
import {useEffect, useRef, useState, type FormEvent} from 'react';
import type {ResolvedTheme, ThemeMode} from '../hooks/use-theme';
import type {SyncStatusResponse, SystemInfoResponse} from '../lib/api';
import {cn} from '../lib/utils';
import {MmLogo} from './MmLogo';

type OpenFlyout = 'jf' | 'radarr' | 'sonarr' | 'c4' | 'drives' | 'mobile' | 'theme' | null;

const THEME_CHOICES: Array<{
  id: ThemeMode;
  label: string;
  hint: string;
  icon: typeof Sun;
}> = [
  {id: 'light', label: 'Light', hint: 'Are.na crisp daylight', icon: Sun},
  {id: 'dark', label: 'Dark', hint: 'Are.na neutral dark', icon: Moon},
  {id: 'dawn', label: 'Dawn', hint: 'Warm morning paper', icon: Sunrise},
  {id: 'dusk', label: 'Dusk', hint: 'Indigo evening studio', icon: Sunset},
  {id: 'system', label: 'System', hint: 'Match OS preference', icon: Monitor},
  {id: 'twilight', label: 'Twilight', hint: 'Solar dawn/dusk cycle', icon: Sunrise},
];

export interface JellyfinDiagnosticNotice {
  tone: 'success' | 'info' | 'danger';
  text: string;
}

export interface TopBarProps {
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
  if (state === 'connected') return 'bg-[var(--fluent-success)]';
  if (state === 'warning') return 'bg-[var(--fluent-warning)]';
  if (state === 'unreachable') return 'bg-[var(--fluent-danger)]';
  return 'bg-muted-foreground/50';
}

export function TopBar({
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
      void onInspectServerPath(trimmed);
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

  return (
    <header className="sticky top-0 z-30 fluent-acrylic-bar border-b border-border">
      <div className="px-4 sm:px-6 lg:px-7 py-2 flex items-center justify-between gap-3 max-w-[1440px] mx-auto">
        {/* Mobile Brand Lockup + Global Search / Quick Path Bar */}
        <div className="flex items-center gap-2.5 flex-1 min-w-0 max-w-[460px]">
          <span className="md:hidden shrink-0">
            <MmLogo variant="mark" size={18} label="Media Medic" />
          </span>

          <form onSubmit={handleSubmit} className="relative flex-1 min-w-0 flex items-center">
            <Search
              className="pointer-events-none absolute left-2.5 h-3.5 w-3.5 text-muted-foreground"
              aria-hidden="true"
            />
            <input
              type="text"
              value={searchQuery}
              onChange={(e) => onSearchChange(e.target.value)}
              placeholder="Filter library or paste /media/... path"
              aria-label="Filter library or inspect server path"
              className="fluent-input w-full h-[32px] pl-8 pr-18 text-[12.5px] placeholder:text-muted-foreground"
            />
            {searchQuery && (
              <div className="absolute right-1.5 flex items-center gap-1">
                {looksLikeServerPath && (
                  <button
                    type="submit"
                    disabled={inspectingPath}
                    className="fluent-btn-primary px-2 py-0.5 text-[11px] whitespace-nowrap cursor-pointer disabled:opacity-50"
                  >
                    {inspectingPath ? 'Probing…' : 'Inspect'}
                  </button>
                )}
                <button
                  type="button"
                  onClick={() => onSearchChange('')}
                  aria-label="Clear search"
                  className="p-1 text-muted-foreground hover:text-foreground rounded cursor-pointer"
                >
                  <X className="h-3.5 w-3.5" aria-hidden="true" />
                </button>
              </div>
            )}
          </form>
        </div>

        {/* Compact Single-Line Status Micro-Pills + Theme Toggle */}
        <div ref={stripRef} className="flex items-center gap-1.5 shrink-0">
          {/* Desktop / Tablet Micro-Pills */}
          <div className="hidden md:flex items-center gap-1.5">
            {/* Jellyfin Pill */}
            <div className="relative">
              <button
                type="button"
                onClick={() => toggleFlyout('jf')}
                aria-expanded={openFlyout === 'jf'}
                data-open={openFlyout === 'jf' ? 'true' : 'false'}
                title="Jellyfin status & quick refresh"
                className="fluent-status-pill cursor-pointer"
              >
                <span
                  className={cn(
                    'h-[6px] w-[6px] rounded-full shrink-0',
                    statusDotClass(jfStatus),
                  )}
                  aria-hidden="true"
                />
                <span>{jfScanning ? 'JF · Scan' : 'JF'}</span>
              </button>

              {openFlyout === 'jf' && (
                <div
                  role="dialog"
                  aria-label="Jellyfin status and actions"
                  className="fluent-acrylic fluent-flyout-in absolute right-0 mt-1.5 w-[248px] rounded-[11px] p-2 z-50 space-y-1.5"
                >
                  <div className="px-2 py-1 border-b border-border flex items-center justify-between text-[11px]">
                    <span className="font-semibold text-foreground">Jellyfin</span>
                    <span className="text-muted-foreground capitalize fluent-tabular">
                      {jfScanning
                        ? syncStatus?.jellyfin_scan_progress_pct != null
                          ? `Scanning ${syncStatus.jellyfin_scan_progress_pct.toFixed(0)}%`
                          : 'Scanning'
                        : syncStatus?.jellyfin_scan_state === 'Unauthorized'
                          ? 'Auth Error'
                          : jfStatus || 'unknown'}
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
                        'px-2 py-1 text-[11px] leading-snug rounded-[6px] break-words',
                        jellyfinDiagnostic
                          ? jellyfinDiagnostic.tone === 'danger'
                            ? 'text-[var(--fluent-danger)] bg-[var(--fluent-danger)]/10'
                            : jellyfinDiagnostic.tone === 'success'
                              ? 'text-[var(--fluent-success)] bg-[var(--fluent-success)]/10'
                              : 'text-muted-foreground bg-[var(--fluent-layer-1-hover)]'
                          : 'text-[var(--fluent-danger)] bg-[var(--fluent-danger)]/10',
                      )}
                    >
                      {jellyfinDiagnostic?.text || syncStatus?.jellyfin_error}
                    </p>
                  )}
                  <button
                    type="button"
                    disabled={refreshingJellyfin}
                    onClick={() => onRefreshJellyfin('music')}
                    className="w-full text-left px-2.5 py-1.5 text-[12px] rounded-[6px] text-foreground hover:bg-[var(--fluent-layer-1-hover)] cursor-pointer flex items-center justify-between disabled:opacity-50"
                  >
                    <span>Refresh Music</span>
                    <RefreshCw
                      className={cn(
                        'h-3 w-3 text-muted-foreground',
                        refreshingJellyfin && 'animate-spin',
                      )}
                      aria-hidden="true"
                    />
                  </button>
                  <button
                    type="button"
                    disabled={refreshingJellyfin}
                    onClick={() => onRefreshJellyfin('video')}
                    className="w-full text-left px-2.5 py-1.5 text-[12px] rounded-[6px] text-foreground hover:bg-[var(--fluent-layer-1-hover)] cursor-pointer flex items-center justify-between disabled:opacity-50"
                  >
                    <span>Refresh Movies &amp; TV</span>
                    <RefreshCw
                      className={cn(
                        'h-3 w-3 text-muted-foreground',
                        refreshingJellyfin && 'animate-spin',
                      )}
                      aria-hidden="true"
                    />
                  </button>
                </div>
              )}
            </div>

            {/* Radarr Pill */}
            <div className="relative">
              <button
                type="button"
                onClick={() => toggleFlyout('radarr')}
                aria-expanded={openFlyout === 'radarr'}
                data-open={openFlyout === 'radarr' ? 'true' : 'false'}
                title="Radarr status & sync"
                className="fluent-status-pill cursor-pointer"
              >
                <span
                  className={cn(
                    'h-[6px] w-[6px] rounded-full shrink-0',
                    statusDotClass(radarrStatus),
                  )}
                  aria-hidden="true"
                />
                <span>Radarr</span>
              </button>

              {openFlyout === 'radarr' && (
                <div
                  role="dialog"
                  aria-label="Radarr status and sync"
                  className="fluent-acrylic fluent-flyout-in absolute right-0 mt-1.5 w-[216px] rounded-[11px] p-2 z-50 space-y-1.5"
                >
                  <div className="px-2 py-1 border-b border-border flex items-center justify-between text-[11px]">
                    <span className="font-semibold text-foreground">Radarr</span>
                    <span className="text-muted-foreground capitalize">
                      {radarrStatus || 'unknown'}
                    </span>
                  </div>
                  {systemInfo?.integrations.radarr.detail && (
                    <p className="px-2 text-[11px] text-muted-foreground leading-snug">
                      {systemInfo.integrations.radarr.detail}
                    </p>
                  )}
                  <button
                    type="button"
                    disabled={syncingArr}
                    onClick={() => {
                      setOpenFlyout(null);
                      onSyncArr();
                    }}
                    className="w-full text-left px-2.5 py-1.5 text-[12px] rounded-[6px] text-foreground hover:bg-[var(--fluent-layer-1-hover)] cursor-pointer flex items-center justify-between disabled:opacity-50"
                  >
                    <span>{syncingArr ? 'Syncing Arr…' : 'Sync Radarr & Sonarr'}</span>
                    <RefreshCw
                      className={cn('h-3 w-3 text-muted-foreground', syncingArr && 'animate-spin')}
                      aria-hidden="true"
                    />
                  </button>
                </div>
              )}
            </div>

            {/* Sonarr Pill */}
            <div className="relative">
              <button
                type="button"
                onClick={() => toggleFlyout('sonarr')}
                aria-expanded={openFlyout === 'sonarr'}
                data-open={openFlyout === 'sonarr' ? 'true' : 'false'}
                title="Sonarr status & sync"
                className="fluent-status-pill cursor-pointer"
              >
                <span
                  className={cn(
                    'h-[6px] w-[6px] rounded-full shrink-0',
                    statusDotClass(sonarrStatus),
                  )}
                  aria-hidden="true"
                />
                <span>Sonarr</span>
              </button>

              {openFlyout === 'sonarr' && (
                <div
                  role="dialog"
                  aria-label="Sonarr status and sync"
                  className="fluent-acrylic fluent-flyout-in absolute right-0 mt-1.5 w-[216px] rounded-[11px] p-2 z-50 space-y-1.5"
                >
                  <div className="px-2 py-1 border-b border-border flex items-center justify-between text-[11px]">
                    <span className="font-semibold text-foreground">Sonarr</span>
                    <span className="text-muted-foreground capitalize">
                      {sonarrStatus || 'unknown'}
                    </span>
                  </div>
                  {systemInfo?.integrations.sonarr.detail && (
                    <p className="px-2 text-[11px] text-muted-foreground leading-snug">
                      {systemInfo.integrations.sonarr.detail}
                    </p>
                  )}
                  <button
                    type="button"
                    disabled={syncingArr}
                    onClick={() => {
                      setOpenFlyout(null);
                      onSyncArr();
                    }}
                    className="w-full text-left px-2.5 py-1.5 text-[12px] rounded-[6px] text-foreground hover:bg-[var(--fluent-layer-1-hover)] cursor-pointer flex items-center justify-between disabled:opacity-50"
                  >
                    <span>{syncingArr ? 'Syncing Arr…' : 'Sync Radarr & Sonarr'}</span>
                    <RefreshCw
                      className={cn('h-3 w-3 text-muted-foreground', syncingArr && 'animate-spin')}
                      aria-hidden="true"
                    />
                  </button>
                </div>
              )}
            </div>

            {/* Control4 Pill */}
            <div className="relative">
              <button
                type="button"
                onClick={() => toggleFlyout('c4')}
                aria-expanded={openFlyout === 'c4'}
                data-open={openFlyout === 'c4' ? 'true' : 'false'}
                data-tone={c4Dirty ? 'warning' : undefined}
                title="Control4 Music DB status & actions"
                className="fluent-status-pill cursor-pointer"
              >
                <span
                  className={cn(
                    'h-[6px] w-[6px] rounded-full shrink-0',
                    statusDotClass(c4Dirty ? 'warning' : 'connected'),
                  )}
                  aria-hidden="true"
                />
                <span className="fluent-tabular">
                  {c4Dirty ? `C4 (${c4Pending || 1})` : 'C4'}
                </span>
              </button>

              {openFlyout === 'c4' && (
                <div
                  role="dialog"
                  aria-label="Control4 status and actions"
                  className="fluent-acrylic fluent-flyout-in absolute right-0 mt-1.5 w-[238px] rounded-[11px] p-2 z-50 space-y-1.5"
                >
                  <div className="px-2 py-1 border-b border-border flex items-center justify-between text-[11px]">
                    <span className="font-semibold text-foreground">Control4 SMB</span>
                    <span
                      className={cn(
                        'fluent-tabular font-medium',
                        c4Dirty ? 'text-[var(--fluent-warning)]' : 'text-[var(--fluent-success)]',
                      )}
                    >
                      {c4Dirty ? `${c4Pending || 1} pending` : 'Synced'}
                    </span>
                  </div>
                  <button
                    type="button"
                    disabled={markingControl4}
                    onClick={() => {
                      setOpenFlyout(null);
                      onRebuildControl4();
                    }}
                    className="w-full text-left px-2.5 py-1.5 text-[12px] rounded-[6px] text-foreground hover:bg-[var(--fluent-layer-1-hover)] cursor-pointer flex items-center justify-between disabled:opacity-50"
                  >
                    <span>Rebuild Control4 DB</span>
                    <Radio className="h-3.5 w-3.5 text-[var(--fluent-accent)]" aria-hidden="true" />
                  </button>
                </div>
              )}
            </div>

            {/* Drive Headroom Micro-Pill */}
            <div className="relative hidden lg:block">
              <button
                type="button"
                onClick={() => toggleFlyout('drives')}
                aria-expanded={openFlyout === 'drives'}
                data-open={openFlyout === 'drives' ? 'true' : 'false'}
                data-tone={drivesWarning ? 'warning' : undefined}
                title="Drive headroom breakdown"
                className="fluent-status-pill fluent-tabular cursor-pointer"
              >
                <HardDrive className="h-3 w-3 shrink-0 opacity-75" aria-hidden="true" />
                <span>
                  /media {formatMicroGb(dDriveFree)} · /staging {formatMicroGb(cDriveFree)}
                </span>
              </button>

              {openFlyout === 'drives' && (
                <div
                  role="dialog"
                  aria-label="Storage headroom details"
                  className="fluent-acrylic fluent-flyout-in absolute right-0 mt-1.5 w-[240px] rounded-[11px] p-2.5 z-50 space-y-2 text-[12px]"
                >
                  <div className="flex items-center justify-between border-b border-border pb-1.5">
                    <span className="font-semibold text-foreground text-[11px]">Storage Headroom</span>
                    <span className="text-[10px] text-muted-foreground">Live Free Space</span>
                  </div>
                  <div className="space-y-1.5 text-[12px]">
                    <div className="flex items-center justify-between">
                      <span className="text-muted-foreground font-mono text-[11px]">/media</span>
                      <span
                        className={cn(
                          'fluent-tabular font-medium',
                          dLow ? 'text-[var(--fluent-warning)]' : 'text-foreground',
                        )}
                      >
                        {dDriveFree !== null && dDriveFree !== undefined
                          ? `${dDriveFree.toFixed(1)} GB`
                          : '—'}
                      </span>
                    </div>
                    <div className="flex items-center justify-between">
                      <span className="text-muted-foreground font-mono text-[11px]">/staging</span>
                      <span
                        className={cn(
                          'fluent-tabular font-medium',
                          cLow ? 'text-[var(--fluent-warning)]' : 'text-foreground',
                        )}
                      >
                        {cDriveFree !== null && cDriveFree !== undefined
                          ? `${cDriveFree.toFixed(1)} GB`
                          : '—'}
                      </span>
                    </div>
                  </div>
                </div>
              )}
            </div>
          </div>

          {/* Mobile Consolidated Summary Pill (<= 768px) */}
          <div className="relative md:hidden">
            <button
              type="button"
              onClick={() => toggleFlyout('mobile')}
              aria-expanded={openFlyout === 'mobile'}
              data-open={openFlyout === 'mobile' ? 'true' : 'false'}
              data-tone={c4Dirty || drivesWarning ? 'warning' : undefined}
              aria-label="Service status and quick actions"
              className="fluent-status-pill fluent-tabular cursor-pointer"
            >
              <span
                className={cn(
                  'h-[6px] w-[6px] rounded-full shrink-0',
                  connectedCount === 3
                    ? 'bg-[var(--fluent-success)]'
                    : connectedCount > 0
                      ? 'bg-[var(--fluent-warning)]'
                      : 'bg-[var(--fluent-danger)]',
                )}
                aria-hidden="true"
              />
              <span>
                {connectedCount}/3 · {formatMicroGb(dDriveFree, 0)}
              </span>
            </button>

            {openFlyout === 'mobile' && (
              <div
                role="dialog"
                aria-label="Service status and quick actions"
                className="fluent-acrylic fluent-flyout-in absolute right-0 mt-1.5 w-[252px] rounded-[12px] p-2.5 z-50 space-y-2 text-[12px]"
              >
                <div className="grid grid-cols-2 gap-1.5 pb-2 border-b border-border text-[11px]">
                  <div className="flex items-center gap-1.5">
                    <span className={cn('h-1.5 w-1.5 rounded-full', statusDotClass(jfStatus))} />
                    <span className="text-foreground">Jellyfin</span>
                  </div>
                  <div className="flex items-center gap-1.5">
                    <span className={cn('h-1.5 w-1.5 rounded-full', statusDotClass(radarrStatus))} />
                    <span className="text-foreground">Radarr</span>
                  </div>
                  <div className="flex items-center gap-1.5">
                    <span className={cn('h-1.5 w-1.5 rounded-full', statusDotClass(sonarrStatus))} />
                    <span className="text-foreground">Sonarr</span>
                  </div>
                  <div className="flex items-center gap-1.5">
                    <span
                      className={cn(
                        'h-1.5 w-1.5 rounded-full',
                        statusDotClass(c4Dirty ? 'warning' : 'connected'),
                      )}
                    />
                    <span className="text-foreground fluent-tabular">
                      {c4Dirty ? `C4 (${c4Pending || 1})` : 'C4 Synced'}
                    </span>
                  </div>
                </div>

                <div className="flex items-center justify-between text-[11px] text-muted-foreground fluent-tabular px-1">
                  <span>/media: {formatMicroGb(dDriveFree)}</span>
                  <span>/staging: {formatMicroGb(cDriveFree)}</span>
                </div>

                <div className="space-y-1 pt-1 border-t border-border">
                  <button
                    type="button"
                    disabled={refreshingJellyfin}
                    onClick={() => {
                      setOpenFlyout(null);
                      onRefreshJellyfin('music');
                    }}
                    className="w-full text-left px-2.5 py-1.5 rounded-[6px] text-foreground hover:bg-[var(--fluent-layer-1-hover)] cursor-pointer flex items-center justify-between"
                  >
                    <span>Refresh Jellyfin Music</span>
                    <RefreshCw className="h-3 w-3 text-muted-foreground" />
                  </button>
                  <button
                    type="button"
                    disabled={refreshingJellyfin}
                    onClick={() => {
                      setOpenFlyout(null);
                      onRefreshJellyfin('video');
                    }}
                    className="w-full text-left px-2.5 py-1.5 rounded-[6px] text-foreground hover:bg-[var(--fluent-layer-1-hover)] cursor-pointer flex items-center justify-between"
                  >
                    <span>Refresh Jellyfin Video</span>
                    <RefreshCw className="h-3 w-3 text-muted-foreground" />
                  </button>
                  <button
                    type="button"
                    disabled={syncingArr}
                    onClick={() => {
                      setOpenFlyout(null);
                      onSyncArr();
                    }}
                    className="w-full text-left px-2.5 py-1.5 rounded-[6px] text-foreground hover:bg-[var(--fluent-layer-1-hover)] cursor-pointer flex items-center justify-between"
                  >
                    <span>Sync Radarr / Sonarr</span>
                    <RefreshCw className="h-3 w-3 text-muted-foreground" />
                  </button>
                  <button
                    type="button"
                    disabled={markingControl4}
                    onClick={() => {
                      setOpenFlyout(null);
                      onRebuildControl4();
                    }}
                    className="w-full text-left px-2.5 py-1.5 rounded-[6px] text-foreground hover:bg-[var(--fluent-layer-1-hover)] cursor-pointer flex items-center justify-between"
                  >
                    <span>Rebuild Control4 DB</span>
                    <Radio className="h-3 w-3 text-[var(--fluent-accent)]" />
                  </button>
                </div>
              </div>
            )}
          </div>

          {/* Are.na 4-Theme + System/Twilight Switcher */}
          <div className="relative">
            <button
              type="button"
              onClick={() => toggleFlyout('theme')}
              aria-expanded={openFlyout === 'theme'}
              aria-label={`Theme: ${themeMode} (active ${resolvedTheme})`}
              title={`Theme: ${themeMode} (${resolvedTheme})`}
              className="fluent-btn-secondary h-[30px] w-[30px] inline-flex items-center justify-center shrink-0 cursor-pointer"
            >
              {resolvedTheme === 'dark' ? (
                <Moon className="h-3.5 w-3.5 text-foreground" aria-hidden="true" />
              ) : resolvedTheme === 'dusk' ? (
                <Sunset className="h-3.5 w-3.5 text-foreground" aria-hidden="true" />
              ) : resolvedTheme === 'dawn' ? (
                <Sunrise className="h-3.5 w-3.5 text-foreground" aria-hidden="true" />
              ) : (
                <Sun className="h-3.5 w-3.5 text-foreground" aria-hidden="true" />
              )}
            </button>

            {openFlyout === 'theme' && (
              <div
                role="dialog"
                aria-label="Select theme palette"
                className="fluent-acrylic fluent-flyout-in absolute right-0 mt-1.5 w-[216px] rounded-[11px] p-1.5 z-50 space-y-0.5"
              >
                <div className="px-2 py-1 border-b border-border flex items-center justify-between text-[11px]">
                  <span className="font-semibold text-foreground">Appearance</span>
                  <span className="text-muted-foreground capitalize">{resolvedTheme}</span>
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
                        'w-full text-left px-2 py-1.5 rounded-[6px] flex items-center justify-between gap-2 text-[12px] transition-colors cursor-pointer',
                        selected
                          ? 'bg-[var(--fluent-accent-surface)] text-foreground font-medium'
                          : 'text-foreground hover:bg-[var(--fluent-layer-1-hover)]',
                      )}
                    >
                      <span className="flex items-center gap-2 min-w-0">
                        <Icon className="h-3.5 w-3.5 text-muted-foreground shrink-0" aria-hidden="true" />
                        <span className="min-w-0">
                          <span className="block leading-tight">{choice.label}</span>
                          <span className="block text-[10px] text-muted-foreground truncate">
                            {choice.hint}
                          </span>
                        </span>
                      </span>
                      {selected && (
                        <Check
                          className="h-3.5 w-3.5 text-[var(--fluent-accent)] shrink-0"
                          aria-hidden="true"
                        />
                      )}
                    </button>
                  );
                })}
              </div>
            )}
          </div>
        </div>
      </div>
    </header>
  );
}
