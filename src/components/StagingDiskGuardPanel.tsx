import {
  AlertTriangle,
  Eye,
  FolderLock,
  HardDrive,
  RefreshCw,
  ShieldCheck,
  Trash2,
} from 'lucide-react';
import {useState} from 'react';
import {ArenaProgressBar} from './ArenaControls';
import {
  purgeAllVideoBackups,
  runStagingCleanup,
  type StagingCleanupResponse,
  type StagingStatusResponse,
  type StagingVolumeSummary,
} from '../lib/api';
import {cn} from '../lib/utils';

export interface StagingDiskGuardPanelProps {
  status: StagingStatusResponse | null;
  loading: boolean;
  onRefresh: () => Promise<void> | void;
  onNotify: (message: string, tone?: 'success' | 'danger' | 'info') => void;
}

function formatBytes(bytes?: number | null): string {
  if (!bytes || bytes <= 0) return '0.00 GB';
  const gb = bytes / 1024 ** 3;
  if (gb >= 0.01) return `${gb.toFixed(2)} GB`;
  const mb = bytes / 1024 ** 2;
  if (mb >= 0.1) return `${mb.toFixed(1)} MB`;
  return `${Math.max(1, Math.round(bytes / 1024))} KB`;
}

function formatAgeHours(hours?: number | null): string {
  if (hours === null || hours === undefined) return '—';
  if (hours < 1) return `${Math.max(1, Math.round(hours * 60))}m`;
  if (hours < 48) return `${hours.toFixed(1)}h`;
  return `${(hours / 24).toFixed(1)}d`;
}

function VolumeGauge({volume}: {volume: StagingVolumeSummary}) {
  const isLow = volume.below_floor || volume.status === 'low_disk';
  const unavailable = !volume.available || volume.total_gb === null || volume.free_gb === null;
  const pct = volume.used_pct ?? 0;
  const mountPaths = Object.values(volume.mounts)
    .map((m) => m.path)
    .join(' · ');

  return (
    <div className="p-4 space-y-2.5">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <div className="min-w-0">
          <div className="text-[13px] font-semibold text-foreground">{volume.label}</div>
          <div className="text-[11px] font-mono text-muted-foreground truncate">{mountPaths}</div>
        </div>
        <span
          className={cn(
            'text-[12px] font-medium whitespace-nowrap shrink-0',
            unavailable
              ? 'text-muted-foreground'
              : isLow
                ? 'text-[var(--arena-red-3)]'
                : 'text-[var(--arena-green-3)]',
          )}
        >
          {unavailable ? 'Unavailable' : isLow ? 'Low Disk — Paused' : 'Healthy'}
        </span>
      </div>

      <ArenaProgressBar
        value={unavailable ? 0 : pct}
        tone={isLow ? 'danger' : pct >= 85 ? 'warning' : 'success'}
      />

      <div className="flex flex-wrap items-center justify-between gap-2 text-[12px] arena-tabular text-muted-foreground">
        <span>
          Free:{' '}
          <strong className={cn('text-foreground', isLow && 'text-[var(--arena-red-3)]')}>
            {volume.free_gb !== null ? `${volume.free_gb.toFixed(2)} GB` : '—'}
          </strong>
          {volume.total_gb !== null ? ` / ${volume.total_gb.toFixed(1)} GB` : ''}
        </span>
        <span>
          Floor: <strong className="text-foreground">{volume.min_free_gb.toFixed(0)} GB</strong>
          {volume.used_pct !== null ? ` · ${volume.used_pct.toFixed(1)}% used` : ''}
        </span>
      </div>
    </div>
  );
}

export function StagingDiskGuardPanel({
  status,
  loading,
  onRefresh,
  onNotify,
}: StagingDiskGuardPanelProps) {
  const [previewing, setPreviewing] = useState(false);
  const [purging, setPurging] = useState(false);
  const [wipingOrphans, setWipingOrphans] = useState(false);
  const [previewReport, setPreviewReport] = useState<StagingCleanupResponse | null>(null);
  const [lastCleanupReport, setLastCleanupReport] = useState<StagingCleanupResponse | null>(null);

  const orphanHours = status?.thresholds.staging_orphan_hours ?? 24;
  const orphanedRemuxDirs = status?.orphaned_remux_work ?? [];
  const orphanedRemuxBytes = status?.orphaned_remux_work_bytes ?? 0;

  const handleWipeStagingAndRemuxWork = async () => {
    if (wipingOrphans || purging || previewing) return;
    setWipingOrphans(true);
    try {
      const report = await purgeAllVideoBackups({includeRemuxWork: true});
      const freed = report.total_freed_bytes ?? report.freed_bytes ?? report.reclaimed_bytes;
      const errCount = report.errors?.length ?? report.failed ?? 0;
      onNotify(
        `Wiped staging & orphaned /remux-work (${formatBytes(freed)} freed)${errCount > 0 ? ` · ${errCount} error(s)` : ''}`,
        errCount > 0 ? 'danger' : 'success',
      );
      await onRefresh();
    } catch (err) {
      onNotify(
        err instanceof Error ? err.message : 'Unable to wipe staging & orphaned /remux-work',
        'danger',
      );
    } finally {
      setWipingOrphans(false);
    }
  };

  const handlePreviewOrphans = async () => {
    if (previewing || purging) return;
    setPreviewing(true);
    try {
      const report = await runStagingCleanup({dryRun: true, includeRemuxWork: true});
      setPreviewReport(report);
      setLastCleanupReport(null);
      if (report.candidate_files === 0) {
        onNotify(
          `No orphaned staging files older than ${report.cutoff_hours}h found.`,
          'info',
        );
      }
    } catch (err) {
      onNotify(
        err instanceof Error ? err.message : 'Unable to preview staging orphans',
        'danger',
      );
    } finally {
      setPreviewing(false);
    }
  };

  const handlePurgeOrphans = async () => {
    if (purging || previewing) return;
    setPurging(true);
    try {
      const report = await runStagingCleanup({dryRun: false, includeRemuxWork: true});
      setLastCleanupReport(report);
      setPreviewReport(null);
      const tone = report.errors.length > 0 ? 'danger' : 'success';
      onNotify(
        `Orphan sweep removed ${report.deleted_files} file${report.deleted_files === 1 ? '' : 's'} (${formatBytes(report.freed_bytes)} freed)${report.errors.length > 0 ? ` · ${report.errors.length} error(s)` : ''}`,
        tone,
      );
      await onRefresh();
    } catch (err) {
      onNotify(
        err instanceof Error ? err.message : 'Unable to purge staging orphans',
        'danger',
      );
    } finally {
      setPurging(false);
    }
  };

  return (
    <div className="arena-card overflow-hidden">
      <div className="px-4 py-3 border-b border-border flex flex-wrap items-center justify-between gap-3">
        <div className="min-w-0">
          <div className="flex items-center gap-2">
            <HardDrive className="h-4 w-4 text-[var(--arena-fg)] shrink-0" aria-hidden="true" />
            <h2 className="text-[14px] font-semibold text-foreground">
              Staging Explorer &amp; Disk Guard
            </h2>
          </div>
          <p className="text-[12px] text-muted-foreground mt-0.5 arena-tabular">
            C: floor {status ? `${status.thresholds.c_min_free_gb} GB` : '25 GB'}
            {' · '}D: floor {status ? `${status.thresholds.d_min_free_gb} GB` : '50 GB'}
            {' · '}Preflight {status ? `${status.thresholds.c_preflight_multiplier}x` : '1.2x'}
            {' · '}Orphan cutoff {orphanHours}h
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2 shrink-0">
          <button
            type="button"
            disabled={previewing || purging}
            onClick={() => void handlePreviewOrphans()}
            className="arena-btn-secondary h-[30px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-45"
          >
            <Eye className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{previewing ? 'Scanning…' : `Preview Orphans (${orphanHours}h+)`}</span>
          </button>

          <button
            type="button"
            disabled={purging || previewing}
            onClick={() => void handlePurgeOrphans()}
            className="arena-btn-danger h-[30px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-45"
          >
            <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{purging ? 'Purging…' : 'Purge Orphans'}</span>
          </button>

          <button
            type="button"
            disabled={loading}
            onClick={() => void onRefresh()}
            aria-label="Refresh staging status"
            className="arena-btn-secondary h-[30px] px-2.5 text-[12px] inline-flex items-center justify-center whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-45"
          >
            <RefreshCw className={cn('h-3.5 w-3.5', loading && 'animate-spin')} aria-hidden="true" />
          </button>
        </div>
      </div>

      {/* Circuit Breaker Alert Banner */}
      {status && (status.circuit_breaker_tripped || status.paused_low_disk_jobs > 0) && (
        <div
          role="alert"
          className="px-4 py-3 border-b border-border bg-[var(--arena-surface)] flex flex-wrap items-start gap-2.5 text-[12px]"
        >
          <AlertTriangle
            className="h-4 w-4 text-[var(--arena-alert)] shrink-0 mt-0.5"
            aria-hidden="true"
          />
          <div className="space-y-0.5 min-w-0">
            <div className="font-semibold text-foreground">
              Disk-Guard Circuit Breaker Active
              {status.paused_low_disk_jobs > 0
                ? ` · ${status.paused_low_disk_jobs} job${status.paused_low_disk_jobs === 1 ? '' : 's'} paused_low_disk`
                : ''}
            </div>
            <p className="text-muted-foreground">
              Remux dispatch is paused before writing partial files to /media/*. Free space on C:
              or D: (or run Wipe / Orphan Sweep) and paused jobs will automatically resume once
              volumes recover above safety floors.
            </p>
          </div>
        </div>
      )}

      {/* C: and D: Volume Telemetry Bars */}
      {status ? (
        <div className="grid grid-cols-1 md:grid-cols-2 divide-y md:divide-y-0 md:divide-x divide-border border-b border-border">
          <VolumeGauge volume={status.volumes.c} />
          <VolumeGauge volume={status.volumes.d} />
        </div>
      ) : (
        <div className="px-4 py-5 text-[13px] text-muted-foreground border-b border-border">
          {loading ? 'Loading C: and D: volume telemetry…' : 'Staging telemetry unavailable.'}
        </div>
      )}

      {/* Pass 17: Orphaned /remux-work Startup & Live Detection Strip */}
      {orphanedRemuxDirs.length > 0 && (
        <div className="px-4 py-3 border-b border-border bg-[var(--arena-surface)] space-y-2">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2 min-w-0 text-[12px]">
              <AlertTriangle
                className="h-3.5 w-3.5 text-[var(--arena-alert)] shrink-0"
                aria-hidden="true"
              />
              <span className="font-semibold text-foreground arena-tabular">
                {orphanedRemuxDirs.length} abandoned /remux-work folder
                {orphanedRemuxDirs.length === 1 ? '' : 's'} detected ({formatBytes(orphanedRemuxBytes)})
              </span>
            </div>
            <button
              type="button"
              disabled={wipingOrphans || purging}
              onClick={() => void handleWipeStagingAndRemuxWork()}
              className="arena-btn-danger h-[28px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-45"
            >
              <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
              <span>
                {wipingOrphans ? 'Wiping…' : 'Wipe Staging & Orphaned RemuxWork'}
              </span>
            </button>
          </div>
          <ul className="space-y-1 text-[11px] font-mono text-muted-foreground">
            {orphanedRemuxDirs.slice(0, 4).map((orphan) => (
              <li key={orphan.path} className="flex items-center justify-between gap-3">
                <span className="truncate">{orphan.path}</span>
                <span className="arena-tabular shrink-0">
                  {formatBytes(orphan.size_bytes)} · {orphan.file_count} file
                  {orphan.file_count === 1 ? '' : 's'} · {formatAgeHours(orphan.age_hours)} old
                </span>
              </li>
            ))}
            {orphanedRemuxDirs.length > 4 && (
              <li className="text-[11px] font-sans text-muted-foreground">
                +{orphanedRemuxDirs.length - 4} additional orphaned /remux-work folder(s)
              </li>
            )}
          </ul>
        </div>
      )}

      {/* Orphan Sweeper Dry-Run Preview */}
      {previewReport && (
        <div className="px-4 py-3 border-b border-border bg-[var(--arena-bg)] space-y-2">
          <div className="flex flex-wrap items-center justify-between gap-2 text-[12px]">
            <div className="font-medium text-foreground arena-tabular">
              Orphan Preview (&gt;= {previewReport.cutoff_hours}h):{' '}
              <strong>{previewReport.candidate_files}</strong> file
              {previewReport.candidate_files === 1 ? '' : 's'} ·{' '}
              <strong>{formatBytes(previewReport.reclaimable_bytes)}</strong> reclaimable
              {previewReport.skipped_active.length > 0
                ? ` · ${previewReport.skipped_active.length} active skipped`
                : ''}
            </div>
            <div className="flex items-center gap-2">
              {previewReport.candidate_files > 0 && (
                <button
                  type="button"
                  disabled={purging}
                  onClick={() => void handlePurgeOrphans()}
                  className="arena-btn-danger h-[26px] px-2.5 text-[11px] font-semibold whitespace-nowrap cursor-pointer disabled:opacity-50"
                >
                  {purging ? 'Purging…' : `Confirm Purge (${formatBytes(previewReport.reclaimable_bytes)})`}
                </button>
              )}
              <button
                type="button"
                onClick={() => setPreviewReport(null)}
                className="text-[11px] text-muted-foreground hover:text-foreground cursor-pointer"
              >
                Dismiss
              </button>
            </div>
          </div>

          {previewReport.candidates.length > 0 ? (
            <ul className="space-y-1 text-[11px] font-mono text-muted-foreground">
              {previewReport.candidates.slice(0, 6).map((item) => (
                <li key={item.path} className="flex items-center justify-between gap-3">
                  <span className="truncate">{item.path}</span>
                  <span className="arena-tabular shrink-0">
                    {formatBytes(item.size_bytes)} · {formatAgeHours(item.age_hours)} old
                  </span>
                </li>
              ))}
              {previewReport.candidate_files > 6 && (
                <li className="text-[11px] font-sans text-muted-foreground">
                  +{previewReport.candidate_files - 6} additional orphaned file(s)
                </li>
              )}
            </ul>
          ) : (
            <p className="text-[12px] text-muted-foreground">
              Staging directories are clean for the {previewReport.cutoff_hours}h orphan window.
            </p>
          )}
        </div>
      )}

      {/* Last Orphan Purge Result */}
      {lastCleanupReport && (
        <div className="px-4 py-3 border-b border-border bg-[var(--arena-bg)] space-y-1 text-[12px]">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="font-medium text-foreground arena-tabular">
              Orphan Sweep Completed: {lastCleanupReport.deleted_files} file
              {lastCleanupReport.deleted_files === 1 ? '' : 's'} removed ·{' '}
              {lastCleanupReport.deleted_dirs} dir
              {lastCleanupReport.deleted_dirs === 1 ? '' : 's'} removed ·{' '}
              {formatBytes(lastCleanupReport.freed_bytes)} freed
              {lastCleanupReport.skipped_active.length > 0
                ? ` · ${lastCleanupReport.skipped_active.length} active skipped`
                : ''}
            </span>
            <button
              type="button"
              onClick={() => setLastCleanupReport(null)}
              className="text-[11px] text-muted-foreground hover:text-foreground cursor-pointer"
            >
              Dismiss
            </button>
          </div>
          {lastCleanupReport.errors.length > 0 && (
            <div className="text-[11px] text-[var(--arena-red-3)] space-y-0.5">
              {lastCleanupReport.errors.slice(0, 4).map((e) => (
                <div key={e.path} className="font-mono truncate">
                  {e.path}: {e.error}
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {/* Per-Directory Staging Explorer Table */}
      {status && (
        <div className="overflow-x-auto">
          <table className="w-full text-left border-collapse text-[13px]">
            <thead>
              <tr className="border-b border-border text-[12px] text-muted-foreground">
                <th className="py-2.5 pl-4 pr-3 font-medium">Directory</th>
                <th className="py-2.5 px-3 font-medium">Posture</th>
                <th className="py-2.5 px-3 text-right font-medium">Files</th>
                <th className="py-2.5 px-3 text-right font-medium">Size</th>
                <th className="py-2.5 pl-3 pr-4 text-right font-medium">Oldest File</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border">
              {status.directories.map((dir) => (
                <tr key={dir.key} className="hover:bg-[var(--arena-surface-hover)] arena-transition">
                  <td className="py-2.5 pl-4 pr-3">
                    <div className="font-medium text-foreground">{dir.label}</div>
                    <div className="text-[11px] font-mono text-muted-foreground">{dir.path}</div>
                  </td>
                  <td className="py-2.5 px-3 whitespace-nowrap text-[12px]">
                    {dir.protected ? (
                      <span className="inline-flex items-center gap-1.5 text-[var(--arena-fg)] font-medium">
                        <FolderLock className="h-3.5 w-3.5" aria-hidden="true" />
                        <span>Protected Mount</span>
                      </span>
                    ) : !dir.exists ? (
                      <span className="text-muted-foreground">Not Mounted</span>
                    ) : dir.writable ? (
                      <span className="inline-flex items-center gap-1.5 text-[var(--arena-green-3)]">
                        <ShieldCheck className="h-3.5 w-3.5" aria-hidden="true" />
                        <span>Writable</span>
                      </span>
                    ) : (
                      <span className="text-[var(--arena-alert)]">Read-Only</span>
                    )}
                  </td>
                  <td className="py-2.5 px-3 text-right arena-tabular text-[12px] text-foreground whitespace-nowrap">
                    {dir.file_count}
                  </td>
                  <td className="py-2.5 px-3 text-right arena-tabular text-[12px] text-foreground whitespace-nowrap">
                    {formatBytes(dir.size_bytes)}
                  </td>
                  <td className="py-2.5 pl-3 pr-4 text-right arena-tabular text-[12px] text-muted-foreground whitespace-nowrap">
                    {formatAgeHours(dir.oldest_file_age_hours)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
