import {
  Activity,
  Archive,
  HardDrive,
  Music2,
  Play,
  RefreshCw,
  RotateCcw,
  ShieldCheck,
  Trash2,
  XCircle,
} from 'lucide-react';
import {useCallback, useEffect, useMemo, useState} from 'react';
import {
  ArenaCheckbox,
  BulkActionBar,
  FrostedConfirmDialog,
} from '../components/BulkActionBar';
import {
  ArenaBadge,
  ArenaProgressBar,
  ArenaSwitch,
} from '../components/ArenaControls';
import {useActivity} from '../context/ActivityContext';
import {useMultiSelect} from '../hooks/useMultiSelect';
import {
  cancelVideoJob,
  deleteVideoJobBackup,
  fetchMusicRollbackBatches,
  fetchStagingBackupsUsage,
  fetchStagingStatus,
  fetchVideoBackupPrefs,
  fetchVideoJobs,
  purgeAllVideoBackups,
  resumeMusicRollbackBatch,
  rollbackMusicBatch,
  rollbackVideoJob,
  updateVideoBackupPrefs,
  type MusicRollbackBatchRecord,
  type StagingBackupsUsage,
  type StagingStatusResponse,
  type VideoBackupsPurgeResponse,
  type VideoJobRecord,
} from '../lib/api';
import {StagingDiskGuardPanel} from '../components/StagingDiskGuardPanel';
import {
  ArchiveConfirmModal,
  ArchiveLogsDrawer,
} from '../components/pipeline/ArchiveLogsDrawer';
import {archiveAndClearQueue} from '../lib/pipelineApi';
import {cn} from '../lib/utils';

export interface JobsAndRollbackProps {
  onRefreshSystemInfo: () => void;
  onNotify: (message: string, tone?: 'success' | 'danger' | 'info') => void;
}

const PIPELINE_STAGES = ['remuxing', 'verifying', 'swapping', 'notifying'] as const;

function formatGb(bytes?: number | null): string {
  if (!bytes || bytes <= 0) return '0.00 GB';
  return `${(bytes / 1024 ** 3).toFixed(2)} GB`;
}

function formatEta(seconds?: number | null): string {
  if (seconds === null || seconds === undefined || seconds < 0) return '—';
  const mins = Math.floor(seconds / 60);
  const secs = Math.floor(seconds % 60);
  if (mins > 0) return `${mins}m ${secs}s`;
  return `${secs}s`;
}

function jobTone(
  status: VideoJobRecord['status'],
): 'success' | 'warning' | 'danger' | 'info' | 'neutral' {
  if (status === 'completed') return 'success';
  if (status === 'running') return 'info';
  if (status === 'queued' || status === 'paused_low_disk') return 'warning';
  if (status === 'failed') return 'danger';
  return 'neutral';
}

export function JobsAndRollback({
  onRefreshSystemInfo,
  onNotify,
}: JobsAndRollbackProps) {
  const {startActivity, updateActivity, completeActivity, failActivity} = useActivity();

  const [jobs, setJobs] = useState<VideoJobRecord[]>([]);
  const [musicBatches, setMusicBatches] = useState<MusicRollbackBatchRecord[]>([]);
  const [loading, setLoading] = useState(true);
  const [busyJobId, setBusyJobId] = useState<number | null>(null);
  const [autoWipeBackups, setAutoWipeBackups] = useState(false);
  const [savingAutoWipe, setSavingAutoWipe] = useState(false);
  const [backupsUsage, setBackupsUsage] = useState<StagingBackupsUsage | null>(null);
  const [stagingStatus, setStagingStatus] = useState<StagingStatusResponse | null>(null);
  const [purgingAll, setPurgingAll] = useState(false);
  const [includeRemuxWorkOnWipe, setIncludeRemuxWorkOnWipe] = useState(true);
  const [includeRemuxOutOnWipe, setIncludeRemuxOutOnWipe] = useState(false);
  const [lastWipeReport, setLastWipeReport] = useState<VideoBackupsPurgeResponse | null>(null);
  const [confirmBulkDelete, setConfirmBulkDelete] = useState(false);
  const [confirmPurgeAll, setConfirmPurgeAll] = useState(false);
  const [bulkDeleting, setBulkDeleting] = useState(false);
  const [busyMusicBatchId, setBusyMusicBatchId] = useState<number | null>(null);
  const [resumingMusicBatchId, setResumingMusicBatchId] = useState<number | null>(null);
  const [clearJobsModalOpen, setClearJobsModalOpen] = useState(false);
  const [includeQueuedJobs, setIncludeQueuedJobs] = useState(false);
  const [clearingJobs, setClearingJobs] = useState(false);
  const [archiveRefreshSignal, setArchiveRefreshSignal] = useState(0);

  const loadAll = useCallback(
    async (silent = false) => {
      if (!silent) setLoading(true);
      try {
        const [jobsRes, musicRes, usageRes, stagingRes] = await Promise.all([
          fetchVideoJobs(),
          fetchMusicRollbackBatches(40).catch(() => ({items: [], total: 0})),
          fetchStagingBackupsUsage().catch(() => null),
          fetchStagingStatus().catch(() => null),
        ]);
        setJobs(jobsRes.items);
        setMusicBatches(musicRes.items);
        if (usageRes) setBackupsUsage(usageRes);
        if (stagingRes) setStagingStatus(stagingRes);
      } catch (err) {
        if (!silent) {
          onNotify(err instanceof Error ? err.message : 'Unable to load job queues', 'danger');
        }
      } finally {
        if (!silent) setLoading(false);
      }
    },
    [onNotify],
  );

  // Initial load + 1.5s non-blocking polling for live FFmpeg telemetry & staging disk usage
  useEffect(() => {
    void loadAll(false);
    const timer = window.setInterval(() => {
      if (!document.hidden) {
        void loadAll(true);
      }
    }, 1500);
    return () => window.clearInterval(timer);
  }, [loadAll]);

  // Load persisted opt-in auto-wipe backup preference once
  useEffect(() => {
    fetchVideoBackupPrefs()
      .then((d) => {
        setAutoWipeBackups(
          Boolean(d.auto_wipe_swap_backups ?? d.auto_wipe_backup_after_swap),
        );
        if (d.backups_usage) setBackupsUsage(d.backups_usage);
      })
      .catch(() => {});
  }, []);

  const backupJobs = useMemo(
    () => jobs.filter((j) => j.backup_exists && j.backup_path),
    [jobs],
  );
  const reclaimableBytes = useMemo(
    () => backupJobs.reduce((acc, j) => acc + (j.backup_size_bytes || 0), 0),
    [backupJobs],
  );

  const backupIdList = useMemo(
    () => backupJobs.map((j) => String(j.id)),
    [backupJobs],
  );
  const backupSelection = useMultiSelect(backupIdList, {
    disableEscape: confirmBulkDelete || confirmPurgeAll,
  });

  const selectedBackupJobs = useMemo(
    () => backupJobs.filter((j) => backupSelection.isSelected(String(j.id))),
    [backupJobs, backupSelection],
  );
  const selectedBackupBytes = useMemo(
    () => selectedBackupJobs.reduce((acc, j) => acc + (j.backup_size_bytes || 0), 0),
    [selectedBackupJobs],
  );

  const liveBackupBytes = backupsUsage ? backupsUsage.total_bytes : reclaimableBytes;
  const liveBackupGbLabel = backupsUsage
    ? `${backupsUsage.total_gb.toFixed(2)} GB`
    : formatGb(reclaimableBytes);
  const remuxWorkBytes =
    stagingStatus?.orphaned_remux_work_bytes ??
    stagingStatus?.directories.find((d) => d.key === 'remux_work')?.size_bytes ??
    0;
  const remuxOutBytes =
    stagingStatus?.directories.find((d) => d.key === 'remux_out')?.size_bytes ?? 0;
  const combinedWipeBytes =
    liveBackupBytes +
    (includeRemuxWorkOnWipe ? remuxWorkBytes : 0) +
    (includeRemuxOutOnWipe ? remuxOutBytes : 0);
  const combinedWipeGbLabel = formatGb(combinedWipeBytes);
  const hasAnyBackupsToPurge =
    liveBackupBytes > 0 ||
    (backupsUsage?.file_count ?? 0) > 0 ||
    (backupsUsage?.folder_count ?? 0) > 0 ||
    backupJobs.length > 0 ||
    remuxWorkBytes > 0 ||
    (stagingStatus?.orphaned_remux_work_count ?? 0) > 0;

  const handleToggleAutoWipe = async (next: boolean) => {
    if (savingAutoWipe) return;
    const prev = autoWipeBackups;
    setAutoWipeBackups(next);
    setSavingAutoWipe(true);
    try {
      const updated = await updateVideoBackupPrefs(next);
      setAutoWipeBackups(
        Boolean(updated.auto_wipe_swap_backups ?? updated.auto_wipe_backup_after_swap),
      );
      if (updated.backups_usage) setBackupsUsage(updated.backups_usage);
      onNotify(
        next
          ? 'Auto-Wipe Swap Backups enabled: verified backups in /staging/backups will delete right after post-swap verification'
          : 'Auto-Wipe Swap Backups disabled: backups will remain in /staging/backups until deleted',
        'info',
      );
    } catch (err) {
      setAutoWipeBackups(prev);
      onNotify(
        err instanceof Error ? err.message : 'Unable to update backup preference',
        'danger',
      );
    } finally {
      setSavingAutoWipe(false);
    }
  };

  const handlePurgeAllBackups = async () => {
    if (!hasAnyBackupsToPurge || purgingAll) return;
    setPurgingAll(true);
    const actId = startActivity({
      kind: 'bulk_op',
      label: `Wipe Staging & Orphaned RemuxWork (${combinedWipeGbLabel})`,
      stage: 'Deleting',
      percent: null,
    });
    try {
      const res = await purgeAllVideoBackups({
        includeRemuxWork: includeRemuxWorkOnWipe,
        includeRemuxOut: includeRemuxOutOnWipe,
      });
      if (res.backups_usage) setBackupsUsage(res.backups_usage);
      setLastWipeReport(res);
      const delFiles = res.deleted_files ?? res.purged_count;
      const delDirs = res.deleted_dirs ?? 0;
      const freed = res.total_freed_bytes ?? res.freed_bytes ?? res.reclaimed_bytes;
      const skipped = res.skipped_active?.length ?? 0;
      const errCount = res.errors?.length ?? res.failed ?? 0;
      completeActivity(
        actId,
        `${delFiles} file${delFiles === 1 ? '' : 's'} · ${delDirs} dir${delDirs === 1 ? '' : 's'} removed · ${formatGb(freed)} freed${skipped > 0 ? ` · ${skipped} active skipped` : ''}${errCount > 0 ? ` · ${errCount} error(s)` : ''}`,
      );
      backupSelection.clear();
      setConfirmPurgeAll(false);
      setIncludeRemuxWorkOnWipe(true);
      setIncludeRemuxOutOnWipe(false);
      await loadAll(true);
      onRefreshSystemInfo();
    } catch (err) {
      failActivity(actId, err instanceof Error ? err.message : 'Failed to wipe backups');
    } finally {
      setPurgingAll(false);
    }
  };

  const handleBulkDeleteSelectedBackups = async () => {
    if (selectedBackupJobs.length === 0 || bulkDeleting) return;
    setBulkDeleting(true);
    const targets = [...selectedBackupJobs];
    const actId = startActivity({
      kind: 'bulk_op',
      label: `Delete Backups (${targets.length})`,
      stage: 'Deleting',
      percent: 0,
      detail: `0 / ${targets.length}`,
    });
    let deleted = 0;
    let failed = 0;
    let reclaimed = 0;

    for (let i = 0; i < targets.length; i += 1) {
      const job = targets[i];
      try {
        const res = await deleteVideoJobBackup(job.id);
        deleted += 1;
        reclaimed += res.reclaimed_bytes || job.backup_size_bytes || 0;
      } catch {
        failed += 1;
      }
      updateActivity(actId, {
        percent: Math.round(((i + 1) / targets.length) * 100),
        detail: `${i + 1} / ${targets.length} · ${formatGb(reclaimed)} reclaimed`,
      });
    }

    if (failed > 0 && deleted === 0) {
      failActivity(actId, `Failed to delete ${failed} backup(s)`);
    } else {
      completeActivity(
        actId,
        `${deleted} deleted · ${formatGb(reclaimed)} reclaimed in /staging${failed > 0 ? ` (${failed} failed)` : ''}`,
      );
    }
    setConfirmBulkDelete(false);
    backupSelection.clear();
    await loadAll(true);
    onRefreshSystemInfo();
    setBulkDeleting(false);
  };

  const handleCancelJob = async (jobId: number) => {
    setBusyJobId(jobId);
    try {
      await cancelVideoJob(jobId);
      onNotify(`Cancelled video job #${jobId}`, 'info');
      await loadAll(true);
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Unable to cancel job', 'danger');
    } finally {
      setBusyJobId(null);
    }
  };

  const handleRollbackVideo = async (jobId: number) => {
    setBusyJobId(jobId);
    try {
      await rollbackVideoJob(jobId);
      onNotify(`Rolled back video job #${jobId} to original file`, 'success');
      await loadAll(true);
      onRefreshSystemInfo();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Rollback failed', 'danger');
    } finally {
      setBusyJobId(null);
    }
  };

  const handleDeleteBackup = async (jobId: number) => {
    setBusyJobId(jobId);
    try {
      const res = await deleteVideoJobBackup(jobId);
      onNotify(
        `Deleted staging backup (${formatGb(res.reclaimed_bytes)} reclaimed)`,
        'success',
      );
      await loadAll(true);
      onRefreshSystemInfo();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Failed to delete backup', 'danger');
    } finally {
      setBusyJobId(null);
    }
  };

  const handleRollbackMusic = async (batchId: number) => {
    setBusyMusicBatchId(batchId);
    try {
      const res = await rollbackMusicBatch(batchId);
      onNotify(
        `Rolled back music batch #${batchId} (${res.restored_items} track(s) restored)`,
        'success',
      );
      await loadAll(true);
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Music rollback failed', 'danger');
    } finally {
      setBusyMusicBatchId(null);
    }
  };

  const handleResumeMusic = async (batchId: number) => {
    setResumingMusicBatchId(batchId);
    try {
      const resumed = await resumeMusicRollbackBatch(batchId);
      const nextId = resumed.batch_id ?? resumed.id;
      window.dispatchEvent(new CustomEvent('mm:music-batch-started'));
      onNotify(
        `Resumed batch #${batchId} as batch #${nextId} (${resumed.total_items} remaining track${resumed.total_items === 1 ? '' : 's'})`,
        'info',
      );
      await loadAll(true);
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Unable to resume music batch', 'danger');
    } finally {
      setResumingMusicBatchId(null);
    }
  };

  const handleArchiveAndClearJobs = async () => {
    setClearingJobs(true);
    try {
      const res = await archiveAndClearQueue({
        scope: 'video_jobs',
        include_queued: includeQueuedJobs,
        actor: 'ui:jobs',
      });
      setClearJobsModalOpen(false);
      setIncludeQueuedJobs(false);
      setArchiveRefreshSignal((n) => n + 1);
      onNotify(
        res.archive_filename
          ? `Archived ${res.cleared_count} job${res.cleared_count === 1 ? '' : 's'} to ${res.archive_filename}${res.skipped_count > 0 ? ` (${res.skipped_count} protected)` : ''}`
          : res.message,
        'success',
      );
      await loadAll(true);
      onRefreshSystemInfo();
    } catch (err) {
      onNotify(
        err instanceof Error ? err.message : 'Unable to archive and clear video jobs',
        'danger',
      );
    } finally {
      setClearingJobs(false);
    }
  };

  return (
    <section aria-label="Jobs and Rollback workspace" className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-[22px] font-semibold tracking-tight text-foreground">
            Jobs &amp; Rollback
          </h1>
          <p className="text-[13px] text-muted-foreground mt-0.5">
            Live FFmpeg remux queue, reclaimable /staging backups, and Music rollback batches.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            disabled={jobs.length === 0}
            onClick={() => setClearJobsModalOpen(true)}
            className="arena-btn-secondary h-[34px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-45"
          >
            <Archive className="h-3.5 w-3.5" aria-hidden="true" />
            <span>Archive &amp; Clear Finished Jobs</span>
          </button>
          <button
            type="button"
            onClick={() => void loadAll(false)}
            className="arena-btn-secondary h-[34px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer"
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            <span>Refresh</span>
          </button>
        </div>
      </div>

      {/* Live FFmpeg Queue */}
      <div className="arena-card overflow-hidden">
        <div className="px-4 py-3 border-b border-border flex items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <Activity className="h-4 w-4 text-[var(--arena-fg)]" aria-hidden="true" />
            <h2 className="text-[14px] font-semibold text-foreground">Live FFmpeg Queue</h2>
          </div>
          <span className="arena-tabular text-[12px] text-muted-foreground">
            {jobs.length} job{jobs.length === 1 ? '' : 's'}
          </span>
        </div>

        {loading && jobs.length === 0 ? (
          <div className="p-6 text-[13px] text-muted-foreground">Loading video jobs…</div>
        ) : jobs.length === 0 ? (
          <div className="px-4 py-8 text-center text-[13px] text-muted-foreground">
            No video remux or transcode jobs queued yet.
          </div>
        ) : (
          <div className="divide-y divide-border">
            {jobs.map((job) => {
              const activeStage = (job.stage || job.status || '').toLowerCase();
              const isActive =
                job.status === 'running' ||
                job.status === 'queued' ||
                job.status === 'paused_low_disk';
              const busy = busyJobId === job.id;
              return (
                <div key={job.id} className="p-4 space-y-3">
                  <div className="flex flex-wrap items-start justify-between gap-3">
                    <div className="min-w-0 space-y-0.5">
                      <div className="flex items-center gap-2 flex-wrap">
                        <span className="arena-tabular text-[12px] text-muted-foreground">
                          #{job.id}
                        </span>
                        <span className="text-[14px] font-medium text-foreground">
                          {job.video_title || `Video #${job.video_file_id}`}
                        </span>
                        <ArenaBadge tone={jobTone(job.status)}>
                          {job.status === 'paused_low_disk' ? 'Paused · Low Disk' : job.status}
                        </ArenaBadge>
                        {job.status === 'completed' && job.double_verified && (
                          <ArenaBadge
                            tone="success"
                            title={
                              job.verification_summary ||
                              'Double-verified: pre-swap and post-copy integrity checks passed'
                            }
                          >
                            <ShieldCheck className="h-3 w-3" aria-hidden="true" />
                            <span>Verified</span>
                          </ArenaBadge>
                        )}
                      </div>
                      <p className="text-[11px] font-mono text-muted-foreground truncate max-w-[680px]">
                        Staging: {job.staging_temp_path || job.source_path || '/staging/work'}
                      </p>
                      {job.status === 'completed' && job.verification_summary && (
                        <p className="text-[11px] text-[var(--arena-green-3)] arena-tabular">
                          {job.verification_summary}
                        </p>
                      )}
                    </div>

                    <div className="flex items-center gap-2 shrink-0">
                      {job.can_cancel && (
                        <button
                          type="button"
                          disabled={busy}
                          onClick={() => void handleCancelJob(job.id)}
                          className="arena-btn-secondary h-[30px] px-2.5 text-[12px] text-[var(--arena-red-3)] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50"
                        >
                          <XCircle className="h-3.5 w-3.5" aria-hidden="true" />
                          <span>Cancel</span>
                        </button>
                      )}
                    </div>
                  </div>

                  {/* Stage Pipeline Indicators */}
                  <div className="flex flex-wrap items-center gap-2 text-[11px]">
                    {PIPELINE_STAGES.map((stageName, idx) => {
                      const current = activeStage.includes(stageName);
                      const done =
                        job.status === 'completed' ||
                        PIPELINE_STAGES.findIndex((s) => activeStage.includes(s)) > idx;
                      return (
                        <span
                          key={stageName}
                          className={cn(
                            'inline-flex items-center gap-1.5 capitalize',
                            current
                              ? 'text-[var(--arena-fg)] font-semibold'
                              : done
                                ? 'text-[var(--arena-green-3)]'
                                : 'text-muted-foreground',
                          )}
                        >
                          <span>{stageName}</span>
                          {idx < PIPELINE_STAGES.length - 1 && (
                            <span aria-hidden="true" className="text-border-strong">
                              -&gt;
                            </span>
                          )}
                        </span>
                      );
                    })}
                  </div>

                  <div className="space-y-1.5">
                    <ArenaProgressBar
                      value={job.progress_pct}
                      indeterminate={job.status === 'queued'}
                      tone={
                        job.status === 'completed'
                          ? 'success'
                          : job.status === 'failed'
                            ? 'danger'
                            : 'info'
                      }
                    />
                    <div className="flex flex-wrap items-center justify-between gap-3 text-[11px] text-muted-foreground arena-tabular">
                      <span>{Math.round(job.progress_pct)}%</span>
                      <span>
                        FPS: {job.fps !== null ? job.fps.toFixed(1) : '—'} · Speed:{' '}
                        {job.speed || '—'} · ETA: {formatEta(job.eta_seconds ?? job.eta_sec)}
                      </span>
                    </div>
                  </div>

                  {job.status === 'paused_low_disk' && (
                    <p className="text-[12px] text-[var(--arena-alert)]">
                      {job.error_message ||
                        'Paused by C:/D: disk-space circuit breaker — will auto-resume when free space recovers.'}{' '}
                      Auto-resumes automatically once disk floors recover.
                    </p>
                  )}

                  {job.error_message && !isActive && (
                    <p className="text-[12px] text-[var(--arena-red-3)]">{job.error_message}</p>
                  )}
                </div>
              );
            })}
          </div>
        )}
      </div>

      {/* Pass 14: C:/D: Disk Guard Telemetry, Staging Explorer & Orphan Sweeper */}
      <StagingDiskGuardPanel
        status={stagingStatus}
        loading={loading}
        onRefresh={async () => {
          await loadAll(true);
          onRefreshSystemInfo();
        }}
        onNotify={onNotify}
      />

      {/* Staging Backups (/staging/backups) with Live Disk Telemetry & Storage Controls */}
      <div className="arena-card overflow-hidden">
        <div className="px-4 py-3 border-b border-border flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <HardDrive className="h-4 w-4 text-[var(--arena-alert)]" aria-hidden="true" />
            <h2 className="text-[14px] font-semibold text-foreground">
              Staging Backups (/staging/backups)
            </h2>
          </div>

          <div className="flex flex-wrap items-center gap-3">
            <span className="arena-tabular text-[12px] text-muted-foreground">
              Live disk usage:{' '}
              <strong className="text-foreground">{liveBackupGbLabel}</strong>
              {' · '}
              {backupsUsage
                ? `${backupsUsage.file_count} file${backupsUsage.file_count === 1 ? '' : 's'} in /staging`
                : `${backupJobs.length} backup${backupJobs.length === 1 ? '' : 's'} in /staging`}
            </span>

            <button
              type="button"
              disabled={!hasAnyBackupsToPurge || purgingAll}
              onClick={() => setConfirmPurgeAll(true)}
              className="h-[30px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap shrink-0 cursor-pointer rounded-[3px] border border-[var(--arena-red-2)] bg-[var(--arena-red-1)] text-[var(--arena-red-3)] hover:opacity-90 disabled:opacity-40 disabled:cursor-not-allowed"
            >
              <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
              <span className="arena-tabular">
                {purgingAll
                  ? 'Wiping…'
                  : `Wipe Staging & Orphaned RemuxWork (${combinedWipeGbLabel})`}
              </span>
            </button>
          </div>
        </div>

        <div className="px-4 py-3 border-b border-border bg-[var(--arena-bg)]">
          <ArenaSwitch
            id="auto-wipe-swap-backups-toggle"
            checked={autoWipeBackups}
            disabled={savingAutoWipe}
            onChange={(next) => void handleToggleAutoWipe(next)}
            label="Auto-Wipe Swap Backups"
            description="Only deletes /staging/backups/<job> automatically after post-swap byte-size, zero-fill, and ffprobe verification pass."
          />
        </div>

        {lastWipeReport && (
          <div className="px-4 py-3 border-b border-border bg-[var(--arena-bg)] space-y-1 text-[12px]">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <span className="font-medium text-foreground arena-tabular">
                Last Wipe Report:{' '}
                {formatGb(
                  lastWipeReport.total_freed_bytes ??
                    lastWipeReport.freed_bytes ??
                    lastWipeReport.reclaimed_bytes,
                )}{' '}
                freed ({lastWipeReport.deleted_files ?? lastWipeReport.purged_count} file
                {(lastWipeReport.deleted_files ?? lastWipeReport.purged_count) === 1 ? '' : 's'} ·{' '}
                {lastWipeReport.deleted_dirs ?? 0} dir
                {(lastWipeReport.deleted_dirs ?? 0) === 1 ? '' : 's'})
                {lastWipeReport.staging
                  ? ` · /staging ${formatGb(lastWipeReport.staging.freed_bytes)}`
                  : ''}
                {lastWipeReport.remux_work
                  ? ` · /remux-work ${formatGb(lastWipeReport.remux_work.freed_bytes)}`
                  : ''}
                {lastWipeReport.include_remux_out && lastWipeReport.remux_out
                  ? ` · /remux-out ${formatGb(lastWipeReport.remux_out.freed_bytes)}`
                  : ''}
                {(lastWipeReport.skipped_active?.length ?? 0) > 0
                  ? ` · ${lastWipeReport.skipped_active?.length} active skipped`
                  : ''}
                {' · '}/staging/sabnzbd &amp; /staging/rdtclient preserved
              </span>
              <button
                type="button"
                onClick={() => setLastWipeReport(null)}
                className="text-[11px] text-muted-foreground hover:text-foreground cursor-pointer"
              >
                Dismiss
              </button>
            </div>
            {lastWipeReport.errors && lastWipeReport.errors.length > 0 && (
              <div className="text-[11px] text-[var(--arena-red-3)] space-y-0.5">
                {lastWipeReport.errors.slice(0, 5).map((e) => (
                  <div key={e.path} className="font-mono truncate">
                    {e.path}: {e.error}
                  </div>
                ))}
              </div>
            )}
          </div>
        )}

        {backupJobs.length === 0 ? (
          <div className="px-4 py-6 text-center text-[13px] text-muted-foreground">
            {liveBackupBytes > 0
              ? `${liveBackupGbLabel} of untracked staging backup files remain in /staging/backups — use Wipe All Backups above to reclaim space.`
              : 'No .orig staging backups are currently holding space in /staging.'}
          </div>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left border-collapse text-[13px]">
              <thead>
                <tr className="border-b border-border text-[12px] text-muted-foreground">
                  <th className="py-2.5 pl-4 pr-2 w-10">
                    <ArenaCheckbox
                      checked={backupSelection.allSelected}
                      indeterminate={backupSelection.someSelected}
                      disabled={backupJobs.length === 0 || bulkDeleting}
                      ariaLabel="Select all staging backups"
                      onToggle={() => backupSelection.toggleAll()}
                    />
                  </th>
                  <th className="py-2.5 px-3 font-medium">Title / Backup Path</th>
                  <th className="py-2.5 px-3 text-right font-medium">Backup Size</th>
                  <th className="py-2.5 pl-3 pr-4 text-right font-medium">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {backupJobs.map((job) => {
                  const idStr = String(job.id);
                  const selected = backupSelection.isSelected(idStr);
                  const busy = busyJobId === job.id || bulkDeleting;
                  return (
                    <tr
                      key={`bk-${job.id}`}
                      className={cn(
                        'hover:bg-[var(--arena-surface-hover)] arena-transition',
                        selected && 'bg-[var(--arena-surface-subtle)]',
                      )}
                    >
                      <td className="py-2.5 pl-4 pr-2 align-middle">
                        <ArenaCheckbox
                          checked={selected}
                          disabled={bulkDeleting}
                          ariaLabel={`Select backup for ${job.video_title || `Job #${job.id}`}`}
                          onToggle={(shiftKey) => backupSelection.toggle(idStr, shiftKey)}
                        />
                      </td>
                      <td className="py-2.5 px-3">
                        <div className="font-medium text-foreground">
                          {job.video_title || `Job #${job.id}`}
                        </div>
                        <div className="text-[11px] font-mono text-muted-foreground truncate max-w-[440px]">
                          {job.backup_path}
                        </div>
                      </td>
                      <td className="py-2.5 px-3 text-right arena-tabular text-[12px] text-foreground whitespace-nowrap">
                        {formatGb(job.backup_size_bytes)}
                      </td>
                      <td className="py-2.5 pl-3 pr-4 text-right whitespace-nowrap">
                        <div className="inline-flex items-center gap-2">
                          <button
                            type="button"
                            disabled={busy}
                            onClick={() => void handleRollbackVideo(job.id)}
                            className="arena-btn-secondary h-[28px] px-2.5 text-[12px] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50"
                          >
                            <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Rollback</span>
                          </button>
                          <button
                            type="button"
                            disabled={busy}
                            onClick={() => void handleDeleteBackup(job.id)}
                            className="arena-btn-secondary h-[28px] px-2.5 text-[12px] text-[var(--arena-red-3)] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50"
                          >
                            <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Delete Backup</span>
                          </button>
                        </div>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {/* Music Rollback History */}
      <div className="arena-card overflow-hidden">
        <div className="px-4 py-3 border-b border-border flex items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            <Music2 className="h-4 w-4 text-[var(--arena-green-3)]" aria-hidden="true" />
            <h2 className="text-[14px] font-semibold text-foreground">Music Rollback History</h2>
          </div>
          <span className="arena-tabular text-[12px] text-muted-foreground">
            {musicBatches.length} batch{musicBatches.length === 1 ? '' : 'es'}
          </span>
        </div>

        {musicBatches.length === 0 ? (
          <div className="px-4 py-6 text-center text-[13px] text-muted-foreground">
            No applied Music metadata batches recorded yet.
          </div>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left border-collapse text-[13px]">
              <thead>
                <tr className="border-b border-border text-[12px] text-muted-foreground">
                  <th className="py-2.5 pl-4 pr-3 font-medium">Batch</th>
                  <th className="py-2.5 px-3 font-medium">Timestamp</th>
                  <th className="py-2.5 px-3 text-right font-medium">Tracks</th>
                  <th className="py-2.5 px-3 font-medium">Status</th>
                  <th className="py-2.5 pl-3 pr-4 text-right font-medium">Actions</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border">
                {musicBatches.map((batch) => {
                  const batchId = batch.batch_id ?? batch.id ?? 0;
                  const isActive =
                    batch.status === 'running' ||
                    batch.status === 'in_progress' ||
                    batch.status === 'queued';
                  const canResume =
                    batch.status === 'interrupted' || batch.status === 'failed';
                  const canRollback =
                    batch.status !== 'rolled_back' &&
                    !isActive &&
                    batch.succeeded_items > 0;
                  const busy = busyMusicBatchId === batchId;
                  const resuming = resumingMusicBatchId === batchId;
                  const statusTone =
                    batch.status === 'completed'
                      ? 'success'
                      : batch.status === 'rolled_back'
                        ? 'neutral'
                        : batch.status === 'failed'
                          ? 'danger'
                          : isActive
                            ? 'info'
                            : 'warning';
                  return (
                    <tr key={batchId} className="hover:bg-[var(--arena-surface-hover)] arena-transition">
                      <td className="py-2.5 pl-4 pr-3 font-medium text-foreground">
                        <div>
                          #{batchId}{' '}
                          {batch.description ? (
                            <span className="font-normal text-muted-foreground">
                              · {batch.description}
                            </span>
                          ) : null}
                        </div>
                        {batch.resumed_from_batch_id ? (
                          <div className="text-[11px] font-normal text-muted-foreground">
                            Resumed from #{batch.resumed_from_batch_id}
                          </div>
                        ) : null}
                        {batch.error_message ? (
                          <div className="text-[11px] font-normal text-[var(--arena-alert)]">
                            {batch.error_message}
                          </div>
                        ) : null}
                      </td>
                      <td className="py-2.5 px-3 arena-tabular text-[12px] text-muted-foreground whitespace-nowrap">
                        {batch.completed_at || batch.created_at || batch.started_at || '—'}
                      </td>
                      <td className="py-2.5 px-3 text-right arena-tabular text-[12px] text-foreground whitespace-nowrap">
                        {batch.succeeded_items}/{batch.total_items}
                      </td>
                      <td className="py-2.5 px-3 whitespace-nowrap">
                        <ArenaBadge tone={statusTone}>
                          {batch.status}
                        </ArenaBadge>
                      </td>
                      <td className="py-2.5 pl-3 pr-4 text-right whitespace-nowrap">
                        <div className="inline-flex items-center gap-2">
                          {canResume && (
                            <button
                              type="button"
                              disabled={busy || resuming}
                              onClick={() => void handleResumeMusic(batchId)}
                              className="arena-btn-secondary h-[28px] px-2.5 text-[12px] text-[var(--arena-fg)] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-40"
                            >
                              <Play className="h-3.5 w-3.5" aria-hidden="true" />
                              <span>{resuming ? 'Resuming…' : 'Resume'}</span>
                            </button>
                          )}
                          <button
                            type="button"
                            disabled={!canRollback || busy || resuming}
                            onClick={() => void handleRollbackMusic(batchId)}
                            className="arena-btn-secondary h-[28px] px-2.5 text-[12px] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-40"
                          >
                            <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>{busy ? 'Restoring…' : 'Rollback'}</span>
                          </button>
                        </div>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {/* Floating Bottom-Center Bulk Action Bar for Staging Backups */}
      <BulkActionBar
        selectedCount={backupSelection.count}
        totalSelectableCount={backupJobs.length}
        onSelectAll={() => backupSelection.selectAll()}
        onClear={backupSelection.clear}
      >
        <button
          type="button"
          disabled={bulkDeleting}
          onClick={() => setConfirmBulkDelete(true)}
          className="arena-btn-danger h-[30px] px-3 text-[12px] font-semibold rounded-[3px] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-50"
        >
          <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
          <span className="arena-tabular">
            Delete Selected Backups ({backupSelection.count} · {formatGb(selectedBackupBytes)})
          </span>
        </button>
      </BulkActionBar>

      {/* Saved Archive Logs for Cleared Job Queues */}
      <ArchiveLogsDrawer
        scope="video_jobs"
        refreshSignal={archiveRefreshSignal}
        title="Saved Job Queue Archives"
      />

      {/* Safe Archive-Before-Clear Jobs Modal */}
      <ArchiveConfirmModal
        open={clearJobsModalOpen}
        title="Archive & Clear Finished Video Jobs?"
        description="Completed, failed, cancelled, and rolled-back job records (without active .orig rollback backups) will be written to a timestamped JSON archive file in /data/logs/archives before clearing. Running jobs and jobs holding active staging backups are always protected."
        confirmLabel={clearingJobs ? 'Archiving…' : 'Archive & Clear'}
        busy={clearingJobs}
        includeQueuedOption={{
          checked: includeQueuedJobs,
          label: 'Also archive and clear stale queued jobs that have not started yet',
          onChange: setIncludeQueuedJobs,
        }}
        onConfirm={() => void handleArchiveAndClearJobs()}
        onCancel={() => setClearJobsModalOpen(false)}
      />

      {/* Frosted Confirmation Dialog for Selected Staging Backups */}
      <FrostedConfirmDialog
        open={confirmBulkDelete}
        title={`Delete ${selectedBackupJobs.length} staging backup${selectedBackupJobs.length === 1 ? '' : 's'}?`}
        description={`This permanently removes ${selectedBackupJobs.length} .orig backup file(s) from /staging/backups and reclaims ${formatGb(selectedBackupBytes)}. Replaced media files in /media are untouched, but these jobs can no longer be rolled back.`}
        confirmLabel={
          bulkDeleting
            ? 'Deleting…'
            : `Delete (${formatGb(selectedBackupBytes)})`
        }
        confirmTone="danger"
        busy={bulkDeleting}
        onConfirm={() => void handleBulkDeleteSelectedBackups()}
        onCancel={() => setConfirmBulkDelete(false)}
      />

      {/* Frosted Confirmation Dialog for Wipe Staging & Orphaned RemuxWork */}
      <FrostedConfirmDialog
        open={confirmPurgeAll}
        title={`Wipe staging backups & abandoned /remux-work (${combinedWipeGbLabel})?`}
        description="Recursively clears leftover staging backups and abandoned /remux-work job folders while strictly preserving /staging/sabnzbd (incomplete & complete), /staging/rdtclient, /staging/.mm-ssh-bridge, and active jobs. Media files in /media/* are never touched."
        confirmLabel={
          purgingAll ? 'Wiping…' : `Wipe Now (${combinedWipeGbLabel})`
        }
        confirmTone="danger"
        busy={purgingAll}
        onConfirm={() => void handlePurgeAllBackups()}
        onCancel={() => {
          setConfirmPurgeAll(false);
          setIncludeRemuxWorkOnWipe(true);
          setIncludeRemuxOutOnWipe(false);
        }}
      >
        <div className="space-y-2">
          <label className="flex items-start gap-2.5 p-3 rounded-[3px] border border-border bg-[var(--arena-bg)] cursor-pointer select-none">
            <input
              type="checkbox"
              checked={includeRemuxWorkOnWipe}
              disabled={purgingAll}
              onChange={(e) => setIncludeRemuxWorkOnWipe(e.target.checked)}
              className="mt-0.5 h-4 w-4 accent-[var(--arena-fg)] cursor-pointer"
            />
            <span className="text-[12px] text-foreground leading-snug">
              Wipe abandoned job folders in <span className="font-mono">/remux-work</span>{' '}
              (default on; active jobs and running FFmpeg PIDs are skipped)
              {remuxWorkBytes > 0 ? ` — ${formatGb(remuxWorkBytes)} on disk` : ''}
            </span>
          </label>

          <label className="flex items-start gap-2.5 p-3 rounded-[3px] border border-border bg-[var(--arena-bg)] cursor-pointer select-none">
            <input
              type="checkbox"
              checked={includeRemuxOutOnWipe}
              disabled={purgingAll}
              onChange={(e) => setIncludeRemuxOutOnWipe(e.target.checked)}
              className="mt-0.5 h-4 w-4 accent-[var(--arena-fg)] cursor-pointer"
            />
            <span className="text-[12px] text-foreground leading-snug">
              Also clear stale artifacts in <span className="font-mono">/remux-out</span> (opt-in)
              {remuxOutBytes > 0 ? ` — ${formatGb(remuxOutBytes)} on disk` : ''}
            </span>
          </label>
        </div>
      </FrostedConfirmDialog>
    </section>
  );
}
