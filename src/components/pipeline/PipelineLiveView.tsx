import {
  AlertTriangle,
  Archive,
  Check,
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  Code2,
  Copy,
  Download,
  Film,
  Music,
  Radio,
  RefreshCw,
  RotateCw,
  ShieldAlert,
  ShieldCheck,
  Tv,
  Wifi,
  WifiOff,
} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import {useMemo, useState} from 'react';
import type {PipelineStreamState} from '../../hooks/usePipelineStream';
import {reprobeVideoFiles} from '../../lib/api';
import {disclosureFadeVariants} from '../../lib/motion';
import {
  archiveAndClearQueue,
  archivePipelineTrace,
  fetchPipelineTraceDetail,
  normalizePipelineStage,
  triggerPipelineReconcile,
  triggerTraceArrRefresh,
  triggerTraceJellyfinScan,
  type CanonicalPipelineStage,
  type PipelineStageEntry,
  type PipelineTraceDetailResponse,
  type PipelineTraceRecord,
} from '../../lib/pipelineApi';
import {cn} from '../../lib/utils';
import {FluentProgressBar, FluentStatusBadge} from '../FluentControls';
import {ArchiveConfirmModal, ArchiveLogsDrawer} from './ArchiveLogsDrawer';

export interface PipelineLiveViewProps {
  stream: PipelineStreamState;
  onOpenSetup: () => void;
  onNotify: (message: string, tone?: 'success' | 'danger' | 'info') => void;
}

type TraceFilter = 'all' | 'active' | 'stalled' | 'ready' | 'failed';
type MediaFilter = 'all' | 'tv' | 'movie' | 'music';

const STAGE_STEPS = [
  {id: 'grab', label: 'Grab'},
  {id: 'download', label: 'Download'},
  {id: 'import', label: 'Import'},
  {id: 'remux', label: 'Remux'},
  {id: 'jellyfin', label: 'Jellyfin'},
] as const;

type StageStepId = (typeof STAGE_STEPS)[number]['id'];

function resolveStepIndex(stage?: string | null, canonical?: CanonicalPipelineStage | null): number {
  const s = canonical || normalizePipelineStage(stage);
  if (s === 'complete' || s === 'indexed') return 4;
  if (s === 'remuxing') return 3;
  if (s === 'importing' || s === 'imported') return 2;
  if (s === 'downloading' || s === 'downloaded') return 1;
  return 0;
}

function mapStageToStepId(stage?: string | null, canonical?: CanonicalPipelineStage | null): StageStepId {
  const idx = resolveStepIndex(stage, canonical);
  return STAGE_STEPS[idx].id;
}

function formatStageLabel(stage?: string | null, canonical?: CanonicalPipelineStage | null): string {
  const token = (stage || canonical || 'requested').trim();
  return token.replace(/_/g, ' ');
}

function formatClientLabel(client?: string | null): string {
  const raw = (client || '').trim().toLowerCase();
  if (!raw) return '*Arr';
  if (raw === 'sabnzbd' || raw === 'sab') return 'SABnzbd';
  if (raw === 'rdtclient' || raw === 'rdt-client' || raw === 'rdt' || raw === 'rdt_client') {
    return 'RdtClient';
  }
  if (raw === 'qbit' || raw === 'qbittorrent') return 'qBittorrent';
  if (raw === 'sonarr') return 'Sonarr';
  if (raw === 'radarr') return 'Radarr';
  if (raw === 'seerr' || raw === 'jellyseerr' || raw === 'overseerr') return 'Seerr';
  return client!.trim();
}

function formatMediaLabel(mediaType?: string | null): string {
  const mt = (mediaType || '').trim().toLowerCase();
  if (mt === 'tv' || mt === 'series') return 'TV';
  if (mt === 'movie' || mt === 'movies') return 'Movie';
  if (mt === 'music' || mt === 'audio') return 'Music';
  return 'Media';
}

function formatTime(iso?: string | null): string {
  if (!iso) return '—';
  const dt = new Date(iso);
  if (Number.isNaN(dt.getTime())) return iso;
  return dt.toLocaleTimeString(undefined, {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
}

function formatDuration(sec?: number | null): string | null {
  if (sec == null || !Number.isFinite(sec) || sec < 0) return null;
  if (sec < 1) return `${Math.round(sec * 1000)}ms`;
  if (sec < 60) return `${sec < 10 ? sec.toFixed(1) : Math.round(sec)}s`;
  const totalSec = Math.round(sec);
  const mins = Math.floor(totalSec / 60);
  const remSec = totalSec % 60;
  if (mins < 60) return remSec > 0 ? `${mins}m ${remSec}s` : `${mins}m`;
  const hrs = Math.floor(mins / 60);
  const remMins = mins % 60;
  return remMins > 0 ? `${hrs}h ${remMins}m` : `${hrs}h`;
}

function formatBytes(bytes?: number | null): string | null {
  if (bytes == null || !Number.isFinite(bytes) || bytes <= 0) return null;
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let val = bytes;
  let idx = 0;
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024;
    idx += 1;
  }
  return `${val >= 10 || idx === 0 ? val.toFixed(0) : val.toFixed(1)} ${units[idx]}`;
}

function computeStepDurations(
  history: PipelineStageEntry[],
  updatedAt?: string | null,
): Partial<Record<StageStepId, number>> {
  const totals: Partial<Record<StageStepId, number>> = {};
  if (!history || history.length === 0) return totals;

  for (let i = 0; i < history.length; i += 1) {
    const entry = history[i];
    const stepId = mapStageToStepId(entry.stage, entry.canonical_stage);
    let dur = typeof entry.duration_sec === 'number' && entry.duration_sec >= 0 ? entry.duration_sec : null;
    if (dur == null && entry.at) {
      const startMs = Date.parse(entry.at);
      const nextIso = history[i + 1]?.at || entry.completed_at || (i === history.length - 1 ? updatedAt : null);
      const endMs = nextIso ? Date.parse(nextIso) : NaN;
      if (Number.isFinite(startMs) && Number.isFinite(endMs) && endMs >= startMs) {
        dur = (endMs - startMs) / 1000;
      }
    }
    if (dur != null && Number.isFinite(dur) && dur >= 0) {
      totals[stepId] = (totals[stepId] ?? 0) + dur;
    }
  }
  return totals;
}

function computeTotalDurationSec(trace: PipelineTraceRecord): number | null {
  if (typeof trace.total_duration_sec === 'number' && Number.isFinite(trace.total_duration_sec)) {
    return trace.total_duration_sec;
  }
  const startMs = Date.parse(trace.created_at || '');
  const endMs = Date.parse(trace.updated_at || '');
  if (Number.isFinite(startMs) && Number.isFinite(endMs) && endMs >= startMs) {
    return (endMs - startMs) / 1000;
  }
  return null;
}

function rokuTone(status?: string | null): 'success' | 'warning' | 'danger' | 'info' | 'neutral' {
  if (status === 'DIRECT_PLAY_READY') return 'success';
  if (status === 'REMUX_AUDIO_ONLY') return 'info';
  if (status === 'REVIEW_REQUIRED' || status === 'VIDEO_TRANSCODE_NEEDED') return 'warning';
  if (status === 'CORRUPT_FILE') return 'danger';
  return 'neutral';
}

export function PipelineLiveView({
  stream,
  onOpenSetup,
  onNotify,
}: PipelineLiveViewProps) {
  const [filter, setFilter] = useState<TraceFilter>('all');
  const [mediaFilter, setMediaFilter] = useState<MediaFilter>('all');
  const [search, setSearch] = useState('');
  const [expandedId, setExpandedId] = useState<number | null>(null);
  const [rawPayloadsOpenId, setRawPayloadsOpenId] = useState<number | null>(null);
  const [copiedPayloadId, setCopiedPayloadId] = useState<number | null>(null);
  const [detailById, setDetailById] = useState<Record<number, PipelineTraceDetailResponse>>({});
  const [loadingDetailId, setLoadingDetailId] = useState<number | null>(null);
  const [retryingId, setRetryingId] = useState<number | null>(null);
  const [busyActionKey, setBusyActionKey] = useState<string | null>(null);
  const [reconciling, setReconciling] = useState(false);
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);
  const [clearing, setClearing] = useState(false);
  const [archiveRefreshSignal, setArchiveRefreshSignal] = useState(0);

  const activeDownloads = stream.downloads?.active_downloads ?? [];
  const activeRemuxCount = useMemo(
    () =>
      (stream.traces ?? []).filter(
        (t) =>
          t.status === 'active' &&
          (t.canonical_stage === 'remuxing' ||
            t.stage === 'remux_queued' ||
            t.stage === 'remuxing' ||
            t.stage === 'swapping'),
      ).length,
    [stream.traces],
  );

  const gatekeeperCompliant = stream.stackAudit?.gatekeeper_compliant ?? true;
  const gatekeeperViolations = stream.stackAudit?.gatekeeper_violations ?? [];
  const watchdogIndexers = stream.watchdogStatus?.indexers ?? [];
  const suspendedIndexersCount = watchdogIndexers.filter((i) => i.watchdog_suspended).length;

  const finishedTracesCount = useMemo(
    () => (stream.traces ?? []).filter((t) => t.status !== 'active' && t.status !== 'stalled').length,
    [stream.traces],
  );

  const filteredTraces = useMemo(() => {
    const q = search.trim().toLowerCase();
    return (stream.traces ?? []).filter((item) => {
      if (filter !== 'all') {
        if (filter === 'ready') {
          if (item.status !== 'ready' && item.canonical_stage !== 'complete') return false;
        } else if (item.status !== filter) {
          return false;
        }
      }
      if (mediaFilter !== 'all') {
        const mt = (item.media_type || '').toLowerCase();
        if (mediaFilter === 'tv' && mt !== 'tv' && mt !== 'series') return false;
        if (mediaFilter === 'movie' && mt !== 'movie' && mt !== 'movies') return false;
        if (mediaFilter === 'music' && mt !== 'music' && mt !== 'audio') return false;
      }
      if (q) {
        const hay = `${item.title} ${item.file_path || ''} ${item.download_path || ''} ${item.downloader_client || ''} ${item.source_client || ''} ${item.roku_status || ''} ${item.stage_reason || ''}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }, [stream.traces, filter, mediaFilter, search]);

  const ensureDetailLoaded = async (traceId: number) => {
    if (detailById[traceId]) return;
    setLoadingDetailId(traceId);
    try {
      const detail = await fetchPipelineTraceDetail(traceId);
      setDetailById((prev) => ({...prev, [traceId]: detail}));
    } catch {
      // Fallback gracefully to Layer 1 trace fields
    } finally {
      setLoadingDetailId((cur) => (cur === traceId ? null : cur));
    }
  };

  const toggleExpand = async (trace: PipelineTraceRecord) => {
    if (expandedId === trace.id) {
      setExpandedId(null);
      return;
    }
    setExpandedId(trace.id);
    await ensureDetailLoaded(trace.id);
  };

  const handleToggleRawPayloads = async (trace: PipelineTraceRecord) => {
    if (rawPayloadsOpenId === trace.id) {
      setRawPayloadsOpenId(null);
      return;
    }
    setRawPayloadsOpenId(trace.id);
    await ensureDetailLoaded(trace.id);
  };

  const handleCopyRawPayloads = async (trace: PipelineTraceRecord, jsonStr: string) => {
    try {
      await navigator.clipboard.writeText(jsonStr);
      setCopiedPayloadId(trace.id);
      window.setTimeout(() => {
        setCopiedPayloadId((cur) => (cur === trace.id ? null : cur));
      }, 1800);
    } catch {
      onNotify('Clipboard copy unavailable in this browser context', 'info');
    }
  };

  const handleTriggerArrRefresh = async (trace: PipelineTraceRecord) => {
    const key = `arr:${trace.id}`;
    setBusyActionKey(key);
    try {
      const res = await triggerTraceArrRefresh(trace.id);
      const targetsLabel = res.targets.length > 0 ? res.targets.join(', ') : 'none';
      onNotify(
        res.ok
          ? `Triggered Arr refresh (${targetsLabel}) for ${trace.title}`
          : `Arr refresh completed with warnings (${targetsLabel})`,
        res.ok ? 'success' : 'info',
      );
      await stream.refreshNow();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Arr refresh failed', 'danger');
    } finally {
      setBusyActionKey((cur) => (cur === key ? null : cur));
    }
  };

  const handleTriggerJellyfinScan = async (trace: PipelineTraceRecord) => {
    const key = `jf:${trace.id}`;
    setBusyActionKey(key);
    try {
      const res = await triggerTraceJellyfinScan(trace.id);
      onNotify(
        `Triggered Jellyfin ${res.scope} scan for ${trace.title}`,
        'success',
      );
      await stream.refreshNow();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Jellyfin scan failed', 'danger');
    } finally {
      setBusyActionKey((cur) => (cur === key ? null : cur));
    }
  };

  const handleArchiveSingleTrace = async (trace: PipelineTraceRecord) => {
    const key = `archive:${trace.id}`;
    setBusyActionKey(key);
    try {
      const res = await archivePipelineTrace(trace.id);
      stream.removeTraceLocal(trace.id);
      if (expandedId === trace.id) setExpandedId(null);
      if (rawPayloadsOpenId === trace.id) setRawPayloadsOpenId(null);
      setArchiveRefreshSignal((v) => v + 1);
      onNotify(`Archived "${trace.title}" to ${res.archive_filename}`, 'success');
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Unable to archive trace', 'danger');
    } finally {
      setBusyActionKey((cur) => (cur === key ? null : cur));
    }
  };

  const handleRetryTrace = async (trace: PipelineTraceRecord) => {
    if (!trace.video_file_id) {
      onNotify('No video file record is linked to this trace yet', 'info');
      return;
    }
    setRetryingId(trace.id);
    try {
      await reprobeVideoFiles([trace.video_file_id]);
      onNotify(`Re-probed ${trace.title}`, 'success');
      await stream.refreshNow();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Retry failed', 'danger');
    } finally {
      setRetryingId(null);
    }
  };

  const handleClearFinished = async () => {
    setClearing(true);
    try {
      const res = await archiveAndClearQueue({
        scope: 'pipeline_traces',
        include_queued: false,
        actor: 'ui',
        note: 'Cleared finished pipeline traces from Pipeline Live view',
      });
      onNotify(res.message, res.cleared_count > 0 ? 'success' : 'info');
      setConfirmClearOpen(false);
      setExpandedId(null);
      setRawPayloadsOpenId(null);
      setArchiveRefreshSignal((v) => v + 1);
      await stream.refreshNow();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Unable to clear pipeline traces', 'danger');
    } finally {
      setClearing(false);
    }
  };

  const handleReconcileStale = async () => {
    setReconciling(true);
    try {
      const res = await triggerPipelineReconcile();
      const summary =
        res.checked === 0
          ? 'No stale traces found'
          : `Reconciled ${res.checked} stale trace${res.checked === 1 ? '' : 's'}: ${res.auto_completed} completed, ${res.marked_stalled} stalled`;
      onNotify(summary, res.marked_stalled > 0 ? 'info' : 'success');
      await stream.refreshNow();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Reconciliation failed', 'danger');
    } finally {
      setReconciling(false);
    }
  };

  const sseLabel =
    stream.connectionState === 'live'
      ? 'Live'
      : stream.connectionState === 'reconnecting'
        ? 'Polling'
        : 'Fallback';

  return (
    <div className="space-y-5">
      {/* Top Monochrome Status Rail */}
      <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-5 gap-2.5">
        <div className="fluent-card p-3 space-y-1">
          <div className="text-[11px] text-muted-foreground">Active Downloads</div>
          <div className="text-[20px] font-semibold text-foreground tabular-nums leading-tight">
            {activeDownloads.length}
          </div>
          <div className="text-[11px] text-muted-foreground truncate">
            SABnzbd / RdtClient
          </div>
        </div>

        <div className="fluent-card p-3 space-y-1">
          <div className="text-[11px] text-muted-foreground">Remux Queue</div>
          <div className="text-[20px] font-semibold text-foreground tabular-nums leading-tight">
            {activeRemuxCount}
          </div>
          <div className="text-[11px] text-muted-foreground truncate tabular-nums">
            {stream.traceCounts.active} active trace{stream.traceCounts.active === 1 ? '' : 's'}
          </div>
        </div>

        <button
          type="button"
          onClick={onOpenSetup}
          className="fluent-card p-3 space-y-1 text-left hover:bg-[var(--fluent-layer-1-hover)] transition-colors cursor-pointer"
        >
          <div className="text-[11px] text-muted-foreground">Gatekeeper Status</div>
          <div className="flex items-center gap-1.5 text-[14px] font-semibold leading-tight pt-0.5">
            {gatekeeperCompliant ? (
              <>
                <ShieldCheck className="h-4 w-4 text-[var(--fluent-success)] shrink-0" aria-hidden="true" />
                <span className="text-[var(--fluent-success)] truncate">Protected</span>
              </>
            ) : (
              <>
                <ShieldAlert className="h-4 w-4 text-[var(--fluent-warning)] shrink-0" aria-hidden="true" />
                <span className="text-[var(--fluent-warning)] truncate">Drift Detected</span>
              </>
            )}
          </div>
          <div className="text-[11px] text-muted-foreground truncate tabular-nums">
            {gatekeeperCompliant
              ? 'Jellyfin onDownload off'
              : `${gatekeeperViolations.length} violation${gatekeeperViolations.length === 1 ? '' : 's'} — Fix`}
          </div>
        </button>

        <div className="fluent-card p-3 space-y-1">
          <div className="text-[11px] text-muted-foreground">Watchdog Health</div>
          <div className="text-[14px] font-semibold text-foreground tabular-nums leading-tight pt-0.5">
            {stream.watchdogStatus?.configured === false
              ? 'Unconfigured'
              : suspendedIndexersCount > 0
                ? `${suspendedIndexersCount} Suspended`
                : 'Nominal'}
          </div>
          <div className="text-[11px] text-muted-foreground truncate tabular-nums">
            {watchdogIndexers.length} indexer{watchdogIndexers.length === 1 ? '' : 's'} tracked
          </div>
        </div>

        <div className="fluent-card p-3 space-y-1 col-span-2 sm:col-span-1">
          <div className="text-[11px] text-muted-foreground">Pipeline Stream</div>
          <div className="flex items-center gap-1.5 text-[14px] font-semibold leading-tight pt-0.5">
            {stream.connectionState === 'live' ? (
              <Wifi className="h-4 w-4 text-[var(--fluent-success)] shrink-0" aria-hidden="true" />
            ) : (
              <WifiOff
                className={cn(
                  'h-4 w-4 shrink-0',
                  stream.connectionState === 'reconnecting'
                    ? 'text-[var(--fluent-warning)]'
                    : 'text-[var(--fluent-danger)]',
                )}
                aria-hidden="true"
              />
            )}
            <span
              className={cn(
                stream.connectionState === 'live'
                  ? 'text-[var(--fluent-success)]'
                  : stream.connectionState === 'reconnecting'
                    ? 'text-[var(--fluent-warning)]'
                    : 'text-[var(--fluent-danger)]',
              )}
            >
              {sseLabel}
            </span>
          </div>
          <div className="text-[11px] text-muted-foreground truncate tabular-nums">
            {stream.transportMode === 'polling'
              ? '10s polling fallback'
              : stream.lastEventAt
                ? `Updated ${formatTime(stream.lastEventAt)}`
                : '/api/pipeline/stream'}
          </div>
        </div>
      </div>

      {/* Active Downloads Strip (only rendered when download clients report active items) */}
      {activeDownloads.length > 0 && (
        <div className="fluent-card overflow-hidden">
          <div className="px-4 py-2.5 border-b border-border flex items-center justify-between gap-2">
            <div className="flex items-center gap-2 text-[13px] font-semibold text-foreground">
              <Download className="h-4 w-4 text-[var(--fluent-accent)]" aria-hidden="true" />
              <span>Active Downloads</span>
            </div>
            <span className="text-[11px] text-muted-foreground tabular-nums">
              {activeDownloads.length} in flight
            </span>
          </div>
          <div className="divide-y divide-border">
            {activeDownloads.map((dl) => (
              <div key={`${dl.client}-${dl.external_id}`} className="p-3.5 space-y-2">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="min-w-0">
                    <div className="text-[13px] font-medium text-foreground truncate">
                      {dl.title}
                    </div>
                    <div className="text-[11px] text-muted-foreground flex flex-wrap items-center gap-1.5">
                      <span>{formatClientLabel(dl.client)}</span>
                      {dl.category && (
                        <>
                          <span aria-hidden="true">·</span>
                          <span>{dl.category}</span>
                        </>
                      )}
                      {dl.speed_label && (
                        <>
                          <span aria-hidden="true">·</span>
                          <span className="tabular-nums">{dl.speed_label}</span>
                        </>
                      )}
                      {dl.eta_label && (
                        <>
                          <span aria-hidden="true">·</span>
                          <span className="tabular-nums">ETA {dl.eta_label}</span>
                        </>
                      )}
                    </div>
                  </div>
                  <span className="font-mono text-[12px] font-semibold text-foreground tabular-nums">
                    {Math.round(dl.progress_pct)}%
                  </span>
                </div>
                <FluentProgressBar value={dl.progress_pct} tone="info" />
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Filter & Maintenance Bar */}
      <div className="space-y-2.5">
        <div className="flex flex-col lg:flex-row lg:items-center justify-between gap-2.5">
          <div className="flex flex-wrap items-center gap-2">
            {/* Lifecycle Segmented Filter */}
            <div
              role="group"
              aria-label="Filter by pipeline status"
              className="flex items-center gap-1 p-1 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] overflow-x-auto max-w-full"
            >
              {(
                [
                  {id: 'all', label: 'All', count: stream.traceCounts.all ?? 0},
                  {id: 'active', label: 'Active', count: stream.traceCounts.active ?? 0},
                  {id: 'stalled', label: 'Stalled', count: stream.traceCounts.stalled ?? 0},
                  {id: 'ready', label: 'Completed', count: stream.traceCounts.ready ?? 0},
                  {id: 'failed', label: 'Failed', count: stream.traceCounts.failed ?? 0},
                ] as const
              ).map((tab) => {
                const active = filter === tab.id;
                return (
                  <button
                    key={tab.id}
                    type="button"
                    onClick={() => setFilter(tab.id)}
                    className={cn(
                      'min-h-[34px] px-2.5 rounded-[6px] text-[12px] font-medium whitespace-nowrap shrink-0 cursor-pointer transition-colors inline-flex items-center gap-1.5',
                      active
                        ? 'bg-[var(--fluent-layer-1-hover)] text-foreground border border-[var(--fluent-border-strong)]'
                        : 'text-muted-foreground hover:text-foreground border border-transparent',
                    )}
                  >
                    <span>{tab.label}</span>
                    <span className="tabular-nums text-[11px] opacity-75">{tab.count}</span>
                  </button>
                );
              })}
            </div>

            {/* Media Type Segmented Filter */}
            <div
              role="group"
              aria-label="Filter by media type"
              className="flex items-center gap-1 p-1 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] overflow-x-auto max-w-full"
            >
              {(
                [
                  {id: 'all', label: 'All Media', count: stream.mediaCounts.all ?? 0},
                  {id: 'tv', label: 'TV', count: stream.mediaCounts.tv ?? 0},
                  {id: 'movie', label: 'Movies', count: stream.mediaCounts.movie ?? 0},
                  {id: 'music', label: 'Music', count: stream.mediaCounts.music ?? 0},
                ] as const
              ).map((tab) => {
                const active = mediaFilter === tab.id;
                return (
                  <button
                    key={tab.id}
                    type="button"
                    onClick={() => setMediaFilter(tab.id)}
                    className={cn(
                      'min-h-[34px] px-2.5 rounded-[6px] text-[12px] font-medium whitespace-nowrap shrink-0 cursor-pointer transition-colors inline-flex items-center gap-1.5',
                      active
                        ? 'bg-[var(--fluent-layer-1-hover)] text-foreground border border-[var(--fluent-border-strong)]'
                        : 'text-muted-foreground hover:text-foreground border border-transparent',
                    )}
                  >
                    <span>{tab.label}</span>
                    <span className="tabular-nums text-[11px] opacity-75">{tab.count}</span>
                  </button>
                );
              })}
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="Filter traces…"
              aria-label="Filter pipeline traces"
              className="fluent-input min-h-[38px] px-3 text-[12px] flex-1 sm:w-[180px]"
            />
            <button
              type="button"
              disabled={reconciling}
              onClick={() => void handleReconcileStale()}
              className="fluent-btn-secondary min-h-[38px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-45 whitespace-nowrap shrink-0"
            >
              <RotateCw
                className={cn('h-3.5 w-3.5', reconciling && 'animate-spin')}
                aria-hidden="true"
              />
              <span>{reconciling ? 'Reconciling…' : 'Reconcile Stale'}</span>
            </button>
            <button
              type="button"
              disabled={finishedTracesCount === 0 || clearing}
              onClick={() => setConfirmClearOpen(true)}
              className="fluent-btn-secondary min-h-[38px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-45 whitespace-nowrap shrink-0"
            >
              <Archive className="h-3.5 w-3.5" aria-hidden="true" />
              <span>Archive &amp; Clear ({finishedTracesCount})</span>
            </button>
            <button
              type="button"
              onClick={() => void stream.refreshNow()}
              className="fluent-btn-secondary min-h-[38px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer whitespace-nowrap shrink-0"
            >
              <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
              <span>Refresh</span>
            </button>
          </div>
        </div>
      </div>

      {/* Unified Trace Cards (Layer 1 + Inline Actions + Collapsible Raw Payloads + Layer 2 Inspector) */}
      {stream.loading && stream.traces.length === 0 ? (
        <div className="fluent-card p-6 text-[13px] text-muted-foreground">
          Connecting to live pipeline stream…
        </div>
      ) : filteredTraces.length === 0 ? (
        <div className="fluent-card p-8 text-center space-y-2">
          <p className="text-[14px] font-medium text-foreground">No pipeline traces in this view</p>
          <p className="text-[12px] text-muted-foreground max-w-md mx-auto">
            Incoming downloads from SABnzbd/RdtClient and imports from Sonarr/Radarr appear here in real time.
          </p>
        </div>
      ) : (
        <div className="space-y-3">
          {filteredTraces.map((trace) => {
            const expanded = expandedId === trace.id;
            const rawOpen = rawPayloadsOpenId === trace.id;
            const detail = detailById[trace.id];
            const canonicalStage =
              trace.canonical_stage || normalizePipelineStage(trace.stage, trace.status);
            const activeStepIdx = resolveStepIndex(trace.stage, canonicalStage);
            const isFailed = trace.status === 'failed' || canonicalStage === 'failed';
            const isStalled = trace.status === 'stalled' || canonicalStage === 'stalled';
            const isReady = trace.status === 'ready' || canonicalStage === 'complete';
            const mtLower = (trace.media_type || '').toLowerCase();
            const MediaIcon = mtLower === 'tv' ? Tv : mtLower === 'music' ? Music : Film;
            const stepDurations = computeStepDurations(trace.stage_history, trace.updated_at);
            const totalElapsedLabel = formatDuration(computeTotalDurationSec(trace));
            const sizeLabel = formatBytes(trace.download_size_bytes);
            const sourceClientLabel = formatClientLabel(
              trace.downloader_client || trace.source_client,
            );
            const arrBusy = busyActionKey === `arr:${trace.id}`;
            const jfBusy = busyActionKey === `jf:${trace.id}`;
            const archiveBusy = busyActionKey === `archive:${trace.id}`;

            const rawPayloadDocument = detail?.raw_payloads ?? {
              downloader_hook: trace.raw_hook_payload ?? null,
              arr_webhook: detail?.arr_event ?? null,
              trace_metadata: {
                id: trace.id,
                trace_key: trace.trace_key,
                media_type: trace.media_type,
                downloader_client: trace.downloader_client,
                download_id: trace.download_id,
                download_path: trace.download_path,
                download_size_bytes: trace.download_size_bytes,
                canonical_stage: canonicalStage,
                status: trace.status,
              },
            };
            const rawPayloadJson = rawOpen ? JSON.stringify(rawPayloadDocument, null, 2) : '';

            return (
              <div key={trace.id} className="fluent-card overflow-hidden">
                {/* Layer 1 Summary Row */}
                <button
                  type="button"
                  onClick={() => void toggleExpand(trace)}
                  aria-expanded={expanded}
                  className="w-full p-4 text-left hover:bg-[var(--fluent-layer-1-hover)] transition-colors cursor-pointer space-y-3"
                >
                  <div className="flex items-start justify-between gap-3">
                    <div className="min-w-0 space-y-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <MediaIcon className="h-4 w-4 text-muted-foreground shrink-0" aria-hidden="true" />
                        <span className="text-[14px] font-semibold text-foreground break-words">
                          {trace.title}
                        </span>
                      </div>
                      <div className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] text-muted-foreground">
                        <span>{formatMediaLabel(trace.media_type)}</span>
                        <span aria-hidden="true">·</span>
                        <span className="font-medium text-foreground/85">{sourceClientLabel}</span>
                        {sizeLabel && (
                          <>
                            <span aria-hidden="true">·</span>
                            <span className="font-mono tabular-nums">{sizeLabel}</span>
                          </>
                        )}
                        {totalElapsedLabel && (
                          <>
                            <span aria-hidden="true">·</span>
                            <span className="font-mono tabular-nums">Elapsed {totalElapsedLabel}</span>
                          </>
                        )}
                        <span aria-hidden="true">·</span>
                        <span className="tabular-nums">Updated {formatTime(trace.updated_at)}</span>
                        {trace.jellyfin_status_code && (
                          <>
                            <span aria-hidden="true">·</span>
                            <span className="tabular-nums text-[var(--fluent-success)]">
                              Jellyfin HTTP {trace.jellyfin_status_code}
                            </span>
                          </>
                        )}
                      </div>
                    </div>

                    <div className="flex items-center gap-2 shrink-0">
                      {isStalled && (
                        <FluentStatusBadge tone="warning">Stalled</FluentStatusBadge>
                      )}
                      {trace.roku_status && (
                        <FluentStatusBadge tone={rokuTone(trace.roku_status)}>
                          {trace.roku_status === 'DIRECT_PLAY_READY'
                            ? 'Direct Play'
                            : trace.roku_status === 'REMUX_AUDIO_ONLY'
                              ? 'Audio Remux'
                              : trace.roku_status.replace(/_/g, ' ')}
                        </FluentStatusBadge>
                      )}
                      {expanded ? (
                        <ChevronUp className="h-4 w-4 text-muted-foreground" aria-hidden="true" />
                      ) : (
                        <ChevronDown className="h-4 w-4 text-muted-foreground" aria-hidden="true" />
                      )}
                    </div>
                  </div>

                  {/* Horizontal Stage Progression with Per-Stage Elapsed Durations */}
                  <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-[11px]">
                    {STAGE_STEPS.map((step, idx) => {
                      const done = isReady || idx < activeStepIdx;
                      const current = !isReady && !isFailed && !isStalled && idx === activeStepIdx;
                      const durLabel = formatDuration(stepDurations[step.id]);
                      return (
                        <span
                          key={step.id}
                          className={cn(
                            'inline-flex items-center gap-1',
                            isFailed && idx === activeStepIdx
                              ? 'text-[var(--fluent-danger)] font-semibold'
                              : isStalled && idx === activeStepIdx
                                ? 'text-[var(--fluent-warning)] font-semibold'
                                : current
                                  ? 'text-[var(--fluent-accent)] font-semibold'
                                  : done
                                    ? 'text-[var(--fluent-success)]'
                                    : 'text-muted-foreground',
                          )}
                        >
                          {done && !current ? (
                            <CheckCircle2 className="h-3 w-3 shrink-0" aria-hidden="true" />
                          ) : (isFailed || isStalled) && idx === activeStepIdx ? (
                            <AlertTriangle className="h-3 w-3 shrink-0" aria-hidden="true" />
                          ) : null}
                          <span>{step.label}</span>
                          {durLabel && (done || current) && (
                            <span className="font-mono text-[10px] opacity-75 tabular-nums">
                              {durLabel}
                            </span>
                          )}
                          {idx < STAGE_STEPS.length - 1 && (
                            <span aria-hidden="true" className="text-border-strong pl-0.5">
                              →
                            </span>
                          )}
                        </span>
                      );
                    })}
                  </div>

                  <div className="space-y-1">
                    <FluentProgressBar
                      value={isReady ? 100 : trace.progress_pct}
                      tone={isFailed ? 'danger' : isStalled ? 'warning' : isReady ? 'success' : 'info'}
                    />
                    <div className="flex items-center justify-between gap-2 text-[11px] text-muted-foreground tabular-nums">
                      <span className="truncate">
                        <span className="capitalize">
                          {formatStageLabel(trace.stage, canonicalStage)}
                        </span>
                        {trace.stage_reason ? ` — ${trace.stage_reason}` : ''}
                      </span>
                      <span className="font-mono shrink-0">
                        {Math.round(isReady ? 100 : trace.progress_pct)}%
                      </span>
                    </div>
                  </div>
                </button>

                {/* Inline Operator Action Strip */}
                <div className="px-4 py-2 border-t border-border bg-[var(--fluent-canvas)]/25 flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <button
                      type="button"
                      disabled={arrBusy || mtLower === 'music'}
                      onClick={() => void handleTriggerArrRefresh(trace)}
                      title={
                        mtLower === 'music'
                          ? 'Sonarr/Radarr refresh does not apply to music traces'
                          : 'Send RefreshMonitoredDownloads to Sonarr/Radarr'
                      }
                      className="fluent-btn-secondary min-h-[30px] px-2.5 text-[11.5px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-45 whitespace-nowrap shrink-0"
                    >
                      <RotateCw
                        className={cn('h-3 w-3', arrBusy && 'animate-spin')}
                        aria-hidden="true"
                      />
                      <span>{arrBusy ? 'Refreshing Arr…' : 'Trigger Arr Refresh'}</span>
                    </button>

                    <button
                      type="button"
                      disabled={jfBusy}
                      onClick={() => void handleTriggerJellyfinScan(trace)}
                      className="fluent-btn-secondary min-h-[30px] px-2.5 text-[11.5px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-45 whitespace-nowrap shrink-0"
                    >
                      <Radio
                        className={cn('h-3 w-3', jfBusy && 'animate-pulse')}
                        aria-hidden="true"
                      />
                      <span>{jfBusy ? 'Scanning Jellyfin…' : 'Trigger Jellyfin Scan'}</span>
                    </button>

                    <button
                      type="button"
                      aria-expanded={rawOpen}
                      onClick={() => void handleToggleRawPayloads(trace)}
                      className={cn(
                        'fluent-btn-secondary min-h-[30px] px-2.5 text-[11.5px] font-medium inline-flex items-center gap-1.5 cursor-pointer whitespace-nowrap shrink-0',
                        rawOpen && 'border-[var(--fluent-border-strong)] text-foreground',
                      )}
                    >
                      <Code2 className="h-3 w-3" aria-hidden="true" />
                      <span>{rawOpen ? 'Hide Raw Payloads' : 'View Raw Payloads'}</span>
                    </button>
                  </div>

                  <button
                    type="button"
                    disabled={archiveBusy}
                    onClick={() => void handleArchiveSingleTrace(trace)}
                    className="fluent-btn-secondary min-h-[30px] px-2.5 text-[11.5px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-45 whitespace-nowrap shrink-0"
                  >
                    <Archive className="h-3 w-3" aria-hidden="true" />
                    <span>{archiveBusy ? 'Archiving…' : 'Dismiss / Archive'}</span>
                  </button>
                </div>

                {/* Inline Collapsible Raw Payloads JSON Panel */}
                <AnimatePresence initial={false}>
                  {rawOpen && (
                    <motion.div
                      variants={disclosureFadeVariants}
                      initial="initial"
                      animate="animate"
                      exit="exit"
                      className="border-t border-border p-4 space-y-2 bg-[var(--fluent-canvas)]/55"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="text-[11px] font-medium text-muted-foreground">
                          Sanitized Webhook &amp; Hook Payloads (Trace #{trace.id})
                        </span>
                        <button
                          type="button"
                          onClick={() => void handleCopyRawPayloads(trace, rawPayloadJson)}
                          className="fluent-btn-secondary min-h-[28px] px-2 text-[11px] font-medium inline-flex items-center gap-1 cursor-pointer whitespace-nowrap shrink-0"
                        >
                          {copiedPayloadId === trace.id ? (
                            <>
                              <Check className="h-3 w-3 text-[var(--fluent-success)]" aria-hidden="true" />
                              <span>Copied</span>
                            </>
                          ) : (
                            <>
                              <Copy className="h-3 w-3" aria-hidden="true" />
                              <span>Copy JSON</span>
                            </>
                          )}
                        </button>
                      </div>
                      {loadingDetailId === trace.id && !detail ? (
                        <div className="text-[11px] text-muted-foreground">
                          Loading full trace payloads…
                        </div>
                      ) : (
                        <pre className="font-mono text-[11px] leading-relaxed text-foreground bg-[var(--fluent-layer-1)] border border-border rounded-[6px] p-3 overflow-x-auto max-h-[320px] overflow-y-auto">
                          {rawPayloadJson}
                        </pre>
                      )}
                    </motion.div>
                  )}
                </AnimatePresence>

                {/* Layer 2 In-Place Trace Inspector (stationary opacity fade) */}
                <AnimatePresence initial={false}>
                  {expanded && (
                    <motion.div
                      variants={disclosureFadeVariants}
                      initial="initial"
                      animate="animate"
                      exit="exit"
                      className="border-t border-border p-4 space-y-4 bg-[var(--fluent-canvas)]/35"
                    >
                      <div className="grid grid-cols-1 md:grid-cols-2 gap-3 text-[12px]">
                        <div className="space-y-1">
                          <div className="text-[11px] text-muted-foreground">Translated Container Path</div>
                          <div className="font-mono text-[11.5px] text-foreground break-all">
                            {trace.file_path || trace.download_path || 'Pending *Arr import'}
                          </div>
                          {trace.download_path && trace.file_path && trace.download_path !== trace.file_path && (
                            <div className="font-mono text-[10.5px] text-muted-foreground break-all">
                              Staging: {trace.download_path}
                            </div>
                          )}
                        </div>

                        <div className="space-y-1">
                          <div className="text-[11px] text-muted-foreground">Verification &amp; Sync</div>
                          <div className="flex flex-wrap items-center gap-x-2.5 gap-y-1 tabular-nums text-foreground">
                            <span>Trace #{trace.id}</span>
                            {trace.download_id && (
                              <>
                                <span aria-hidden="true">·</span>
                                <span className="font-mono text-[11px] text-muted-foreground">
                                  ID {trace.download_id.slice(0, 18)}
                                </span>
                              </>
                            )}
                            <span aria-hidden="true">·</span>
                            <span>
                              Jellyfin:{' '}
                              {trace.jellyfin_refreshed
                                ? `Refreshed (HTTP ${trace.jellyfin_status_code ?? 204})`
                                : 'Held by Gatekeeper'}
                            </span>
                            {trace.remux_job_id && (
                              <>
                                <span aria-hidden="true">·</span>
                                <span>Remux Job #{trace.remux_job_id}</span>
                              </>
                            )}
                          </div>
                        </div>
                      </div>

                      {loadingDetailId === trace.id && (
                        <div className="text-[11px] text-muted-foreground">
                          Loading linked job &amp; stream metadata…
                        </div>
                      )}

                      {detail?.remux_job && (
                        <div className="text-[11.5px] text-muted-foreground border border-border rounded-[8px] p-3 flex flex-wrap items-center justify-between gap-2 tabular-nums">
                          <span>
                            FFmpeg Stage:{' '}
                            <strong className="text-foreground">
                              {String(detail.remux_job.stage || detail.remux_job.status || '—')}
                            </strong>
                          </span>
                          <span>
                            Speed:{' '}
                            <strong className="text-foreground">
                              {String(detail.remux_job.speed || '—')}
                            </strong>
                          </span>
                          <span>
                            Verification:{' '}
                            <strong className="text-foreground">
                              {String(detail.remux_job.verification_summary || 'Pending')}
                            </strong>
                          </span>
                        </div>
                      )}

                      {trace.stage_history && trace.stage_history.length > 0 && (
                        <div className="space-y-1.5">
                          <div className="text-[11px] font-medium text-muted-foreground">
                            Stage Timeline
                          </div>
                          <div className="divide-y divide-border border border-border rounded-[8px] overflow-hidden">
                            {trace.stage_history.map((entry, idx) => {
                              const entryDur = formatDuration(entry.duration_sec);
                              return (
                                <div
                                  key={`${trace.id}-st-${idx}`}
                                  className="px-3 py-2 flex flex-col sm:flex-row sm:items-center justify-between gap-1 text-[11.5px] bg-[var(--fluent-layer-1)]"
                                >
                                  <div className="flex flex-wrap items-center gap-2 min-w-0">
                                    <span className="font-medium text-foreground capitalize">
                                      {formatStageLabel(entry.stage, entry.canonical_stage)}
                                    </span>
                                    {entry.detail && (
                                      <span className="text-muted-foreground break-words">
                                        {entry.detail}
                                      </span>
                                    )}
                                  </div>
                                  <div className="flex items-center gap-2 font-mono text-[11px] text-muted-foreground tabular-nums shrink-0">
                                    {entryDur && <span>{entryDur}</span>}
                                    <span>{formatTime(entry.at)}</span>
                                  </div>
                                </div>
                              );
                            })}
                          </div>
                        </div>
                      )}

                      {isStalled && trace.stage_reason && !trace.error_message && (
                        <div className="p-3 rounded-[8px] border border-[var(--fluent-warning-border,var(--border))] bg-[var(--fluent-warning-surface,var(--fluent-layer-1))] flex flex-col sm:flex-row sm:items-center justify-between gap-2">
                          <div className="text-[12px] text-[var(--fluent-warning)] break-words">
                            Stalled: {trace.stage_reason}
                          </div>
                          {trace.reconciled_at && (
                            <span className="font-mono text-[11px] text-muted-foreground tabular-nums shrink-0">
                              Checked {formatTime(trace.reconciled_at)}
                            </span>
                          )}
                        </div>
                      )}

                      {trace.error_message && (
                        <div className="p-3 rounded-[8px] border border-[var(--fluent-danger-border)] bg-[var(--fluent-danger-surface)] flex flex-col sm:flex-row sm:items-center justify-between gap-3">
                          <div className="text-[12px] text-[var(--fluent-danger)] break-words">
                            {trace.error_message}
                          </div>
                          {trace.video_file_id && (
                            <button
                              type="button"
                              disabled={retryingId === trace.id}
                              onClick={() => void handleRetryTrace(trace)}
                              className="fluent-btn-secondary min-h-[38px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 shrink-0 cursor-pointer disabled:opacity-50"
                            >
                              <RotateCw
                                className={cn(
                                  'h-3.5 w-3.5',
                                  retryingId === trace.id && 'animate-spin',
                                )}
                                aria-hidden="true"
                              />
                              <span>{retryingId === trace.id ? 'Retrying…' : 'Retry Probe'}</span>
                            </button>
                          )}
                        </div>
                      )}
                    </motion.div>
                  )}
                </AnimatePresence>
              </div>
            );
          })}
        </div>
      )}

      {/* Saved Archive Logs Drawer */}
      <ArchiveLogsDrawer
        scope="pipeline_traces"
        refreshSignal={archiveRefreshSignal}
        title="Saved Pipeline Trace Archive Logs"
      />

      <ArchiveConfirmModal
        open={confirmClearOpen}
        title={`Archive and clear ${finishedTracesCount} finished trace${finishedTracesCount === 1 ? '' : 's'}?`}
        description="Every finished trace (Completed, Failed, or Skipped) will be saved to a timestamped JSON archive log before clearing it from the live list. Active in-flight traces remain untouched."
        confirmLabel={clearing ? 'Archiving…' : 'Archive & Clear'}
        busy={clearing}
        onConfirm={() => void handleClearFinished()}
        onCancel={() => setConfirmClearOpen(false)}
      />
    </div>
  );
}
