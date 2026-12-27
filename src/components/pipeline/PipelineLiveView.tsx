import {
  AlertTriangle,
  Archive,
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  Download,
  Film,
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
  fetchPipelineTraceDetail,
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

type TraceFilter = 'all' | 'active' | 'ready' | 'failed';

const STAGE_STEPS = [
  {id: 'download', label: 'Download', match: ['downloading', 'downloaded', 'arr_refresh_triggered']},
  {id: 'import', label: 'Import', match: ['imported']},
  {id: 'probe', label: 'Probe', match: ['probing']},
  {id: 'remux', label: 'Remux', match: ['remux_queued', 'remuxing', 'swapping']},
  {id: 'jellyfin', label: 'Jellyfin', match: ['jellyfin_refreshing', 'ready']},
] as const;

function resolveStepIndex(stage: string): number {
  const s = (stage || '').toLowerCase();
  if (s === 'ready') return 4;
  if (s === 'jellyfin_refreshing') return 4;
  if (s === 'remux_queued' || s === 'remuxing' || s === 'swapping') return 3;
  if (s === 'probing') return 2;
  if (s === 'imported') return 1;
  return 0;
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
  const [search, setSearch] = useState('');
  const [expandedId, setExpandedId] = useState<number | null>(null);
  const [detailById, setDetailById] = useState<Record<number, PipelineTraceDetailResponse>>({});
  const [loadingDetailId, setLoadingDetailId] = useState<number | null>(null);
  const [retryingId, setRetryingId] = useState<number | null>(null);
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);
  const [clearing, setClearing] = useState(false);
  const [archiveRefreshSignal, setArchiveRefreshSignal] = useState(0);

  const activeDownloads = stream.downloads?.active_downloads ?? [];
  const activeRemuxCount = useMemo(
    () =>
      (stream.traces ?? []).filter(
        (t) =>
          t.status === 'active' &&
          (t.stage === 'remux_queued' || t.stage === 'remuxing' || t.stage === 'swapping'),
      ).length,
    [stream.traces],
  );

  const gatekeeperCompliant = stream.stackAudit?.gatekeeper_compliant ?? true;
  const gatekeeperViolations = stream.stackAudit?.gatekeeper_violations ?? [];
  const watchdogIndexers = stream.watchdogStatus?.indexers ?? [];
  const suspendedIndexersCount = watchdogIndexers.filter((i) => i.watchdog_suspended).length;

  const finishedTracesCount = useMemo(
    () => (stream.traces ?? []).filter((t) => t.status !== 'active').length,
    [stream.traces],
  );

  const filteredTraces = useMemo(() => {
    const q = search.trim().toLowerCase();
    return (stream.traces ?? []).filter((item) => {
      if (filter !== 'all' && item.status !== filter) return false;
      if (q) {
        const hay = `${item.title} ${item.file_path || ''} ${item.source_client || ''} ${item.roku_status || ''}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }, [stream.traces, filter, search]);

  const toggleExpand = async (trace: PipelineTraceRecord) => {
    if (expandedId === trace.id) {
      setExpandedId(null);
      return;
    }
    setExpandedId(trace.id);
    if (!detailById[trace.id]) {
      setLoadingDetailId(trace.id);
      try {
        const detail = await fetchPipelineTraceDetail(trace.id);
        setDetailById((prev) => ({...prev, [trace.id]: detail}));
      } catch {
        // Layer 2 still renders inline fields from Layer 1 trace
      } finally {
        setLoadingDetailId(null);
      }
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
      setArchiveRefreshSignal((v) => v + 1);
      await stream.refreshNow();
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Unable to clear pipeline traces', 'danger');
    } finally {
      setClearing(false);
    }
  };

  const sseLabel =
    stream.connectionState === 'live'
      ? 'Live'
      : stream.connectionState === 'reconnecting'
        ? 'Reconnecting'
        : 'Offline';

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
            SABnzbd / RDT-Client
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
          <div className="text-[11px] text-muted-foreground">SSE Stream</div>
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
            {stream.lastEventAt ? `Updated ${formatTime(stream.lastEventAt)}` : '/api/pipeline/live'}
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
                      <span className="uppercase">{dl.client}</span>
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
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-2.5">
        <div className="flex items-center gap-1 p-1 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] overflow-x-auto">
          {(
            [
              {id: 'all', label: 'All', count: stream.traceCounts.all},
              {id: 'active', label: 'Active', count: stream.traceCounts.active},
              {id: 'ready', label: 'Ready', count: stream.traceCounts.ready},
              {id: 'failed', label: 'Failed', count: stream.traceCounts.failed},
            ] as const
          ).map((tab) => {
            const active = filter === tab.id;
            return (
              <button
                key={tab.id}
                type="button"
                onClick={() => setFilter(tab.id)}
                className={cn(
                  'min-h-[36px] px-3 rounded-[6px] text-[12px] font-medium whitespace-nowrap shrink-0 cursor-pointer transition-colors inline-flex items-center gap-1.5',
                  active
                    ? 'bg-[var(--fluent-layer-1-hover)] text-foreground border border-[var(--fluent-border-strong)]'
                    : 'text-muted-foreground hover:text-foreground',
                )}
              >
                <span>{tab.label}</span>
                <span className="tabular-nums text-[11px] opacity-75">{tab.count}</span>
              </button>
            );
          })}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <input
            type="text"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="Filter traces…"
            aria-label="Filter pipeline traces"
            className="fluent-input min-h-[38px] px-3 text-[12px] flex-1 sm:w-[190px]"
          />
          <button
            type="button"
            disabled={finishedTracesCount === 0 || clearing}
            onClick={() => setConfirmClearOpen(true)}
            className="fluent-btn-secondary min-h-[38px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-45 whitespace-nowrap"
          >
            <Archive className="h-3.5 w-3.5" aria-hidden="true" />
            <span>Archive &amp; Clear ({finishedTracesCount})</span>
          </button>
          <button
            type="button"
            onClick={() => void stream.refreshNow()}
            className="fluent-btn-secondary min-h-[38px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer whitespace-nowrap"
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            <span>Refresh</span>
          </button>
        </div>
      </div>

      {/* Unified Trace Cards (Layer 1 + In-Place Layer 2 Inspector) */}
      {stream.loading && stream.traces.length === 0 ? (
        <div className="fluent-card p-6 text-[13px] text-muted-foreground">
          Connecting to live pipeline stream…
        </div>
      ) : filteredTraces.length === 0 ? (
        <div className="fluent-card p-8 text-center space-y-2">
          <p className="text-[14px] font-medium text-foreground">No pipeline traces in this view</p>
          <p className="text-[12px] text-muted-foreground max-w-md mx-auto">
            Incoming downloads from SABnzbd/RDT-Client and imports from Sonarr/Radarr appear here in real time.
          </p>
        </div>
      ) : (
        <div className="space-y-3">
          {filteredTraces.map((trace) => {
            const expanded = expandedId === trace.id;
            const detail = detailById[trace.id];
            const activeStepIdx = resolveStepIndex(trace.stage);
            const isFailed = trace.status === 'failed';
            const isReady = trace.status === 'ready';
            const MediaIcon = trace.media_type === 'tv' ? Tv : Film;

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
                        <span>{trace.media_type === 'tv' ? 'TV' : 'Movie'}</span>
                        <span aria-hidden="true">·</span>
                        <span>{trace.source_client || '*Arr'}</span>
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

                  {/* Horizontal Stage Progression */}
                  <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-[11px]">
                    {STAGE_STEPS.map((step, idx) => {
                      const done = isReady || idx < activeStepIdx;
                      const current = !isReady && !isFailed && idx === activeStepIdx;
                      return (
                        <span
                          key={step.id}
                          className={cn(
                            'inline-flex items-center gap-1.5',
                            isFailed && idx === activeStepIdx
                              ? 'text-[var(--fluent-danger)] font-semibold'
                              : current
                                ? 'text-[var(--fluent-accent)] font-semibold'
                                : done
                                  ? 'text-[var(--fluent-success)]'
                                  : 'text-muted-foreground',
                          )}
                        >
                          {done && !current ? (
                            <CheckCircle2 className="h-3 w-3 shrink-0" aria-hidden="true" />
                          ) : isFailed && idx === activeStepIdx ? (
                            <AlertTriangle className="h-3 w-3 shrink-0" aria-hidden="true" />
                          ) : null}
                          <span>{step.label}</span>
                          {idx < STAGE_STEPS.length - 1 && (
                            <span aria-hidden="true" className="text-border-strong">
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
                      tone={isFailed ? 'danger' : isReady ? 'success' : 'info'}
                    />
                    <div className="flex items-center justify-between text-[11px] text-muted-foreground tabular-nums">
                      <span className="capitalize">{(trace.stage ?? '').replace(/_/g, ' ')}</span>
                      <span className="font-mono">{Math.round(isReady ? 100 : trace.progress_pct)}%</span>
                    </div>
                  </div>
                </button>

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
                            {trace.file_path || 'Pending *Arr import'}
                          </div>
                        </div>

                        <div className="space-y-1">
                          <div className="text-[11px] text-muted-foreground">Verification &amp; Sync</div>
                          <div className="flex flex-wrap items-center gap-x-3 gap-y-1 tabular-nums text-foreground">
                            <span>Trace #{trace.id}</span>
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
                            {trace.stage_history.map((entry, idx) => (
                              <div
                                key={`${trace.id}-st-${idx}`}
                                className="px-3 py-2 flex flex-col sm:flex-row sm:items-center justify-between gap-1 text-[11.5px] bg-[var(--fluent-layer-1)]"
                              >
                                <div className="flex flex-wrap items-center gap-2 min-w-0">
                                  <span className="font-medium text-foreground capitalize">
                                    {(entry.stage ?? '').replace(/_/g, ' ')}
                                  </span>
                                  {entry.detail && (
                                    <span className="text-muted-foreground break-words">
                                      {entry.detail}
                                    </span>
                                  )}
                                </div>
                                <span className="font-mono text-[11px] text-muted-foreground tabular-nums shrink-0">
                                  {formatTime(entry.at)}
                                </span>
                              </div>
                            ))}
                          </div>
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
        description="Every finished trace (Ready, Failed, or Skipped) will be saved to a timestamped JSON archive log before clearing it from the live list. Active in-flight traces remain untouched."
        confirmLabel={clearing ? 'Archiving…' : 'Archive & Clear'}
        busy={clearing}
        onConfirm={() => void handleClearFinished()}
        onCancel={() => setConfirmClearOpen(false)}
      />
    </div>
  );
}
