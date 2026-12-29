import {memo, useEffect, useRef, useState} from 'react';
import {Check, Film, Play, RefreshCw} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import {glassToastVariants} from '../lib/motion';

interface RawVideoJob {
  id: number;
  video_file_id?: number | null;
  video_title?: string;
  status: string;
  stage?: string;
  progress_pct?: number;
  speed?: string;
  eta_sec?: number | null;
  eta_seconds?: number | null;
  total_size_bytes?: number | null;
}

interface NormalizedJob {
  id: number;
  videoFileId: number | null;
  videoTitle: string;
  status: string;
  stage: string;
  progressPct: number;
  speed: string;
  etaSeconds: number | null;
  totalSizeBytes: number;
}

interface QueuedGroup {
  title: string;
  count: number;
  firstId: number;
}

const BASE_POLL_MS = 3000;
const MAX_BACKOFF_MS = 30000;
const COMPLETE_PILL_MS = 4500;
const FINALIZING_STAGES = new Set(['swapping', 'backing_up', 'verifying', 'notifying', 'finalizing']);

function normalizeJobs(items: RawVideoJob[]): NormalizedJob[] {
  return items.map((j) => {
    const parsed = j.video_file_id == null ? NaN : Number(j.video_file_id);
    return {
      id: Number(j.id),
      videoFileId: Number.isInteger(parsed) && parsed > 0 ? parsed : null,
      videoTitle: (j.video_title || `Job #${j.id}`).trim(),
      status: j.status || '',
      stage: (j.stage || 'remuxing').toLowerCase(),
      progressPct: Math.min(100, Math.max(0, Number(j.progress_pct || 0))),
      speed: j.speed || '',
      etaSeconds: j.eta_seconds ?? j.eta_sec ?? null,
      totalSizeBytes: Number(j.total_size_bytes || 0),
    };
  });
}

function formatDuration(sec: number | null): string {
  if (!sec || sec <= 0 || !Number.isFinite(sec)) return '';
  const s = Math.round(sec);
  const m = Math.floor(s / 60);
  const rem = s % 60;
  return m > 0 ? `${m}m ${rem}s` : `${rem}s`;
}

function formatGb(bytes: number): string {
  if (!bytes || bytes <= 0) return '';
  if (bytes >= 1024 ** 3) return `${(bytes / 1024 ** 3).toFixed(1)} GB`;
  return `${Math.round(bytes / 1024 ** 2)} MB`;
}

function stageDisplayLabel(stage: string, sizeText: string): string {
  if (stage === 'swapping') return sizeText ? `Swapping ${sizeText} to library` : 'Swapping to library';
  if (stage === 'backing_up') return 'Backing up original';
  if (stage === 'verifying') return 'Verifying output streams';
  if (stage === 'notifying') return 'Notifying Jellyfin / Arr';
  if (stage === 'finalizing') return 'Finalizing file';
  return stage;
}

function groupQueued(queued: NormalizedJob[]): QueuedGroup[] {
  const map = new Map<string, QueuedGroup>();
  for (const j of queued) {
    const key = j.videoTitle.toLowerCase();
    const existing = map.get(key);
    if (existing) existing.count += 1;
    else map.set(key, {title: j.videoTitle, count: 1, firstId: j.id});
  }
  return Array.from(map.values());
}

const ElapsedTimer = memo(function ElapsedTimer({startedAt}: {startedAt: number}) {
  const [sec, setSec] = useState(() => Math.max(1, Math.floor((Date.now() - startedAt) / 1000)));
  useEffect(() => {
    let tid: ReturnType<typeof setTimeout>;
    const tick = () => {
      const ms = Math.max(0, Date.now() - startedAt);
      setSec(Math.max(1, Math.floor(ms / 1000)));
      tid = setTimeout(tick, 1000 - (ms % 1000));
    };
    tick();
    return () => clearTimeout(tid);
  }, [startedAt]);
  return <span className="tabular-nums">Elapsed {formatDuration(sec)}</span>;
});

export function VideoQueueToast() {
  const [activeJobs, setActiveJobs] = useState<NormalizedJob[]>([]);
  const [collapsed, setCollapsed] = useState(false);
  const [showAllQueued, setShowAllQueued] = useState(false);
  const [doneBanner, setDoneBanner] = useState<{done: number; failed: number} | null>(null);
  const [announcement, setAnnouncement] = useState('');

  const prevActiveCountRef = useRef(0);
  const prevSigRef = useRef<string | null>(null);
  const failureCountRef = useRef(0);
  const doneTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const pausedRef = useRef(false);
  const stageStartRef = useRef(new Map<string, number>());

  const startDoneTimer = () => {
    if (doneTimerRef.current) clearTimeout(doneTimerRef.current);
    doneTimerRef.current = setTimeout(() => {
      if (!pausedRef.current) setDoneBanner(null);
    }, COMPLETE_PILL_MS);
  };

  useEffect(() => {
    let disposed = false;
    let timerId: ReturnType<typeof setTimeout> | null = null;
    let controller: AbortController | null = null;

    const clearTimer = () => {
      if (timerId !== null) {
        clearTimeout(timerId);
        timerId = null;
      }
    };

    const schedule = (ms: number) => {
      if (disposed || document.hidden) return;
      clearTimer();
      timerId = setTimeout(() => void poll(), ms);
    };

    const poll = async () => {
      if (disposed || document.hidden) return;
      clearTimer();
      controller?.abort();
      controller = new AbortController();
      let nextDelay = BASE_POLL_MS;

      try {
        const res = await fetch('/api/video/jobs', {
          signal: controller.signal,
          cache: 'no-store',
        });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const data = (await res.json()) as {items?: RawVideoJob[]};
        if (disposed || controller.signal.aborted) return;

        const now = Date.now();
        const all = normalizeJobs(data.items || []);
        const active = all.filter((j) => j.status === 'running' || j.status === 'queued');

        const activeStageKeys = new Set<string>();
        for (const j of active) {
          if (j.status === 'running') {
            const skey = `${j.id}:${j.stage}`;
            activeStageKeys.add(skey);
            if (!stageStartRef.current.has(skey)) stageStartRef.current.set(skey, now);
          }
        }
        for (const key of Array.from(stageStartRef.current.keys())) {
          if (!activeStageKeys.has(key)) stageStartRef.current.delete(key);
        }

        failureCountRef.current = 0;
        setActiveJobs(active);

        const sig = active.map((j) => `${j.id}:${j.status}:${j.stage}`).sort().join('|');
        if (prevSigRef.current !== null && prevSigRef.current !== sig) {
          window.dispatchEvent(new CustomEvent('mm:video-jobs-changed'));
        }
        if (prevActiveCountRef.current === 0 && active.length > 0) {
          setDoneBanner(null);
          setAnnouncement(`Remux queue started: ${active.length} jobs.`);
        } else if (prevActiveCountRef.current > 0 && active.length === 0) {
          const failed = all.filter((j) => j.status === 'failed').length;
          const done = all.filter((j) => j.status === 'completed').length;
          setDoneBanner({done, failed});
          setAnnouncement(
            failed > 0 ? `Remux queue finished with ${failed} failed job(s).` : 'All remux jobs complete.',
          );
          startDoneTimer();
        }
        prevActiveCountRef.current = active.length;
        prevSigRef.current = sig;
      } catch (err) {
        if ((err as Error)?.name === 'AbortError' || disposed) return;
        failureCountRef.current += 1;
        nextDelay = Math.min(BASE_POLL_MS * 2 ** (failureCountRef.current - 1), MAX_BACKOFF_MS);
      } finally {
        schedule(nextDelay);
      }
    };

    const onVis = () => {
      if (document.hidden) {
        clearTimer();
        controller?.abort();
      } else {
        void poll();
      }
    };

    const onWake = () => {
      if (!document.hidden) {
        void poll();
      }
    };

    document.addEventListener('visibilitychange', onVis);
    window.addEventListener('mm:video-jobs-poll', onWake);
    void poll();
    return () => {
      disposed = true;
      clearTimer();
      if (doneTimerRef.current) clearTimeout(doneTimerRef.current);
      controller?.abort();
      document.removeEventListener('visibilitychange', onVis);
      window.removeEventListener('mm:video-jobs-poll', onWake);
    };
  }, []);

  const showToast = activeJobs.length > 0 || doneBanner !== null;
  const running = activeJobs.filter((j) => j.status === 'running');
  const queued = activeJobs.filter((j) => j.status === 'queued');
  const groups = groupQueued(queued);
  const visibleGroups = showAllQueued ? groups : groups.slice(0, 4);
  const hiddenGroups = groups.length - visibleGroups.length;

  return (
    <AnimatePresence>
      {showToast && (
        <motion.section
          key="video-queue-toast"
          role="region"
          aria-label="Video remux queue"
          variants={glassToastVariants}
          initial="hidden"
          animate="visible"
          exit="exit"
          onMouseEnter={() => {
            pausedRef.current = true;
          }}
          onMouseLeave={() => {
            pausedRef.current = false;
            if (doneBanner) startDoneTimer();
          }}
          className="pointer-events-auto w-full"
        >
          <div className="sr-only" role="status" aria-live="polite" aria-atomic="true">
            {announcement}
          </div>

          {activeJobs.length === 0 && doneBanner ? (
            <div className="arena-panel flex items-center justify-between gap-2 rounded-[3px] px-3.5 py-2.5 text-foreground">
              <div className="flex items-center gap-2 min-w-0">
                <Check className="h-4 w-4 text-[var(--arena-green-3)] shrink-0" />
                <span className="text-[12px] font-medium truncate">
                  {doneBanner.failed > 0
                    ? `Queue finished (${doneBanner.done} done, ${doneBanner.failed} failed)`
                    : 'All remux jobs complete'}
                </span>
              </div>
              <button
                type="button"
                onClick={() => setDoneBanner(null)}
                aria-label="Dismiss completion notice"
                className="text-[11px] text-muted-foreground hover:text-foreground px-1.5 py-0.5 rounded-[3px] arena-transition cursor-pointer"
              >
                Dismiss
              </button>
            </div>
          ) : (
            <div className="arena-panel rounded-[3px] text-foreground overflow-hidden">
              <button
                type="button"
                aria-expanded={!collapsed}
                aria-controls="mm-video-queue-body"
                onClick={() => setCollapsed((v) => !v)}
                className="w-full flex items-center justify-between px-3.5 py-2.5 text-left hover:bg-[var(--arena-surface-hover)] arena-transition cursor-pointer"
              >
                <div className="flex items-center gap-2 min-w-0">
                  <RefreshCw className="h-3.5 w-3.5 text-[var(--arena-fg)] animate-spin motion-reduce:animate-none shrink-0" />
                  <span className="text-[12px] font-semibold tracking-tight truncate tabular-nums">
                    {`${running.length} Running \u00b7 ${queued.length} Queued`}
                  </span>
                </div>
                <span className="text-[11px] text-muted-foreground shrink-0 ml-2">
                  {collapsed ? 'Show' : 'Hide'}
                </span>
              </button>

              <div
                id="mm-video-queue-body"
                aria-hidden={collapsed}
                className="arena-accordion"
                data-open={collapsed ? 'false' : 'true'}
              >
                <div className="min-h-0 overflow-hidden">
                  <div className="px-3 pb-3 pt-2.5 space-y-2 max-h-60 overflow-y-auto overscroll-contain border-t border-[var(--arena-border)]">
                    {running.map((job) => {
                      const hasGranularSwap =
                        job.stage === 'swapping' && job.speed.includes('MB/s');
                      const isSwapQueued =
                        job.stage === 'swapping' && job.speed.toLowerCase().includes('waiting');
                      const isFinalizing =
                        !hasGranularSwap &&
                        (FINALIZING_STAGES.has(job.stage) ||
                          (job.progressPct >= 99.5 && (!job.etaSeconds || job.etaSeconds <= 0)));
                      const sizeText = formatGb(job.totalSizeBytes);
                      const stageStart = stageStartRef.current.get(`${job.id}:${job.stage}`) ?? Date.now();
                      const etaText = formatDuration(job.etaSeconds);
                      const scale = job.progressPct / 100;

                      return (
                        <div
                          key={job.id}
                          className="rounded-[3px] bg-[var(--arena-surface)] border border-[var(--arena-border-strong)] p-2.5 space-y-1.5"
                        >
                          <div className="flex items-center justify-between gap-2">
                            <div className="flex items-center gap-1.5 min-w-0">
                              <Play className="h-3 w-3 text-[var(--arena-fg)] shrink-0" />
                              <span
                                title={job.videoTitle}
                                className="text-[12px] font-medium text-foreground truncate"
                              >
                                #{job.id} {job.videoTitle}
                              </span>
                            </div>
                            <span className="text-[11px] font-semibold text-[var(--arena-fg)] tabular-nums shrink-0">
                              {isSwapQueued
                                ? 'Swap Queue'
                                : isFinalizing
                                  ? job.stage === 'swapping'
                                    ? 'Swapping'
                                    : 'Finalizing'
                                  : `${job.progressPct.toFixed(1)}%`}
                            </span>
                          </div>

                          <div
                            role="progressbar"
                            aria-label={`Remux progress for ${job.videoTitle}`}
                            aria-valuemin={0}
                            aria-valuemax={100}
                            aria-valuenow={isFinalizing ? undefined : Math.round(job.progressPct)}
                            className="relative h-1.5 w-full rounded-[2px] bg-[var(--arena-surface-subtle)] overflow-hidden"
                          >
                            {isFinalizing ? (
                              <div className="arena-indeterminate-bar h-full w-2/5 origin-left rounded-[2px] bg-[var(--arena-fg)]" />
                            ) : (
                              <div
                                className="h-full w-full origin-left bg-[var(--arena-fg)] transition-transform duration-300 ease-[cubic-bezier(0.1,0.9,0.2,1)]"
                                style={{transform: `scaleX(${scale})`}}
                              />
                            )}
                          </div>

                          <div className="flex items-center justify-between gap-2 text-[11px] text-muted-foreground tabular-nums">
                            <span className="truncate">
                              {hasGranularSwap
                                ? job.speed
                                : isSwapQueued
                                  ? 'Waiting for disk swap...'
                                  : isFinalizing
                                    ? stageDisplayLabel(job.stage, sizeText)
                                    : [job.stage, sizeText].filter(Boolean).join(' \u00b7 ')}
                            </span>
                            <span className="shrink-0">
                              {hasGranularSwap ? (
                                etaText ? `ETA ${etaText}` : 'Copying...'
                              ) : isFinalizing ? (
                                <ElapsedTimer startedAt={stageStart} />
                              ) : (
                                [job.speed, etaText ? `ETA ${etaText}` : ''].filter(Boolean).join(' \u00b7 ') || 'Working...'
                              )}
                            </span>
                          </div>
                        </div>
                      );
                    })}

                    {visibleGroups.length > 0 && (
                      <div className="space-y-1">
                        {visibleGroups.map((grp) => (
                          <div
                            key={`${grp.firstId}-${grp.title}`}
                            className="flex items-center justify-between gap-2 rounded-[3px] bg-[var(--arena-surface)] border border-[var(--arena-border)] px-2.5 py-1.5"
                          >
                            <div className="flex items-center gap-1.5 min-w-0">
                              <Film className="h-3 w-3 text-[var(--arena-alert)] shrink-0" />
                              <span title={grp.title} className="text-[11px] text-foreground truncate">
                                {grp.count > 1 ? grp.title : `#${grp.firstId} ${grp.title}`}
                              </span>
                            </div>
                            <span className="text-[10px] font-semibold uppercase tracking-wider text-[var(--arena-alert)] tabular-nums shrink-0">
                              {grp.count > 1 ? `${grp.count} queued` : 'Queued'}
                            </span>
                          </div>
                        ))}
                        {groups.length > 4 && (
                          <button
                            type="button"
                            tabIndex={collapsed ? -1 : undefined}
                            onClick={() => setShowAllQueued((v) => !v)}
                            className="w-full text-center text-[11px] text-muted-foreground hover:text-foreground py-1 arena-transition cursor-pointer"
                          >
                            {showAllQueued ? 'Show fewer' : `+${hiddenGroups} more queued`}
                          </button>
                        )}
                      </div>
                    )}
                  </div>
                </div>
              </div>
            </div>
          )}
        </motion.section>
      )}
    </AnimatePresence>
  );
}