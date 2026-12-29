import {AlertCircle, CheckCircle2, Radio, RefreshCw, X} from 'lucide-react';
import {motion} from 'motion/react';
import {useCallback, useEffect, useRef, useState} from 'react';
import {fetchC4RebuildStatus, type C4RebuildStatus} from '../lib/api';
import {glassToastVariants} from '../lib/motion';
import {cn} from '../lib/utils';

const STAGES: Array<{id: string; label: string}> = [
  {id: 'extracting', label: 'Extracting'},
  {id: 'building', label: 'Building'},
  {id: 'packaging', label: 'Packaging'},
  {id: 'completed', label: 'Completed'},
];

const AUTO_DISMISS_MS = 6000;

function resolveStageIndex(stage?: string, status?: C4RebuildStatus['status']): number {
  if (status === 'completed') return 3;
  switch ((stage || '').toLowerCase()) {
    case 'extracting':
    case 'starting':
      return 0;
    case 'building':
      return 1;
    case 'packaging':
      return 2;
    case 'completed':
      return 3;
    default:
      return -1;
  }
}

export function C4RebuildToast() {
  const [job, setJob] = useState<C4RebuildStatus | null>(null);
  const [dismissedKey, setDismissedKey] = useState<string | null>(null);
  const sawRunningRef = useRef(false);
  const notifiedKeyRef = useRef<string | null>(null);
  const autoDismissTimerRef = useRef<number | null>(null);

  const clearAutoDismiss = useCallback(() => {
    if (autoDismissTimerRef.current !== null) {
      window.clearTimeout(autoDismissTimerRef.current);
      autoDismissTimerRef.current = null;
    }
  }, []);

  const poll = useCallback(async () => {
    try {
      const data = await fetchC4RebuildStatus();
      if (data.status === 'running') {
        sawRunningRef.current = true;
        clearAutoDismiss();
        setJob(data);
        return;
      }

      if (sawRunningRef.current && (data.status === 'completed' || data.status === 'failed')) {
        const runKey = data.completed_at ?? data.started_at ?? 'done';
        setJob(data);

        if (data.status === 'completed' && notifiedKeyRef.current !== runKey) {
          notifiedKeyRef.current = runKey;
          window.dispatchEvent(new Event('mm:c4-rebuild-finished'));
          clearAutoDismiss();
          autoDismissTimerRef.current = window.setTimeout(() => {
            setDismissedKey(runKey);
            sawRunningRef.current = false;
            autoDismissTimerRef.current = null;
          }, AUTO_DISMISS_MS);
        } else if (data.status === 'failed' && notifiedKeyRef.current !== runKey) {
          notifiedKeyRef.current = runKey;
          window.dispatchEvent(new Event('mm:c4-rebuild-updated'));
        }
      }
    } catch {
      // ignore transient polling errors
    }
  }, [clearAutoDismiss]);

  useEffect(() => {
    void poll();
    const onStart = () => {
      sawRunningRef.current = true;
      notifiedKeyRef.current = null;
      clearAutoDismiss();
      setDismissedKey(null);
      void poll();
    };
    const onVisibility = () => {
      if (document.visibilityState === 'visible') {
        void poll();
      }
    };
    window.addEventListener('mm:c4-rebuild-started', onStart);
    document.addEventListener('visibilitychange', onVisibility);
    return () => {
      clearAutoDismiss();
      window.removeEventListener('mm:c4-rebuild-started', onStart);
      document.removeEventListener('visibilitychange', onVisibility);
    };
  }, [poll, clearAutoDismiss]);

  const isRunning = job?.status === 'running';

  useEffect(() => {
    const ms = isRunning ? 1000 : 8000;
    const id = window.setInterval(() => void poll(), ms);
    return () => window.clearInterval(id);
  }, [isRunning, poll]);

  if (!job || job.status === 'idle') return null;
  const runKey = job.completed_at ?? job.started_at ?? 'active';
  if (dismissedKey === runKey) return null;

  const pct = Math.max(0, Math.min(100, job.progress_pct ?? 0));
  const isFailed = job.status === 'failed';
  const stageIndex = resolveStageIndex(job.stage, job.status);

  return (
    <motion.div
      role="status"
      aria-live="polite"
      variants={glassToastVariants}
      initial="hidden"
      animate="visible"
      exit="exit"
      className="pointer-events-auto w-full arena-panel rounded-[3px] px-3.5 py-3 space-y-2 text-[12px]"
    >
      <div className="flex items-start justify-between gap-2">
        <div className="flex items-center gap-2 min-w-0">
          {isRunning ? (
            <RefreshCw
              className="h-3.5 w-3.5 animate-spin text-[var(--arena-fg)] shrink-0"
              aria-hidden="true"
            />
          ) : isFailed ? (
            <AlertCircle className="h-3.5 w-3.5 text-[var(--arena-red-3)] shrink-0" aria-hidden="true" />
          ) : (
            <CheckCircle2 className="h-3.5 w-3.5 text-[var(--arena-green-3)] shrink-0" aria-hidden="true" />
          )}
          <Radio className="h-3.5 w-3.5 text-muted-foreground shrink-0" aria-hidden="true" />
          <span className="font-medium text-foreground truncate">
            {isRunning
              ? 'Rebuilding Control4 DB'
              : isFailed
                ? 'Control4 DB Rebuild Failed'
                : 'Control4 DB Ready'}
          </span>
        </div>

        <div className="flex items-center gap-2 shrink-0">
          {isRunning && (
            <span className="font-mono text-[11px] tabular-nums text-muted-foreground">
              {pct.toFixed(0)}%
            </span>
          )}
          {!isRunning && (
            <button
              type="button"
              onClick={() => {
                clearAutoDismiss();
                setDismissedKey(runKey);
                sawRunningRef.current = false;
              }}
              aria-label="Dismiss Control4 rebuild status"
              className="text-muted-foreground hover:text-foreground cursor-pointer"
            >
              <X className="h-3.5 w-3.5" aria-hidden="true" />
            </button>
          )}
        </div>
      </div>

      {/* Stage progress indicator: extracting -> building -> packaging -> completed */}
      {!isFailed && (
        <div className="flex items-center gap-1.5 text-[11px] text-muted-foreground">
          {STAGES.map((step, idx) => {
            const reached = stageIndex >= idx;
            const current = stageIndex === idx && isRunning;
            return (
              <div key={step.id} className="flex items-center gap-1.5 min-w-0">
                {idx > 0 && (
                  <span aria-hidden="true" className="text-muted-foreground/50">
                    ›
                  </span>
                )}
                <span
                  className={cn(
                    'whitespace-nowrap',
                    current
                      ? 'text-[var(--arena-fg)] font-semibold'
                      : reached
                        ? 'text-foreground'
                        : 'text-muted-foreground/60',
                  )}
                >
                  {step.label}
                </span>
              </div>
            );
          })}
        </div>
      )}

      {isRunning && (
        <div className="h-1.5 w-full overflow-hidden rounded-[2px] bg-[var(--arena-surface-subtle)]">
          <div
            className="h-full bg-[var(--arena-fg)] transition-all duration-300"
            style={{width: `${pct}%`}}
          />
        </div>
      )}

      <div
        className={cn(
          'font-mono text-[11px] tabular-nums break-words',
          isFailed ? 'text-[var(--arena-red-3)]' : 'text-muted-foreground',
        )}
      >
        {isFailed ? job.error || job.message : job.message}
      </div>
    </motion.div>
  );
}