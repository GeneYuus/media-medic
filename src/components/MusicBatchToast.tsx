import {AlertCircle, CheckCircle2, RefreshCw, X} from 'lucide-react';
import {motion} from 'motion/react';
import {useCallback, useEffect, useRef, useState} from 'react';
import {
  fetchBatchDetail,
  fetchLiveBatchStatus,
  fetchMusicRollbackBatchDetail,
  type UnifiedBatchLiveStatus,
} from '../lib/api';
import {glassToastVariants} from '../lib/motion';

interface CompletedBatchSummary {
  key: string;
  kind: 'music_apply' | 'atomic_batch';
  batch_id: number;
  status: string;
  processed: number;
  total: number;
  succeeded: number;
  skipped: number;
  failed: number;
  jellyfin_refresh_status?: string | null;
  error_message?: string | null;
}

export function MusicBatchToast() {
  const [live, setLive] = useState<UnifiedBatchLiveStatus | null>(null);
  const [completed, setCompleted] = useState<CompletedBatchSummary | null>(null);
  const [dismissedKey, setDismissedKey] = useState<string | null>(null);
  const lastActiveRef = useRef<{
    kind: 'music_apply' | 'atomic_batch';
    batch_id: number;
  } | null>(null);

  const fetchCompletionSummary = useCallback(
    async (kind: 'music_apply' | 'atomic_batch', batchId: number) => {
      const key = `${kind}:${batchId}`;
      try {
        if (kind === 'music_apply') {
          const detail = await fetchMusicRollbackBatchDetail(batchId);
          setCompleted({
            key,
            kind,
            batch_id: batchId,
            status: detail.status,
            processed: detail.processed_items ?? detail.total_items,
            total: detail.total_items,
            succeeded: detail.succeeded_items,
            skipped: detail.skipped_items ?? 0,
            failed: detail.failed_items,
            jellyfin_refresh_status: detail.jellyfin_refresh_status,
            error_message: detail.error_message,
          });
        } else {
          const detail = await fetchBatchDetail(batchId);
          setCompleted({
            key,
            kind,
            batch_id: batchId,
            status: detail.status,
            processed: detail.succeeded_items + detail.failed_items,
            total: detail.total_items,
            succeeded: detail.succeeded_items,
            skipped: 0,
            failed: detail.failed_items,
            error_message: detail.error_message,
          });
        }
      } catch {
        // ignore transient errors
      }
    },
    [],
  );

  const pollLive = useCallback(async () => {
    try {
      const data = await fetchLiveBatchStatus();
      if (data.active && data.kind && data.batch_id !== null) {
        lastActiveRef.current = {kind: data.kind, batch_id: data.batch_id};
        setLive(data);
        return;
      }

      setLive(null);
      if (lastActiveRef.current !== null) {
        const finished = lastActiveRef.current;
        lastActiveRef.current = null;
        await fetchCompletionSummary(finished.kind, finished.batch_id);
      }
    } catch {
      // ignore transient errors
    }
  }, [fetchCompletionSummary]);

  useEffect(() => {
    void pollLive();
    const onBatchEvent = () => {
      setDismissedKey(null);
      setCompleted(null);
      void pollLive();
    };
    window.addEventListener('mm:music-batch-started', onBatchEvent);
    window.addEventListener('mm:atomic-batch-state', onBatchEvent);
    return () => {
      window.removeEventListener('mm:music-batch-started', onBatchEvent);
      window.removeEventListener('mm:atomic-batch-state', onBatchEvent);
    };
  }, [pollLive]);

  const isRunning = Boolean(live?.active);

  useEffect(() => {
    const id = window.setInterval(
      () => {
        if (!document.hidden) {
          void pollLive();
        }
      },
      isRunning ? 1000 : 5000,
    );
    return () => window.clearInterval(id);
  }, [isRunning, pollLive]);

  if (live?.active && live.kind && live.batch_id !== null) {
    const pct = Math.max(0, Math.min(100, live.progress_pct));
    const title =
      live.kind === 'atomic_batch'
        ? `Atomic Batch #${live.batch_id} Running`
        : `Tag Batch #${live.batch_id} Running`;

    return (
      <motion.div
        role="status"
        aria-live="polite"
        variants={glassToastVariants}
        initial="hidden"
        animate="visible"
        className="pointer-events-auto w-full arena-panel rounded-[3px] px-3.5 py-3 space-y-2 text-[12px]"
      >
        <div className="flex items-start justify-between gap-2">
          <div className="flex items-center gap-2 min-w-0">
            <RefreshCw className="h-3.5 w-3.5 animate-spin text-[var(--arena-fg)] shrink-0" />
            <span className="font-medium text-foreground truncate">{title}</span>
          </div>
          <span className="font-mono text-[11px] tabular-nums text-muted-foreground shrink-0">
            {pct.toFixed(1)}%
          </span>
        </div>

        <div className="h-1.5 w-full overflow-hidden rounded-[2px] bg-[var(--arena-surface-subtle)]">
          <div
            className="h-full bg-[var(--arena-fg)] transition-all duration-300"
            style={{width: `${pct}%`}}
          />
        </div>

        <div className="font-mono text-[11px] tabular-nums text-muted-foreground">
          {live.processed.toLocaleString()}/{live.total.toLocaleString()} tracks
        </div>

        {live.current_file && (
          <div
            className="font-mono text-[10px] text-muted-foreground truncate"
            title={live.current_file}
          >
            {live.current_file}
          </div>
        )}
      </motion.div>
    );
  }

  if (completed && dismissedKey !== completed.key) {
    const labelBase =
      completed.kind === 'atomic_batch'
        ? `Atomic Batch #${completed.batch_id}`
        : `Tag Batch #${completed.batch_id}`;
    const isFailed = completed.status === 'failed';
    const isWarning =
      completed.status === 'interrupted' ||
      completed.status === 'completed_with_errors';
    const heading = isFailed
      ? `${labelBase} Failed`
      : completed.status === 'interrupted'
        ? `${labelBase} Interrupted`
        : completed.status === 'completed_with_errors'
          ? `${labelBase} Completed with Errors`
          : `${labelBase} Complete`;

    return (
      <motion.div
        role="status"
        aria-live="polite"
        variants={glassToastVariants}
        initial="hidden"
        animate="visible"
        className="pointer-events-auto w-full arena-panel rounded-[3px] px-3.5 py-3 space-y-2 text-[12px]"
      >
        <div className="flex items-start justify-between gap-2">
          <div className="flex items-center gap-2 min-w-0">
            {isFailed ? (
              <AlertCircle className="h-3.5 w-3.5 text-danger shrink-0" />
            ) : isWarning ? (
              <AlertCircle className="h-3.5 w-3.5 text-warning shrink-0" />
            ) : (
              <CheckCircle2 className="h-3.5 w-3.5 text-success shrink-0" />
            )}
            <span className="font-medium text-foreground truncate">{heading}</span>
          </div>
          <button
            type="button"
            onClick={() => {
              setDismissedKey(completed.key);
              setCompleted(null);
            }}
            aria-label="Dismiss batch status"
            className="text-muted-foreground hover:text-foreground cursor-pointer shrink-0"
          >
            <X className="h-3.5 w-3.5" />
          </button>
        </div>

        <div className="font-mono text-[11px] tabular-nums text-muted-foreground">
          {completed.processed.toLocaleString()}/{completed.total.toLocaleString()} tracks |{' '}
          {completed.succeeded.toLocaleString()} updated
          {completed.skipped > 0 ? `, ${completed.skipped} skipped` : ''}
          {completed.failed > 0 ? `, ${completed.failed} failed` : ''}
          {completed.jellyfin_refresh_status
            ? ` | Jellyfin: ${completed.jellyfin_refresh_status}`
            : ''}
        </div>

        {completed.error_message && (
          <div className="font-mono text-[11px] text-warning break-words">
            {completed.error_message}
          </div>
        )}
      </motion.div>
    );
  }

  return null;
}