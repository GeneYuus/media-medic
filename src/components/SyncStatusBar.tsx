import {RefreshCw} from 'lucide-react';
import {motion} from 'motion/react';
import {useCallback, useEffect, useState} from 'react';
import {
  fetchSyncStatus,
  formatJellyfinErrorMessage,
  triggerC4Rebuild,
  triggerJellyfinSync,
  type SyncStatusResponse,
} from '../lib/api';
import {fadeVariants} from '../lib/motion';
import {cn} from '../lib/utils';

interface SyncStatusBarProps {
  /** Incremented after a batch execution or rollback to refresh downstream sync metadata */
  syncVersion: number;
}

export function SyncStatusBar({syncVersion}: SyncStatusBarProps) {
  const [status, setStatus] = useState<SyncStatusResponse | null>(null);
  const [syncing, setSyncing] = useState(false);
  const [rebuildingC4, setRebuildingC4] = useState(false);
  const [feedback, setFeedback] = useState<{
    tone: 'success' | 'info' | 'error';
    text: string;
  } | null>(null);

  const loadStatus = useCallback(async () => {
    try {
      const next = await fetchSyncStatus();
      setStatus(next);
    } catch {
      // Keep bar calm if sync status cannot be read yet
    }
  }, []);

  useEffect(() => {
    void loadStatus();
  }, [syncVersion, loadStatus]);

  useEffect(() => {
    const onC4Finished = () => {
      void loadStatus();
    };
    const onVisibilityChange = () => {
      if (document.visibilityState === 'visible') {
        void loadStatus();
      }
    };
    window.addEventListener('mm:c4-rebuild-finished', onC4Finished);
    document.addEventListener('visibilitychange', onVisibilityChange);
    return () => {
      window.removeEventListener('mm:c4-rebuild-finished', onC4Finished);
      document.removeEventListener('visibilitychange', onVisibilityChange);
    };
  }, [loadStatus]);

  const handleTriggerJellyfin = useCallback(async () => {
    setSyncing(true);
    setFeedback(null);
    try {
      const result = await triggerJellyfinSync();
      const text =
        result.message ||
        (result.already_running ? 'Jellyfin scan already running' : 'Refresh triggered');
      setFeedback({
        tone: result.already_running ? 'info' : 'success',
        text,
      });
      void loadStatus();
    } catch (err) {
      setFeedback({
        tone: 'error',
        text: formatJellyfinErrorMessage(err),
      });
    } finally {
      setSyncing(false);
    }
  }, [loadStatus]);

  const handleTriggerC4Rebuild = useCallback(async () => {
    setRebuildingC4(true);
    setFeedback(null);
    try {
      await triggerC4Rebuild();
      window.dispatchEvent(new Event('mm:c4-rebuild-started'));
    } catch (err) {
      window.dispatchEvent(new Event('mm:c4-rebuild-updated'));
      setFeedback({
        tone: 'error',
        text:
          err instanceof Error ? err.message : 'Unable to start Control4 DB rebuild.',
      });
    } finally {
      setRebuildingC4(false);
    }
  }, []);

  const jfRunning = status?.jellyfin_scan_state === 'Running';
  const c4Dirty = Boolean(status?.control4_dirty || (status?.control4_dirty_count ?? 0) > 0);

  return (
    <aside
      aria-label="Downstream media server sync"
      className="sticky bottom-0 z-20 border-t border-border-side bg-background"
    >
      <div className="archival-rail flex flex-wrap items-center justify-between gap-x-6 gap-y-2 py-2.5">
        {/* Left: Jellyfin manual refresh action + stationary diagnostic feedback */}
        <div className="flex flex-wrap items-center gap-x-4 gap-y-1.5 min-w-0 flex-1">
          <button
            type="button"
            aria-label="Trigger Jellyfin library scan"
            onClick={() => void handleTriggerJellyfin()}
            disabled={syncing}
            className={cn(
              'inline-flex items-center gap-2 border px-3.5 py-1.5 text-[12px] font-medium whitespace-nowrap shrink-0 cursor-pointer transition-colors',
              status?.jellyfin_configured
                ? 'border-accent bg-accent text-accent-foreground hover:opacity-90 disabled:opacity-60'
                : 'border-border-strong bg-background text-foreground hover:border-foreground disabled:opacity-60',
            )}
          >
            <RefreshCw
              className={cn('h-3.5 w-3.5', syncing && 'animate-spin')}
              aria-hidden="true"
            />
            <span>{syncing ? 'Refreshing Jellyfin…' : 'Trigger Jellyfin Scan'}</span>
          </button>

          <div className="text-[12px] text-muted-foreground min-w-0 flex-1">
            {feedback ? (
              <motion.span
                key={feedback.text}
                variants={fadeVariants}
                initial="initial"
                animate="animate"
                role={feedback.tone === 'error' ? 'alert' : 'status'}
                title={feedback.text}
                className={cn(
                  'block truncate max-w-[560px] tabular-nums',
                  feedback.tone === 'success'
                    ? 'text-[var(--fluent-success)]'
                    : feedback.tone === 'error'
                      ? 'text-[var(--fluent-danger)]'
                      : 'text-foreground',
                )}
              >
                {feedback.text}
              </motion.span>
            ) : status?.jellyfin_error ? (
              <span
                role="alert"
                title={status.jellyfin_error}
                className="block truncate max-w-[560px] text-[var(--fluent-danger)]"
              >
                {status.jellyfin_error}
              </span>
            ) : (
              <motion.span
                key="jellyfin-meta"
                variants={fadeVariants}
                initial="initial"
                animate="animate"
                className="inline-flex items-center gap-2 truncate max-w-[560px]"
              >
                <span className="truncate">
                  {jfRunning
                    ? status?.jellyfin_scan_progress_pct != null
                      ? `Jellyfin scan already running (${status.jellyfin_scan_progress_pct.toFixed(0)}%)`
                      : 'Jellyfin scan already running'
                    : status?.jellyfin_configured
                      ? `Jellyfin · ${status.jellyfin_url_host}`
                      : 'Jellyfin · set JELLYFIN_URL & JELLYFIN_API_KEY in .env'}
                </span>
                {status?.last_batch_id !== null &&
                  status?.last_batch_id !== undefined && (
                    <>
                      <span aria-hidden="true">·</span>
                      <span className="font-mono tabular-nums shrink-0">
                        Last batch #{status.last_batch_id}
                      </span>
                    </>
                  )}
              </motion.span>
            )}
          </div>
        </div>

        {/* Right: Control4 Clean Music DB Rebuild Trigger */}
        <div className="flex items-center gap-3 shrink-0">
          {c4Dirty && (
            <span className="font-mono text-[11px] tabular-nums text-[var(--fluent-warning)] whitespace-nowrap">
              C4 ({status?.control4_dirty_count || 1} pending)
            </span>
          )}
          <button
            type="button"
            disabled={rebuildingC4}
            onClick={() => void handleTriggerC4Rebuild()}
            className="inline-flex items-center gap-1.5 border border-border-side bg-background px-2.5 py-1 text-[12px] font-medium text-foreground hover:border-border-strong cursor-pointer whitespace-nowrap disabled:opacity-60"
          >
            <span>{rebuildingC4 ? 'Starting Rebuild…' : 'Rebuild Control4 Music DB'}</span>
          </button>
        </div>
      </div>
    </aside>
  );
}
