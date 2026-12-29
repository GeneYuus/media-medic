import {Archive, ChevronDown, ChevronUp, Download, Eye, FileJson, RefreshCw} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import {useCallback, useEffect, useState} from 'react';
import {
  backdropVariants,
  glassModalVariants,
  settingsPanelVariants,
} from '../../lib/motion';
import {
  fetchArchiveLogDetail,
  fetchArchiveLogs,
  getArchiveLogDownloadUrl,
  type ArchiveLogDetailResponse,
  type ArchiveLogSummary,
  type MaintenanceScope,
} from '../../lib/pipelineApi';
import {cn} from '../../lib/utils';

export interface ArchiveConfirmModalProps {
  open: boolean;
  title: string;
  description: string;
  confirmLabel: string;
  confirmTone?: 'primary' | 'danger';
  busy?: boolean;
  includeQueuedOption?: {
    checked: boolean;
    label: string;
    onChange: (next: boolean) => void;
  };
  onConfirm: () => void;
  onCancel: () => void;
}

export function ArchiveConfirmModal({
  open,
  title,
  description,
  confirmLabel,
  confirmTone = 'primary',
  busy = false,
  includeQueuedOption,
  onConfirm,
  onCancel,
}: ArchiveConfirmModalProps) {
  useEffect(() => {
    if (!open || busy) return undefined;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCancel();
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [open, busy, onCancel]);

  return (
    <AnimatePresence>
      {open && (
        <motion.div
          role="alertdialog"
          aria-modal="true"
          aria-labelledby="mm-archive-confirm-title"
          aria-describedby="mm-archive-confirm-desc"
          variants={backdropVariants}
          initial="hidden"
          animate="visible"
          exit="exit"
          className="fixed inset-0 z-50 flex items-center justify-center p-4 bg-black/50"
          onClick={() => {
            if (!busy) onCancel();
          }}
        >
          <motion.div
            variants={glassModalVariants}
            initial="hidden"
            animate="visible"
            exit="exit"
            onClick={(e) => e.stopPropagation()}
            className="arena-panel w-full max-w-md rounded-[3px] p-5 space-y-4 border border-[var(--arena-border-strong)]"
          >
            <div className="space-y-1.5">
              <h3
                id="mm-archive-confirm-title"
                className="text-[15px] font-semibold text-foreground leading-snug"
              >
                {title}
              </h3>
              <p
                id="mm-archive-confirm-desc"
                className="text-[12.5px] text-muted-foreground leading-relaxed"
              >
                {description}
              </p>
            </div>

            {includeQueuedOption && (
              <label className="flex items-start gap-2.5 p-2.5 rounded-[3px] border border-[var(--arena-border)] bg-[var(--arena-surface)] cursor-pointer text-[12px] text-foreground">
                <input
                  type="checkbox"
                  checked={includeQueuedOption.checked}
                  disabled={busy}
                  onChange={(e) => includeQueuedOption.onChange(e.target.checked)}
                  className="arena-checkbox mt-0.5"
                />
                <span>{includeQueuedOption.label}</span>
              </label>
            )}

            <div className="flex flex-wrap items-center justify-end gap-2 pt-1">
              <button
                type="button"
                disabled={busy}
                onClick={onCancel}
                className="arena-btn-secondary min-h-[36px] px-4 text-[12px] font-medium cursor-pointer disabled:opacity-50"
              >
                Cancel
              </button>
              <button
                type="button"
                disabled={busy}
                onClick={onConfirm}
                className={cn(
                  'min-h-[36px] px-4 text-[12px] font-semibold cursor-pointer disabled:opacity-50 whitespace-nowrap',
                  confirmTone === 'danger' ? 'arena-btn-danger' : 'arena-btn-primary',
                )}
              >
                {confirmLabel}
              </button>
            </div>
          </motion.div>
        </motion.div>
      )}
    </AnimatePresence>
  );
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

function formatStamp(iso: string): string {
  if (!iso) return '—';
  const dt = new Date(iso);
  if (Number.isNaN(dt.getTime())) return iso;
  return dt.toLocaleString(undefined, {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
  });
}

export interface ArchiveLogsDrawerProps {
  scope?: MaintenanceScope | 'all';
  refreshSignal?: number;
  title?: string;
}

export function ArchiveLogsDrawer({
  scope = 'all',
  refreshSignal = 0,
  title = 'Saved Archive Logs',
}: ArchiveLogsDrawerProps) {
  const [open, setOpen] = useState(false);
  const [loading, setLoading] = useState(false);
  const [items, setItems] = useState<ArchiveLogSummary[]>([]);
  const [archiveDir, setArchiveDir] = useState('/data/logs/archives');
  const [error, setError] = useState<string | null>(null);
  const [inspectFilename, setInspectFilename] = useState<string | null>(null);
  const [inspectDetail, setInspectDetail] = useState<ArchiveLogDetailResponse | null>(null);
  const [loadingDetail, setLoadingDetail] = useState(false);

  const loadArchives = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await fetchArchiveLogs(scope, 40);
      setItems(res.items);
      if (res.archive_dir) setArchiveDir(res.archive_dir);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to load saved archive logs');
    } finally {
      setLoading(false);
    }
  }, [scope]);

  useEffect(() => {
    if (open) {
      void loadArchives();
    }
  }, [open, refreshSignal, loadArchives]);

  const handleInspect = async (filename: string) => {
    if (inspectFilename === filename) {
      setInspectFilename(null);
      setInspectDetail(null);
      return;
    }
    setInspectFilename(filename);
    setLoadingDetail(true);
    try {
      const detail = await fetchArchiveLogDetail(filename);
      setInspectDetail(detail);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to inspect archive log');
      setInspectDetail(null);
    } finally {
      setLoadingDetail(false);
    }
  };

  return (
    <div className="arena-card overflow-hidden">
      <button
        type="button"
        onClick={() => setOpen((v) => !v)}
        aria-expanded={open}
        className="w-full min-h-[44px] px-4 py-3 flex items-center justify-between gap-3 text-left hover:bg-[var(--arena-surface-hover)] arena-transition cursor-pointer"
      >
        <div className="flex items-center gap-2.5 min-w-0">
          <Archive className="h-4 w-4 text-muted-foreground shrink-0" aria-hidden="true" />
          <div className="min-w-0">
            <div className="text-[13px] font-semibold text-foreground">{title}</div>
            <div className="text-[11px] text-muted-foreground truncate">
              Cleared queues are always flushed to {archiveDir} before removal
            </div>
          </div>
        </div>
        <div className="flex items-center gap-2 shrink-0 text-[12px] text-muted-foreground arena-tabular">
          {items.length > 0 && (
            <span>
              {items.length} file{items.length === 1 ? '' : 's'}
            </span>
          )}
          {open ? (
            <ChevronUp className="h-4 w-4" aria-hidden="true" />
          ) : (
            <ChevronDown className="h-4 w-4" aria-hidden="true" />
          )}
        </div>
      </button>

      <AnimatePresence initial={false}>
        {open && (
          <motion.div
            variants={settingsPanelVariants}
            initial="hidden"
            animate="visible"
            exit="exit"
            className="border-t border-[var(--arena-border)] p-4 space-y-3 bg-[var(--arena-bg)]"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <span className="text-[12px] text-muted-foreground">
                Secrets are automatically redacted before writing JSON snapshots.
              </span>
              <button
                type="button"
                disabled={loading}
                onClick={() => void loadArchives()}
                className="arena-btn-secondary min-h-[32px] px-3 text-[12px] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50"
              >
                <RefreshCw
                  className={cn('h-3.5 w-3.5', loading && 'animate-spin')}
                  aria-hidden="true"
                />
                <span>Refresh</span>
              </button>
            </div>

            {error && (
              <p role="alert" className="text-[12px] text-[var(--arena-red-3)]">
                {error}
              </p>
            )}

            {loading && items.length === 0 ? (
              <div className="text-[12px] text-muted-foreground py-3">Loading saved logs…</div>
            ) : items.length === 0 ? (
              <div className="text-[12px] text-muted-foreground py-4 text-center border border-dashed border-[var(--arena-border)] rounded-[3px]">
                No cleared queue snapshots archived yet.
              </div>
            ) : (
              <div className="divide-y divide-[var(--arena-border)] border border-[var(--arena-border)] rounded-[3px] overflow-hidden">
                {items.map((item) => {
                  const inspecting = inspectFilename === item.filename;
                  return (
                    <div
                      key={item.filename}
                      className="p-3 space-y-2.5 bg-[var(--arena-surface)]"
                    >
                      <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
                        <div className="min-w-0 space-y-0.5">
                          <div className="flex items-center gap-2 min-w-0">
                            <FileJson
                              className="h-3.5 w-3.5 text-muted-foreground shrink-0"
                              aria-hidden="true"
                            />
                            <span className="font-mono text-[12px] text-foreground truncate">
                              {item.filename}
                            </span>
                          </div>
                          <div className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] text-muted-foreground arena-tabular">
                            <span>{item.scope.replace(/_/g, ' ')}</span>
                            <span aria-hidden="true">·</span>
                            <span>
                              {item.record_count} record{item.record_count === 1 ? '' : 's'}
                            </span>
                            <span aria-hidden="true">·</span>
                            <span>{formatBytes(item.size_bytes)}</span>
                            <span aria-hidden="true">·</span>
                            <span>{formatStamp(item.created_at)}</span>
                          </div>
                        </div>

                        <div className="flex items-center gap-2 shrink-0">
                          <button
                            type="button"
                            onClick={() => void handleInspect(item.filename)}
                            className="arena-btn-secondary min-h-[32px] px-2.5 text-[12px] inline-flex items-center gap-1.5 cursor-pointer"
                          >
                            <Eye className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>{inspecting ? 'Hide' : 'Preview'}</span>
                          </button>
                          <a
                            href={getArchiveLogDownloadUrl(item.filename)}
                            download={item.filename}
                            className="arena-btn-secondary min-h-[32px] px-2.5 text-[12px] inline-flex items-center gap-1.5 cursor-pointer"
                          >
                            <Download className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>JSON</span>
                          </a>
                        </div>
                      </div>

                      {inspecting && (
                        <div className="pt-2 border-t border-[var(--arena-border)]">
                          {loadingDetail ? (
                            <p className="text-[11px] text-muted-foreground">Loading snapshot…</p>
                          ) : inspectDetail ? (
                            <pre className="text-[11px] font-mono arena-tabular text-foreground bg-[var(--arena-bg)] border border-[var(--arena-border)] rounded-[3px] p-3 overflow-x-auto max-h-[260px]">
                              {JSON.stringify(inspectDetail.content, null, 2)}
                            </pre>
                          ) : null}
                        </div>
                      )}
                    </div>
                  );
                })}
              </div>
            )}
          </motion.div>
        )}
      </AnimatePresence>
    </div>
  );
}
