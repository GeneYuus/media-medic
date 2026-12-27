import {
  Activity,
  Archive,
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  Clock,
  Play,
  RefreshCw,
  RotateCcw,
  Shield,
  ShieldCheck,
  ShieldOff,
} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import {useCallback, useEffect, useState} from 'react';
import {disclosureFadeVariants} from '../../lib/motion';
import {
  archiveAndClearQueue,
  fetchWatchdogHistory,
  fetchWatchdogStatus,
  patchWatchdogConfig,
  reenableWatchdogIndexer,
  runWatchdogSweep,
  type ProwlarrIndexerRecord,
  type ProwlarrWatchdogConfig,
  type ProwlarrWatchdogEvent,
  type ProwlarrWatchdogRun,
  type ProwlarrWatchdogStatusResponse,
} from '../../lib/pipelineApi';
import {cn} from '../../lib/utils';
import {ArchiveConfirmModal, ArchiveLogsDrawer} from './ArchiveLogsDrawer';

export interface IndexerWatchdogPanelProps {
  onStatusUpdated?: () => void;
}

function formatTime(iso: string | null | undefined): string {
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

function statusMeta(indexer: ProwlarrIndexerRecord): {
  label: string;
  toneClass: string;
} {
  if (indexer.watchdog_suspended) {
    return {
      label: 'Suspended',
      toneClass: 'text-[var(--fluent-danger)]',
    };
  }
  if (!indexer.enable) {
    return {
      label: 'Disabled',
      toneClass: 'text-muted-foreground',
    };
  }
  if (indexer.last_outcome === 'healthy' || indexer.last_outcome === 'reenabled') {
    return {
      label: 'Healthy',
      toneClass: 'text-[var(--fluent-success)]',
    };
  }
  if (indexer.last_outcome && indexer.last_outcome !== 'healthy') {
    return {
      label: indexer.last_outcome.replace(/_/g, ' '),
      toneClass: 'text-[var(--fluent-warning)]',
    };
  }
  return {
    label: 'Enabled',
    toneClass: 'text-foreground',
  };
}

export function IndexerWatchdogPanel({onStatusUpdated}: IndexerWatchdogPanelProps) {
  const [status, setStatus] = useState<ProwlarrWatchdogStatusResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [sweeping, setSweeping] = useState(false);
  const [dryRun, setDryRun] = useState(false);
  const [savingConfig, setSavingConfig] = useState(false);
  const [reenablingId, setReenablingId] = useState<number | null>(null);
  const [pinningId, setPinningId] = useState<number | null>(null);
  const [banner, setBanner] = useState<{tone: 'ok' | 'err'; text: string} | null>(null);

  // Local editable config controls
  const [enabled, setEnabled] = useState(true);
  const [intervalMinutes, setIntervalMinutes] = useState(30);
  const [timeoutSeconds, setTimeoutSeconds] = useState(15);
  const [protectUsenet, setProtectUsenet] = useState(true);
  const [autoReenableProbe, setAutoReenableProbe] = useState(false);

  // Layer 2: expandable history log
  const [historyOpen, setHistoryOpen] = useState(false);
  const [historyLoading, setHistoryLoading] = useState(false);
  const [runs, setRuns] = useState<ProwlarrWatchdogRun[]>([]);
  const [events, setEvents] = useState<ProwlarrWatchdogEvent[]>([]);

  // Safe archive-and-clear modal
  const [clearModalOpen, setClearModalOpen] = useState(false);
  const [clearingHistory, setClearingHistory] = useState(false);
  const [archiveRefreshSignal, setArchiveRefreshSignal] = useState(0);

  const syncFormFromConfig = useCallback((cfg: ProwlarrWatchdogConfig | undefined) => {
    if (!cfg) return;
    setEnabled(Boolean(cfg.enabled));
    setIntervalMinutes(Number(cfg.interval_minutes || 30));
    setTimeoutSeconds(Number(cfg.timeout_seconds || 15));
    setProtectUsenet(Boolean(cfg.protect_usenet));
    setAutoReenableProbe(Boolean(cfg.auto_reenable_probe));
  }, []);

  const loadStatus = useCallback(async () => {
    setLoading(true);
    try {
      const data = await fetchWatchdogStatus();
      setStatus(data);
      syncFormFromConfig(data.config);
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Unable to load Prowlarr watchdog status.',
      });
    } finally {
      setLoading(false);
    }
  }, [syncFormFromConfig]);

  const loadHistory = useCallback(async () => {
    setHistoryLoading(true);
    try {
      const data = await fetchWatchdogHistory(20, 60);
      setRuns(data.runs);
      setEvents(data.events);
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Unable to load watchdog history.',
      });
    } finally {
      setHistoryLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadStatus();
  }, [loadStatus]);

  useEffect(() => {
    if (historyOpen) {
      void loadHistory();
    }
  }, [historyOpen, loadHistory]);

  const handleRunSweep = async () => {
    setSweeping(true);
    setBanner(null);
    try {
      const run = await runWatchdogSweep({
        dry_run: dryRun,
        auto_reenable_probe: autoReenableProbe,
      });
      setBanner({
        tone: 'ok',
        text: `${dryRun ? 'Dry-run sweep' : 'Watchdog sweep'} finished: ${run.tested_count} tested, ${run.healthy_count} healthy, ${run.suspended_count} suspended${run.reenabled_count > 0 ? `, ${run.reenabled_count} re-enabled` : ''}.`,
      });
      await loadStatus();
      if (historyOpen) await loadHistory();
      onStatusUpdated?.();
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Watchdog sweep failed.',
      });
    } finally {
      setSweeping(false);
    }
  };

  const handleSaveConfig = async () => {
    setSavingConfig(true);
    setBanner(null);
    try {
      const res = await patchWatchdogConfig({
        enabled,
        interval_minutes: intervalMinutes,
        timeout_seconds: timeoutSeconds,
        protect_usenet: protectUsenet,
        auto_reenable_probe: autoReenableProbe,
      });
      syncFormFromConfig(res.config);
      setBanner({tone: 'ok', text: 'Watchdog schedule and timeout guardrails saved.'});
      await loadStatus();
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Unable to save watchdog config.',
      });
    } finally {
      setSavingConfig(false);
    }
  };

  const handleToggleProtected = async (indexer: ProwlarrIndexerRecord) => {
    if (!status) return;
    setPinningId(indexer.id);
    setBanner(null);
    const current = new Set(
      (status.config.protected_names || []).map((name) => name.trim()).filter(Boolean),
    );
    const lowerTarget = indexer.name.toLowerCase();
    const exists = Array.from(current).some((n) => n.toLowerCase() === lowerTarget);
    const nextNames = exists
      ? Array.from(current).filter((n) => n.toLowerCase() !== lowerTarget)
      : [...Array.from(current), indexer.name];

    try {
      await patchWatchdogConfig({protected_names: nextNames});
      setBanner({
        tone: 'ok',
        text: exists
          ? `Removed protection pin from ${indexer.name}.`
          : `Pinned ${indexer.name} as protected (never auto-suspended).`,
      });
      await loadStatus();
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Unable to update protected indexer list.',
      });
    } finally {
      setPinningId(null);
    }
  };

  const handleReenable = async (indexer: ProwlarrIndexerRecord) => {
    setReenablingId(indexer.id);
    setBanner(null);
    try {
      const res = await reenableWatchdogIndexer(indexer.id, true);
      const ok = Boolean(res.reenabled ?? res.ok ?? true);
      setBanner({
        tone: ok ? 'ok' : 'err',
        text: ok
          ? `Tested and re-enabled ${indexer.name}; triggered Prowlarr App Sync.`
          : String(res.reason || res.message || `Probe failed for ${indexer.name}.`),
      });
      await loadStatus();
      if (historyOpen) await loadHistory();
      onStatusUpdated?.();
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : `Failed to re-enable ${indexer.name}.`,
      });
    } finally {
      setReenablingId(null);
    }
  };

  const handleConfirmClearHistory = async () => {
    setClearingHistory(true);
    setBanner(null);
    try {
      const res = await archiveAndClearQueue({
        scope: 'watchdog_history',
        actor: 'ui:watchdog',
      });
      setClearModalOpen(false);
      setArchiveRefreshSignal((n) => n + 1);
      setBanner({
        tone: 'ok',
        text: res.archive_filename
          ? `Archived ${res.cleared_count} watchdog record${res.cleared_count === 1 ? '' : 's'} to ${res.archive_filename} before clearing.`
          : res.message,
      });
      await loadStatus();
      if (historyOpen) await loadHistory();
    } catch (err) {
      setBanner({
        tone: 'err',
        text: err instanceof Error ? err.message : 'Unable to archive and clear watchdog history.',
      });
    } finally {
      setClearingHistory(false);
    }
  };

  const indexers = status?.indexers ?? [];
  const suspendedCount = (indexers ?? []).filter((i) => i.watchdog_suspended).length;
  const protectedCount = (indexers ?? []).filter((i) => i.protected).length;
  const enabledCount = (indexers ?? []).filter((i) => i.enable && !i.watchdog_suspended).length;

  return (
    <div className="space-y-4">
      {/* Header + Action Rail */}
      <div className="fluent-card p-4 space-y-4">
        <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
          <div className="space-y-1 min-w-0">
            <div className="flex items-center gap-2">
              <Shield className="h-4 w-4 text-foreground shrink-0" aria-hidden="true" />
              <h2 className="text-[16px] font-semibold text-foreground">
                Prowlarr Indexer Watchdog
              </h2>
            </div>
            <p className="text-[12px] text-muted-foreground leading-relaxed">
              Automatically probes public torrent indexers on a schedule, suspends unresponsive
              hosts above the timeout threshold, and protects Usenet and pinned indexers.
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-2 shrink-0">
            <label className="inline-flex items-center gap-2 min-h-[40px] px-2.5 rounded-[7px] border border-border bg-[var(--fluent-layer-1)] text-[12px] text-foreground cursor-pointer select-none">
              <input
                type="checkbox"
                checked={dryRun}
                onChange={(e) => setDryRun(e.target.checked)}
                className="h-4 w-4 accent-[var(--fluent-accent)]"
              />
              <span>Dry run</span>
            </label>

            <button
              type="button"
              disabled={sweeping || loading}
              onClick={() => void handleRunSweep()}
              className="fluent-btn-primary min-h-[40px] px-3.5 text-[12px] font-semibold inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50"
            >
              {sweeping ? (
                <RefreshCw className="h-3.5 w-3.5 animate-spin" aria-hidden="true" />
              ) : (
                <Play className="h-3.5 w-3.5" aria-hidden="true" />
              )}
              <span>{sweeping ? 'Sweeping…' : 'Run Check Now'}</span>
            </button>
          </div>
        </div>

        {/* Summary Metrics Strip */}
        <div className="grid grid-cols-2 sm:grid-cols-4 gap-2.5">
          <div className="rounded-[8px] border border-border bg-[var(--fluent-layer-1)] p-3">
            <div className="text-[11px] uppercase tracking-[0.04em] text-muted-foreground">
              Indexers
            </div>
            <div className="text-[20px] font-semibold text-foreground tabular-nums mt-0.5">
              {indexers.length}
            </div>
          </div>
          <div className="rounded-[8px] border border-border bg-[var(--fluent-layer-1)] p-3">
            <div className="text-[11px] uppercase tracking-[0.04em] text-muted-foreground">
              Active
            </div>
            <div className="text-[20px] font-semibold text-[var(--fluent-success)] tabular-nums mt-0.5">
              {enabledCount}
            </div>
          </div>
          <div className="rounded-[8px] border border-border bg-[var(--fluent-layer-1)] p-3">
            <div className="text-[11px] uppercase tracking-[0.04em] text-muted-foreground">
              Suspended
            </div>
            <div
              className={cn(
                'text-[20px] font-semibold tabular-nums mt-0.5',
                suspendedCount > 0 ? 'text-[var(--fluent-danger)]' : 'text-foreground',
              )}
            >
              {suspendedCount}
            </div>
          </div>
          <div className="rounded-[8px] border border-border bg-[var(--fluent-layer-1)] p-3">
            <div className="text-[11px] uppercase tracking-[0.04em] text-muted-foreground">
              Protected
            </div>
            <div className="text-[20px] font-semibold text-foreground tabular-nums mt-0.5">
              {protectedCount}
            </div>
          </div>
        </div>

        {banner && (
          <div
            role={banner.tone === 'err' ? 'alert' : 'status'}
            className={cn(
              'rounded-[8px] border px-3 py-2 text-[12px]',
              banner.tone === 'err'
                ? 'border-[var(--fluent-danger)] text-[var(--fluent-danger)] bg-[var(--fluent-layer-1)]'
                : 'border-[var(--fluent-success)] text-foreground bg-[var(--fluent-layer-1)]',
            )}
          >
            {banner.text}
          </div>
        )}

        {status && !status.configured && (
          <div className="rounded-[8px] border border-dashed border-border px-3.5 py-3 text-[12px] text-muted-foreground">
            Prowlarr is not configured yet. Add your Prowlarr URL and API key in the{' '}
            <strong className="text-foreground">Setup &amp; Stack</strong> tab to enable live
            indexer probing.
          </div>
        )}
      </div>

      {/* Indexer Inventory: Responsive Cards on <640px, Archival Table on >=640px */}
      <div className="fluent-card overflow-hidden">
        <div className="px-4 py-3 border-b border-border flex flex-wrap items-center justify-between gap-2">
          <div className="text-[13px] font-semibold text-foreground">
            Indexer Health Matrix
          </div>
          <div className="text-[11px] text-muted-foreground tabular-nums">
            Last run: {status?.last_run ? formatTime(status.last_run.completed_at || status.last_run.started_at) : 'Not run yet'}
          </div>
        </div>

        {loading && indexers.length === 0 ? (
          <div className="p-6 text-[12px] text-muted-foreground text-center">
            Querying Prowlarr indexers…
          </div>
        ) : indexers.length === 0 ? (
          <div className="p-6 text-[12px] text-muted-foreground text-center">
            No Prowlarr indexers returned yet.
          </div>
        ) : (
          <>
            {/* Mobile stacked cards (<640px) — zero horizontal overflow at 360px */}
            <div className="divide-y divide-border sm:hidden">
              {(indexers ?? []).map((idx) => {
                const st = statusMeta(idx);
                const isUsenetProtected = idx.protocol.toLowerCase() === 'usenet' && protectUsenet;
                return (
                  <div key={idx.id} className="p-3.5 space-y-2.5">
                    <div className="flex items-start justify-between gap-2">
                      <div className="min-w-0">
                        <div className="text-[13px] font-semibold text-foreground truncate">
                          {idx.name}
                        </div>
                        <div className="flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] text-muted-foreground tabular-nums mt-0.5">
                          <span className="uppercase">{idx.protocol}</span>
                          <span aria-hidden="true">·</span>
                          <span className={cn('font-medium', st.toneClass)}>{st.label}</span>
                          <span aria-hidden="true">·</span>
                          <span>
                            {idx.last_latency_ms != null ? `${idx.last_latency_ms} ms` : '—'}
                          </span>
                        </div>
                      </div>
                      <button
                        type="button"
                        disabled={pinningId === idx.id || isUsenetProtected}
                        onClick={() => void handleToggleProtected(idx)}
                        title={
                          isUsenetProtected
                            ? 'Protected automatically by Usenet rule'
                            : idx.protected
                              ? 'Remove protection pin'
                              : 'Pin as protected'
                        }
                        className="fluent-btn-secondary min-h-[40px] min-w-[40px] px-2.5 text-[11px] inline-flex items-center justify-center gap-1 cursor-pointer disabled:opacity-50"
                      >
                        {idx.protected ? (
                          <ShieldCheck className="h-3.5 w-3.5 text-[var(--fluent-success)]" aria-hidden="true" />
                        ) : (
                          <ShieldOff className="h-3.5 w-3.5 text-muted-foreground" aria-hidden="true" />
                        )}
                      </button>
                    </div>

                    {idx.last_reason && (
                      <p className="text-[11px] text-muted-foreground leading-snug">
                        {idx.last_reason}
                      </p>
                    )}

                    {idx.watchdog_suspended && (
                      <button
                        type="button"
                        disabled={reenablingId === idx.id}
                        onClick={() => void handleReenable(idx)}
                        className="fluent-btn-secondary w-full min-h-[40px] px-3 text-[12px] font-medium inline-flex items-center justify-center gap-1.5 cursor-pointer disabled:opacity-50"
                      >
                        <RotateCcw
                          className={cn('h-3.5 w-3.5', reenablingId === idx.id && 'animate-spin')}
                          aria-hidden="true"
                        />
                        <span>
                          {reenablingId === idx.id ? 'Testing…' : 'Test & Re-Enable'}
                        </span>
                      </button>
                    )}
                  </div>
                );
              })}
            </div>

            {/* Desktop archival table (>=640px) */}
            <div className="hidden sm:block overflow-x-auto">
              <table className="w-full text-left border-collapse text-[12px]">
                <thead>
                  <tr className="border-b border-border bg-[var(--fluent-layer-1)] text-[11px] uppercase tracking-[0.04em] text-muted-foreground">
                    <th className="py-2.5 px-4 font-medium">Indexer</th>
                    <th className="py-2.5 px-3 font-medium">Protocol</th>
                    <th className="py-2.5 px-3 font-medium">State</th>
                    <th className="py-2.5 px-3 font-medium text-right">Latency</th>
                    <th className="py-2.5 px-3 font-medium">Protection</th>
                    <th className="py-2.5 px-4 font-medium text-right">Action</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-border">
                  {(indexers ?? []).map((idx) => {
                    const st = statusMeta(idx);
                    const isUsenetProtected =
                      idx.protocol.toLowerCase() === 'usenet' && protectUsenet;
                    return (
                      <tr
                        key={idx.id}
                        className="hover:bg-[var(--fluent-layer-1-hover)] transition-colors"
                      >
                        <td className="py-2.5 px-4">
                          <div className="font-medium text-foreground">{idx.name}</div>
                          {idx.last_reason && (
                            <div className="text-[11px] text-muted-foreground truncate max-w-[260px]">
                              {idx.last_reason}
                            </div>
                          )}
                        </td>
                        <td className="py-2.5 px-3 uppercase text-[11px] text-muted-foreground font-mono">
                          {idx.protocol}
                        </td>
                        <td className={cn('py-2.5 px-3 font-medium', st.toneClass)}>
                          {st.label}
                        </td>
                        <td className="py-2.5 px-3 text-right font-mono tabular-nums text-foreground">
                          {idx.last_latency_ms != null ? `${idx.last_latency_ms} ms` : '—'}
                        </td>
                        <td className="py-2.5 px-3">
                          <button
                            type="button"
                            disabled={pinningId === idx.id || isUsenetProtected}
                            onClick={() => void handleToggleProtected(idx)}
                            className="fluent-btn-secondary min-h-[34px] px-2.5 text-[11px] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-60"
                          >
                            {idx.protected ? (
                              <>
                                <ShieldCheck
                                  className="h-3.5 w-3.5 text-[var(--fluent-success)]"
                                  aria-hidden="true"
                                />
                                <span>{isUsenetProtected ? 'Usenet' : 'Pinned'}</span>
                              </>
                            ) : (
                              <>
                                <ShieldOff
                                  className="h-3.5 w-3.5 text-muted-foreground"
                                  aria-hidden="true"
                                />
                                <span>Pin</span>
                              </>
                            )}
                          </button>
                        </td>
                        <td className="py-2.5 px-4 text-right">
                          {idx.watchdog_suspended ? (
                            <button
                              type="button"
                              disabled={reenablingId === idx.id}
                              onClick={() => void handleReenable(idx)}
                              className="fluent-btn-secondary min-h-[34px] px-3 text-[11px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50"
                            >
                              <RotateCcw
                                className={cn(
                                  'h-3.5 w-3.5',
                                  reenablingId === idx.id && 'animate-spin',
                                )}
                                aria-hidden="true"
                              />
                              <span>
                                {reenablingId === idx.id ? 'Testing…' : 'Test & Re-Enable'}
                              </span>
                            </button>
                          ) : (
                            <span className="inline-flex items-center gap-1 text-[11px] text-muted-foreground">
                              <CheckCircle2 className="h-3.5 w-3.5" aria-hidden="true" />
                              <span>Monitored</span>
                            </span>
                          )}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </>
        )}
      </div>

      {/* Guardrail Controls Card */}
      <div className="fluent-card p-4 space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h3 className="text-[14px] font-semibold text-foreground">
              Schedule &amp; Timeout Guardrails
            </h3>
            <p className="text-[12px] text-muted-foreground">
              Tune probe cadence and response ceilings before automatic suspension triggers.
            </p>
          </div>
          <button
            type="button"
            disabled={savingConfig}
            onClick={() => void handleSaveConfig()}
            className="fluent-btn-primary min-h-[40px] px-4 text-[12px] font-semibold cursor-pointer disabled:opacity-50"
          >
            {savingConfig ? 'Saving…' : 'Save Guardrails'}
          </button>
        </div>

        <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
          <label className="space-y-1.5 block">
            <div className="flex items-center justify-between text-[12px]">
              <span className="text-foreground font-medium">Probe Timeout</span>
              <span className="font-mono tabular-nums text-muted-foreground">
                {timeoutSeconds}s
              </span>
            </div>
            <input
              type="range"
              min={5}
              max={60}
              step={1}
              value={timeoutSeconds}
              onChange={(e) => setTimeoutSeconds(Number(e.target.value))}
              className="w-full accent-[var(--fluent-accent)]"
            />
          </label>

          <label className="space-y-1.5 block">
            <div className="flex items-center justify-between text-[12px]">
              <span className="text-foreground font-medium">Sweep Interval</span>
              <span className="font-mono tabular-nums text-muted-foreground">
                Every {intervalMinutes} min
              </span>
            </div>
            <input
              type="range"
              min={5}
              max={180}
              step={5}
              value={intervalMinutes}
              onChange={(e) => setIntervalMinutes(Number(e.target.value))}
              className="w-full accent-[var(--fluent-accent)]"
            />
          </label>
        </div>

        <div className="grid grid-cols-1 sm:grid-cols-3 gap-2.5">
          <label className="flex items-center gap-2.5 p-2.5 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] cursor-pointer text-[12px] text-foreground">
            <input
              type="checkbox"
              checked={enabled}
              onChange={(e) => setEnabled(e.target.checked)}
              className="h-4 w-4 accent-[var(--fluent-accent)]"
            />
            <span>Background sweeps enabled</span>
          </label>
          <label className="flex items-center gap-2.5 p-2.5 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] cursor-pointer text-[12px] text-foreground">
            <input
              type="checkbox"
              checked={protectUsenet}
              onChange={(e) => setProtectUsenet(e.target.checked)}
              className="h-4 w-4 accent-[var(--fluent-accent)]"
            />
            <span>Protect all Usenet indexers</span>
          </label>
          <label className="flex items-center gap-2.5 p-2.5 rounded-[8px] border border-border bg-[var(--fluent-layer-1)] cursor-pointer text-[12px] text-foreground">
            <input
              type="checkbox"
              checked={autoReenableProbe}
              onChange={(e) => setAutoReenableProbe(e.target.checked)}
              className="h-4 w-4 accent-[var(--fluent-accent)]"
            />
            <span>Auto-probe suspended indexers</span>
          </label>
        </div>
      </div>

      {/* Layer 2: Expandable Suspension & Sweep History */}
      <div className="fluent-card overflow-hidden">
        <div className="px-4 py-3 flex flex-wrap items-center justify-between gap-2">
          <button
            type="button"
            onClick={() => setHistoryOpen((v) => !v)}
            aria-expanded={historyOpen}
            className="min-h-[40px] flex items-center gap-2 text-left cursor-pointer"
          >
            <Clock className="h-4 w-4 text-muted-foreground" aria-hidden="true" />
            <span className="text-[13px] font-semibold text-foreground">
              Watchdog Sweep &amp; Suspension Log
            </span>
            {historyOpen ? (
              <ChevronUp className="h-4 w-4 text-muted-foreground" aria-hidden="true" />
            ) : (
              <ChevronDown className="h-4 w-4 text-muted-foreground" aria-hidden="true" />
            )}
          </button>

          <button
            type="button"
            onClick={() => setClearModalOpen(true)}
            className="fluent-btn-secondary min-h-[38px] px-3 text-[12px] inline-flex items-center gap-1.5 cursor-pointer"
          >
            <Archive className="h-3.5 w-3.5" aria-hidden="true" />
            <span>Archive &amp; Clear History</span>
          </button>
        </div>

        <AnimatePresence initial={false}>
          {historyOpen && (
            <motion.div
              variants={disclosureFadeVariants}
              initial="initial"
              animate="animate"
              exit="exit"
              className="border-t border-border p-4 space-y-3"
            >
              {historyLoading ? (
                <p className="text-[12px] text-muted-foreground">Loading sweep history…</p>
              ) : runs.length === 0 && events.length === 0 ? (
                <p className="text-[12px] text-muted-foreground">
                  No watchdog sweeps recorded yet.
                </p>
              ) : (
                <div className="space-y-3">
                  {runs.slice(0, 8).map((run) => (
                    <div
                      key={run.id}
                      className="rounded-[8px] border border-border bg-[var(--fluent-layer-1)] p-3 flex flex-wrap items-center justify-between gap-2 text-[12px]"
                    >
                      <div className="flex items-center gap-2">
                        <Activity className="h-3.5 w-3.5 text-muted-foreground" aria-hidden="true" />
                        <span className="font-medium text-foreground">
                          Run #{run.id} {run.dry_run ? '(Dry Run)' : ''}
                        </span>
                        <span className="text-muted-foreground tabular-nums">
                          {formatTime(run.started_at)}
                        </span>
                      </div>
                      <div className="flex flex-wrap items-center gap-2 text-[11px] text-muted-foreground tabular-nums">
                        <span>{run.tested_count} tested</span>
                        <span aria-hidden="true">·</span>
                        <span className="text-[var(--fluent-success)]">
                          {run.healthy_count} healthy
                        </span>
                        <span aria-hidden="true">·</span>
                        <span
                          className={
                            run.suspended_count > 0 ? 'text-[var(--fluent-danger)] font-medium' : ''
                          }
                        >
                          {run.suspended_count} suspended
                        </span>
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </motion.div>
          )}
        </AnimatePresence>
      </div>

      {/* Saved Archive Logs for Watchdog History */}
      <ArchiveLogsDrawer
        scope="watchdog_history"
        refreshSignal={archiveRefreshSignal}
        title="Saved Watchdog History Archives"
      />

      <ArchiveConfirmModal
        open={clearModalOpen}
        title="Archive & Clear Watchdog History?"
        description="Every recorded watchdog run and indexer event will first be written to a timestamped JSON archive file in /data/logs/archives before clearing the history table."
        confirmLabel={clearingHistory ? 'Archiving…' : 'Archive & Clear'}
        busy={clearingHistory}
        onConfirm={() => void handleConfirmClearHistory()}
        onCancel={() => setClearModalOpen(false)}
      />
    </div>
  );
}
