import {
  Check,
  Copy,
  Download,
  RefreshCw,
  ShieldCheck,
  Terminal,
  Wrench,
} from 'lucide-react';
import {useCallback, useEffect, useState} from 'react';
import {
  fetchSshStatus,
  getSshHostScriptUrl,
  triggerSshReenable,
  type SshReenableResponse,
  type SshRecoveryStatusResponse,
} from '../lib/api';
import {cn} from '../lib/utils';
import {ArenaBadge, ArenaDisclosure} from './ArenaControls';

export interface SshRecoveryCardProps {
  onNotify: (message: string, tone?: 'success' | 'danger' | 'info') => void;
}

function formatShortTime(iso?: string | null): string {
  if (!iso) return 'Never';
  const dt = new Date(iso);
  if (Number.isNaN(dt.getTime())) return iso;
  return dt.toLocaleTimeString(undefined, {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });
}

export function SshRecoveryCard({onNotify}: SshRecoveryCardProps) {
  const [status, setStatus] = useState<SshRecoveryStatusResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [probing, setProbing] = useState(false);
  const [reenabling, setReenabling] = useState(false);
  const [lastOutcome, setLastOutcome] = useState<SshReenableResponse | null>(null);
  const [copiedPs, setCopiedPs] = useState(false);

  const loadStatus = useCallback(async (silent = false) => {
    if (!silent) setProbing(true);
    try {
      const next = await fetchSshStatus();
      setStatus(next);
    } catch (err) {
      if (!silent) {
        onNotify(
          err instanceof Error ? err.message : 'Unable to probe Windows SSH endpoint',
          'danger',
        );
      }
    } finally {
      setLoading(false);
      setProbing(false);
    }
  }, [onNotify]);

  useEffect(() => {
    void loadStatus(true);
  }, [loadStatus]);

  const handleReenable = async () => {
    setReenabling(true);
    try {
      const res = await triggerSshReenable({wait_seconds: 3.0});
      setLastOutcome(res);
      const next = await fetchSshStatus();
      setStatus(next);
      onNotify(
        res.message,
        res.ok ? 'success' : 'info',
      );
    } catch (err) {
      onNotify(
        err instanceof Error ? err.message : 'SSH recovery trigger failed',
        'danger',
      );
    } finally {
      setReenabling(false);
    }
  };

  const handleCopyPowerShell = async () => {
    const cmd = lastOutcome?.powershell_oneline || status?.powershell_oneline || '';
    if (!cmd) return;
    try {
      await navigator.clipboard.writeText(cmd);
      setCopiedPs(true);
      onNotify('Copied PowerShell 5.1 SSH recovery command', 'success');
      window.setTimeout(() => setCopiedPs(false), 1800);
    } catch {
      onNotify('Clipboard copy unavailable — select command text manually', 'info');
    }
  };

  const isOnline = Boolean(status?.reachable);
  const tone: 'success' | 'danger' | 'neutral' = loading
    ? 'neutral'
    : isOnline
      ? 'success'
      : 'danger';

  return (
    <ArenaDisclosure
      title="Termius SSH Recovery (Windows Host sshd)"
      subtitle={
        status
          ? `${status.host}:${status.port}${status.banner ? ` · ${status.banner}` : ''}`
          : 'Live port 22 probe, auto-trigger bridge, and PowerShell 5.1 fallback'
      }
      icon={Terminal}
      defaultOpen={!isOnline}
      badge={
        <ArenaBadge tone={tone}>
          {loading ? 'Checking' : isOnline ? 'SSH Online' : 'SSH Offline'}
        </ArenaBadge>
      }
    >
      <div className="space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="space-y-1 text-[12px]">
            <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-muted-foreground">
              <span>
                Target:{' '}
                <code className="font-mono text-foreground">
                  {status ? `${status.host}:${status.port}` : 'host.docker.internal:22'}
                </code>
              </span>
              <span aria-hidden="true">·</span>
              <span className="arena-tabular">
                Latency:{' '}
                <strong className="text-foreground font-mono">
                  {status?.latency_ms != null ? `${status.latency_ms}ms` : '—'}
                </strong>
              </span>
              <span aria-hidden="true">·</span>
              <span>
                Host Watchdog:{' '}
                <strong
                  className={cn(
                    status?.watchdog_active
                      ? 'text-[var(--arena-green-3)]'
                      : 'text-muted-foreground',
                  )}
                >
                  {status?.watchdog_active
                    ? `Active (${formatShortTime(status.watchdog_last_seen)})`
                    : 'Not installed yet'}
                </strong>
              </span>
            </div>
            {status?.error && !isOnline && (
              <p className="text-[11.5px] text-[var(--arena-red-3)]">{status.error}</p>
            )}
          </div>

          <div className="flex flex-wrap items-center gap-2 shrink-0">
            <button
              type="button"
              disabled={probing || reenabling}
              onClick={() => void loadStatus(false)}
              className="arena-btn-secondary h-[34px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50 whitespace-nowrap shrink-0"
            >
              <RefreshCw
                className={cn('h-3.5 w-3.5', probing && 'animate-spin')}
                aria-hidden="true"
              />
              <span>{probing ? 'Testing…' : 'Test Connection'}</span>
            </button>

            <button
              type="button"
              disabled={reenabling}
              onClick={() => void handleReenable()}
              className="arena-btn-primary h-[34px] px-3.5 text-[12px] font-semibold inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50 whitespace-nowrap shrink-0"
            >
              <Wrench
                className={cn('h-3.5 w-3.5', reenabling && 'animate-spin')}
                aria-hidden="true"
              />
              <span>{reenabling ? 'Re-enabling SSH…' : 'Re-enable SSH'}</span>
            </button>
          </div>
        </div>

        {lastOutcome && (
          <div
            role={lastOutcome.ok ? 'status' : 'alert'}
            className={cn(
              'rounded-[3px] border px-3 py-2.5 text-[12px] space-y-1',
              lastOutcome.ok
                ? 'border-[var(--arena-green-2)] bg-[var(--arena-surface)] text-foreground'
                : 'border-[var(--arena-border-strong)] bg-[var(--arena-surface)] text-foreground',
            )}
          >
            <div className="flex items-center gap-1.5 font-medium">
              <ShieldCheck
                className={cn(
                  'h-3.5 w-3.5 shrink-0',
                  lastOutcome.ok
                    ? 'text-[var(--arena-green-3)]'
                    : 'text-[var(--arena-alert)]',
                )}
                aria-hidden="true"
              />
              <span>{lastOutcome.message}</span>
            </div>
            {lastOutcome.trigger_written && lastOutcome.bridge_dir && (
              <div className="text-[11px] text-muted-foreground font-mono break-all">
                Trigger written: {lastOutcome.bridge_dir}/reenable-request.json
              </div>
            )}
          </div>
        )}

        {/* PowerShell 5.1 Fallback + One-Time Watchdog Installer */}
        <div className="border-t border-border pt-3 space-y-2.5">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div>
              <div className="text-[12px] font-medium text-foreground">
                PowerShell 5.1 Fallback &amp; Auto-Recovery Watchdog
              </div>
              <p className="text-[11px] text-muted-foreground">
                Run the Watchdog installer once in an elevated PowerShell window so clicking{' '}
                <strong>Re-enable SSH</strong> in Media Medic automatically restarts{' '}
                <code className="font-mono text-foreground">sshd</code> and opens port 22.
              </p>
            </div>
            <div className="flex flex-wrap items-center gap-1.5 shrink-0">
              <a
                href={getSshHostScriptUrl('install-watchdog', status?.port)}
                download="mm-install-ssh-watchdog.ps1"
                className="arena-btn-secondary h-[30px] px-2.5 text-[11.5px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap shrink-0"
              >
                <Download className="h-3 w-3" aria-hidden="true" />
                <span>Install Watchdog (.ps1)</span>
              </a>
              <a
                href={getSshHostScriptUrl('fix', status?.port)}
                download="mm-ssh-fix.ps1"
                className="arena-btn-secondary h-[30px] px-2.5 text-[11.5px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap shrink-0"
              >
                <Download className="h-3 w-3" aria-hidden="true" />
                <span>One-Shot Fix (.ps1)</span>
              </a>
            </div>
          </div>

          <div className="flex items-start gap-2">
            <code className="arena-input flex-1 px-2.5 py-2 text-[11px] font-mono break-all leading-relaxed select-all">
              {lastOutcome?.powershell_oneline ||
                status?.powershell_oneline ||
                'Set-Service -Name sshd -StartupType Automatic; Start-Service -Name sshd'}
            </code>
            <button
              type="button"
              onClick={() => void handleCopyPowerShell()}
              className="arena-btn-secondary h-[32px] px-3 text-[12px] inline-flex items-center gap-1.5 cursor-pointer whitespace-nowrap shrink-0"
            >
              {copiedPs ? (
                <Check className="h-3.5 w-3.5 text-[var(--arena-green-3)]" aria-hidden="true" />
              ) : (
                <Copy className="h-3.5 w-3.5" aria-hidden="true" />
              )}
              <span>{copiedPs ? 'Copied' : 'Copy PS 5.1'}</span>
            </button>
          </div>
        </div>
      </div>
    </ArenaDisclosure>
  );
}
