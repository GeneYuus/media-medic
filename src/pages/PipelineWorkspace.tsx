import {Activity, Bell, Inbox, Shield, ShieldAlert} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import type {ReactNode} from 'react';
import {IndexerWatchdogPanel} from '../components/pipeline/IndexerWatchdogPanel';
import {NotificationsPanel} from '../components/pipeline/NotificationsPanel';
import {PipelineLiveView} from '../components/pipeline/PipelineLiveView';
import type {PipelineStreamState} from '../hooks/usePipelineStream';
import {viewCrossfadeVariants} from '../lib/motion';
import {cn} from '../lib/utils';

export type PipelineSubTab = 'live' | 'intake' | 'watchdog' | 'alerts';

export interface PipelineWorkspaceProps {
  stream: PipelineStreamState;
  subTab: PipelineSubTab;
  onSelectSubTab: (tab: PipelineSubTab) => void;
  onOpenDoctor: () => void;
  onNotify: (message: string, tone?: 'success' | 'danger' | 'info') => void;
  intakeCount?: number;
  intakeContent: ReactNode;
}

const SUB_TABS: Array<{
  id: PipelineSubTab;
  label: string;
  shortLabel: string;
  icon: typeof Activity;
}> = [
  {id: 'live', label: 'Live 10-Step Stream', shortLabel: 'Live', icon: Activity},
  {id: 'intake', label: 'Intake & Hub', shortLabel: 'Intake', icon: Inbox},
  {id: 'watchdog', label: 'Indexer Watchdog', shortLabel: 'Watchdog', icon: Shield},
  {id: 'alerts', label: 'Alerts & Policy', shortLabel: 'Alerts', icon: Bell},
];

export function PipelineWorkspace({
  stream,
  subTab,
  onSelectSubTab,
  onOpenDoctor,
  onNotify,
  intakeCount = 0,
  intakeContent,
}: PipelineWorkspaceProps) {
  const gatekeeperDrift = Boolean(stream.stackAudit && !stream.stackAudit.gatekeeper_compliant);

  return (
    <div className="space-y-4">
      {/* Sub-navigation bar — flat monochrome 1px hairline and 360px-safe */}
      <div className="arena-card p-1.5 flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
        <div
          role="tablist"
          aria-label="Pipeline workspace sections"
          className="grid grid-cols-4 sm:flex sm:flex-wrap items-center gap-1"
        >
          {SUB_TABS.map((tab) => {
            const Icon = tab.icon;
            const active = subTab === tab.id;
            const count = tab.id === 'intake' && intakeCount > 0 ? intakeCount : undefined;
            return (
              <button
                key={tab.id}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => onSelectSubTab(tab.id)}
                className={cn(
                  'relative min-h-[36px] px-2 sm:px-3 rounded-[3px] text-[12px] font-medium inline-flex items-center justify-center gap-1.5 arena-transition cursor-pointer whitespace-nowrap',
                  active
                    ? 'bg-[var(--arena-fg)] text-[var(--arena-bg)]'
                    : 'text-[var(--arena-fg-muted)] hover:text-[var(--arena-fg)] hover:bg-[var(--arena-surface-hover)]',
                )}
              >
                <Icon className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
                <span className="hidden sm:inline">{tab.label}</span>
                <span className="sm:hidden text-[11px]">{tab.shortLabel}</span>
                {count !== undefined && (
                  <span
                    className={cn(
                      'arena-tabular text-[10.5px] px-1 rounded-[2px]',
                      active
                        ? 'bg-[var(--arena-bg)]/15 text-[var(--arena-bg)]'
                        : 'bg-[var(--arena-surface-subtle)] text-[var(--arena-fg-muted)]',
                    )}
                  >
                    {count}
                  </span>
                )}
              </button>
            );
          })}
        </div>

        {gatekeeperDrift && (
          <button
            type="button"
            onClick={onOpenDoctor}
            className="min-h-[34px] px-3 rounded-[3px] border border-[var(--arena-alert)] text-[11.5px] font-medium text-[var(--arena-fg)] inline-flex items-center justify-center gap-1.5 hover:bg-[var(--arena-surface-hover)] arena-transition cursor-pointer shrink-0 whitespace-nowrap"
          >
            <ShieldAlert
              className="h-3.5 w-3.5 text-[var(--arena-alert)] shrink-0"
              aria-hidden="true"
            />
            <span>Gatekeeper Drift — Open Doctor</span>
          </button>
        )}
      </div>

      {/* Stationary Opacity-Only Sub-View Transitions */}
      <AnimatePresence mode="wait">
        <motion.div
          key={subTab}
          variants={viewCrossfadeVariants}
          initial="hidden"
          animate="visible"
          exit="exit"
        >
          {subTab === 'live' && (
            <PipelineLiveView
              stream={stream}
              onOpenSetup={onOpenDoctor}
              onNotify={onNotify}
            />
          )}
          {subTab === 'intake' && intakeContent}
          {subTab === 'watchdog' && (
            <IndexerWatchdogPanel onStatusUpdated={() => void stream.refreshNow()} />
          )}
          {subTab === 'alerts' && <NotificationsPanel />}
        </motion.div>
      </AnimatePresence>
    </div>
  );
}
