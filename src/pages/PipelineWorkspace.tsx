import {Activity, Bell, Shield, ShieldAlert, Wrench} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import {useState} from 'react';
import {IndexerWatchdogPanel} from '../components/pipeline/IndexerWatchdogPanel';
import {NotificationsPanel} from '../components/pipeline/NotificationsPanel';
import {PipelineLiveView} from '../components/pipeline/PipelineLiveView';
import {SetupWizard} from '../components/pipeline/SetupWizard';
import type {PipelineStreamState} from '../hooks/usePipelineStream';
import {fadeVariants} from '../lib/motion';
import {cn} from '../lib/utils';

export type PipelineSubTab = 'live' | 'watchdog' | 'setup' | 'alerts';

export interface PipelineWorkspaceProps {
  stream: PipelineStreamState;
  onNotify: (message: string, tone?: 'success' | 'danger' | 'info') => void;
}

const SUB_TABS: Array<{
  id: PipelineSubTab;
  label: string;
  shortLabel: string;
  icon: typeof Activity;
}> = [
  {id: 'live', label: 'Live Pipeline', shortLabel: 'Live', icon: Activity},
  {id: 'watchdog', label: 'Indexer Watchdog', shortLabel: 'Watchdog', icon: Shield},
  {id: 'setup', label: 'Setup & Stack', shortLabel: 'Setup', icon: Wrench},
  {id: 'alerts', label: 'Alerts & Policy', shortLabel: 'Alerts', icon: Bell},
];

export function PipelineWorkspace({stream, onNotify}: PipelineWorkspaceProps) {
  const [subTab, setSubTab] = useState<PipelineSubTab>('live');
  const gatekeeperDrift = Boolean(stream.stackAudit && !stream.stackAudit.gatekeeper_compliant);

  return (
    <div className="space-y-4">
      {/* Sub-navigation bar — compact and 360px-safe */}
      <div className="fluent-card p-2 flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
        <div
          role="tablist"
          aria-label="Pipeline workspace sections"
          className="grid grid-cols-4 sm:flex sm:flex-wrap items-center gap-1"
        >
          {SUB_TABS.map((tab) => {
            const Icon = tab.icon;
            const active = subTab === tab.id;
            const showDriftDot = tab.id === 'setup' && gatekeeperDrift;
            return (
              <button
                key={tab.id}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => setSubTab(tab.id)}
                className={cn(
                  'relative min-h-[40px] px-2 sm:px-3.5 rounded-[7px] text-[12px] font-medium inline-flex items-center justify-center gap-1.5 transition-colors cursor-pointer whitespace-nowrap',
                  active
                    ? 'bg-[var(--fluent-layer-2)] text-foreground border border-[var(--fluent-border-strong)]'
                    : 'text-muted-foreground hover:text-foreground hover:bg-[var(--fluent-layer-1-hover)] border border-transparent',
                )}
              >
                <Icon className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
                <span className="hidden sm:inline">{tab.label}</span>
                <span className="sm:hidden text-[11px]">{tab.shortLabel}</span>
                {showDriftDot && (
                  <span
                    className="h-2 w-2 rounded-full bg-[var(--fluent-warning)] shrink-0"
                    title="Jellyfin Gatekeeper drift detected"
                    aria-label="Gatekeeper drift detected"
                  />
                )}
              </button>
            );
          })}
        </div>

        {gatekeeperDrift && subTab !== 'setup' && (
          <button
            type="button"
            onClick={() => setSubTab('setup')}
            className="min-h-[36px] px-3 rounded-[7px] border border-[var(--fluent-warning)] text-[11px] font-medium text-foreground inline-flex items-center justify-center gap-1.5 hover:bg-[var(--fluent-layer-1-hover)] transition-colors cursor-pointer shrink-0"
          >
            <ShieldAlert
              className="h-3.5 w-3.5 text-[var(--fluent-warning)] shrink-0"
              aria-hidden="true"
            />
            <span>Gatekeeper Drift — Review Setup</span>
          </button>
        )}
      </div>

      {/* Stationary Opacity-Only Sub-View Transitions */}
      <AnimatePresence mode="wait">
        <motion.div
          key={subTab}
          variants={fadeVariants}
          initial="initial"
          animate="animate"
          exit="exit"
        >
          {subTab === 'live' && (
            <PipelineLiveView
              stream={stream}
              onOpenSetup={() => setSubTab('setup')}
              onNotify={onNotify}
            />
          )}
          {subTab === 'watchdog' && (
            <IndexerWatchdogPanel onStatusUpdated={() => void stream.refreshNow()} />
          )}
          {subTab === 'setup' && (
            <SetupWizard
              onStackChanged={() => void stream.refreshNow()}
              onNotify={onNotify}
            />
          )}
          {subTab === 'alerts' && <NotificationsPanel />}
        </motion.div>
      </AnimatePresence>
    </div>
  );
}
