import {
  Activity,
  Film,
  GitBranch,
  Inbox,
  Music2,
  PanelLeftClose,
  PanelLeftOpen,
  Settings,
  type LucideIcon,
} from 'lucide-react';
import {useEffect, useState, type ReactNode} from 'react';
import {cn} from '../lib/utils';
import {MmLogo} from './MmLogo';

export type HubSection = 'intake' | 'pipeline' | 'video' | 'music' | 'jobs' | 'settings';

export interface NavBadgeCounts {
  intake?: number;
  pipeline?: number;
  video?: number;
  music?: number;
  jobs?: number;
}

interface NavItemDef {
  id: HubSection;
  label: string;
  shortLabel: string;
  icon: LucideIcon;
  badgeKey?: keyof NavBadgeCounts;
}

const NAV_ITEMS: NavItemDef[] = [
  {id: 'intake', label: 'Intake & Hub', shortLabel: 'Hub', icon: Inbox, badgeKey: 'intake'},
  {
    id: 'pipeline',
    label: 'Pipeline',
    shortLabel: 'Pipe',
    icon: GitBranch,
    badgeKey: 'pipeline',
  },
  {id: 'video', label: 'Movies & TV', shortLabel: 'Video', icon: Film, badgeKey: 'video'},
  {id: 'music', label: 'Music', shortLabel: 'Music', icon: Music2, badgeKey: 'music'},
  {id: 'jobs', label: 'Jobs & Rollback', shortLabel: 'Jobs', icon: Activity, badgeKey: 'jobs'},
  {id: 'settings', label: 'Settings & Integrations', shortLabel: 'Config', icon: Settings},
];

const SIDEBAR_STORAGE_KEY = 'mm-sidebar-collapsed';

export interface FluentNavShellProps {
  activeSection: HubSection;
  onSelectSection: (section: HubSection) => void;
  badges: NavBadgeCounts;
  gatekeeperDrift?: boolean;
  topBar: ReactNode;
  children: ReactNode;
  overlay?: ReactNode;
}

export function FluentNavShell({
  activeSection,
  onSelectSection,
  badges,
  gatekeeperDrift = false,
  topBar,
  children,
  overlay,
}: FluentNavShellProps) {
  const [collapsed, setCollapsed] = useState<boolean>(() => {
    try {
      return window.localStorage.getItem(SIDEBAR_STORAGE_KEY) === 'true';
    } catch {
      return false;
    }
  });

  useEffect(() => {
    try {
      window.localStorage.setItem(SIDEBAR_STORAGE_KEY, collapsed ? 'true' : 'false');
    } catch {
      // ignore storage errors
    }
  }, [collapsed]);

  return (
    <div className="fluent-mica-canvas min-h-screen flex flex-col md:flex-row overflow-x-clip">
      {/* Desktop Collapsible 3D Liquid Frosted Glass Navigation Rail */}
      <aside
        aria-label="Primary navigation"
        data-collapsed={collapsed ? 'true' : 'false'}
        className="hidden md:flex fluent-sidebar-rail fluent-sidebar-glass md:shrink-0 flex-col border-r border-border sticky top-0 h-screen z-30"
      >
        <div
          className={cn(
            'h-[52px] flex items-center border-b border-border shrink-0 transition-[padding] duration-200',
            collapsed ? 'px-2 justify-center' : 'px-3.5 justify-between gap-2',
          )}
        >
          <button
            type="button"
            onClick={() => onSelectSection('intake')}
            title="Media Medic — Intake & Hub"
            className="inline-flex items-center gap-2 text-left hover:opacity-90 transition-opacity cursor-pointer min-w-0"
          >
            <MmLogo variant="mark" size={20} label="Media Medic" />
            <span className="fluent-sidebar-fade text-[14px] font-semibold tracking-tight text-foreground">
              Media Medic
            </span>
          </button>

          {!collapsed && (
            <button
              type="button"
              onClick={() => setCollapsed(true)}
              aria-label="Collapse side navigation"
              title="Collapse sidebar"
              className="h-7 w-7 rounded-[6px] inline-flex items-center justify-center text-muted-foreground hover:text-foreground hover:bg-[var(--fluent-layer-1-hover)] transition-colors cursor-pointer shrink-0"
            >
              <PanelLeftClose className="h-4 w-4" aria-hidden="true" />
            </button>
          )}
        </div>

        <nav className="flex-1 px-2 py-3 space-y-1 overflow-y-auto overflow-x-visible">
          {NAV_ITEMS.map((item) => {
            const Icon = item.icon;
            const active = activeSection === item.id;
            const count = item.badgeKey ? badges[item.badgeKey] : undefined;
            const hasBadge = typeof count === 'number' && count > 0;
            const showDrift = item.id === 'pipeline' && gatekeeperDrift;
            return (
              <div key={item.id} className="relative group">
                <button
                  type="button"
                  data-active={active ? 'true' : 'false'}
                  aria-current={active ? 'page' : undefined}
                  aria-label={collapsed ? item.label : undefined}
                  onClick={() => onSelectSection(item.id)}
                  className={cn(
                    'fluent-nav-item w-full flex items-center py-2.5 text-[13px] font-medium cursor-pointer text-left',
                    collapsed ? 'justify-center px-0' : 'justify-between gap-2.5 px-3',
                    active
                      ? 'text-foreground'
                      : 'text-muted-foreground hover:text-foreground hover:bg-[var(--fluent-layer-1)]',
                  )}
                >
                  <span
                    className={cn(
                      'flex items-center min-w-0',
                      collapsed ? 'justify-center' : 'gap-2.5',
                    )}
                  >
                    <span className="relative inline-flex items-center justify-center shrink-0">
                      <Icon
                        className={cn(
                          'h-4 w-4 shrink-0',
                          active ? 'text-[var(--fluent-accent)]' : 'text-muted-foreground',
                        )}
                        aria-hidden="true"
                      />
                      {collapsed && (hasBadge || showDrift) && (
                        <span
                          className={cn(
                            'absolute -top-1 -right-1 h-2 w-2 rounded-full ring-2 ring-[var(--fluent-canvas)]',
                            showDrift ? 'bg-[var(--fluent-warning)]' : 'bg-[var(--fluent-accent)]',
                          )}
                          aria-hidden="true"
                        />
                      )}
                    </span>
                    <span className="fluent-sidebar-fade truncate">{item.label}</span>
                  </span>

                  {!collapsed && (showDrift || hasBadge) && (
                    <span className="fluent-sidebar-fade flex items-center gap-1.5 shrink-0">
                      {showDrift && (
                        <span
                          title="Jellyfin Gatekeeper drift detected"
                          className="h-2 w-2 rounded-full bg-[var(--fluent-warning)]"
                          aria-label="Gatekeeper drift detected"
                        />
                      )}
                      {hasBadge && (
                        <span
                          className={cn(
                            'fluent-tabular text-[11px] font-medium px-2 py-0.5 rounded-full',
                            active
                              ? 'bg-[var(--fluent-accent-surface)] text-[var(--fluent-accent)]'
                              : 'bg-[var(--fluent-layer-1-hover)] text-muted-foreground',
                          )}
                        >
                          {count}
                        </span>
                      )}
                    </span>
                  )}
                </button>

                {/* Frosted Hover Tooltip when Collapsed */}
                {collapsed && (
                  <div
                    role="tooltip"
                    className="pointer-events-none opacity-0 group-hover:opacity-100 group-focus-within:opacity-100 transition-opacity duration-150 absolute left-[calc(100%+10px)] top-1/2 -translate-y-1/2 z-50 fluent-acrylic rounded-[8px] px-2.5 py-1.5 whitespace-nowrap flex items-center gap-2 text-[12px] font-medium text-foreground"
                  >
                    <span>{item.label}</span>
                    {hasBadge && (
                      <span className="fluent-tabular text-[11px] px-1.5 py-0.5 rounded-full bg-[var(--fluent-accent-surface)] text-[var(--fluent-accent)]">
                        {count}
                      </span>
                    )}
                  </div>
                )}
              </div>
            );
          })}
        </nav>

        <div
          className={cn(
            'py-2.5 border-t border-border text-[11px] text-muted-foreground flex items-center shrink-0',
            collapsed ? 'px-2 justify-center' : 'px-3.5 justify-between',
          )}
        >
          {collapsed ? (
            <button
              type="button"
              onClick={() => setCollapsed(false)}
              aria-label="Expand side navigation"
              title="Expand sidebar"
              className="h-7 w-7 rounded-[6px] inline-flex items-center justify-center text-muted-foreground hover:text-foreground hover:bg-[var(--fluent-layer-1-hover)] transition-colors cursor-pointer"
            >
              <PanelLeftOpen className="h-4 w-4" aria-hidden="true" />
            </button>
          ) : (
            <>
              <span className="fluent-sidebar-fade">Media Medic</span>
              <span className="fluent-sidebar-fade fluent-tabular">Local Hub</span>
            </>
          )}
        </div>
      </aside>

      {/* Main Content Column */}
      <div className="flex-1 min-w-0 flex flex-col">
        {topBar}

        <main className="flex-1 min-w-0 px-4 sm:px-6 lg:px-7 py-5 pb-28 md:pb-16 max-w-[1440px] w-full mx-auto">
          {children}
        </main>
      </div>

      {/* Mobile Bottom Navigation Bar (<= 768px, compact 360px-safe 6-tab grid) */}
      <nav
        aria-label="Mobile navigation"
        className="md:hidden fixed bottom-0 inset-x-0 z-40 h-[56px] fluent-acrylic-bar border-t border-border px-1 grid grid-cols-6 items-center gap-0.5"
      >
        {NAV_ITEMS.map((item) => {
          const Icon = item.icon;
          const active = activeSection === item.id;
          const count = item.badgeKey ? badges[item.badgeKey] : undefined;
          const showDrift = item.id === 'pipeline' && gatekeeperDrift;
          return (
            <button
              key={item.id}
              type="button"
              aria-current={active ? 'page' : undefined}
              aria-label={item.label}
              onClick={() => onSelectSection(item.id)}
              className={cn(
                'relative flex flex-col items-center justify-center gap-0.5 min-w-0 w-full h-[46px] px-1 rounded-[6px] text-[10px] font-medium cursor-pointer transition-colors',
                active
                  ? 'text-[var(--fluent-accent)] bg-[var(--fluent-accent-surface)]'
                  : 'text-muted-foreground hover:text-foreground',
              )}
            >
              <span className="relative inline-flex">
                <Icon className="h-4 w-4 shrink-0" aria-hidden="true" />
                {showDrift && (
                  <span
                    className="absolute -top-0.5 -right-1 h-2 w-2 rounded-full bg-[var(--fluent-warning)] ring-1 ring-[var(--fluent-canvas)]"
                    aria-hidden="true"
                  />
                )}
              </span>
              <span className="truncate max-w-full leading-none">{item.shortLabel}</span>
              {typeof count === 'number' && count > 0 && (
                <span className="absolute top-1 right-1 fluent-tabular text-[9px] font-semibold px-1 rounded-full bg-[var(--fluent-accent)] text-[var(--fluent-accent-fg)] leading-[14px]">
                  {count > 99 ? '99+' : count}
                </span>
              )}
            </button>
          );
        })}
      </nav>

      {overlay}
    </div>
  );
}
