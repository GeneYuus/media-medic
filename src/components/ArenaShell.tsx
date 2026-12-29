import {
  Film,
  GitBranch,
  Music2,
  Settings,
  Stethoscope,
  type LucideIcon,
} from 'lucide-react';
import type {ReactNode} from 'react';
import {cn} from '../lib/utils';

export type HubSection = 'pipeline' | 'video' | 'music' | 'doctor' | 'settings';
export type NavTarget = HubSection | 'intake' | 'jobs';

export interface NavBadgeCounts {
  pipeline?: number;
  video?: number;
  music?: number;
  doctor?: number;
  settings?: number;
}

export interface ArenaNavItemDef {
  id: HubSection;
  label: string;
  shortLabel: string;
  icon: LucideIcon;
  badgeKey?: keyof NavBadgeCounts;
}

export const ARENA_NAV_ITEMS: readonly ArenaNavItemDef[] = [
  {id: 'pipeline', label: 'Pipeline', shortLabel: 'Pipeline', icon: GitBranch, badgeKey: 'pipeline'},
  {id: 'video', label: 'Video', shortLabel: 'Video', icon: Film, badgeKey: 'video'},
  {id: 'music', label: 'Music', shortLabel: 'Music', icon: Music2, badgeKey: 'music'},
  {id: 'doctor', label: 'Doctor', shortLabel: 'Doctor', icon: Stethoscope, badgeKey: 'doctor'},
  {id: 'settings', label: 'Settings', shortLabel: 'Settings', icon: Settings},
] as const;

export interface ArenaShellProps {
  activeSection: HubSection;
  onSelectSection: (section: HubSection) => void;
  badges: NavBadgeCounts;
  gatekeeperDrift?: boolean;
  topBar: ReactNode;
  children: ReactNode;
  overlay?: ReactNode;
}

export function ArenaShell({
  activeSection,
  onSelectSection,
  badges,
  gatekeeperDrift = false,
  topBar,
  children,
  overlay,
}: ArenaShellProps) {
  return (
    <div className="arena-canvas min-h-screen flex flex-col overflow-x-clip">
      {topBar}

      <main className="flex-1 min-w-0 w-full max-w-[1440px] mx-auto px-[var(--arena-page-px)] py-5 max-[520px]:pb-[calc(76px+env(safe-area-inset-bottom))] pb-14">
        {children}
      </main>

      {/* <= 520px nzb360 5-slot monochrome mobile bottom bar */}
      <nav
        aria-label="Mobile navigation"
        className="hidden max-[520px]:grid fixed bottom-0 inset-x-0 z-40 min-h-[56px] pb-[env(safe-area-inset-bottom)] arena-mobile-bar px-1 grid-cols-5 items-center gap-0.5"
      >
        {ARENA_NAV_ITEMS.map((item) => {
          const Icon = item.icon;
          const active = activeSection === item.id;
          const count = item.badgeKey ? badges[item.badgeKey] : undefined;
          const showDrift = item.id === 'doctor' && gatekeeperDrift;
          return (
            <button
              key={item.id}
              type="button"
              aria-current={active ? 'page' : undefined}
              aria-label={item.label}
              onClick={() => onSelectSection(item.id)}
              className={cn(
                'relative flex flex-col items-center justify-center gap-1 min-w-0 w-full h-[46px] px-1 rounded-[3px] text-[10px] font-medium cursor-pointer arena-transition',
                active
                  ? 'text-[var(--arena-fg)] bg-[var(--arena-surface)] border border-[var(--arena-border-strong)]'
                  : 'text-[var(--arena-fg-muted)] hover:text-[var(--arena-fg)] border border-transparent',
              )}
            >
              <span className="relative inline-flex">
                <Icon className="h-4 w-4 shrink-0" aria-hidden="true" />
                {showDrift && (
                  <span
                    className="absolute -top-0.5 -right-1 h-2 w-2 rounded-full bg-[var(--arena-alert)] ring-1 ring-[var(--arena-bg)]"
                    aria-hidden="true"
                  />
                )}
              </span>
              <span className="truncate max-w-full leading-none">{item.shortLabel}</span>
              {typeof count === 'number' && count > 0 && (
                <span className="absolute top-0.5 right-1 arena-tabular text-[9px] font-semibold px-1 rounded-[2px] bg-[var(--arena-fg)] text-[var(--arena-bg)] leading-[13px]">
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
