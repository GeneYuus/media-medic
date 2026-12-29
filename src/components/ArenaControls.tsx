import ArenaLogoIcon from '@aredotna/icons/ArenaLogoIcon';
import AsteriskIcon from '@aredotna/icons/AsteriskIcon';
import ClosedIcon from '@aredotna/icons/ClosedIcon';
import OpenIcon from '@aredotna/icons/OpenIcon';
import PrivateIcon from '@aredotna/icons/PrivateIcon';
import {ChevronDown, type LucideIcon} from 'lucide-react';
import {AnimatePresence, motion} from 'motion/react';
import {
  forwardRef,
  useState,
  type ButtonHTMLAttributes,
  type HTMLAttributes,
  type InputHTMLAttributes,
  type ReactNode,
  type SelectHTMLAttributes,
} from 'react';
import {settingsPanelVariants} from '../lib/motion';
import {cn} from '../lib/utils';

export type ArenaSemanticTone = 'success' | 'warning' | 'info' | 'danger' | 'neutral';

export type ArenaGlyphName = 'logo' | 'asterisk' | 'open' | 'closed' | 'private';

export function ArenaGlyph({
  name,
  className = 'h-3.5 w-3.5',
}: {
  name: ArenaGlyphName;
  className?: string;
}) {
  return (
    <span className={cn('relative inline-block shrink-0 align-middle', className)} aria-hidden="true">
      {name === 'logo' && <ArenaLogoIcon />}
      {name === 'asterisk' && <AsteriskIcon />}
      {name === 'open' && <OpenIcon />}
      {name === 'closed' && <ClosedIcon />}
      {name === 'private' && <PrivateIcon />}
    </span>
  );
}

export interface ArenaButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  variant?: 'primary' | 'secondary' | 'ghost' | 'danger';
  size?: 'xs' | 'sm' | 'md';
}

export const ArenaButton = forwardRef<HTMLButtonElement, ArenaButtonProps>(
  function ArenaButton(
    {variant = 'secondary', size = 'sm', className, type = 'button', ...props},
    ref,
  ) {
    const variantClasses: Record<NonNullable<ArenaButtonProps['variant']>, string> = {
      primary: 'arena-btn-primary',
      secondary: 'arena-btn-secondary',
      ghost: 'arena-btn-ghost',
      danger: 'arena-btn-danger',
    };
    const sizeClasses: Record<NonNullable<ArenaButtonProps['size']>, string> = {
      xs: 'min-h-[28px] px-2 text-[11px] gap-1',
      sm: 'min-h-[32px] px-3 text-[12px] gap-1.5',
      md: 'min-h-[38px] px-3.5 text-[12.5px] gap-2',
    };
    return (
      <button
        ref={ref}
        type={type}
        className={cn(
          'inline-flex items-center justify-center whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-45 disabled:cursor-not-allowed',
          variantClasses[variant],
          sizeClasses[size],
          className,
        )}
        {...props}
      />
    );
  },
);

export interface ArenaInputProps extends InputHTMLAttributes<HTMLInputElement> {}

export const ArenaInput = forwardRef<HTMLInputElement, ArenaInputProps>(
  function ArenaInput({className, ...props}, ref) {
    return (
      <input
        ref={ref}
        className={cn(
          'arena-input w-full h-[34px] px-2.5 text-[12.5px] leading-normal',
          className,
        )}
        {...props}
      />
    );
  },
);

export interface ArenaSelectProps extends SelectHTMLAttributes<HTMLSelectElement> {}

export const ArenaSelect = forwardRef<HTMLSelectElement, ArenaSelectProps>(
  function ArenaSelect({className, children, ...props}, ref) {
    return (
      <select
        ref={ref}
        className={cn(
          'arena-input h-[34px] px-2.5 text-[12.5px] leading-normal cursor-pointer',
          className,
        )}
        {...props}
      >
        {children}
      </select>
    );
  },
);

export interface ArenaSwitchProps {
  checked: boolean;
  onChange: (next: boolean) => void;
  label?: string;
  description?: string;
  disabled?: boolean;
  id?: string;
  className?: string;
}

export function ArenaSwitch({
  checked,
  onChange,
  label,
  description,
  disabled = false,
  id,
  className,
}: ArenaSwitchProps) {
  return (
    <div className={cn('flex items-center justify-between gap-3', className)}>
      {(label || description) && (
        <div className="min-w-0">
          {label && (
            <label
              htmlFor={id}
              onClick={() => !disabled && onChange(!checked)}
              className={cn(
                'block text-[13px] font-medium text-foreground leading-snug',
                !disabled && 'cursor-pointer',
              )}
            >
              {label}
            </label>
          )}
          {description && (
            <p className="text-[12px] text-muted-foreground leading-snug mt-0.5">{description}</p>
          )}
        </div>
      )}
      <button
        id={id}
        type="button"
        role="switch"
        aria-checked={checked}
        aria-label={label || 'Toggle setting'}
        disabled={disabled}
        onClick={() => onChange(!checked)}
        className="arena-switch"
      >
        <span className="arena-switch-thumb" aria-hidden="true" />
      </button>
    </div>
  );
}

export interface ArenaCardProps extends HTMLAttributes<HTMLDivElement> {
  surface?: 'surface' | 'canvas';
}

export function ArenaCard({surface = 'surface', className, ...props}: ArenaCardProps) {
  return (
    <div
      className={cn(surface === 'canvas' ? 'arena-panel' : 'arena-card', className)}
      {...props}
    />
  );
}

export function ArenaBadge({
  tone = 'neutral',
  children,
  title,
  className,
}: {
  tone?: ArenaSemanticTone;
  children: ReactNode;
  title?: string;
  className?: string;
}) {
  const toneStyles: Record<ArenaSemanticTone, string> = {
    success:
      'bg-[var(--arena-green-1)] text-[var(--arena-green-3)] border-[var(--arena-green-2)]',
    warning:
      'bg-[var(--arena-surface)] text-[var(--arena-alert)] border-[var(--arena-border-strong)]',
    info: 'bg-[var(--arena-blue-1)] text-[var(--arena-blue-2)] border-[var(--arena-blue-2)]/40',
    danger: 'bg-[var(--arena-red-1)] text-[var(--arena-red-3)] border-[var(--arena-red-2)]',
    neutral: 'bg-[var(--arena-bg)] text-[var(--arena-fg-muted)] border-[var(--arena-border)]',
  };
  return (
    <span
      title={title}
      className={cn(
        'inline-flex items-center gap-1.5 px-2 py-0.5 rounded-[3px] border text-[11px] font-medium whitespace-nowrap shrink-0 arena-tabular',
        toneStyles[tone],
        className,
      )}
    >
      {children}
    </span>
  );
}

export interface ArenaDisclosureProps {
  title: string;
  subtitle?: string;
  badge?: ReactNode;
  icon?: LucideIcon;
  defaultOpen?: boolean;
  children: ReactNode;
  className?: string;
}

export function ArenaDisclosure({
  title,
  subtitle,
  badge,
  icon: Icon,
  defaultOpen = false,
  children,
  className,
}: ArenaDisclosureProps) {
  const [open, setOpen] = useState(defaultOpen);
  return (
    <div className={cn('arena-card overflow-hidden', className)}>
      <button
        type="button"
        aria-expanded={open}
        onClick={() => setOpen((prev) => !prev)}
        className="w-full flex items-center justify-between gap-3 px-4 py-3 text-left hover:bg-[var(--arena-surface-hover)] arena-transition cursor-pointer"
      >
        <div className="flex items-center gap-3 min-w-0">
          {Icon && <Icon className="h-4 w-4 text-muted-foreground shrink-0" aria-hidden="true" />}
          <div className="min-w-0">
            <div className="text-[13px] font-semibold text-foreground truncate">{title}</div>
            {subtitle && (
              <div className="text-[12px] text-muted-foreground truncate mt-0.5">{subtitle}</div>
            )}
          </div>
        </div>
        <div className="flex items-center gap-2.5 shrink-0">
          {badge}
          <ChevronDown
            className={cn(
              'h-4 w-4 text-muted-foreground transition-transform duration-150',
              open && 'rotate-180',
            )}
            aria-hidden="true"
          />
        </div>
      </button>
      <AnimatePresence initial={false}>
        {open && (
          <motion.div
            variants={settingsPanelVariants}
            initial="hidden"
            animate="visible"
            exit="exit"
            className="border-t border-[var(--arena-border)] px-4 py-4 bg-[var(--arena-bg)]"
          >
            {children}
          </motion.div>
        )}
      </AnimatePresence>
    </div>
  );
}

export interface SegmentedOption<T extends string> {
  id: T;
  label: string;
  count?: number;
}

export function ArenaSegmentedControl<T extends string>({
  options,
  value,
  onChange,
  ariaLabel,
  className,
}: {
  options: Array<SegmentedOption<T>>;
  value: T;
  onChange: (next: T) => void;
  ariaLabel: string;
  className?: string;
}) {
  return (
    <div
      role="tablist"
      aria-label={ariaLabel}
      className={cn(
        'inline-flex flex-wrap items-center gap-1 p-1 rounded-[3px] border border-[var(--arena-border)] bg-[var(--arena-surface)]',
        className,
      )}
    >
      {options.map((opt) => {
        const active = value === opt.id;
        return (
          <button
            key={opt.id}
            type="button"
            role="tab"
            aria-selected={active}
            onClick={() => onChange(opt.id)}
            className={cn(
              'inline-flex items-center gap-1.5 px-3 py-1.5 text-[12px] font-medium rounded-[3px] whitespace-nowrap shrink-0 arena-transition cursor-pointer',
              active
                ? 'bg-[var(--arena-fg)] text-[var(--arena-bg)]'
                : 'text-[var(--arena-fg-muted)] hover:text-[var(--arena-fg)] hover:bg-[var(--arena-surface-hover)]',
            )}
          >
            <span>{opt.label}</span>
            {typeof opt.count === 'number' && (
              <span
                className={cn(
                  'arena-tabular text-[11px] px-1.5 rounded-[3px]',
                  active
                    ? 'bg-[var(--arena-bg)]/15 text-[var(--arena-bg)]'
                    : 'bg-[var(--arena-surface-subtle)] text-[var(--arena-fg-muted)]',
                )}
              >
                {opt.count}
              </span>
            )}
          </button>
        );
      })}
    </div>
  );
}

export function ArenaProgressBar({
  value,
  indeterminate = false,
  tone = 'info',
  className,
}: {
  value?: number;
  indeterminate?: boolean;
  tone?: 'info' | 'success' | 'warning' | 'danger';
  className?: string;
}) {
  const clamped = Math.max(0, Math.min(100, Number(value ?? 0)));
  const fillColor =
    tone === 'success'
      ? 'bg-[var(--arena-green-3)]'
      : tone === 'warning'
        ? 'bg-[var(--arena-alert)]'
        : tone === 'danger'
          ? 'bg-[var(--arena-red-3)]'
          : 'bg-[var(--arena-fg)]';
  return (
    <div
      role="progressbar"
      aria-valuenow={indeterminate ? undefined : Math.round(clamped)}
      aria-valuemin={0}
      aria-valuemax={100}
      className={cn(
        'h-1.5 w-full overflow-hidden rounded-[2px] bg-[var(--arena-surface-subtle)]',
        className,
      )}
    >
      {indeterminate ? (
        <div className={cn('h-full w-1/3 rounded-[2px] arena-indeterminate-bar', fillColor)} />
      ) : (
        <div
          className={cn('h-full rounded-[2px] transition-[width] duration-150', fillColor)}
          style={{width: `${clamped}%`}}
        />
      )}
    </div>
  );
}
