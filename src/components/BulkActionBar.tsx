import {Check, Minus, X} from 'lucide-react';
import {useEffect, type ReactNode} from 'react';
import {cn} from '../lib/utils';

export interface FluentCheckboxProps {
  checked: boolean;
  indeterminate?: boolean;
  disabled?: boolean;
  ariaLabel: string;
  title?: string;
  onToggle: (shiftKey: boolean) => void;
  className?: string;
}

export function FluentCheckbox({
  checked,
  indeterminate = false,
  disabled = false,
  ariaLabel,
  title,
  onToggle,
  className,
}: FluentCheckboxProps) {
  const ariaChecked: boolean | 'mixed' = indeterminate ? 'mixed' : checked;

  return (
    <button
      type="button"
      role="checkbox"
      aria-checked={ariaChecked}
      aria-label={ariaLabel}
      title={title}
      disabled={disabled}
      onClick={(e) => {
        e.stopPropagation();
        if (!disabled) onToggle(e.shiftKey);
      }}
      className={cn(
        'fluent-checkbox h-5 w-5 rounded-[5px] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-[var(--fluent-accent)]',
        disabled && 'opacity-40 cursor-not-allowed',
        className,
      )}
    >
      {indeterminate ? (
        <Minus className="h-3.5 w-3.5 stroke-[2.75]" aria-hidden="true" />
      ) : checked ? (
        <Check className="h-3.5 w-3.5 stroke-[2.75]" aria-hidden="true" />
      ) : null}
    </button>
  );
}

export interface BulkActionBarProps {
  selectedCount: number;
  totalSelectableCount: number;
  onSelectAll: () => void;
  onClear: () => void;
  children: ReactNode;
}

export function BulkActionBar({
  selectedCount,
  totalSelectableCount,
  onSelectAll,
  onClear,
  children,
}: BulkActionBarProps) {
  if (selectedCount <= 0) return null;

  const canSelectMore = totalSelectableCount > selectedCount;

  return (
    <div
      role="region"
      aria-label="Bulk selection actions"
      className="fixed bottom-[70px] md:bottom-5 left-1/2 -translate-x-1/2 z-40 max-w-[calc(100vw-2rem)]"
    >
      <div className="fluent-acrylic rounded-[10px] px-3.5 py-2 flex flex-wrap items-center gap-2.5 border border-[var(--fluent-border-strong)]">
        <div className="flex items-center gap-2 pr-1">
          <span className="fluent-tabular text-[12px] font-semibold text-foreground whitespace-nowrap">
            {selectedCount} selected
          </span>
          {canSelectMore && (
            <button
              type="button"
              onClick={onSelectAll}
              className="fluent-tabular text-[12px] font-medium text-[var(--fluent-accent)] hover:underline whitespace-nowrap cursor-pointer"
            >
              Select all ({totalSelectableCount})
            </button>
          )}
        </div>

        <span className="h-4 w-px bg-border shrink-0" aria-hidden="true" />

        <div className="flex flex-wrap items-center gap-2">{children}</div>

        <button
          type="button"
          onClick={onClear}
          aria-label="Clear selection"
          title="Clear selection (Esc)"
          className="ml-0.5 h-[28px] px-2 rounded-[6px] text-[12px] text-muted-foreground hover:text-foreground hover:bg-[var(--fluent-layer-1-hover)] inline-flex items-center gap-1 transition-colors cursor-pointer"
        >
          <X className="h-3.5 w-3.5" aria-hidden="true" />
          <span className="hidden sm:inline">Clear</span>
        </button>
      </div>
    </div>
  );
}

export interface FrostedConfirmDialogProps {
  open: boolean;
  title: string;
  description: string;
  confirmLabel: string;
  confirmTone?: 'danger' | 'primary';
  busy?: boolean;
  children?: ReactNode;
  onConfirm: () => void;
  onCancel: () => void;
}

export function FrostedConfirmDialog({
  open,
  title,
  description,
  confirmLabel,
  confirmTone = 'primary',
  busy = false,
  children,
  onConfirm,
  onCancel,
}: FrostedConfirmDialogProps) {
  useEffect(() => {
    if (!open || busy) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCancel();
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [open, busy, onCancel]);

  if (!open) return null;

  return (
    <div
      role="alertdialog"
      aria-modal="true"
      aria-labelledby="frosted-confirm-title"
      aria-describedby="frosted-confirm-desc"
      className="fixed inset-0 z-50 flex items-center justify-center p-4 bg-black/55"
      onClick={() => {
        if (!busy) onCancel();
      }}
    >
      <div
        className="fluent-acrylic w-full max-w-md rounded-[12px] p-5 space-y-4 border border-[var(--fluent-border-strong)]"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="space-y-1.5">
          <h3
            id="frosted-confirm-title"
            className="text-[16px] font-semibold text-foreground leading-snug"
          >
            {title}
          </h3>
          <p
            id="frosted-confirm-desc"
            className="text-[13px] text-muted-foreground leading-relaxed"
          >
            {description}
          </p>
        </div>

        {children}

        <div className="flex items-center justify-end gap-2 pt-1">
          <button
            type="button"
            disabled={busy}
            onClick={onCancel}
            className="fluent-btn-secondary h-[32px] px-3.5 text-[12px] font-medium cursor-pointer disabled:opacity-50"
          >
            Cancel
          </button>
          <button
            type="button"
            disabled={busy}
            onClick={onConfirm}
            className={cn(
              'h-[32px] px-3.5 text-[12px] font-semibold rounded-[7px] transition-opacity cursor-pointer disabled:opacity-50',
              confirmTone === 'danger'
                ? 'bg-[var(--fluent-danger)] text-[var(--mc-danger-fg)] hover:opacity-90'
                : 'fluent-btn-primary',
            )}
          >
            {confirmLabel}
          </button>
        </div>
      </div>
    </div>
  );
}
