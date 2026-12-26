import {useCallback, useEffect, useMemo, useRef, useState} from 'react';

export interface UseMultiSelectOptions {
  disableEscape?: boolean;
}

export interface MultiSelectState {
  selectedIds: Set<string>;
  count: number;
  allSelected: boolean;
  someSelected: boolean;
  isSelected: (id: string) => boolean;
  toggle: (id: string, shiftKey?: boolean) => void;
  selectAll: () => void;
  selectIds: (ids: readonly string[]) => void;
  toggleAll: () => void;
  clear: () => void;
}

export function useMultiSelect(
  orderedIds: readonly string[],
  options: UseMultiSelectOptions = {},
): MultiSelectState {
  const {disableEscape = false} = options;
  const [selectedIds, setSelectedIds] = useState(() => new Set<string>());
  const anchorRef = useRef<string | null>(null);

  const validSet = useMemo(() => new Set(orderedIds), [orderedIds]);

  // Automatically prune IDs that leave the active filter, enter queued/running, or become unselectable
  useEffect(() => {
    setSelectedIds((prev) => {
      if (prev.size === 0) return prev;
      let changed = false;
      const next = new Set<string>();
      for (const id of prev) {
        if (validSet.has(id)) {
          next.add(id);
        } else {
          changed = true;
        }
      }
      if (anchorRef.current && !validSet.has(anchorRef.current)) {
        anchorRef.current = null;
      }
      return changed ? next : prev;
    });
  }, [validSet]);

  const clear = useCallback(() => {
    setSelectedIds((prev) => (prev.size === 0 ? prev : new Set<string>()));
    anchorRef.current = null;
  }, []);

  const selectAll = useCallback(() => {
    setSelectedIds(new Set(orderedIds));
    anchorRef.current = orderedIds.length > 0 ? orderedIds[orderedIds.length - 1] : null;
  }, [orderedIds]);

  const selectIds = useCallback(
    (ids: readonly string[]) => {
      const next = new Set<string>();
      for (const id of ids) {
        if (validSet.has(id)) {
          next.add(id);
        }
      }
      setSelectedIds(next);
      anchorRef.current = ids.length > 0 ? ids[ids.length - 1] : null;
    },
    [validSet],
  );

  const toggle = useCallback(
    (id: string, shiftKey = false) => {
      if (!validSet.has(id)) return;

      setSelectedIds((prev) => {
        const next = new Set(prev);
        if (shiftKey && anchorRef.current && validSet.has(anchorRef.current)) {
          const anchorIdx = orderedIds.indexOf(anchorRef.current);
          const targetIdx = orderedIds.indexOf(id);
          if (anchorIdx !== -1 && targetIdx !== -1) {
            const start = Math.min(anchorIdx, targetIdx);
            const end = Math.max(anchorIdx, targetIdx);
            const shouldSelect = !prev.has(id);
            for (let i = start; i <= end; i += 1) {
              const rangeId = orderedIds[i];
              if (shouldSelect) {
                next.add(rangeId);
              } else {
                next.delete(rangeId);
              }
            }
            return next;
          }
        }

        if (next.has(id)) {
          next.delete(id);
        } else {
          next.add(id);
        }
        anchorRef.current = id;
        return next;
      });
    },
    [orderedIds, validSet],
  );

  const count = selectedIds.size;
  const allSelected = orderedIds.length > 0 && count === orderedIds.length;
  const someSelected = count > 0 && count < orderedIds.length;

  const toggleAll = useCallback(() => {
    if (allSelected) {
      clear();
    } else {
      selectAll();
    }
  }, [allSelected, clear, selectAll]);

  const isSelected = useCallback((id: string) => selectedIds.has(id), [selectedIds]);

  // Escape clears selection unless disabled or user is typing in an input
  useEffect(() => {
    if (disableEscape || count === 0) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return;
      const target = event.target as HTMLElement | null;
      if (
        target &&
        (target.tagName === 'INPUT' ||
          target.tagName === 'TEXTAREA' ||
          target.tagName === 'SELECT' ||
          target.isContentEditable)
      ) {
        return;
      }
      clear();
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [disableEscape, count, clear]);

  return {
    selectedIds,
    count,
    allSelected,
    someSelected,
    isSelected,
    toggle,
    selectAll,
    selectIds,
    toggleAll,
    clear,
  };
}
