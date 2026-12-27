import {useCallback, useEffect, useState} from 'react';
import {
  resolveSolarTwilight,
  type ResolvedTheme,
  type ThemeMode,
} from '../lib/tokens';

export type FluentThemeMode = ThemeMode;
export type {ResolvedTheme, ThemeMode};

const STORAGE_KEY = 'mm-theme';
const LEGACY_STORAGE_KEY = 'mm-fluent-theme';

const VALID_MODES = new Set<ThemeMode>([
  'light',
  'dark',
  'dawn',
  'dusk',
  'system',
  'twilight',
]);

const CYCLE_ORDER: readonly ResolvedTheme[] = ['dark', 'light', 'dawn', 'dusk'];

function resolveThemeMode(mode: ThemeMode): ResolvedTheme {
  if (mode === 'light' || mode === 'dark' || mode === 'dawn' || mode === 'dusk') {
    return mode;
  }
  if (mode === 'twilight') {
    return resolveSolarTwilight();
  }
  if (typeof window !== 'undefined' && window.matchMedia) {
    return window.matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark';
  }
  return 'dark';
}

function readInitialMode(): ThemeMode {
  if (typeof window === 'undefined') return 'dark';
  try {
    const stored =
      window.localStorage.getItem(STORAGE_KEY) ??
      window.localStorage.getItem(LEGACY_STORAGE_KEY);
    if (stored && VALID_MODES.has(stored as ThemeMode)) {
      return stored as ThemeMode;
    }
  } catch {
    // ignore storage failures
  }
  return 'dark';
}

function applyThemeToDom(mode: ThemeMode, resolved: ResolvedTheme): void {
  if (typeof document === 'undefined') return;
  const root = document.documentElement;
  root.setAttribute('data-theme', resolved);
  root.setAttribute('data-theme-mode', mode);
  const isDark = resolved === 'dark' || resolved === 'dusk';
  if (isDark) {
    root.classList.add('dark');
    root.style.colorScheme = 'dark';
  } else {
    root.classList.remove('dark');
    root.style.colorScheme = 'light';
  }
}

export function useTheme() {
  const [mode, setModeState] = useState<ThemeMode>(readInitialMode);
  const [resolvedTheme, setResolvedTheme] = useState<ResolvedTheme>(() =>
    resolveThemeMode(readInitialMode()),
  );

  const setMode = useCallback((next: ThemeMode) => {
    const resolved = resolveThemeMode(next);
    setModeState(next);
    setResolvedTheme(resolved);
    applyThemeToDom(next, resolved);
    try {
      window.localStorage.setItem(STORAGE_KEY, next);
      window.localStorage.setItem(LEGACY_STORAGE_KEY, resolved);
    } catch {
      // ignore storage quota errors
    }
  }, []);

  const toggleTheme = useCallback(() => {
    const currentIdx = CYCLE_ORDER.indexOf(resolvedTheme);
    const nextTheme = CYCLE_ORDER[(currentIdx + 1) % CYCLE_ORDER.length];
    setMode(nextTheme);
  }, [resolvedTheme, setMode]);

  useEffect(() => {
    const resolved = resolveThemeMode(mode);
    setResolvedTheme(resolved);
    applyThemeToDom(mode, resolved);

    if (mode === 'system' && typeof window !== 'undefined' && window.matchMedia) {
      const mql = window.matchMedia('(prefers-color-scheme: light)');
      const handler = () => {
        const nextResolved = resolveThemeMode('system');
        setResolvedTheme(nextResolved);
        applyThemeToDom('system', nextResolved);
      };
      mql.addEventListener('change', handler);
      return () => mql.removeEventListener('change', handler);
    }

    if (mode === 'twilight' && typeof window !== 'undefined') {
      const timer = window.setInterval(() => {
        const nextResolved = resolveSolarTwilight();
        setResolvedTheme(nextResolved);
        applyThemeToDom('twilight', nextResolved);
      }, 60_000);
      return () => window.clearInterval(timer);
    }

    return undefined;
  }, [mode]);

  return {
    mode,
    resolvedTheme,
    setMode,
    toggleTheme,
  };
}
