import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import {fetchVideoJobs, type VideoJobRecord} from '../lib/api';

export type ActivityKind =
  | 'video_job'
  | 'upload'
  | 'scan'
  | 'arr_sync'
  | 'jellyfin'
  | 'control4'
  | 'music_batch'
  | 'bulk_op'
  | 'notice';

export type ActivityStatus = 'running' | 'done' | 'error';

export interface ActivityItem {
  id: string;
  kind: ActivityKind;
  label: string;
  stage: string;
  percent: number | null;
  detail?: string;
  status: ActivityStatus;
  cancellable?: boolean;
  onCancel?: () => void | Promise<void>;
  updatedAt: number;
  completedAt?: number;
}

export interface StartActivityOptions {
  id?: string;
  kind: ActivityKind;
  label: string;
  stage: string;
  percent?: number | null;
  detail?: string;
  cancellable?: boolean;
  onCancel?: () => void | Promise<void>;
}

export interface ActivityContextValue {
  items: ActivityItem[];
  videoJobs: VideoJobRecord[];
  activeVideoJobsCount: number;
  startActivity: (opts: StartActivityOptions) => string;
  updateActivity: (
    id: string,
    patch: Partial<Omit<ActivityItem, 'id' | 'updatedAt'>>,
  ) => void;
  completeActivity: (id: string, detail?: string, stage?: string) => void;
  failActivity: (id: string, errorMessage: string, stage?: string) => void;
  dismissActivity: (id: string) => void;
  pushNotice: (
    label: string,
    tone?: 'success' | 'danger' | 'info',
    detail?: string,
  ) => void;
  refreshVideoJobsNow: () => Promise<void>;
}

const ActivityContext = createContext<ActivityContextValue | null>(null);

export function ActivityProvider({children}: {children: ReactNode}) {
  const [manualItems, setManualItems] = useState<ActivityItem[]>([]);
  const [videoJobs, setVideoJobs] = useState<VideoJobRecord[]>([]);

  const prevVideoSigRef = useRef<string | null>(null);
  const hasActiveVideoJobsRef = useRef<boolean>(false);
  const dismissTimersRef = useRef(new Map<string, number>());

  const scheduleAutoRemove = useCallback((id: string) => {
    if (dismissTimersRef.current.has(id)) return;
    const timer = window.setTimeout(() => {
      dismissTimersRef.current.delete(id);
      setManualItems((prev) => prev.filter((item) => item.id !== id));
    }, 4000);
    dismissTimersRef.current.set(id, timer);
  }, []);

  useEffect(() => {
    const timers = dismissTimersRef.current;
    return () => {
      for (const t of timers.values()) {
        window.clearTimeout(t);
      }
      timers.clear();
    };
  }, []);

  const dismissActivity = useCallback((id: string) => {
    const existing = dismissTimersRef.current.get(id);
    if (existing) {
      window.clearTimeout(existing);
      dismissTimersRef.current.delete(id);
    }
    setManualItems((prev) => prev.filter((item) => item.id !== id));
  }, []);

  const startActivity = useCallback((opts: StartActivityOptions): string => {
    const id =
      opts.id || `act-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
    const existing = dismissTimersRef.current.get(id);
    if (existing) {
      window.clearTimeout(existing);
      dismissTimersRef.current.delete(id);
    }
    const nextItem: ActivityItem = {
      id,
      kind: opts.kind,
      label: opts.label,
      stage: opts.stage,
      percent: opts.percent === undefined ? null : opts.percent,
      detail: opts.detail,
      status: 'running',
      cancellable: opts.cancellable,
      onCancel: opts.onCancel,
      updatedAt: Date.now(),
    };
    setManualItems((prev) => {
      const idx = prev.findIndex((i) => i.id === id);
      if (idx >= 0) {
        const clone = [...prev];
        clone[idx] = nextItem;
        return clone;
      }
      return [...prev, nextItem];
    });
    return id;
  }, []);

  const updateActivity = useCallback(
    (id: string, patch: Partial<Omit<ActivityItem, 'id' | 'updatedAt'>>) => {
      setManualItems((prev) =>
        prev.map((item) =>
          item.id === id
            ? {
                ...item,
                ...patch,
                updatedAt: Date.now(),
              }
            : item,
        ),
      );
    },
    [],
  );

  const completeActivity = useCallback(
    (id: string, detail?: string, stage = 'Done') => {
      const now = Date.now();
      setManualItems((prev) =>
        prev.map((item) =>
          item.id === id
            ? {
                ...item,
                status: 'done',
                stage,
                percent: 100,
                detail: detail ?? item.detail,
                cancellable: false,
                updatedAt: now,
                completedAt: now,
              }
            : item,
        ),
      );
      scheduleAutoRemove(id);
    },
    [scheduleAutoRemove],
  );

  const failActivity = useCallback(
    (id: string, errorMessage: string, stage = 'Failed') => {
      const existing = dismissTimersRef.current.get(id);
      if (existing) {
        window.clearTimeout(existing);
        dismissTimersRef.current.delete(id);
      }
      setManualItems((prev) =>
        prev.map((item) =>
          item.id === id
            ? {
                ...item,
                status: 'error',
                stage,
                detail: errorMessage,
                cancellable: false,
                updatedAt: Date.now(),
              }
            : item,
        ),
      );
    },
    [],
  );

  const pushNotice = useCallback(
    (
      label: string,
      tone: 'success' | 'danger' | 'info' = 'info',
      detail?: string,
    ) => {
      const id = `notice-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
      const now = Date.now();
      const status: ActivityStatus = tone === 'danger' ? 'error' : 'done';
      const item: ActivityItem = {
        id,
        kind: 'notice',
        label,
        stage: tone === 'danger' ? 'Error' : tone === 'success' ? 'Done' : 'Info',
        percent: tone === 'danger' ? null : 100,
        detail,
        status,
        updatedAt: now,
        completedAt: status === 'done' ? now : undefined,
      };
      setManualItems((prev) => [...prev, item]);
      if (status === 'done') {
        scheduleAutoRemove(id);
      }
    },
    [scheduleAutoRemove],
  );

  // Keep shared videoJobs state synced for navigation badges and JobsAndRollback;
  // VideoQueueToast renders the dedicated video progress toast inside the shared stack.
  const syncVideoJobs = useCallback(async () => {
    try {
      const res = await fetchVideoJobs();
      const jobs = res.items || [];
      setVideoJobs(jobs);

      const activeJobs = jobs.filter(
        (j) => j.status === 'running' || j.status === 'queued',
      );
      hasActiveVideoJobsRef.current = activeJobs.length > 0;

      const sig = activeJobs
        .map((j) => `${j.id}:${j.status}:${j.stage || ''}`)
        .sort()
        .join('|');
      if (prevVideoSigRef.current !== null && prevVideoSigRef.current !== sig) {
        window.dispatchEvent(new CustomEvent('mm:video-jobs-changed'));
      }
      prevVideoSigRef.current = sig;
    } catch {
      // silent background poll failure
    }
  }, []);

  const refreshVideoJobsNow = useCallback(async () => {
    window.dispatchEvent(new Event('mm:video-jobs-poll'));
    await syncVideoJobs();
  }, [syncVideoJobs]);

  useEffect(() => {
    let cancelled = false;
    let timer: number | null = null;

    const clearTimer = () => {
      if (timer !== null) {
        window.clearTimeout(timer);
        timer = null;
      }
    };

    const tick = async () => {
      if (cancelled || document.hidden) return;
      await syncVideoJobs();
      if (cancelled || document.hidden) return;
      const delay = hasActiveVideoJobsRef.current ? 3000 : 10000;
      timer = window.setTimeout(() => {
        void tick();
      }, delay);
    };

    const onVis = () => {
      if (document.hidden) {
        clearTimer();
      } else {
        clearTimer();
        void tick();
      }
    };

    const onChanged = () => {
      if (!document.hidden) {
        clearTimer();
        void tick();
      }
    };

    document.addEventListener('visibilitychange', onVis);
    window.addEventListener('mm:video-jobs-changed', onChanged);
    void tick();

    return () => {
      cancelled = true;
      clearTimer();
      document.removeEventListener('visibilitychange', onVis);
      window.removeEventListener('mm:video-jobs-changed', onChanged);
    };
  }, [syncVideoJobs]);

  const activeVideoJobsCount = useMemo(
    () =>
      videoJobs.filter((j) => j.status === 'running' || j.status === 'queued')
        .length,
    [videoJobs],
  );

  const items = useMemo(() => {
    const rank = (s: ActivityStatus) =>
      s === 'running' ? 0 : s === 'error' ? 1 : 2;
    return [...manualItems].sort((a, b) => {
      const diff = rank(a.status) - rank(b.status);
      if (diff !== 0) return diff;
      return b.updatedAt - a.updatedAt;
    });
  }, [manualItems]);

  const value = useMemo<ActivityContextValue>(
    () => ({
      items,
      videoJobs,
      activeVideoJobsCount,
      startActivity,
      updateActivity,
      completeActivity,
      failActivity,
      dismissActivity,
      pushNotice,
      refreshVideoJobsNow,
    }),
    [
      items,
      videoJobs,
      activeVideoJobsCount,
      startActivity,
      updateActivity,
      completeActivity,
      failActivity,
      dismissActivity,
      pushNotice,
      refreshVideoJobsNow,
    ],
  );

  return (
    <ActivityContext.Provider value={value}>{children}</ActivityContext.Provider>
  );
}

export function useActivity(): ActivityContextValue {
  const ctx = useContext(ActivityContext);
  if (!ctx) {
    throw new Error('useActivity must be used inside ActivityProvider');
  }
  return ctx;
}
