import {useCallback, useEffect, useRef, useState} from 'react';
import {
  fetchPipelineDownloads,
  fetchPipelineTraces,
  fetchStackAudit,
  fetchWatchdogStatus,
  type PipelineDownloadsResponse,
  type PipelineTraceRecord,
  type PipelineTracesResponse,
  type ProwlarrWatchdogStatusResponse,
  type StackAuditResponse,
} from '../lib/pipelineApi';

export type SseConnectionState = 'live' | 'reconnecting' | 'offline';

export interface PipelineStreamState {
  connectionState: SseConnectionState;
  lastEventAt: string | null;
  traces: PipelineTraceRecord[];
  traceCounts: PipelineTracesResponse['counts'];
  downloads: PipelineDownloadsResponse | null;
  stackAudit: StackAuditResponse | null;
  watchdogStatus: ProwlarrWatchdogStatusResponse | null;
  loading: boolean;
  error: string | null;
  refreshNow: () => Promise<void>;
}

const DEFAULT_COUNTS: PipelineTracesResponse['counts'] = {
  all: 0,
  active: 0,
  ready: 0,
  failed: 0,
  skipped_loop: 0,
};

function computeTraceCounts(list: PipelineTraceRecord[]): PipelineTracesResponse['counts'] {
  const counts: PipelineTracesResponse['counts'] = {
    all: list.length,
    active: 0,
    ready: 0,
    failed: 0,
    skipped_loop: 0,
  };
  for (const item of list) {
    const st = String(item.status || 'active');
    counts[st] = (counts[st] || 0) + 1;
  }
  return counts;
}

function mergeTrace(
  prev: PipelineTraceRecord[],
  incoming: PipelineTraceRecord,
): PipelineTraceRecord[] {
  const idx = prev.findIndex(
    (t) =>
      (incoming.id && t.id === incoming.id) ||
      (incoming.trace_key && t.trace_key === incoming.trace_key),
  );
  const next = idx >= 0 ? prev.map((item, i) => (i === idx ? {...item, ...incoming} : item)) : [incoming, ...prev];
  return next.sort((a, b) => {
    const aActive = a.status === 'active' ? 0 : 1;
    const bActive = b.status === 'active' ? 0 : 1;
    if (aActive !== bActive) return aActive - bActive;
    return String(b.updated_at || '').localeCompare(String(a.updated_at || ''));
  });
}

export function usePipelineStream(enabled = true): PipelineStreamState {
  const [connectionState, setConnectionState] = useState<SseConnectionState>('reconnecting');
  const [lastEventAt, setLastEventAt] = useState<string | null>(null);
  const [traces, setTraces] = useState<PipelineTraceRecord[]>([]);
  const [traceCounts, setTraceCounts] = useState<PipelineTracesResponse['counts']>(DEFAULT_COUNTS);
  const [downloads, setDownloads] = useState<PipelineDownloadsResponse | null>(null);
  const [stackAudit, setStackAudit] = useState<StackAuditResponse | null>(null);
  const [watchdogStatus, setWatchdogStatus] = useState<ProwlarrWatchdogStatusResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const reconnectTimerRef = useRef<number | null>(null);
  const retryAttemptRef = useRef(0);
  const mountedRef = useRef(true);

  const refreshNow = useCallback(async () => {
    try {
      const [tracesRes, dlRes, auditRes, wdRes] = await Promise.all([
        fetchPipelineTraces({limit: 100}).catch(() => null),
        fetchPipelineDownloads().catch(() => null),
        fetchStackAudit().catch(() => null),
        fetchWatchdogStatus().catch(() => null),
      ]);
      if (!mountedRef.current) return;
      if (tracesRes) {
        setTraces(tracesRes.items);
        setTraceCounts(tracesRes.counts);
      }
      if (dlRes) setDownloads(dlRes);
      if (auditRes) setStackAudit(auditRes);
      if (wdRes) setWatchdogStatus(wdRes);
      setError(null);
    } catch (err) {
      if (!mountedRef.current) return;
      setError(err instanceof Error ? err.message : 'Unable to fetch pipeline state');
    } finally {
      if (mountedRef.current) setLoading(false);
    }
  }, []);

  useEffect(() => {
    mountedRef.current = true;
    if (!enabled) return undefined;

    void refreshNow();

    let source: EventSource | null = null;
    let closed = false;

    const handleParsedPayload = (raw: string) => {
      if (!mountedRef.current) return;
      try {
        const parsed = JSON.parse(raw) as Record<string, unknown>;
        setLastEventAt(new Date().toISOString());

        // Snapshot event with full trace array
        if (Array.isArray(parsed.traces)) {
          const list = parsed.traces as PipelineTraceRecord[];
          setTraces(list);
          setTraceCounts(computeTraceCounts(list));
          return;
        }

        // Direct trace update or nested trace payload
        const candidateTrace = (parsed.trace ||
          (parsed.trace_key && parsed.stage ? parsed : null)) as PipelineTraceRecord | null;
        if (candidateTrace && typeof candidateTrace === 'object') {
          setTraces((prev) => {
            const merged = mergeTrace(prev, candidateTrace);
            setTraceCounts(computeTraceCounts(merged));
            return merged;
          });
        }

        // Download snapshot tick
        if (parsed.active_downloads && Array.isArray(parsed.active_downloads)) {
          setDownloads((prev) =>
            prev
              ? {
                  ...prev,
                  active_downloads: parsed.active_downloads as PipelineDownloadsResponse['active_downloads'],
                  active_count: (parsed.active_downloads as unknown[]).length,
                  fetched_at: new Date().toISOString(),
                }
              : prev,
          );
        }

        // Watchdog sweep event triggers lightweight refresh
        const evType = String(parsed.event_type || parsed.type || '');
        if (evType.includes('watchdog') || evType.includes('indexer')) {
          void fetchWatchdogStatus()
            .then((next) => {
              if (mountedRef.current) setWatchdogStatus(next);
            })
            .catch(() => undefined);
        }
      } catch {
        // Ignore non-JSON heartbeat payloads
      }
    };

    const connect = () => {
      if (closed || typeof window === 'undefined' || typeof EventSource === 'undefined') {
        setConnectionState('offline');
        return;
      }

      try {
        source = new EventSource('/api/pipeline/live');
      } catch {
        setConnectionState('offline');
        return;
      }

      source.onopen = () => {
        if (!mountedRef.current) return;
        retryAttemptRef.current = 0;
        setConnectionState('live');
      };

      source.onmessage = (event) => {
        handleParsedPayload(event.data);
      };

      const namedEvents = [
        'snapshot',
        'pipeline_trace',
        'pipeline.trace',
        'pipeline.update',
        'download_tick',
        'watchdog',
        'video_job',
        'webhook',
      ];
      for (const name of namedEvents) {
        source.addEventListener(name, (evt) => {
          const msg = evt as MessageEvent<string>;
          if (msg?.data) handleParsedPayload(msg.data);
        });
      }

      source.onerror = () => {
        if (!mountedRef.current) return;
        source?.close();
        source = null;
        retryAttemptRef.current += 1;
        setConnectionState(retryAttemptRef.current >= 4 ? 'offline' : 'reconnecting');
        const delayMs = Math.min(15_000, 1500 * Math.pow(1.6, retryAttemptRef.current));
        if (!closed) {
          reconnectTimerRef.current = window.setTimeout(connect, delayMs);
        }
      };
    };

    connect();

    return () => {
      closed = true;
      mountedRef.current = false;
      if (reconnectTimerRef.current !== null) {
        window.clearTimeout(reconnectTimerRef.current);
      }
      source?.close();
    };
  }, [enabled, refreshNow]);

  return {
    connectionState,
    lastEventAt,
    traces,
    traceCounts,
    downloads,
    stackAudit,
    watchdogStatus,
    loading,
    error,
    refreshNow,
  };
}
