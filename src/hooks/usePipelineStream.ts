import {useCallback, useEffect, useRef, useState} from 'react';
import {
  fetchPipelineDownloads,
  fetchPipelineTraces,
  fetchStackAudit,
  fetchWatchdogStatus,
  normalizePipelineTrace,
  type PipelineDownloadsResponse,
  type PipelineMediaCounts,
  type PipelineTraceRecord,
  type PipelineTracesResponse,
  type ProwlarrWatchdogStatusResponse,
  type StackAuditResponse,
} from '../lib/pipelineApi';

export type SseConnectionState = 'live' | 'reconnecting' | 'offline';
export type StreamTransportMode = 'sse' | 'polling';

export interface PipelineStreamState {
  connectionState: SseConnectionState;
  transportMode: StreamTransportMode;
  lastEventAt: string | null;
  traces: PipelineTraceRecord[];
  traceCounts: PipelineTracesResponse['counts'];
  mediaCounts: PipelineMediaCounts;
  downloads: PipelineDownloadsResponse | null;
  stackAudit: StackAuditResponse | null;
  watchdogStatus: ProwlarrWatchdogStatusResponse | null;
  loading: boolean;
  error: string | null;
  refreshNow: () => Promise<void>;
  removeTraceLocal: (traceId: number) => void;
}

const DEFAULT_COUNTS: PipelineTracesResponse['counts'] = {
  all: 0,
  active: 0,
  stalled: 0,
  ready: 0,
  failed: 0,
  skipped_loop: 0,
};

const DEFAULT_MEDIA_COUNTS: PipelineMediaCounts = {
  all: 0,
  tv: 0,
  movie: 0,
  music: 0,
  unknown: 0,
};

function computeTraceCounts(list: PipelineTraceRecord[]): PipelineTracesResponse['counts'] {
  const counts: PipelineTracesResponse['counts'] = {
    all: list.length,
    active: 0,
    stalled: 0,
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

function computeMediaCounts(list: PipelineTraceRecord[]): PipelineMediaCounts {
  const counts: PipelineMediaCounts = {
    all: list.length,
    tv: 0,
    movie: 0,
    music: 0,
    unknown: 0,
  };
  for (const item of list) {
    const mt = String(item.media_type || 'unknown').toLowerCase();
    if (mt === 'tv' || mt === 'series') counts.tv += 1;
    else if (mt === 'movie' || mt === 'movies') counts.movie += 1;
    else if (mt === 'music' || mt === 'audio') counts.music += 1;
    else counts.unknown += 1;
  }
  return counts;
}

function statusSortRank(status: string): number {
  if (status === 'active') return 0;
  if (status === 'stalled') return 1;
  return 2;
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
  const next =
    idx >= 0
      ? prev.map((item, i) => (i === idx ? normalizePipelineTrace({...item, ...incoming}) : item))
      : [incoming, ...prev];
  return next.sort((a, b) => {
    const aRank = statusSortRank(a.status);
    const bRank = statusSortRank(b.status);
    if (aRank !== bRank) return aRank - bRank;
    return String(b.updated_at || '').localeCompare(String(a.updated_at || ''));
  });
}

export function usePipelineStream(enabled = true): PipelineStreamState {
  const [connectionState, setConnectionState] = useState<SseConnectionState>('reconnecting');
  const [lastEventAt, setLastEventAt] = useState<string | null>(null);
  const [traces, setTraces] = useState<PipelineTraceRecord[]>([]);
  const [traceCounts, setTraceCounts] = useState<PipelineTracesResponse['counts']>(DEFAULT_COUNTS);
  const [mediaCounts, setMediaCounts] = useState<PipelineMediaCounts>(DEFAULT_MEDIA_COUNTS);
  const [downloads, setDownloads] = useState<PipelineDownloadsResponse | null>(null);
  const [stackAudit, setStackAudit] = useState<StackAuditResponse | null>(null);
  const [watchdogStatus, setWatchdogStatus] = useState<ProwlarrWatchdogStatusResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const reconnectTimerRef = useRef<number | null>(null);
  const retryAttemptRef = useRef(0);
  const mountedRef = useRef(true);

  const removeTraceLocal = useCallback((traceId: number) => {
    setTraces((prev) => {
      const next = prev.filter((item) => item.id !== traceId);
      setTraceCounts(computeTraceCounts(next));
      setMediaCounts(computeMediaCounts(next));
      return next;
    });
  }, []);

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
        setMediaCounts(tracesRes.media_counts ?? computeMediaCounts(tracesRes.items));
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

    const handleParsedPayload = (raw: string, eventName?: string) => {
      if (!mountedRef.current) return;
      try {
        const parsed = JSON.parse(raw) as Record<string, unknown>;
        setLastEventAt(new Date().toISOString());

        // Single-trace archive removal event
        if (
          eventName === 'trace_archived' ||
          (parsed.trace_id != null && parsed.archive_filename != null)
        ) {
          const archivedId = Number(parsed.trace_id);
          if (Number.isFinite(archivedId) && archivedId > 0) {
            removeTraceLocal(archivedId);
          }
          return;
        }

        // Snapshot event with full trace array
        if (Array.isArray(parsed.traces)) {
          const list = (parsed.traces as Array<Record<string, unknown>>).map(normalizePipelineTrace);
          setTraces(list);
          setTraceCounts(computeTraceCounts(list));
          setMediaCounts(computeMediaCounts(list));
          return;
        }

        // Resumable live snapshot carrying recent_traces
        if (Array.isArray(parsed.recent_traces)) {
          const incomingList = (parsed.recent_traces as Array<Record<string, unknown>>).map(
            normalizePipelineTrace,
          );
          if (incomingList.length > 0) {
            setTraces((prev) => {
              let merged = prev;
              for (const item of incomingList) {
                merged = mergeTrace(merged, item);
              }
              setTraceCounts(computeTraceCounts(merged));
              setMediaCounts(computeMediaCounts(merged));
              return merged;
            });
          }
        }

        // Direct trace update or nested trace payload
        const rawCandidate =
          parsed.trace && typeof parsed.trace === 'object'
            ? (parsed.trace as Record<string, unknown>)
            : parsed.trace_key &&
                (parsed.stage || parsed.current_stage || parsed.canonical_stage)
              ? parsed
              : null;
        if (rawCandidate) {
          const normalized = normalizePipelineTrace(rawCandidate);
          setTraces((prev) => {
            const merged = mergeTrace(prev, normalized);
            setTraceCounts(computeTraceCounts(merged));
            setMediaCounts(computeMediaCounts(merged));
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
        source = new EventSource('/api/pipeline/stream');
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
        'trace',
        'trace_archived',
        'pipeline_trace',
        'pipeline.trace',
        'pipeline.update',
        'seerr_event',
        'download_tick',
        'watchdog',
        'video_job',
        'job',
        'webhook',
        'notification',
      ];
      for (const name of namedEvents) {
        source.addEventListener(name, (evt) => {
          const msg = evt as MessageEvent<string>;
          if (msg?.data) handleParsedPayload(msg.data, name);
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
  }, [enabled, refreshNow, removeTraceLocal]);

  // Automatic 10-second polling fallback whenever SSE is not live
  useEffect(() => {
    if (!enabled || connectionState === 'live') return undefined;
    const pollId = window.setInterval(() => {
      void refreshNow();
    }, 10_000);
    return () => window.clearInterval(pollId);
  }, [enabled, connectionState, refreshNow]);

  return {
    connectionState,
    transportMode: connectionState === 'live' ? 'sse' : 'polling',
    lastEventAt,
    traces,
    traceCounts,
    mediaCounts,
    downloads,
    stackAudit,
    watchdogStatus,
    loading,
    error,
    refreshNow,
    removeTraceLocal,
  };
}
