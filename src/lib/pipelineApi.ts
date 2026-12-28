// Typed API client covering Media Medic Passes 9–13:
// Stack Audit/Provisioner, Prowlarr Watchdog, Download Bridge & Pipeline Tracer,
// Multi-Channel Notifications, and Safe Archive-Before-Clear Maintenance.

export interface StackServiceAudit {
  configured: boolean;
  reachable: boolean;
  status: string;
  url?: string;
  version?: string | null;
  error?: string | null;
  warnings?: string[];
  gatekeeper?: {
    compliant?: boolean;
    violations?: Array<Record<string, unknown>>;
  };
}

export interface GatekeeperViolation {
  service?: string;
  integration_name?: string;
  field?: string;
  current?: unknown;
  expected?: unknown;
  message?: string;
}

export interface StackAuditResponse {
  ok: boolean;
  checked_at: string;
  overall_status: 'healthy' | 'drift_detected' | 'degraded' | 'unconfigured' | string;
  gatekeeper_compliant: boolean;
  gatekeeper_violations: GatekeeperViolation[];
  warnings: string[];
  settings?: PipelineRuntimeSettings;
  services: Record<string, StackServiceAudit>;
}

export interface StackProvisionAction {
  service: string;
  action: string;
  target: string;
  changes: Record<string, unknown>;
  applied: boolean;
  status: string;
  error?: string | null;
}

export interface StackProvisionResponse {
  ok: boolean;
  dry_run: boolean;
  status: string;
  event_id?: number;
  applied_count?: number;
  planned_count?: number;
  actions: StackProvisionAction[];
  errors?: string[];
  services?: Record<string, unknown>;
}

export interface PathMapTestResponse {
  input_path: string;
  translated_path: string;
  matched: boolean;
  matched_rule?: string | null;
  exists: boolean;
  parent_exists?: boolean;
  writable: boolean;
  confined?: boolean;
  error?: string | null;
}

export interface ProwlarrIndexerRecord {
  id: number;
  name: string;
  protocol: string;
  enable: boolean;
  protected: boolean;
  protection_reason: string | null;
  watchdog_suspended: boolean;
  last_outcome: string | null;
  last_latency_ms: number | null;
  last_http_status: number | null;
  last_action_taken: string | null;
  last_reason: string | null;
  last_checked_at: string | null;
}

export interface ProwlarrWatchdogConfig {
  enabled: boolean;
  interval_minutes: number;
  timeout_seconds: number;
  protect_usenet: boolean;
  protected_names: string[];
  auto_reenable_probe: boolean;
}

export interface ProwlarrWatchdogEvent {
  id: number;
  run_id: number;
  indexer_id: number;
  indexer_name: string;
  protocol: string;
  outcome: string;
  latency_ms: number | null;
  http_status: number | null;
  action_taken: string | null;
  reason: string | null;
  created_at: string;
}

export interface ProwlarrWatchdogRun {
  id: number;
  started_at: string;
  completed_at: string | null;
  trigger_source: string;
  dry_run: boolean;
  status: string;
  tested_count: number;
  healthy_count: number;
  suspended_count: number;
  skipped_protected_count: number;
  reenabled_count: number;
  sync_triggered: boolean;
  error_message: string | null;
  events?: ProwlarrWatchdogEvent[];
}

export interface ProwlarrWatchdogStatusResponse {
  status: string;
  configured: boolean;
  prowlarr_url: string;
  config: ProwlarrWatchdogConfig;
  scheduler: Record<string, unknown>;
  last_run: ProwlarrWatchdogRun | null;
  indexers: ProwlarrIndexerRecord[];
  error: string | null;
}

export interface ProwlarrWatchdogHistoryResponse {
  runs: ProwlarrWatchdogRun[];
  total_runs: number;
  limit: number;
  offset: number;
  events: ProwlarrWatchdogEvent[];
  total_events: number;
}

export const CANONICAL_PIPELINE_STAGES = [
  'requested',
  'grabbed',
  'downloading',
  'downloaded',
  'importing',
  'imported',
  'remuxing',
  'indexed',
  'complete',
  'stalled',
  'failed',
] as const;

export type CanonicalPipelineStage = (typeof CANONICAL_PIPELINE_STAGES)[number];

const CANONICAL_STAGE_SET = new Set<string>(CANONICAL_PIPELINE_STAGES);

const LEGACY_STAGE_FALLBACK_MAP: Record<string, CanonicalPipelineStage> = {
  // Seerr / request lifecycle
  request: 'requested',
  media_pending: 'requested',
  media_approved: 'requested',
  media_auto_approved: 'requested',
  media_requested: 'requested',
  seerr_requested: 'requested',
  seerr_approved: 'requested',
  pending: 'requested',
  // Grab / download lifecycle
  grab: 'grabbed',
  queued: 'grabbed',
  download: 'downloading',
  download_queued: 'downloading',
  download_active: 'downloading',
  downloading_media: 'downloading',
  download_complete: 'downloaded',
  download_completed: 'downloaded',
  completed_download: 'downloaded',
  // Import lifecycle
  arr_refresh_triggered: 'importing',
  arr_importing: 'importing',
  import_pending: 'importing',
  probing: 'imported',
  probe: 'imported',
  probed: 'imported',
  inspected: 'imported',
  // Remux lifecycle
  remux_queued: 'remuxing',
  remux_running: 'remuxing',
  converting: 'remuxing',
  transcoding: 'remuxing',
  swapping: 'remuxing',
  verifying: 'remuxing',
  // Indexing & completion
  jellyfin_refreshing: 'indexed',
  jellyfin_refreshed: 'indexed',
  library_refreshed: 'indexed',
  media_available: 'complete',
  ready: 'complete',
  completed: 'complete',
  done: 'complete',
  skipped_loop: 'complete',
  // Stalled / failed
  stale: 'stalled',
  timeout: 'stalled',
  timed_out: 'stalled',
  waiting: 'stalled',
  error: 'failed',
  errored: 'failed',
  aborted: 'failed',
  cancelled: 'failed',
  canceled: 'failed',
  media_declined: 'failed',
  media_failed: 'failed',
  download_failed: 'failed',
};

export function normalizePipelineStage(
  raw?: unknown,
  status?: unknown,
): CanonicalPipelineStage {
  const token = typeof raw === 'string' ? raw.trim().toLowerCase().replace(/[\s-]+/g, '_') : '';
  if (token) {
    if (CANONICAL_STAGE_SET.has(token)) {
      return token as CanonicalPipelineStage;
    }
    if (LEGACY_STAGE_FALLBACK_MAP[token]) {
      return LEGACY_STAGE_FALLBACK_MAP[token];
    }
    if (token.includes('fail') || token.includes('err') || token.includes('declin')) return 'failed';
    if (token.includes('stall') || token.includes('timeout')) return 'stalled';
    if (token.includes('ready') || token.includes('complet') || token.includes('avail')) return 'complete';
    if (token.includes('jellyfin') || token.includes('index')) return 'indexed';
    if (token.includes('remux') || token.includes('swap') || token.includes('transcod')) return 'remuxing';
    if (token.includes('probe') || token.includes('imported')) return 'imported';
    if (token.includes('import') || token.includes('arr_refresh')) return 'importing';
    if (token.includes('downloaded')) return 'downloaded';
    if (token.includes('download')) return 'downloading';
    if (token.includes('grab')) return 'grabbed';
  }
  const st = typeof status === 'string' ? status.trim().toLowerCase() : '';
  if (st === 'failed' || st === 'error') return 'failed';
  if (st === 'stalled') return 'stalled';
  if (st === 'ready' || st === 'complete' || st === 'completed' || st === 'skipped_loop') {
    return 'complete';
  }
  return 'requested';
}

export interface PipelineStageEntry {
  stage: string;
  canonical_stage?: CanonicalPipelineStage;
  at: string;
  started_at?: string;
  completed_at?: string | null;
  duration_sec?: number | null;
  detail?: string | null;
  progress_pct?: number | null;
}

export interface PipelineTraceRecord {
  id: number;
  trace_key: string;
  title: string;
  media_type: 'movie' | 'tv' | 'music' | string;
  source_client: string | null;
  downloader_client: string | null;
  external_download_id: string | null;
  download_id: string | null;
  download_path: string | null;
  download_size_bytes: number | null;
  stage: string;
  current_stage?: string;
  canonical_stage: CanonicalPipelineStage;
  stage_reason: string | null;
  reconciled_at: string | null;
  status: 'active' | 'ready' | 'stalled' | 'failed' | 'skipped_loop' | string;
  progress_pct: number;
  roku_status: string | null;
  file_path: string | null;
  jellyfin_refreshed: boolean;
  jellyfin_status_code: number | null;
  remux_job_id: number | null;
  video_file_id: number | null;
  arr_event_id: number | null;
  error_message: string | null;
  total_duration_sec?: number | null;
  raw_hook_payload?: Record<string, unknown> | null;
  stage_history: PipelineStageEntry[];
  created_at: string;
  updated_at: string;
}

export function normalizePipelineTrace(rawInput: Record<string, unknown>): PipelineTraceRecord {
  const rawStatus =
    typeof rawInput.status === 'string' && rawInput.status.trim()
      ? rawInput.status.trim().toLowerCase()
      : undefined;
  const rawStageVal = rawInput.stage ?? rawInput.current_stage ?? rawInput.canonical_stage;
  const canonicalStage = normalizePipelineStage(
    rawInput.canonical_stage ?? rawStageVal,
    rawStatus,
  );
  const safeStage =
    typeof rawStageVal === 'string' && rawStageVal.trim() ? rawStageVal.trim() : canonicalStage;

  let safeStatus = rawStatus || 'active';
  if (!['active', 'ready', 'stalled', 'failed', 'skipped_loop'].includes(safeStatus)) {
    if (canonicalStage === 'complete') safeStatus = 'ready';
    else if (canonicalStage === 'stalled') safeStatus = 'stalled';
    else if (canonicalStage === 'failed') safeStatus = 'failed';
    else safeStatus = 'active';
  }

  const rawHistory = Array.isArray(rawInput.stage_history)
    ? rawInput.stage_history
    : Array.isArray(rawInput.stages)
      ? rawInput.stages
      : [];
  const stageHistory: PipelineStageEntry[] = rawHistory
    .filter((entry): entry is Record<string, unknown> => Boolean(entry && typeof entry === 'object'))
    .map((entry) => {
      const entryRawStage = entry.stage ?? entry.canonical_stage;
      const entryCanonical = normalizePipelineStage(entry.canonical_stage ?? entryRawStage);
      const entryStage =
        typeof entryRawStage === 'string' && entryRawStage.trim()
          ? entryRawStage.trim()
          : entryCanonical;
      const at = String(entry.at ?? entry.started_at ?? entry.timestamp ?? '');
      const completedAt =
        entry.completed_at != null ? String(entry.completed_at) : null;
      const durationSec =
        typeof entry.duration_sec === 'number' && Number.isFinite(entry.duration_sec)
          ? entry.duration_sec
          : null;
      return {
        stage: entryStage,
        canonical_stage: entryCanonical,
        at,
        started_at: at,
        completed_at: completedAt,
        duration_sec: durationSec,
        detail: typeof entry.detail === 'string' ? entry.detail : null,
        progress_pct: typeof entry.progress_pct === 'number' ? entry.progress_pct : null,
      };
    });

  const createdAt = String(rawInput.created_at ?? rawInput.started_at ?? rawInput.updated_at ?? '');
  const updatedAt = String(rawInput.updated_at ?? createdAt);
  const sourceClient = rawInput.source_client != null ? String(rawInput.source_client) : null;
  const downloaderClient =
    rawInput.downloader_client != null ? String(rawInput.downloader_client) : sourceClient;
  const externalDownloadId =
    rawInput.external_download_id != null
      ? String(rawInput.external_download_id)
      : rawInput.download_id != null
        ? String(rawInput.download_id)
        : null;

  return {
    id: Number(rawInput.id ?? 0),
    trace_key: String(rawInput.trace_key ?? `trace-${rawInput.id ?? 0}`),
    title: String(rawInput.title ?? 'Untitled Release'),
    media_type: String(rawInput.media_type ?? 'unknown'),
    source_client: sourceClient,
    downloader_client: downloaderClient,
    external_download_id: externalDownloadId,
    download_id: externalDownloadId,
    download_path: rawInput.download_path != null ? String(rawInput.download_path) : null,
    download_size_bytes:
      rawInput.download_size_bytes != null && Number.isFinite(Number(rawInput.download_size_bytes))
        ? Number(rawInput.download_size_bytes)
        : null,
    stage: safeStage,
    current_stage: safeStage,
    canonical_stage: canonicalStage,
    stage_reason: rawInput.stage_reason != null ? String(rawInput.stage_reason) : null,
    reconciled_at: rawInput.reconciled_at != null ? String(rawInput.reconciled_at) : null,
    status: safeStatus,
    progress_pct: Number.isFinite(Number(rawInput.progress_pct))
      ? Number(rawInput.progress_pct)
      : 0,
    roku_status: rawInput.roku_status != null ? String(rawInput.roku_status) : null,
    file_path: rawInput.file_path != null ? String(rawInput.file_path) : null,
    jellyfin_refreshed: Boolean(rawInput.jellyfin_refreshed),
    jellyfin_status_code:
      rawInput.jellyfin_status_code != null ? Number(rawInput.jellyfin_status_code) : null,
    remux_job_id: rawInput.remux_job_id != null ? Number(rawInput.remux_job_id) : null,
    video_file_id: rawInput.video_file_id != null ? Number(rawInput.video_file_id) : null,
    arr_event_id: rawInput.arr_event_id != null ? Number(rawInput.arr_event_id) : null,
    error_message: rawInput.error_message != null ? String(rawInput.error_message) : null,
    total_duration_sec:
      rawInput.total_duration_sec != null && Number.isFinite(Number(rawInput.total_duration_sec))
        ? Number(rawInput.total_duration_sec)
        : null,
    raw_hook_payload:
      rawInput.raw_hook_payload && typeof rawInput.raw_hook_payload === 'object'
        ? (rawInput.raw_hook_payload as Record<string, unknown>)
        : null,
    stage_history: stageHistory,
    created_at: createdAt,
    updated_at: updatedAt,
  };
}

export interface PipelineMediaCounts {
  all: number;
  tv: number;
  movie: number;
  music: number;
  unknown: number;
  [key: string]: number;
}

export interface PipelineTracesResponse {
  items: PipelineTraceRecord[];
  total: number;
  limit: number;
  offset: number;
  counts: {
    all: number;
    active: number;
    stalled: number;
    ready: number;
    failed: number;
    skipped_loop: number;
    [key: string]: number;
  };
  media_counts?: PipelineMediaCounts;
}

export interface PipelineTraceDetailResponse {
  trace: PipelineTraceRecord;
  download?: Record<string, unknown> | null;
  arr_event?: Record<string, unknown> | null;
  video_file?: Record<string, unknown> | null;
  remux_job?: Record<string, unknown> | null;
  raw_payloads?: Record<string, unknown> | null;
}

export interface TraceArrRefreshResponse {
  ok: boolean;
  trace_id: number;
  targets: string[];
  results: Record<string, unknown>;
  trace?: PipelineTraceRecord;
}

export interface TraceJellyfinScanResponse {
  ok: boolean;
  trace_id: number;
  scope: string;
  result: Record<string, unknown>;
  trace?: PipelineTraceRecord;
}

export interface TraceArchiveResponse {
  ok: boolean;
  trace_id: number;
  title: string;
  archive_filename: string;
  archive_size_bytes: number;
  created_at: string;
  message: string;
}

export interface PipelineReconcileResponse {
  ok: boolean;
  checked: number;
  auto_completed: number;
  marked_stalled: number;
  unchanged: number;
  stale_minutes: number;
  checked_at: string;
  errors: string[];
  items: Array<Record<string, unknown>>;
}

export interface WebhookSourceHealthRecord {
  source: string;
  last_test_at: string | null;
  last_event_at: string | null;
  last_event_type: string | null;
  test_count: number;
  updated_at: string | null;
}

export interface WebhookSourceHealthResponse {
  ok: boolean;
  sources: Record<string, WebhookSourceHealthRecord>;
}

export interface ActiveDownloadItem {
  client: string;
  external_id: string;
  title: string;
  category?: string;
  status: string;
  progress_pct: number;
  speed_label?: string | null;
  eta_label?: string | null;
}

export interface PipelineDownloadsResponse {
  fetched_at: string;
  active_count: number;
  completed_count: number;
  failed_count: number;
  connectors: {
    sabnzbd: {
      configured: boolean;
      reachable: boolean;
      status: string;
      url: string;
      active_count: number;
      completed_count: number;
      error: string | null;
    };
    qbit: {
      configured: boolean;
      reachable: boolean;
      status: string;
      url: string;
      flavor?: string;
      active_count: number;
      completed_count: number;
      error: string | null;
    };
  };
  active_downloads: ActiveDownloadItem[];
  recent_completed: ActiveDownloadItem[];
  failed_downloads: ActiveDownloadItem[];
  bridge?: Record<string, unknown>;
}

export interface PortableHookScriptResponse {
  client: string;
  filename: string;
  script: string;
  instructions?: string;
}

export interface NotificationConfigResponse {
  telegram_enabled: boolean;
  telegram_configured: boolean;
  telegram_bot_token_configured: boolean;
  telegram_bot_token_hint: string | null;
  telegram_chat_id_configured: boolean;
  telegram_chat_id_hint: string | null;
  telegram_edit_interval_sec: number;
  telegram_silent_updates: boolean;
  telegram_ping_on_failure: boolean;
  telegram_ping_on_watchdog: boolean;
  telegram_ping_on_ready: boolean;
  telegram_include_hashtags: boolean;
  ntfy_enabled: boolean;
  ntfy_configured: boolean;
  ntfy_url: string;
  ntfy_topic_configured: boolean;
  ntfy_topic_hint: string | null;
  ntfy_token_configured: boolean;
  ntfy_token_hint: string | null;
  discord_enabled: boolean;
  discord_configured: boolean;
  discord_webhook_url_hint: string | null;
  webhook_enabled: boolean;
  webhook_configured: boolean;
  status_webhook_url_configured: boolean;
  status_webhook_url_hint: string | null;
  hmac_signing_configured?: boolean;
  hmac_signing_hint?: string | null;
  notify_on_download: boolean;
  notify_on_direct_play_ready: boolean;
  notify_on_remux_progress: boolean;
  notify_on_remux_complete: boolean;
  notify_on_failure: boolean;
  notify_on_watchdog_suspend: boolean;
}

export interface NotificationDeliveryRecord {
  id: number;
  created_at: string;
  channel: string;
  event_type: string;
  trace_id: string | null;
  external_message_id: string | null;
  status: string;
  http_status: number | null;
  error_message: string | null;
  payload_summary: string | null;
}

export interface NotificationDeliveriesResponse {
  items: NotificationDeliveryRecord[];
  total: number;
  limit: number;
  offset: number;
}

export interface PipelineRuntimeSettings {
  arr_auto_remux_on_import?: boolean;
  keep_lossless_audio_default?: boolean;
  foreign_default_audio?: 'original' | 'english';
  always_use_staging?: boolean;
  external_enrichment_default?: boolean;
  relocate_files_default?: boolean;
  public_media_medic_url?: string;
  arr_path_maps?: Array<{source: string; target: string}>;
  arr_path_maps_raw?: string;
  jellyfin_url?: string;
  jellyfin_api_key_configured?: boolean;
  jellyfin_api_key_hint?: string | null;
  radarr_url?: string;
  radarr_api_key_configured?: boolean;
  radarr_api_key_hint?: string | null;
  sonarr_url?: string;
  sonarr_api_key_configured?: boolean;
  sonarr_api_key_hint?: string | null;
  prowlarr_url?: string;
  prowlarr_api_key_configured?: boolean;
  prowlarr_api_key_hint?: string | null;
  sabnzbd_url?: string;
  sabnzbd_api_key_configured?: boolean;
  sabnzbd_api_key_hint?: string | null;
  qbit_url?: string;
  qbit_username?: string;
  qbit_flavor?: string;
  qbit_password_configured?: boolean;
  qbit_password_hint?: string | null;
  arr_webhook_secret_configured?: boolean;
  arr_webhook_secret_hint?: string | null;
  [key: string]: unknown;
}

export type MaintenanceScope =
  | 'video_jobs'
  | 'pipeline_traces'
  | 'intake_items'
  | 'watchdog_history'
  | 'notification_deliveries'
  | 'arr_events';

export interface MaintenanceClearResponse {
  ok: boolean;
  scope: MaintenanceScope;
  cleared_count: number;
  skipped_count: number;
  archive_filename: string | null;
  archive_size_bytes: number;
  created_at: string;
  message: string;
}

export interface ArchiveLogSummary {
  filename: string;
  archive_id: string;
  scope: string;
  created_at: string;
  actor: string;
  note?: string | null;
  record_count: number;
  protected_skipped_count: number;
  size_bytes: number;
}

export interface ArchiveLogListResponse {
  items: ArchiveLogSummary[];
  total: number;
  archive_dir: string;
}

export interface ArchiveLogDetailResponse {
  filename: string;
  size_bytes: number;
  content: {
    archive_id: string;
    scope: string;
    created_at: string;
    actor: string;
    note?: string | null;
    record_count: number;
    protected_skipped_count: number;
    records: Array<Record<string, unknown>>;
  };
}

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers || {}),
    },
    ...init,
  });
  if (!res.ok) {
    let detail = `${res.status} ${res.statusText}`;
    try {
      const body = await res.json();
      if (body && typeof body.detail === 'string') {
        detail = body.detail;
      } else if (body && typeof body.error === 'string') {
        detail = body.error;
      }
    } catch {
      // ignore non-JSON error body
    }
    throw new Error(detail);
  }
  return (await res.json()) as T;
}

// --- Pass 9: Stack Audit, Provisioner & Path-Map Tester ---

export function fetchStackAudit(): Promise<StackAuditResponse> {
  return requestJson<StackAuditResponse>('/api/stack/audit');
}

export function runStackProvision(payload: {
  dry_run: boolean;
  enforce_gatekeeper?: boolean;
  enforce_webhooks?: boolean;
  normalize_sonarr_seasons?: boolean;
  actor?: string;
}): Promise<StackProvisionResponse> {
  return requestJson<StackProvisionResponse>('/api/stack/provision', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

export function testStackPathMap(payload: {
  path: string;
  library_type?: 'movie' | 'movies' | 'tv' | 'series';
}): Promise<PathMapTestResponse> {
  return requestJson<PathMapTestResponse>('/api/stack/path-maps/test', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

export function fetchFullRuntimeSettings(): Promise<PipelineRuntimeSettings> {
  return requestJson<PipelineRuntimeSettings>('/api/settings/runtime');
}

export function patchPipelineRuntimeSettings(
  patch: Record<string, unknown>,
): Promise<PipelineRuntimeSettings> {
  return requestJson<PipelineRuntimeSettings>('/api/settings/runtime', {
    method: 'PATCH',
    body: JSON.stringify(patch),
  });
}

// --- Pass 10: Prowlarr Watchdog ---

export function fetchWatchdogStatus(): Promise<ProwlarrWatchdogStatusResponse> {
  return requestJson<ProwlarrWatchdogStatusResponse>('/api/watchdog/prowlarr/status');
}

export function runWatchdogSweep(payload?: {
  dry_run?: boolean;
  auto_reenable_probe?: boolean;
}): Promise<ProwlarrWatchdogRun> {
  return requestJson<ProwlarrWatchdogRun>('/api/watchdog/prowlarr/run', {
    method: 'POST',
    body: JSON.stringify(payload || {dry_run: false}),
  });
}

export function fetchWatchdogHistory(
  limit = 20,
  eventsLimit = 60,
): Promise<ProwlarrWatchdogHistoryResponse> {
  const qs = new URLSearchParams({
    limit: String(limit),
    events_limit: String(eventsLimit),
  });
  return requestJson<ProwlarrWatchdogHistoryResponse>(
    `/api/watchdog/prowlarr/history?${qs.toString()}`,
  );
}

export function reenableWatchdogIndexer(
  indexerId: number,
  testFirst = true,
): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>(
    `/api/watchdog/prowlarr/indexers/${indexerId}/reenable`,
    {
      method: 'POST',
      body: JSON.stringify({test_first: testFirst}),
    },
  );
}

export function patchWatchdogConfig(
  patch: Partial<ProwlarrWatchdogConfig>,
): Promise<{ok: boolean; config: ProwlarrWatchdogConfig}> {
  return requestJson<{ok: boolean; config: ProwlarrWatchdogConfig}>(
    '/api/watchdog/prowlarr/config',
    {
      method: 'PATCH',
      body: JSON.stringify(patch),
    },
  );
}

// --- Pass 11: Pipeline Traces, Downloads & Hook Scripts ---

export async function fetchPipelineTraces(params?: {
  status?: string;
  media_type?: string;
  active_only?: boolean;
  limit?: number;
}): Promise<PipelineTracesResponse> {
  const qs = new URLSearchParams();
  if (params?.status && params.status !== 'all') qs.set('status', params.status);
  if (params?.media_type && params.media_type !== 'all') qs.set('media_type', params.media_type);
  if (params?.active_only) qs.set('active_only', 'true');
  if (params?.limit) qs.set('limit', String(params.limit));
  const suffix = qs.toString() ? `?${qs.toString()}` : '';
  const res = await requestJson<Record<string, unknown>>(`/api/pipeline/traces${suffix}`);
  const rawItems = Array.isArray(res.items) ? (res.items as Array<Record<string, unknown>>) : [];
  const items = rawItems.map(normalizePipelineTrace);
  const rawCounts = (res.counts && typeof res.counts === 'object'
    ? res.counts
    : {}) as Record<string, number>;
  const rawMediaCounts = (res.media_counts && typeof res.media_counts === 'object'
    ? res.media_counts
    : {}) as Record<string, number>;
  return {
    items,
    total: Number(res.total ?? items.length),
    limit: Number(res.limit ?? items.length),
    offset: Number(res.offset ?? 0),
    counts: {
      all: Number(rawCounts.all ?? items.length),
      active: Number(rawCounts.active ?? 0),
      stalled: Number(rawCounts.stalled ?? 0),
      ready: Number(rawCounts.ready ?? 0),
      failed: Number(rawCounts.failed ?? 0),
      skipped_loop: Number(rawCounts.skipped_loop ?? 0),
      ...rawCounts,
    },
    media_counts: {
      all: Number(rawMediaCounts.all ?? items.length),
      tv: Number(rawMediaCounts.tv ?? 0),
      movie: Number(rawMediaCounts.movie ?? 0),
      music: Number(rawMediaCounts.music ?? 0),
      unknown: Number(rawMediaCounts.unknown ?? 0),
      ...rawMediaCounts,
    },
  };
}

export async function fetchPipelineTraceDetail(traceId: number): Promise<PipelineTraceDetailResponse> {
  const raw = await requestJson<Record<string, unknown>>(`/api/pipeline/traces/${traceId}`);
  const rawTrace =
    raw.trace && typeof raw.trace === 'object'
      ? (raw.trace as Record<string, unknown>)
      : raw;
  return {
    trace: normalizePipelineTrace(rawTrace),
    download: (raw.download ?? raw.download_client ?? null) as Record<string, unknown> | null,
    arr_event: (raw.arr_event ?? null) as Record<string, unknown> | null,
    video_file: (raw.video_file ?? null) as Record<string, unknown> | null,
    remux_job: (raw.remux_job ?? null) as Record<string, unknown> | null,
    raw_payloads:
      raw.raw_payloads && typeof raw.raw_payloads === 'object'
        ? (raw.raw_payloads as Record<string, unknown>)
        : null,
  };
}

export function triggerTraceArrRefresh(traceId: number): Promise<TraceArrRefreshResponse> {
  return requestJson<TraceArrRefreshResponse>(`/api/pipeline/traces/${traceId}/arr-refresh`, {
    method: 'POST',
  });
}

export function triggerTraceJellyfinScan(traceId: number): Promise<TraceJellyfinScanResponse> {
  return requestJson<TraceJellyfinScanResponse>(`/api/pipeline/traces/${traceId}/jellyfin-scan`, {
    method: 'POST',
  });
}

export function archivePipelineTrace(traceId: number): Promise<TraceArchiveResponse> {
  return requestJson<TraceArchiveResponse>(`/api/pipeline/traces/${traceId}/archive`, {
    method: 'POST',
  });
}

export function triggerPipelineReconcile(
  staleMinutes?: number,
): Promise<PipelineReconcileResponse> {
  const qs = staleMinutes != null ? `?stale_minutes=${encodeURIComponent(String(staleMinutes))}` : '';
  return requestJson<PipelineReconcileResponse>(`/api/pipeline/reconcile${qs}`, {
    method: 'POST',
  });
}

export function fetchWebhookHealth(): Promise<WebhookSourceHealthResponse> {
  return requestJson<WebhookSourceHealthResponse>('/api/webhooks/health');
}

export function fetchPipelineDownloads(): Promise<PipelineDownloadsResponse> {
  return requestJson<PipelineDownloadsResponse>('/api/pipeline/downloads');
}

export function fetchPortableHookScript(
  client: 'sabnzbd' | 'rdtclient' | 'qbit',
): Promise<PortableHookScriptResponse> {
  return requestJson<PortableHookScriptResponse>(`/api/pipeline/hook-scripts/${client}`);
}

export function getPortableHookDownloadUrl(client: 'sabnzbd' | 'rdtclient' | 'qbit'): string {
  return `/api/pipeline/hook-scripts/${client}?raw=true`;
}

// --- Pass 12: Notifications ---

export function fetchNotificationConfig(): Promise<NotificationConfigResponse> {
  return requestJson<NotificationConfigResponse>('/api/notifications/config');
}

export function patchNotificationConfig(
  patch: Record<string, unknown>,
): Promise<NotificationConfigResponse> {
  return requestJson<NotificationConfigResponse>('/api/notifications/config', {
    method: 'PATCH',
    body: JSON.stringify(patch),
  });
}

export function triggerNotificationTest(
  channel: 'all' | 'telegram' | 'ntfy' | 'discord' | 'webhook' = 'all',
  animate = true,
): Promise<Record<string, unknown>> {
  return requestJson<Record<string, unknown>>('/api/notifications/test', {
    method: 'POST',
    body: JSON.stringify({channel, animate}),
  });
}

export function fetchNotificationDeliveries(
  limit = 50,
  channel?: string,
): Promise<NotificationDeliveriesResponse> {
  const qs = new URLSearchParams({limit: String(limit)});
  if (channel && channel !== 'all') qs.set('channel', channel);
  return requestJson<NotificationDeliveriesResponse>(
    `/api/notifications/deliveries?${qs.toString()}`,
  );
}

// --- Pass 13: Safe Archive-Before-Clear Queue & History Maintenance ---

export function archiveAndClearQueue(payload: {
  scope: MaintenanceScope;
  include_queued?: boolean;
  actor?: string;
  note?: string;
}): Promise<MaintenanceClearResponse> {
  return requestJson<MaintenanceClearResponse>('/api/maintenance/clear', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

export function fetchArchiveLogs(
  scope?: string,
  limit = 50,
): Promise<ArchiveLogListResponse> {
  const qs = new URLSearchParams({limit: String(limit)});
  if (scope && scope !== 'all') qs.set('scope', scope);
  return requestJson<ArchiveLogListResponse>(`/api/maintenance/archives?${qs.toString()}`);
}

export function fetchArchiveLogDetail(filename: string): Promise<ArchiveLogDetailResponse> {
  return requestJson<ArchiveLogDetailResponse>(
    `/api/maintenance/archives/${encodeURIComponent(filename)}`,
  );
}

export function getArchiveLogDownloadUrl(filename: string): string {
  return `/api/maintenance/archives/${encodeURIComponent(filename)}?download=true`;
}
