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

export interface PipelineStageEntry {
  stage: string;
  at: string;
  detail?: string | null;
  progress_pct?: number | null;
}

export interface PipelineTraceRecord {
  id: number;
  trace_key: string;
  title: string;
  media_type: 'movie' | 'tv' | string;
  source_client: string | null;
  external_download_id: string | null;
  stage: string;
  status: 'active' | 'ready' | 'failed' | 'skipped_loop' | string;
  progress_pct: number;
  roku_status: string | null;
  file_path: string | null;
  jellyfin_refreshed: boolean;
  jellyfin_status_code: number | null;
  remux_job_id: number | null;
  video_file_id: number | null;
  arr_event_id: number | null;
  error_message: string | null;
  stage_history: PipelineStageEntry[];
  created_at: string;
  updated_at: string;
}

export interface PipelineTracesResponse {
  items: PipelineTraceRecord[];
  total: number;
  limit: number;
  offset: number;
  counts: {
    all: number;
    active: number;
    ready: number;
    failed: number;
    skipped_loop: number;
    [key: string]: number;
  };
}

export interface PipelineTraceDetailResponse {
  trace: PipelineTraceRecord;
  download?: Record<string, unknown> | null;
  arr_event?: Record<string, unknown> | null;
  video_file?: Record<string, unknown> | null;
  remux_job?: Record<string, unknown> | null;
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

export function fetchPipelineTraces(params?: {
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
  return requestJson<PipelineTracesResponse>(`/api/pipeline/traces${suffix}`);
}

export function fetchPipelineTraceDetail(traceId: number): Promise<PipelineTraceDetailResponse> {
  return requestJson<PipelineTraceDetailResponse>(`/api/pipeline/traces/${traceId}`);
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
