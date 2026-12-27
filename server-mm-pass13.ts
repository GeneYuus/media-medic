import type {Express} from 'express';

/**
 * Preview-server mirror of Pass 9-13 endpoints (/api/stack/*, /api/watchdog/prowlarr/*,
 * /api/pipeline/*, /api/notifications/*, /api/maintenance/*) so the Vite dev preview
 * renders full live data, SSE updates, and archive-before-clear flows cleanly.
 * Production Docker containers serve all routes directly from Python FastAPI (backend/main.py).
 */
export function registerMmPass13Routes(app: Express): void {
  const nowIso = () => new Date().toISOString();

  let gatekeeperCompliant = false;
  let watchdogConfig = {
    enabled: true,
    interval_minutes: 360,
    timeout_seconds: 15,
    protect_usenet: true,
    protected_names: ['NZBgeek'],
    auto_reenable_probe: false,
  };

  let indexers = [
    {
      id: 1,
      name: 'NZBgeek',
      protocol: 'usenet',
      enable: true,
      protected: true,
      protection_reason: 'usenet+pin',
      watchdog_suspended: false,
      last_outcome: 'ok',
      last_latency_ms: 184,
      last_http_status: 200,
      last_action_taken: 'none',
      last_reason: null as string | null,
      last_checked_at: nowIso(),
    },
    {
      id: 2,
      name: 'TorrentGalaxy Mirror',
      protocol: 'torrent',
      enable: false,
      protected: false,
      protection_reason: null as string | null,
      watchdog_suspended: true,
      last_outcome: 'timeout',
      last_latency_ms: 15020,
      last_http_status: 504,
      last_action_taken: 'suspended',
      last_reason: 'Exceeded 15.0s watchdog timeout threshold',
      last_checked_at: nowIso(),
    },
    {
      id: 3,
      name: '1337x Public',
      protocol: 'torrent',
      enable: true,
      protected: false,
      protection_reason: null as string | null,
      watchdog_suspended: false,
      last_outcome: 'ok',
      last_latency_ms: 412,
      last_http_status: 200,
      last_action_taken: 'none',
      last_reason: null as string | null,
      last_checked_at: nowIso(),
    },
  ];

  let watchdogRuns = [
    {
      id: 1,
      started_at: nowIso(),
      completed_at: nowIso(),
      trigger_source: 'scheduled',
      dry_run: false,
      status: 'completed',
      tested_count: 3,
      healthy_count: 2,
      suspended_count: 1,
      skipped_protected_count: 1,
      reenabled_count: 0,
      sync_triggered: true,
      error_message: null as string | null,
      events: [
        {
          id: 1,
          run_id: 1,
          indexer_id: 2,
          indexer_name: 'TorrentGalaxy Mirror',
          protocol: 'torrent',
          outcome: 'timeout',
          latency_ms: 15020,
          http_status: 504,
          action_taken: 'suspended',
          reason: 'Exceeded 15.0s watchdog timeout threshold',
          created_at: nowIso(),
        },
      ],
    },
  ];

  let traces: Array<Record<string, unknown>> = [
    {
      id: 101,
      trace_key: 'sonarr:401',
      title: 'Severance S02E04 — Woe’s Hollow',
      media_type: 'tv',
      source_client: 'sabnzbd',
      external_download_id: 'SABnzbd_nzo_8912a',
      stage: 'remuxing',
      status: 'active',
      progress_pct: 64.5,
      roku_status: 'REMUX_AUDIO_ONLY',
      file_path: '/media/tv/Severance/Season 02/Severance - S02E04.mkv',
      jellyfin_refreshed: false,
      jellyfin_status_code: null,
      remux_job_id: 12,
      video_file_id: 101,
      arr_event_id: 44,
      error_message: null,
      stage_history: [
        {stage: 'downloading', at: nowIso(), detail: 'SABnzbd downloading (42.8 MB/s)'},
        {stage: 'downloaded', at: nowIso(), detail: 'Completed via SABnzbd'},
        {stage: 'arr_refresh_triggered', at: nowIso(), detail: 'Dispatched RefreshMonitoredDownloads to Sonarr'},
        {stage: 'imported', at: nowIso(), detail: 'Sonarr imported to /media/tv/Severance/Season 02'},
        {stage: 'probing', at: nowIso(), detail: 'Detected EAC3 5.1 + TrueHD; missing Roku AAC 2.0'},
        {stage: 'remuxing', at: nowIso(), detail: 'Staged lossless video copy + AC3 5.1 + AAC 2.0'},
      ],
      created_at: nowIso(),
      updated_at: nowIso(),
    },
    {
      id: 102,
      trace_key: 'radarr:208',
      title: 'Past Lives (2023)',
      media_type: 'movie',
      source_client: 'rdtclient',
      external_download_id: 'rdt_99f1c2',
      stage: 'ready',
      status: 'ready',
      progress_pct: 100,
      roku_status: 'DIRECT_PLAY_READY',
      file_path: '/media/movies/Past Lives (2023)/Past Lives (2023).mkv',
      jellyfin_refreshed: true,
      jellyfin_status_code: 204,
      remux_job_id: null,
      video_file_id: 102,
      arr_event_id: 45,
      error_message: null,
      stage_history: [
        {stage: 'downloaded', at: nowIso(), detail: 'Completed via RDT-Client'},
        {stage: 'imported', at: nowIso(), detail: 'Radarr On Import received (origin: kor)'},
        {stage: 'probing', at: nowIso(), detail: 'Foreign Film Shield active (kor + eng preserved)'},
        {stage: 'jellyfin_refreshing', at: nowIso(), detail: 'Triggered Jellyfin Movies library refresh'},
        {stage: 'ready', at: nowIso(), detail: 'Jellyfin returned HTTP 204'},
      ],
      created_at: nowIso(),
      updated_at: nowIso(),
    },
  ];

  let notifConfig: Record<string, unknown> = {
    telegram_enabled: false,
    telegram_configured: false,
    telegram_bot_token_configured: false,
    telegram_bot_token_hint: null,
    telegram_chat_id_configured: false,
    telegram_chat_id_hint: null,
    telegram_edit_interval_sec: 4.0,
    telegram_silent_updates: true,
    telegram_ping_on_failure: true,
    telegram_ping_on_watchdog: true,
    telegram_ping_on_ready: false,
    telegram_include_hashtags: true,
    ntfy_enabled: false,
    ntfy_configured: false,
    ntfy_url: '',
    ntfy_topic_configured: false,
    ntfy_topic_hint: null,
    ntfy_token_configured: false,
    ntfy_token_hint: null,
    discord_enabled: false,
    discord_configured: false,
    discord_webhook_url_hint: null,
    webhook_enabled: false,
    webhook_configured: false,
    status_webhook_url_configured: false,
    status_webhook_url_hint: null,
    hmac_signing_configured: false,
    hmac_signing_hint: null,
    notify_on_download: false,
    notify_on_direct_play_ready: true,
    notify_on_remux_progress: true,
    notify_on_remux_complete: true,
    notify_on_failure: true,
    notify_on_watchdog_suspend: true,
  };

  let deliveries: Array<Record<string, unknown>> = [
    {
      id: 1,
      created_at: nowIso(),
      channel: 'telegram',
      event_type: 'pipeline.ready',
      trace_id: 'radarr:208',
      external_message_id: 'msg-4012',
      status: 'delivered',
      http_status: 200,
      error_message: null,
      payload_summary: 'Past Lives (2023) — Direct Play Ready (HTTP 204)',
    },
  ];

  const archives: Array<{
    filename: string;
    archive_id: string;
    scope: string;
    created_at: string;
    actor: string;
    note: string | null;
    record_count: number;
    protected_skipped_count: number;
    size_bytes: number;
    content: Record<string, unknown>;
  }> = [];

  app.get('/api/stack/audit', (_req, res) => {
    res.json({
      ok: gatekeeperCompliant,
      checked_at: nowIso(),
      overall_status: gatekeeperCompliant ? 'healthy' : 'drift_detected',
      gatekeeper_compliant: gatekeeperCompliant,
      gatekeeper_violations: gatekeeperCompliant
        ? []
        : [
            {
              service: 'sonarr',
              integration_name: 'Jellyfin',
              field: 'onDownload',
              current: true,
              expected: false,
              message: 'Sonarr Jellyfin Connect has onDownload=True (Gatekeeper drift)',
            },
          ],
      warnings: gatekeeperCompliant
        ? []
        : ['Sonarr Jellyfin Connect can index files before Media Medic finishes remuxing.'],
      services: {
        jellyfin: {configured: true, reachable: true, status: 'connected', url: 'http://jellyfin:8096'},
        sonarr: {configured: true, reachable: true, status: 'connected', url: 'http://sonarr:8989'},
        radarr: {configured: true, reachable: true, status: 'connected', url: 'http://radarr:7878'},
        prowlarr: {configured: true, reachable: true, status: 'connected', url: 'http://prowlarr:9696'},
        sabnzbd: {configured: true, reachable: true, status: 'connected', url: 'http://sabnzbd:8080'},
        qbit: {configured: true, reachable: true, status: 'connected', url: 'http://rdtclient:6500'},
      },
    });
  });

  app.post('/api/stack/provision', (req, res) => {
    const dryRun = req.body?.dry_run !== false;
    if (!dryRun) {
      gatekeeperCompliant = true;
    }
    res.json({
      ok: true,
      dry_run: dryRun,
      status: dryRun ? 'dry_run' : 'applied',
      applied_count: dryRun ? 0 : 2,
      planned_count: 2,
      actions: [
        {
          service: 'sonarr',
          action: 'enforce_gatekeeper',
          target: 'Jellyfin (MediaBrowser)',
          changes: {onDownload: false, onUpgrade: false, onRename: true},
          applied: !dryRun,
          status: dryRun ? 'planned' : 'applied',
        },
        {
          service: 'radarr',
          action: 'ensure_webhook',
          target: 'Media Medic',
          changes: {url: 'http://media-medic:3090/api/webhooks/radarr', onDownload: true, onUpgrade: true},
          applied: !dryRun,
          status: dryRun ? 'planned' : 'applied',
        },
      ],
      errors: [],
    });
  });

  app.post('/api/stack/path-maps/test', (req, res) => {
    const inputPath = String(req.body?.path || '').trim();
    const mapped = inputPath
      .replace(/^\/data\/Movies/i, '/media/movies')
      .replace(/^\/data\/TV/i, '/media/tv')
      .replace(/^\/movies/i, '/media/movies')
      .replace(/^\/tv/i, '/media/tv');
    const matched = mapped !== inputPath || mapped.startsWith('/media/');
    res.json({
      input_path: inputPath,
      translated_path: mapped,
      matched,
      matched_rule: matched ? '/data/Movies=/media/movies' : null,
      exists: false,
      parent_exists: false,
      writable: false,
      confined: mapped.startsWith('/media/'),
    });
  });

  app.get('/api/watchdog/prowlarr/status', (_req, res) => {
    res.json({
      status: 'connected',
      configured: true,
      prowlarr_url: 'http://prowlarr:9696',
      config: watchdogConfig,
      scheduler: {running: true, last_sweep_at: watchdogRuns[0]?.completed_at || null},
      last_run: watchdogRuns[0] || null,
      indexers,
      error: null,
    });
  });

  app.post('/api/watchdog/prowlarr/run', (req, res) => {
    const dryRun = Boolean(req.body?.dry_run);
    const run = {
      id: watchdogRuns.length + 1,
      started_at: nowIso(),
      completed_at: nowIso(),
      trigger_source: 'manual',
      dry_run: dryRun,
      status: 'completed',
      tested_count: indexers.length,
      healthy_count: indexers.filter((i) => i.enable).length,
      suspended_count: indexers.filter((i) => i.watchdog_suspended).length,
      skipped_protected_count: indexers.filter((i) => i.protected).length,
      reenabled_count: 0,
      sync_triggered: !dryRun,
      error_message: null,
      events: [],
    };
    watchdogRuns = [run, ...watchdogRuns];
    res.json(run);
  });

  app.get('/api/watchdog/prowlarr/history', (_req, res) => {
    const events = watchdogRuns.flatMap((r) => r.events || []);
    res.json({
      runs: watchdogRuns,
      total_runs: watchdogRuns.length,
      limit: 20,
      offset: 0,
      events,
      total_events: events.length,
    });
  });

  app.post('/api/watchdog/prowlarr/indexers/:id/reenable', (req, res) => {
    const id = Number(req.params.id);
    const target = indexers.find((i) => i.id === id);
    if (!target) {
      res.status(404).json({detail: 'Indexer not found'});
      return;
    }
    target.enable = true;
    target.watchdog_suspended = false;
    target.last_outcome = 'ok';
    target.last_latency_ms = 245;
    target.last_reason = null;
    target.last_checked_at = nowIso();
    res.json({ok: true, status: 'reenabled', indexer_id: id, latency_ms: 245});
  });

  app.patch('/api/watchdog/prowlarr/config', (req, res) => {
    watchdogConfig = {...watchdogConfig, ...req.body};
    if (Array.isArray(watchdogConfig.protected_names)) {
      const lowered = new Set(watchdogConfig.protected_names.map((n) => n.toLowerCase()));
      indexers = indexers.map((idx) => {
        const pinned = lowered.has(idx.name.toLowerCase());
        const usenetProt = watchdogConfig.protect_usenet && idx.protocol === 'usenet';
        return {
          ...idx,
          protected: pinned || usenetProt,
          protection_reason: pinned && usenetProt ? 'usenet+pin' : pinned ? 'pin' : usenetProt ? 'usenet' : null,
        };
      });
    }
    res.json({ok: true, config: watchdogConfig, scheduler: {running: true}});
  });

  app.get('/api/pipeline/traces', (req, res) => {
    const status = typeof req.query.status === 'string' ? req.query.status : 'all';
    const filtered =
      status && status !== 'all' ? traces.filter((t) => t.status === status) : traces;
    res.json({
      items: filtered,
      total: filtered.length,
      limit: 50,
      offset: 0,
      counts: {
        all: traces.length,
        active: traces.filter((t) => t.status === 'active').length,
        ready: traces.filter((t) => t.status === 'ready').length,
        failed: traces.filter((t) => t.status === 'failed').length,
        skipped_loop: traces.filter((t) => t.status === 'skipped_loop').length,
      },
    });
  });

  app.get('/api/pipeline/traces/:id', (req, res) => {
    const id = Number(req.params.id);
    const trace = traces.find((t) => t.id === id);
    if (!trace) {
      res.status(404).json({detail: 'Trace not found'});
      return;
    }
    res.json({
      trace,
      download: {client_type: trace.source_client, external_id: trace.external_download_id, state: 'completed'},
      arr_event: {id: trace.arr_event_id, source: trace.media_type === 'tv' ? 'sonarr' : 'radarr', event_type: 'Download'},
      video_file: {id: trace.video_file_id, file_path: trace.file_path, roku_status: trace.roku_status},
      remux_job: trace.remux_job_id
        ? {id: trace.remux_job_id, status: 'running', stage: 'remuxing', progress_pct: trace.progress_pct, speed: '4.2x'}
        : null,
    });
  });

  app.get('/api/pipeline/downloads', (_req, res) => {
    res.json({
      fetched_at: nowIso(),
      active_count: 1,
      completed_count: 1,
      failed_count: 0,
      connectors: {
        sabnzbd: {configured: true, reachable: true, status: 'connected', url: 'http://sabnzbd:8080', active_count: 1, completed_count: 1, error: null},
        qbit: {configured: true, reachable: true, status: 'connected', url: 'http://rdtclient:6500', flavor: 'rdtclient', active_count: 0, completed_count: 0, error: null},
      },
      active_downloads: [
        {
          client: 'sabnzbd',
          external_id: 'SABnzbd_nzo_9911b',
          title: 'Andor S02E01 — One Year Later',
          category: 'tv',
          status: 'downloading',
          progress_pct: 48.2,
          speed_label: '38.4 MB/s',
          eta_label: '01:42',
        },
      ],
      recent_completed: [],
      failed_downloads: [],
      bridge: {running: true},
    });
  });

  app.get('/api/pipeline/hook-scripts/:client', (req, res) => {
    const client = String(req.params.client || 'sabnzbd').toLowerCase();
    const isSab = client === 'sabnzbd';
    const filename = isSab ? 'media_medic_sabnzbd_hook.sh' : 'media_medic_qbit_hook.sh';
    const script = isSab
      ? `#!/usr/bin/env sh\n# Portable Media Medic SABnzbd post-download hook\nMEDIA_MEDIC_URL="\${MEDIA_MEDIC_URL:-http://media-medic:3090}"\ncurl -fsS -X POST "\${MEDIA_MEDIC_URL}/api/pipeline/download-complete" \\\n  -H "Content-Type: application/json" \\\n  -d "{\\"client\\":\\"sabnzbd\\",\\"title\\":\\"\$3\\",\\"category\\":\\"\$5\\",\\"status\\":\\"completed\\"}"\n`
      : `#!/usr/bin/env sh\n# Portable Media Medic RDT-Client / qBittorrent hook\nMEDIA_MEDIC_URL="\${MEDIA_MEDIC_URL:-http://media-medic:3090}"\ncurl -fsS -X POST "\${MEDIA_MEDIC_URL}/api/pipeline/download-complete" \\\n  -H "Content-Type: application/json" \\\n  -d "{\\"client\\":\\"rdtclient\\",\\"title\\":\\"\$1\\",\\"category\\":\\"\$2\\",\\"status\\":\\"completed\\"}"\n`;
    if (req.query.raw === 'true' || req.query.raw === '1') {
      res.setHeader('Content-Type', 'text/plain; charset=utf-8');
      res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
      res.send(script);
      return;
    }
    res.json({client, filename, script, instructions: 'Mount into your download client scripts folder and set executable permission (chmod +x).'});
  });

  app.get('/api/pipeline/live', (req, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    const snapshot = JSON.stringify({
      type: 'snapshot',
      traces,
      ts: nowIso(),
    });
    res.write(`id: 1\nevent: snapshot\ndata: ${snapshot}\n\n`);
    const timer = setInterval(() => {
      res.write(`: keepalive ${Date.now()}\n\n`);
    }, 15000);
    req.on('close', () => clearInterval(timer));
  });

  app.get('/api/notifications/config', (_req, res) => {
    res.json(notifConfig);
  });

  app.patch('/api/notifications/config', (req, res) => {
    const body = req.body || {};
    notifConfig = {
      ...notifConfig,
      ...body,
      telegram_configured: Boolean(body.telegram_bot_token || notifConfig.telegram_bot_token_configured),
      ntfy_configured: Boolean((body.ntfy_url || notifConfig.ntfy_url) && (body.ntfy_topic || notifConfig.ntfy_topic_configured)),
      discord_configured: Boolean(body.discord_webhook_url || notifConfig.discord_configured),
      webhook_configured: Boolean(body.status_webhook_url || notifConfig.webhook_configured),
    };
    res.json(notifConfig);
  });

  app.post('/api/notifications/test', (req, res) => {
    const channel = String(req.body?.channel || 'all');
    const entry = {
      id: deliveries.length + 1,
      created_at: nowIso(),
      channel: channel === 'all' ? 'telegram' : channel,
      event_type: 'test',
      trace_id: null,
      external_message_id: null,
      status: 'delivered',
      http_status: 200,
      error_message: null,
      payload_summary: `Live test card triggered (${channel})`,
    };
    deliveries = [entry, ...deliveries];
    res.json({ok: true, channel, results: [entry]});
  });

  app.get('/api/notifications/deliveries', (_req, res) => {
    res.json({items: deliveries, total: deliveries.length, limit: 50, offset: 0});
  });

  app.post('/api/maintenance/clear', (req, res) => {
    const scope = String(req.body?.scope || '');
    const createdAt = nowIso();
    let cleared: unknown[] = [];
    let skipped = 0;

    if (scope === 'pipeline_traces') {
      cleared = traces.filter((t) => t.status !== 'active');
      skipped = traces.length - cleared.length;
      traces = traces.filter((t) => t.status === 'active');
    } else if (scope === 'watchdog_history') {
      cleared = [...watchdogRuns];
      watchdogRuns = [];
    } else if (scope === 'notification_deliveries') {
      cleared = [...deliveries];
      deliveries = [];
    } else {
      cleared = [];
    }

    if (cleared.length === 0) {
      res.json({
        ok: true,
        scope,
        cleared_count: 0,
        skipped_count: skipped,
        archive_filename: null,
        archive_size_bytes: 0,
        created_at: createdAt,
        message: `No eligible ${scope.replace(/_/g, ' ')} records to clear`,
      });
      return;
    }

    const archiveId = `${createdAt.replace(/[-:]/g, '').slice(0, 15)}Z_${scope}_${Math.random().toString(16).slice(2, 8)}`;
    const filename = `${archiveId}.json`;
    const content = {
      archive_id: archiveId,
      scope,
      created_at: createdAt,
      actor: String(req.body?.actor || 'ui'),
      note: req.body?.note || null,
      record_count: cleared.length,
      protected_skipped_count: skipped,
      records: cleared,
    };
    const serialized = JSON.stringify(content, null, 2);
    archives.unshift({
      filename,
      archive_id: archiveId,
      scope,
      created_at: createdAt,
      actor: content.actor,
      note: content.note,
      record_count: cleared.length,
      protected_skipped_count: skipped,
      size_bytes: Buffer.byteLength(serialized, 'utf8'),
      content,
    });

    res.json({
      ok: true,
      scope,
      cleared_count: cleared.length,
      skipped_count: skipped,
      archive_filename: filename,
      archive_size_bytes: Buffer.byteLength(serialized, 'utf8'),
      created_at: createdAt,
      message: `Archived ${cleared.length} record(s) to ${filename} and cleared list`,
    });
  });

  app.get('/api/maintenance/archives', (_req, res) => {
    res.json({
      items: archives.map(({content: _ignored, ...meta}) => meta),
      total: archives.length,
      archive_dir: '/data/logs/archives',
    });
  });

  app.get('/api/maintenance/archives/:filename', (req, res) => {
    const item = archives.find((a) => a.filename === req.params.filename);
    if (!item) {
      res.status(404).json({detail: 'Archive log not found'});
      return;
    }
    if (req.query.download === 'true' || req.query.download === '1') {
      res.setHeader('Content-Type', 'application/json; charset=utf-8');
      res.setHeader('Content-Disposition', `attachment; filename="${item.filename}"`);
      res.send(JSON.stringify(item.content, null, 2) + '\n');
      return;
    }
    res.json({filename: item.filename, size_bytes: item.size_bytes, content: item.content});
  });
}
