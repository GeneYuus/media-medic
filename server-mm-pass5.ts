import type {Express, Request, Response} from 'express';
import fs from 'node:fs';
import path from 'node:path';
import type {Pass4VideoStore} from './server-mm-pass4';

type PreviewJobStatus =
  | 'queued'
  | 'running'
  | 'paused_low_disk'
  | 'completed'
  | 'failed'
  | 'cancelled'
  | 'rolled_back';

interface PreviewVideoJob {
  id: number;
  video_file_id: number;
  video_title: string | null;
  library_type: 'movie' | 'tv' | null;
  origin_lang: string | null;
  is_foreign_film: boolean;
  job_type: string;
  status: PreviewJobStatus;
  stage: string;
  source_path: string | null;
  target_output_path: string | null;
  staging_temp_path: string | null;
  backup_path: string | null;
  backup_size_bytes: number | null;
  backup_deleted_at: string | null;
  backup_exists: boolean;
  used_staging: boolean;
  allow_video_transcode: boolean;
  hw_accel: string;
  keep_lossless: boolean;
  foreign_default_audio: string;
  progress_pct: number;
  fps: number | null;
  speed: string | null;
  eta_sec: number | null;
  eta_seconds: number | null;
  total_size_bytes: number | null;
  output_size_bytes: number | null;
  jellyfin_notified: boolean;
  arr_notified: boolean;
  notify_details: Record<string, unknown>;
  error_message: string | null;
  ffmpeg_cmd: string[];
  plan: Record<string, unknown>;
  created_at: string;
  started_at: string | null;
  completed_at: string | null;
  rolled_back_at: string | null;
  double_verified: boolean;
  verification_summary: string | null;
  can_cancel: boolean;
  can_rollback: boolean;
  can_delete_backup: boolean;
}

function resolveTargetOutput(sourcePath: string): string {
  const ext = path.extname(sourcePath).toLowerCase();
  if (ext === '.mkv' || ext === '.mp4') return sourcePath;
  return `${sourcePath.slice(0, sourcePath.length - ext.length)}.mkv`;
}

function syncCapabilities(job: PreviewVideoJob): PreviewVideoJob {
  job.can_cancel =
    job.status === 'queued' ||
    job.status === 'running' ||
    job.status === 'paused_low_disk';
  job.can_rollback = job.status === 'completed' && job.backup_exists;
  job.can_delete_backup = job.status === 'completed' && job.backup_exists;
  return job;
}

export function registerMmPass5Routes(app: Express, pass4Store: Pass4VideoStore): void {
  let nextJobId = 1;
  const jobs = new Map<number, PreviewVideoJob>();
  let autoWipeSwapBackups = false;

  const stagingRoot = (process.env.STAGING_ROOT || '/staging').replace(/\/+$/, '');
  const remuxWorkRoot = (process.env.REMUX_WORK_ROOT || '/remux-work').replace(/\/+$/, '');
  const remuxOutRoot = (process.env.REMUX_OUT_ROOT || '/remux-out').replace(/\/+$/, '');
  const cMinFreeGb = Number(process.env.C_MIN_FREE_GB || 25);
  const dMinFreeGb = Number(process.env.D_MIN_FREE_GB || 50);
  const cPreflightMultiplier = Number(process.env.C_PREFLIGHT_MULTIPLIER || 1.2);
  const defaultOrphanHours = Number(process.env.STAGING_ORPHAN_HOURS || 24);

  interface PreviewStagingArtifact {
    path: string;
    scope: 'staging' | 'remux_work';
    size_bytes: number;
    age_hours: number;
    is_backup?: boolean;
  }

  let previewArtifacts: PreviewStagingArtifact[] = [
    {
      path: `${stagingRoot}/backups/legacy_swap_01/severance_s02e04.bak`,
      scope: 'staging',
      size_bytes: 2_415_919_104,
      age_hours: 38.5,
      is_backup: true,
    },
    {
      path: `${stagingRoot}/work/aborted_remux_09.mm.part`,
      scope: 'staging',
      size_bytes: 912_261_120,
      age_hours: 31.2,
      is_backup: false,
    },
    {
      path: `${remuxWorkRoot}/stale_job_42/interrupted_audio.mkv.mm.part`,
      scope: 'remux_work',
      size_bytes: 1_342_177_280,
      age_hours: 29.0,
      is_backup: false,
    },
  ];

  function measurePreviewBackupsUsage() {
    const backupsRoot = path.resolve(stagingRoot, 'backups');
    let totalBytes = 0;
    let fileCount = 0;
    let folderCount = 0;
    if (fs.existsSync(backupsRoot)) {
      const walk = (dir: string) => {
        for (const entry of fs.readdirSync(dir, {withFileTypes: true})) {
          const full = path.join(dir, entry.name);
          if (entry.isDirectory()) {
            folderCount += 1;
            walk(full);
          } else if (entry.isFile()) {
            try {
              totalBytes += fs.statSync(full).size;
              fileCount += 1;
            } catch {
              // ignore
            }
          }
        }
      };
      try {
        walk(backupsRoot);
      } catch {
        // ignore
      }
    }
    if (totalBytes === 0) {
      for (const art of previewArtifacts) {
        if (art.scope === 'staging') {
          totalBytes += art.size_bytes;
          fileCount += 1;
        }
      }
      for (const j of jobs.values()) {
        if (j.backup_exists && j.backup_size_bytes) {
          totalBytes += j.backup_size_bytes;
          fileCount += 1;
        }
      }
      if (fileCount > 0 && folderCount === 0) {
        folderCount = 1;
      }
    }
    return {
      path: backupsRoot,
      exists: true,
      total_bytes: totalBytes,
      total_gb: Number((totalBytes / 1024 ** 3).toFixed(2)),
      file_count: fileCount,
      folder_count: folderCount,
    };
  }

  function buildPreviewStagingStatus() {
    const nowIso = new Date().toISOString();
    const stagingArts = previewArtifacts.filter((a) => a.scope === 'staging');
    const remuxArts = previewArtifacts.filter((a) => a.scope === 'remux_work');
    const stagingSize = stagingArts.reduce((s, a) => s + a.size_bytes, 0);
    const remuxSize = remuxArts.reduce((s, a) => s + a.size_bytes, 0);
    const oldestStaging = stagingArts.length
      ? Math.max(...stagingArts.map((a) => a.age_hours))
      : null;
    const oldestRemux = remuxArts.length
      ? Math.max(...remuxArts.map((a) => a.age_hours))
      : null;

    const cTotalBytes = 500 * 1024 ** 3;
    const cUsedBytes = 318 * 1024 ** 3 + stagingSize + remuxSize;
    const cFreeBytes = Math.max(0, cTotalBytes - cUsedBytes);
    const cFreeGb = Number((cFreeBytes / 1024 ** 3).toFixed(2));
    const cUsedGb = Number((cUsedBytes / 1024 ** 3).toFixed(2));
    const cTotalGb = Number((cTotalBytes / 1024 ** 3).toFixed(2));
    const cUsedPct = Number(((cUsedBytes / cTotalBytes) * 100).toFixed(1));
    const cBelow = cFreeGb < cMinFreeGb;

    const dTotalBytes = 12_000 * 1024 ** 3;
    const dUsedBytes = 7_420 * 1024 ** 3;
    const dFreeBytes = dTotalBytes - dUsedBytes;
    const dFreeGb = Number((dFreeBytes / 1024 ** 3).toFixed(2));
    const dUsedGb = Number((dUsedBytes / 1024 ** 3).toFixed(2));
    const dTotalGb = Number((dTotalBytes / 1024 ** 3).toFixed(2));
    const dUsedPct = Number(((dUsedBytes / dTotalBytes) * 100).toFixed(1));
    const dBelow = dFreeGb < dMinFreeGb;

    const allJobs = Array.from(jobs.values());
    const pausedLowDisk = allJobs.filter((j) => j.status === 'paused_low_disk').length;
    const activeJobs = allJobs.filter(
      (j) => j.status === 'queued' || j.status === 'running',
    ).length;

    const makeMount = (key: string, mountPath: string, vol: 'c' | 'd') => {
      const isC = vol === 'c';
      return {
        key,
        path: mountPath,
        exists: true,
        writable: true,
        free_bytes: isC ? cFreeBytes : dFreeBytes,
        used_bytes: isC ? cUsedBytes : dUsedBytes,
        total_bytes: isC ? cTotalBytes : dTotalBytes,
        free_gb: isC ? cFreeGb : dFreeGb,
        used_gb: isC ? cUsedGb : dUsedGb,
        total_gb: isC ? cTotalGb : dTotalGb,
        used_pct: isC ? cUsedPct : dUsedPct,
        min_free_gb: isC ? cMinFreeGb : dMinFreeGb,
        below_floor: isC ? cBelow : dBelow,
      };
    };

    return {
      checked_at: nowIso,
      always_use_staging: (process.env.ALWAYS_USE_STAGING || 'true').toLowerCase() !== 'false',
      volumes: {
        c: {
          label: 'SSD Staging Volume (C:)',
          available: true,
          status: cBelow ? 'low_disk' : 'healthy',
          free_bytes: cFreeBytes,
          used_bytes: cUsedBytes,
          total_bytes: cTotalBytes,
          free_gb: cFreeGb,
          used_gb: cUsedGb,
          total_gb: cTotalGb,
          used_pct: cUsedPct,
          min_free_gb: cMinFreeGb,
          below_floor: cBelow,
          mounts: {
            staging: makeMount('staging', stagingRoot, 'c'),
            remux_work: makeMount('remux_work', remuxWorkRoot, 'c'),
            remux_out: makeMount('remux_out', remuxOutRoot, 'c'),
          },
        },
        d: {
          label: 'Media Library Volume (D:)',
          available: true,
          status: dBelow ? 'low_disk' : 'healthy',
          free_bytes: dFreeBytes,
          used_bytes: dUsedBytes,
          total_bytes: dTotalBytes,
          free_gb: dFreeGb,
          used_gb: dUsedGb,
          total_gb: dTotalGb,
          used_pct: dUsedPct,
          min_free_gb: dMinFreeGb,
          below_floor: dBelow,
          mounts: {
            movies: makeMount('movies', '/media/movies', 'd'),
            tv: makeMount('tv', '/media/tv', 'd'),
            music: makeMount('music', '/media/music', 'd'),
          },
        },
      },
      thresholds: {
        c_min_free_gb: cMinFreeGb,
        d_min_free_gb: dMinFreeGb,
        c_preflight_multiplier: cPreflightMultiplier,
        staging_orphan_hours: defaultOrphanHours,
      },
      circuit_breaker_tripped: cBelow || dBelow,
      paused_low_disk_jobs: pausedLowDisk,
      active_jobs: activeJobs,
      directories: [
        {
          key: 'staging',
          label: 'Staging Root (Backups & Work)',
          path: stagingRoot,
          volume: 'c',
          protected: false,
          exists: true,
          writable: true,
          size_bytes: stagingSize,
          size_gb: Number((stagingSize / 1024 ** 3).toFixed(3)),
          file_count: stagingArts.length,
          dir_count: stagingArts.length > 0 ? 2 : 0,
          oldest_file_mtime:
            oldestStaging !== null
              ? new Date(Date.now() - oldestStaging * 3600_000).toISOString()
              : null,
          oldest_file_age_hours: oldestStaging,
          disk_free_gb: cFreeGb,
          disk_used_gb: cUsedGb,
          disk_total_gb: cTotalGb,
          disk_used_pct: cUsedPct,
        },
        {
          key: 'staging_sabnzbd',
          label: 'SABnzbd Active Queue (Protected)',
          path: `${stagingRoot}/sabnzbd`,
          volume: 'c',
          protected: true,
          exists: true,
          writable: true,
          size_bytes: 4_831_838_208,
          size_gb: 4.5,
          file_count: 2,
          dir_count: 1,
          oldest_file_mtime: new Date(Date.now() - 0.5 * 3600_000).toISOString(),
          oldest_file_age_hours: 0.5,
          disk_free_gb: cFreeGb,
          disk_used_gb: cUsedGb,
          disk_total_gb: cTotalGb,
          disk_used_pct: cUsedPct,
        },
        {
          key: 'staging_rdtclient',
          label: 'RDT-Client Active Queue (Protected)',
          path: `${stagingRoot}/rdtclient`,
          volume: 'c',
          protected: true,
          exists: true,
          writable: true,
          size_bytes: 0,
          size_gb: 0,
          file_count: 0,
          dir_count: 0,
          oldest_file_mtime: null,
          oldest_file_age_hours: null,
          disk_free_gb: cFreeGb,
          disk_used_gb: cUsedGb,
          disk_total_gb: cTotalGb,
          disk_used_pct: cUsedPct,
        },
        {
          key: 'remux_work',
          label: 'Remux Work Scratch',
          path: remuxWorkRoot,
          volume: 'c',
          protected: false,
          exists: true,
          writable: true,
          size_bytes: remuxSize,
          size_gb: Number((remuxSize / 1024 ** 3).toFixed(3)),
          file_count: remuxArts.length,
          dir_count: remuxArts.length > 0 ? 1 : 0,
          oldest_file_mtime:
            oldestRemux !== null
              ? new Date(Date.now() - oldestRemux * 3600_000).toISOString()
              : null,
          oldest_file_age_hours: oldestRemux,
          disk_free_gb: cFreeGb,
          disk_used_gb: cUsedGb,
          disk_total_gb: cTotalGb,
          disk_used_pct: cUsedPct,
        },
        {
          key: 'remux_out',
          label: 'Remux Output Handoff',
          path: remuxOutRoot,
          volume: 'c',
          protected: false,
          exists: true,
          writable: true,
          size_bytes: 0,
          size_gb: 0,
          file_count: 0,
          dir_count: 0,
          oldest_file_mtime: null,
          oldest_file_age_hours: null,
          disk_free_gb: cFreeGb,
          disk_used_gb: cUsedGb,
          disk_total_gb: cTotalGb,
          disk_used_pct: cUsedPct,
        },
      ],
    };
  }

  app.post('/api/video/jobs', (req: Request, res: Response) => {
    const body = (req.body || {}) as Record<string, unknown>;
    const rawIds: number[] = [];
    if (Array.isArray(body.video_file_ids)) {
      for (const v of body.video_file_ids) {
        const num = Number(v);
        if (Number.isInteger(num) && num > 0 && !rawIds.includes(num)) {
          rawIds.push(num);
        }
      }
    }
    if (body.video_file_id !== undefined) {
      const num = Number(body.video_file_id);
      if (Number.isInteger(num) && num > 0 && !rawIds.includes(num)) {
        rawIds.push(num);
      }
    }

    if (rawIds.length === 0) {
      res.status(400).json({detail: 'Provide at least one video_file_id'});
      return;
    }

    const allowTranscode = Boolean(body.allow_video_transcode);
    const hwAccel =
      body.hw_accel === 'nvenc' || body.hw_accel === 'qsv' ? String(body.hw_accel) : 'cpu';
    const keepLossless =
      typeof body.keep_lossless === 'boolean' ? body.keep_lossless : undefined;
    const defaultAudio =
      body.foreign_default_audio === 'original' || body.foreign_default_audio === 'english'
        ? body.foreign_default_audio
        : undefined;

    const alwaysStaging = (process.env.ALWAYS_USE_STAGING || 'true').toLowerCase() !== 'false';
    const stagingRoot = process.env.STAGING_ROOT || '/staging';
    const created: PreviewVideoJob[] = [];
    const skipped: Array<Record<string, unknown>> = [];

    for (const vid of rawIds) {
      const video = pass4Store.getVideo(vid);
      if (!video) {
        res.status(404).json({detail: `Video file id=${vid} not found`});
        return;
      }
      const plan = pass4Store.getPlan(vid, {keepLossless, defaultAudio});
      if (!plan) {
        res.status(404).json({detail: `Video file id=${vid} not found`});
        return;
      }
      if (plan.roku_status === 'REVIEW_REQUIRED' || plan.origin.review_required) {
        res.status(400).json({
          detail: 'Video is locked in REVIEW_REQUIRED; confirm origin language before enqueueing.',
        });
        return;
      }
      if (plan.video_transcode_needed && !allowTranscode) {
        res.status(400).json({
          detail:
            'Video requires transcoding (VIDEO_TRANSCODE_NEEDED); explicit allow_video_transcode=true opt-in is required.',
        });
        return;
      }

      const existing = Array.from(jobs.values()).find(
        (j) => j.video_file_id === vid && (j.status === 'queued' || j.status === 'running'),
      );
      if (existing) {
        skipped.push({
          video_file_id: vid,
          reason: 'already_queued_or_running',
          existing_job_id: existing.id,
        });
        created.push(syncCapabilities(existing));
        continue;
      }

      const id = nextJobId++;
      const nowIso = new Date().toISOString();
      const targetOutput = resolveTargetOutput(video.file_path);
      const outExt = path.extname(targetOutput) || '.mkv';
      const workPath = alwaysStaging
        ? `${stagingRoot.replace(/\/+$/, '')}/work/${id}.roku${outExt}`
        : path.join(path.dirname(targetOutput), `.${path.parse(targetOutput).name}.mm_tmp_${id}${outExt}`);

      const job: PreviewVideoJob = syncCapabilities({
        id,
        video_file_id: vid,
        video_title: video.title,
        library_type: video.library_type,
        origin_lang: video.origin_lang,
        is_foreign_film: video.is_foreign_film,
        job_type: plan.video_transcode_needed ? 'video_transcode' : 'remux_audio',
        status: 'queued',
        stage: 'queued',
        source_path: video.file_path,
        target_output_path: targetOutput,
        staging_temp_path: workPath,
        backup_path: null,
        backup_size_bytes: null,
        backup_deleted_at: null,
        backup_exists: false,
        used_staging: alwaysStaging,
        allow_video_transcode: allowTranscode,
        hw_accel: hwAccel,
        keep_lossless: Boolean(plan.keep_lossless),
        foreign_default_audio: String(plan.foreign_default_audio || 'original'),
        progress_pct: 0,
        fps: null,
        speed: null,
        eta_sec: null,
        eta_seconds: null,
        total_size_bytes: null,
        output_size_bytes: null,
        jellyfin_notified: false,
        arr_notified: false,
        notify_details: {},
        error_message: null,
        ffmpeg_cmd: [
          'ffmpeg',
          '-hide_banner',
          '-y',
          '-nostats',
          '-loglevel',
          'warning',
          '-progress',
          'pipe:1',
          '-i',
          video.file_path,
          '-map',
          '0:v:0',
          '-c:v',
          plan.video_transcode_needed ? 'libx264' : 'copy',
          '-disposition:v:0',
          'default',
          workPath,
        ],
        plan: plan as unknown as Record<string, unknown>,
        created_at: nowIso,
        started_at: null,
        completed_at: null,
        rolled_back_at: null,
        double_verified: false,
        verification_summary: null,
        can_cancel: true,
        can_rollback: false,
        can_delete_backup: false,
      });
      jobs.set(id, job);
      created.push(job);
    }

    res.json({
      enqueued: created.length - skipped.length,
      jobs: created,
      skipped,
    });
  });

  app.get('/api/video/jobs', (req: Request, res: Response) => {
    const statusFilter = String(req.query.status || '').toLowerCase();
    const limit = Math.min(Math.max(Number(req.query.limit || 100), 1), 500);
    const all = Array.from(jobs.values()).map(syncCapabilities);
    const counts: Record<string, number> = {
      queued: 0,
      running: 0,
      paused_low_disk: 0,
      completed: 0,
      failed: 0,
      cancelled: 0,
      rolled_back: 0,
    };
    for (const j of all) {
      counts[j.status] = (counts[j.status] || 0) + 1;
    }
    const filtered =
      statusFilter && statusFilter !== 'all'
        ? all.filter((j) => j.status === statusFilter)
        : all;
    filtered.sort((a, b) => b.id - a.id);
    res.json({items: filtered.slice(0, limit), total: filtered.length, counts});
  });

  app.get('/api/video/jobs/:jobId', (req: Request, res: Response) => {
    const job = jobs.get(Number(req.params.jobId));
    if (!job) {
      res.status(404).json({detail: 'Video job not found'});
      return;
    }
    res.json(syncCapabilities(job));
  });

  app.post('/api/video/jobs/:jobId/cancel', (req: Request, res: Response) => {
    const job = jobs.get(Number(req.params.jobId));
    if (!job) {
      res.status(404).json({detail: 'Video job not found'});
      return;
    }
    if (
      job.status !== 'queued' &&
      job.status !== 'running' &&
      job.status !== 'paused_low_disk'
    ) {
      res.status(400).json({detail: `Cannot cancel job in status '${job.status}'`});
      return;
    }
    job.status = 'cancelled';
    job.stage = 'cancelled';
    job.error_message = 'Cancelled by user; source file untouched.';
    job.completed_at = new Date().toISOString();
    res.json(syncCapabilities(job));
  });

  app.post('/api/video/jobs/:jobId/rollback', (req: Request, res: Response) => {
    const job = jobs.get(Number(req.params.jobId));
    if (!job) {
      res.status(404).json({detail: 'Video job not found'});
      return;
    }
    if (job.status !== 'completed' || !job.backup_exists || !job.backup_path) {
      res.status(400).json({detail: 'No completed job backup available to roll back'});
      return;
    }
    job.status = 'rolled_back';
    job.stage = 'rolled_back';
    job.rolled_back_at = new Date().toISOString();
    job.backup_exists = false;
    job.backup_path = null;
    res.json({
      ok: true,
      job: syncCapabilities(job),
      restored_path: job.source_path || '',
      restored_size_bytes: job.backup_size_bytes || 0,
      notifications: {jellyfin: {skipped: true}, arr: {}},
    });
  });

  app.delete('/api/video/jobs/:jobId/backup', (req: Request, res: Response) => {
    const job = jobs.get(Number(req.params.jobId));
    if (!job) {
      res.status(404).json({detail: 'Video job not found'});
      return;
    }
    if (job.status === 'queued' || job.status === 'running') {
      res.status(400).json({detail: `Cannot delete backup while job is '${job.status}'`});
      return;
    }
    if (!job.backup_path) {
      res.status(400).json({detail: 'Job has no staging backup to delete'});
      return;
    }
    const stagingBackups = path.resolve(process.env.STAGING_ROOT || '/staging', 'backups');
    const candidate = path.resolve(job.backup_path);
    let reclaimed = job.backup_size_bytes || 0;
    if (candidate.startsWith(`${stagingBackups}${path.sep}`) && fs.existsSync(candidate)) {
      try {
        reclaimed = fs.statSync(candidate).size;
        fs.unlinkSync(candidate);
      } catch {
        // Ignore preview sandbox deletion errors
      }
    }
    const deletedAt = new Date().toISOString();
    job.backup_path = null;
    job.backup_exists = false;
    job.backup_deleted_at = deletedAt;
    syncCapabilities(job);
    res.json({ok: true, job_id: job.id, reclaimed_bytes: reclaimed, deleted_at: deletedAt});
  });

  app.get('/api/video/backups/prefs', (_req: Request, res: Response) => {
    res.json({
      auto_wipe_swap_backups: autoWipeSwapBackups,
      auto_wipe_backup_after_swap: autoWipeSwapBackups,
      backups_usage: measurePreviewBackupsUsage(),
    });
  });

  app.put('/api/video/backups/prefs', (req: Request, res: Response) => {
    const body = (req.body || {}) as Record<string, unknown>;
    if ('auto_wipe_swap_backups' in body) {
      autoWipeSwapBackups = Boolean(body.auto_wipe_swap_backups);
    } else if ('auto_wipe_backup_after_swap' in body) {
      autoWipeSwapBackups = Boolean(body.auto_wipe_backup_after_swap);
    }
    res.json({
      auto_wipe_swap_backups: autoWipeSwapBackups,
      auto_wipe_backup_after_swap: autoWipeSwapBackups,
      backups_usage: measurePreviewBackupsUsage(),
    });
  });

  app.get('/api/video/backups/usage', (_req: Request, res: Response) => {
    res.json(measurePreviewBackupsUsage());
  });

  app.delete('/api/video/backups/purge', (req: Request, res: Response) => {
    const includeRemuxWork =
      String(req.query.include_remux_work || '').toLowerCase() === 'true' ||
      String(req.query.include_remux_work || '') === '1';
    let deletedFiles = 0;
    let deletedDirs = 0;
    let freedBytes = 0;
    const deletedAt = new Date().toISOString();

    for (const job of jobs.values()) {
      if (job.status === 'completed' && job.backup_exists) {
        freedBytes += job.backup_size_bytes || 0;
        job.backup_exists = false;
        job.backup_path = null;
        job.backup_deleted_at = deletedAt;
        syncCapabilities(job);
        deletedFiles += 1;
      }
    }

    const remaining: PreviewStagingArtifact[] = [];
    for (const art of previewArtifacts) {
      if (art.scope === 'staging' || (includeRemuxWork && art.scope === 'remux_work')) {
        deletedFiles += 1;
        deletedDirs += 1;
        freedBytes += art.size_bytes;
      } else {
        remaining.push(art);
      }
    }
    previewArtifacts = remaining;

    res.json({
      ok: true,
      deleted_files: deletedFiles,
      deleted_dirs: deletedDirs,
      freed_bytes: freedBytes,
      skipped_active: [],
      errors: [],
      include_remux_work: includeRemuxWork,
      preserved_dirs: [`${stagingRoot}/sabnzbd`, `${stagingRoot}/rdtclient`],
      purged_count: deletedFiles,
      reclaimed_bytes: freedBytes,
      failed: 0,
      backups_usage: measurePreviewBackupsUsage(),
    });
  });

  app.get('/api/staging/status', (_req: Request, res: Response) => {
    res.json(buildPreviewStagingStatus());
  });

  app.post('/api/staging/cleanup', (req: Request, res: Response) => {
    const dryRunParam = String(req.query.dry_run ?? 'true').toLowerCase();
    const dryRun = dryRunParam !== 'false' && dryRunParam !== '0';
    const rawHours = Number(req.query.orphan_hours);
    const cutoffHours =
      Number.isFinite(rawHours) && rawHours >= 0 ? rawHours : defaultOrphanHours;
    const includeRemuxParam = String(req.query.include_remux_work ?? 'true').toLowerCase();
    const includeRemuxWork = includeRemuxParam !== 'false' && includeRemuxParam !== '0';

    const matched: PreviewStagingArtifact[] = [];
    const remaining: PreviewStagingArtifact[] = [];
    for (const art of previewArtifacts) {
      const inScope =
        art.scope === 'staging' || (includeRemuxWork && art.scope === 'remux_work');
      if (inScope && art.age_hours >= cutoffHours) {
        matched.push(art);
      } else {
        remaining.push(art);
      }
    }

    const reclaimableBytes = matched.reduce((s, a) => s + a.size_bytes, 0);
    if (!dryRun) {
      previewArtifacts = remaining;
    }

    res.json({
      ok: true,
      dry_run: dryRun,
      cutoff_hours: cutoffHours,
      include_remux_work: includeRemuxWork,
      candidate_files: matched.length,
      reclaimable_bytes: reclaimableBytes,
      deleted_files: dryRun ? 0 : matched.length,
      deleted_dirs: dryRun ? 0 : matched.length,
      freed_bytes: dryRun ? 0 : reclaimableBytes,
      skipped_active: [],
      errors: [],
      candidates: matched.map((a) => ({
        path: a.path,
        size_bytes: a.size_bytes,
        age_hours: a.age_hours,
      })),
      preserved_dirs: [`${stagingRoot}/sabnzbd`, `${stagingRoot}/rdtclient`],
    });
  });
}
