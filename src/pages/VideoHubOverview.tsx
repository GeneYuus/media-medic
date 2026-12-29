import {
  AlertTriangle,
  Check,
  Copy,
  Film,
  Globe,
  Play,
  RefreshCw,
  ScanSearch,
  Shield,
  SlidersHorizontal,
  Webhook,
  X,
} from 'lucide-react';
import {useCallback, useEffect, useMemo, useState} from 'react';
import {ArenaCheckbox, BulkActionBar} from '../components/BulkActionBar';
import {
  ArenaBadge,
  ArenaDisclosure,
  ArenaSegmentedControl,
  ArenaSwitch,
} from '../components/ArenaControls';
import {MediaDropzone, type ActiveUploadProgress} from '../components/MediaDropzone';
import {useActivity} from '../context/ActivityContext';
import {useMultiSelect} from '../hooks/useMultiSelect';
import {
  confirmVideoOrigin,
  enqueueVideoJobs,
  fetchArrEvents,
  fetchVideoLibrary,
  patchRuntimeSettings,
  reprobeVideoFiles,
  scanVideoLibraries,
  syncArrLibraries,
  type ArrWebhookEventRecord,
  type RuntimeSettingsRecord,
  type SystemInfoResponse,
  type VideoFileRecord,
} from '../lib/api';
import {cn} from '../lib/utils';

type VideoFilterId =
  | 'ALL'
  | 'REMUX_AUDIO_ONLY'
  | 'FOREIGN'
  | 'REVIEW_REQUIRED'
  | 'CORRUPT_FILE'
  | 'VIDEO_TRANSCODE_NEEDED'
  | 'DIRECT_PLAY_READY';

const ORIGIN_LANG_OPTIONS: Array<{code: string; label: string}> = [
  {code: 'eng', label: 'English (eng)'},
  {code: 'jpn', label: 'Japanese (jpn)'},
  {code: 'kor', label: 'Korean (kor)'},
  {code: 'fra', label: 'French (fra)'},
  {code: 'spa', label: 'Spanish (spa)'},
  {code: 'deu', label: 'German (deu)'},
  {code: 'ita', label: 'Italian (ita)'},
  {code: 'zho', label: 'Chinese (zho)'},
  {code: 'hin', label: 'Hindi (hin)'},
  {code: 'rus', label: 'Russian (rus)'},
  {code: 'por', label: 'Portuguese (por)'},
  {code: 'swe', label: 'Swedish (swe)'},
];

export interface VideoHubOverviewProps {
  systemInfo: SystemInfoResponse | null;
  runtimeSettings: RuntimeSettingsRecord | null;
  searchQuery: string;
  uploading: boolean;
  uploadProgress: ActiveUploadProgress | null;
  refreshToken: number;
  onFilesSelected: (files: File[]) => void;
  onOpenPlanner: (video: VideoFileRecord) => void;
  onRuntimeSettingsUpdated: (next: RuntimeSettingsRecord) => void;
  onJobsChanged: () => void;
  onRefreshSystemInfo: () => void;
  onNotify: (message: string, tone?: 'success' | 'danger' | 'info') => void;
}

function formatBytes(bytes: number): string {
  if (!bytes || bytes <= 0) return '—';
  if (bytes >= 1024 ** 3) return `${(bytes / 1024 ** 3).toFixed(2)} GB`;
  return `${(bytes / 1024 ** 2).toFixed(0)} MB`;
}

function getResolutionHdr(video: VideoFileRecord): string {
  const vStream = video.streams.find((s) => s.codec_type === 'video');
  if (!vStream) return (video.video_codec || video.container || 'Video').toUpperCase();
  const res =
    vStream.height && vStream.height >= 2100
      ? '4K'
      : vStream.height && vStream.height >= 1000
        ? '1080p'
        : vStream.height && vStream.height >= 700
          ? '720p'
          : vStream.height
            ? `${vStream.height}p`
            : '';
  const hdr =
    vStream.color_transfer === 'smpte2084'
      ? 'HDR10'
      : vStream.color_transfer === 'arib-std-b67'
        ? 'HLG'
        : '';
  return [res, hdr, vStream.codec_name.toUpperCase()].filter(Boolean).join(' · ');
}

function getAudioSummary(video: VideoFileRecord): {before: string; after: string} {
  const audioStreams = video.streams.filter((s) => s.codec_type === 'audio');
  const before =
    audioStreams.length > 0
      ? audioStreams
          .slice(0, 2)
          .map((a) => `${a.codec_name.toUpperCase()}${a.channels ? ` ${a.channels}ch` : ''}`)
          .join(' + ')
      : 'No audio';
  if (video.roku_status === 'CORRUPT_FILE') {
    return {before, after: 'Blocked (Corrupt)'};
  }
  if (video.roku_status === 'DIRECT_PLAY_READY') {
    return {before, after: 'Direct Play'};
  }
  if (video.is_foreign_film) {
    return {before, after: `${video.origin_lang.toUpperCase()} Protected + AC3/AAC`};
  }
  return {before, after: 'AC3 5.1 + AAC 2.0'};
}

function rokuStatusMeta(status: VideoFileRecord['roku_status']): {
  label: string;
  tone: 'success' | 'warning' | 'danger' | 'neutral';
} {
  if (status === 'DIRECT_PLAY_READY') return {label: 'Direct Play Ready', tone: 'success'};
  if (status === 'REMUX_AUDIO_ONLY') return {label: 'Needs Remux', tone: 'warning'};
  if (status === 'REVIEW_REQUIRED') return {label: 'Review Required', tone: 'warning'};
  if (status === 'CORRUPT_FILE') return {label: 'Corrupt File', tone: 'danger'};
  return {label: 'Video Transcode', tone: 'danger'};
}

function getCorruptTooltip(video: VideoFileRecord): string | undefined {
  if (video.roku_status !== 'CORRUPT_FILE') return undefined;
  const offset = video.corrupt_zero_offset;
  if (typeof offset === 'number' && Number.isFinite(offset) && offset >= 0) {
    const humanOffset =
      offset >= 1024 ** 3
        ? `${(offset / 1024 ** 3).toFixed(2)} GB`
        : offset >= 1024 ** 2
          ? `${(offset / 1024 ** 2).toFixed(1)} MB`
          : `${offset.toLocaleString()} B`;
    return `Zero-fill corruption detected at offset ${humanOffset} (${offset.toLocaleString()} bytes). Remux queueing is disabled.`;
  }
  const finding = video.findings.find((f) => f.code === 'CORRUPT_FILE');
  return (
    finding?.summary ||
    'Zero-fill or truncation corruption detected. Remux queueing is disabled.'
  );
}

export function VideoHubOverview({
  systemInfo,
  runtimeSettings,
  searchQuery,
  uploading,
  uploadProgress,
  refreshToken,
  onFilesSelected,
  onOpenPlanner,
  onRuntimeSettingsUpdated,
  onJobsChanged,
  onRefreshSystemInfo,
  onNotify,
}: VideoHubOverviewProps) {
  const {startActivity, updateActivity, completeActivity, failActivity, pushNotice} = useActivity();

  const [videos, setVideos] = useState<VideoFileRecord[]>([]);
  const [counts, setCounts] = useState<{
    by_status: Record<string, number>;
    foreign_total: number;
  }>({by_status: {}, foreign_total: 0});
  const [events, setEvents] = useState<ArrWebhookEventRecord[]>([]);
  const [filter, setFilter] = useState<VideoFilterId>('ALL');
  const [loading, setLoading] = useState(true);
  const [activeRemuxCount, setActiveRemuxCount] = useState(0);
  const [activeJobMap, setActiveJobMap] = useState(
    () => new Map<number, {status: string; stage: string}>(),
  );
  const [scanning, setScanning] = useState(false);
  const [syncingArr, setSyncingArr] = useState(false);
  const [bulkBusy, setBulkBusy] = useState(false);
  const [originPickerOpen, setOriginPickerOpen] = useState(false);
  const [originLang, setOriginLang] = useState('jpn');
  const [copiedKey, setCopiedKey] = useState<string | null>(null);

  const loadData = useCallback(async () => {
    setLoading(true);
    try {
      const [libRes, evRes, jobsJson] = await Promise.all([
        fetchVideoLibrary({
          status: filter !== 'ALL' && filter !== 'FOREIGN' ? filter : undefined,
          foreign: filter === 'FOREIGN' ? true : undefined,
          q: searchQuery.startsWith('/') ? '' : searchQuery,
        }),
        fetchArrEvents(20).catch(() => ({items: [], total: 0})),
        fetch('/api/video/jobs', {cache: 'no-store'})
          .then((r) => (r.ok ? r.json() : {items: []}))
          .catch(() => ({items: []})),
      ]);
      const nextJobMap = new Map<number, {status: string; stage: string}>();
      for (const j of (
        jobsJson as {items?: Array<{status?: string; stage?: string; video_file_id?: number | null}>}
      ).items || []) {
        if (j.status !== 'running' && j.status !== 'queued') continue;
        const vid = j.video_file_id == null ? NaN : Number(j.video_file_id);
        if (!Number.isInteger(vid) || vid <= 0) continue;
        const prev = nextJobMap.get(vid);
        if (!prev || j.status === 'running') {
          nextJobMap.set(vid, {status: j.status, stage: (j.stage || 'remuxing').toLowerCase()});
        }
      }
      setActiveJobMap(nextJobMap);
      const nextVideos =
        filter === 'REMUX_AUDIO_ONLY'
          ? libRes.items.filter((v) => !nextJobMap.has(v.id))
          : libRes.items;
      setVideos(nextVideos);
      if (filter === 'REMUX_AUDIO_ONLY' && !searchQuery.trim()) {
        setActiveRemuxCount(libRes.items.length - nextVideos.length);
      } else if (nextJobMap.size === 0) {
        setActiveRemuxCount(0);
      } else if (filter === 'ALL' && !searchQuery.trim()) {
        setActiveRemuxCount(
          libRes.items.filter((v) => v.roku_status === 'REMUX_AUDIO_ONLY' && nextJobMap.has(v.id))
            .length,
        );
      }
      setCounts({
        by_status: libRes.counts.by_status,
        foreign_total: libRes.counts.foreign_total,
      });
      setEvents(evRes.items);
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Unable to load video catalog', 'danger');
    } finally {
      setLoading(false);
    }
  }, [filter, searchQuery, onNotify]);

  useEffect(() => {
    void loadData();
  }, [loadData, refreshToken]);

  useEffect(() => {
    const onChanged = () => void loadData();
    window.addEventListener('mm:video-jobs-changed', onChanged);
    return () => window.removeEventListener('mm:video-jobs-changed', onChanged);
  }, [loadData]);

  // Exclude active queued/running jobs and CORRUPT_FILE rows from selection
  const selectableVideos = useMemo(
    () =>
      videos.filter(
        (v) => !activeJobMap.has(v.id) && v.roku_status !== 'CORRUPT_FILE',
      ),
    [videos, activeJobMap],
  );
  const selectableIdList = useMemo(
    () => selectableVideos.map((v) => String(v.id)),
    [selectableVideos],
  );
  const remuxableVideos = useMemo(
    () => selectableVideos.filter((v) => v.roku_status === 'REMUX_AUDIO_ONLY'),
    [selectableVideos],
  );
  const remuxableIdList = useMemo(
    () => remuxableVideos.map((v) => String(v.id)),
    [remuxableVideos],
  );
  const selection = useMultiSelect(selectableIdList);

  // Header Select All targets all remuxable rows in the current view (falls back to all selectable rows on non-remux tabs)
  const headerTargetIds = remuxableIdList.length > 0 ? remuxableIdList : selectableIdList;
  const headerTargetSelectedCount = useMemo(
    () => headerTargetIds.filter((id) => selection.isSelected(id)).length,
    [headerTargetIds, selection],
  );
  const headerAllSelected =
    headerTargetIds.length > 0 && headerTargetSelectedCount === headerTargetIds.length;
  const headerIndeterminate =
    !headerAllSelected && (headerTargetSelectedCount > 0 || selection.count > 0);

  const handleToggleHeaderSelectAll = useCallback(() => {
    if (headerAllSelected) {
      selection.clear();
    } else {
      selection.selectIds(headerTargetIds);
    }
  }, [headerAllSelected, headerTargetIds, selection]);

  useEffect(() => {
    selection.clear();
    setOriginPickerOpen(false);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [filter]);

  useEffect(() => {
    if (selection.count === 0) setOriginPickerOpen(false);
  }, [selection.count]);

  const selectedVideos = useMemo(
    () => selectableVideos.filter((v) => selection.isSelected(String(v.id))),
    [selectableVideos, selection],
  );

  const selectedRemuxable = useMemo(
    () => selectedVideos.filter((v) => v.roku_status === 'REMUX_AUDIO_ONLY'),
    [selectedVideos],
  );

  const selectedReviewRequired = useMemo(
    () => selectedVideos.filter((v) => v.roku_status === 'REVIEW_REQUIRED'),
    [selectedVideos],
  );


  const selectedTranscodeable = useMemo(
    () => selectedVideos.filter((v) => v.roku_status === 'VIDEO_TRANSCODE_NEEDED'),
    [selectedVideos],
  );

  const handleBulkQueueTranscode = async () => {
    const ids = selectedTranscodeable.map((v) => v.id);
    if (ids.length === 0 || bulkBusy) return;
    setBulkBusy(true);
    const actId = startActivity({
      kind: 'bulk_op',
      label: `Queue Transcode (${ids.length})`,
      stage: 'Queueing',
      percent: null,
    });
    try {
      const res = await enqueueVideoJobs({
        video_file_ids: ids,
        allow_video_transcode: true,
      });
      completeActivity(actId, `Queued ${res.enqueued} transcode job(s)`, 'Queued');
      selection.clear();
      await loadData();
      onJobsChanged();
    } catch (err) {
      failActivity(actId, err instanceof Error ? err.message : 'Failed to queue transcode jobs');
    } finally {
      setBulkBusy(false);
    }
  };

  const handleScan = async () => {
    setScanning(true);
    const actId = startActivity({
      kind: 'scan',
      label: 'Movies & TV Scan',
      stage: 'Scanning',
      percent: null,
    });
    try {
      const res = await scanVideoLibraries('all', false);
      completeActivity(
        actId,
        `${res.total_scanned} scanned · ${res.foreign_count} foreign protected`,
      );
      await loadData();
      onRefreshSystemInfo();
    } catch (err) {
      failActivity(actId, err instanceof Error ? err.message : 'Video scan failed');
    } finally {
      setScanning(false);
    }
  };

  const handleSyncArr = async () => {
    setSyncingArr(true);
    const actId = startActivity({
      kind: 'arr_sync',
      label: 'Radarr & Sonarr Sync',
      stage: 'Syncing',
      percent: null,
    });
    try {
      const res = await syncArrLibraries();
      const total =
        res.radarr.synced_movies + res.sonarr.synced_episodes + res.sonarr.synced_series;
      completeActivity(actId, `${total} records linked`);
      await loadData();
      onRefreshSystemInfo();
    } catch (err) {
      failActivity(actId, err instanceof Error ? err.message : 'Arr sync failed');
    } finally {
      setSyncingArr(false);
    }
  };

  const handleBulkQueueRemux = async () => {
    if (selectedVideos.length === 0 || bulkBusy) return;
    const remuxIds = selectedRemuxable.map((v) => v.id);
    const skippedCount = selectedVideos.length - remuxIds.length;

    if (remuxIds.length === 0) {
      if (selectedTranscodeable.length > 0) {
        await handleBulkQueueTranscode();
        return;
      }
      pushNotice(
        `Skipped ${skippedCount} item(s) — confirm origin or choose Needs Remux items first`,
        'info',
      );
      return;
    }

    setBulkBusy(true);
    const actId = startActivity({
      kind: 'bulk_op',
      label: `Queue Remux (${remuxIds.length})`,
      stage: 'Queueing',
      percent: null,
    });
    try {
      const res = await enqueueVideoJobs({video_file_ids: remuxIds});
      const skipNote = skippedCount > 0 ? ` (${skippedCount} non-remuxable skipped)` : '';
      completeActivity(actId, `Queued ${res.enqueued} remux job(s)${skipNote}`, 'Queued');
      selection.clear();
      await loadData();
      onJobsChanged();
    } catch (err) {
      failActivity(actId, err instanceof Error ? err.message : 'Failed to queue selected videos');
    } finally {
      setBulkBusy(false);
    }
  };

  const handleBulkConfirmOrigin = async () => {
    const targets = selectedReviewRequired.length > 0 ? selectedReviewRequired : selectedVideos;
    if (targets.length === 0 || bulkBusy) return;
    setBulkBusy(true);
    const actId = startActivity({
      kind: 'bulk_op',
      label: `Confirm Origin (${targets.length})`,
      stage: originLang.toUpperCase(),
      percent: 0,
      detail: `0 / ${targets.length} updated`,
    });
    let ok = 0;
    let failed = 0;
    for (let i = 0; i < targets.length; i += 1) {
      const v = targets[i];
      try {
        await confirmVideoOrigin(v.id, {origin_lang: originLang});
        ok += 1;
      } catch {
        failed += 1;
      }
      updateActivity(actId, {
        percent: Math.round(((i + 1) / targets.length) * 100),
        detail: `${i + 1} / ${targets.length} · ${v.title}`,
      });
    }

    if (failed > 0 && ok === 0) {
      failActivity(actId, `Failed to confirm origin for ${failed} item(s)`);
    } else {
      completeActivity(
        actId,
        `${ok} set to ${originLang.toUpperCase()}${failed > 0 ? ` (${failed} failed)` : ''}`,
      );
    }
    setOriginPickerOpen(false);
    selection.clear();
    await loadData();
    onJobsChanged();
    setBulkBusy(false);
  };

  const handleBulkReinspect = async () => {
    if (selectedVideos.length === 0 || bulkBusy) return;
    const ids = selectedVideos.map((v) => v.id);
    setBulkBusy(true);
    const actId = startActivity({
      kind: 'bulk_op',
      label: `Re-Inspect (${ids.length})`,
      stage: 'ffprobe',
      percent: null,
      detail: `Refreshing ${ids.length} video file(s)`,
    });
    try {
      const res = await reprobeVideoFiles(ids);
      completeActivity(
        actId,
        `${res.reprobed} re-probed${res.failed > 0 ? ` · ${res.failed} failed` : ''}`,
      );
      selection.clear();
      await loadData();
      onJobsChanged();
    } catch (err) {
      failActivity(actId, err instanceof Error ? err.message : 'Bulk re-inspect failed');
    } finally {
      setBulkBusy(false);
    }
  };

  const handleCopyWebhook = async (key: string, url: string) => {
    try {
      await navigator.clipboard.writeText(url);
      setCopiedKey(key);
      window.setTimeout(() => setCopiedKey(null), 1600);
    } catch {
      onNotify('Copy failed; select URL manually', 'info');
    }
  };

  const handleToggleAutoRemux = async (next: boolean) => {
    try {
      const updated = await patchRuntimeSettings({arr_auto_remux_on_import: next});
      onRuntimeSettingsUpdated(updated);
      onNotify(
        next ? 'Auto-Remux Audio on Import enabled' : 'Auto-Remux Audio on Import paused',
        'info',
      );
    } catch (err) {
      onNotify(err instanceof Error ? err.message : 'Failed to update setting', 'danger');
    }
  };

  const totalVideos = useMemo(
    () => Object.values(counts.by_status).reduce((acc, n) => acc + n, 0),
    [counts.by_status],
  );

  const filterOptions: Array<{id: VideoFilterId; label: string; count?: number}> = [
    {id: 'ALL', label: 'All', count: totalVideos},
    {
      id: 'REMUX_AUDIO_ONLY',
      label: 'Needs Remux',
      count: Math.max(0, (counts.by_status.REMUX_AUDIO_ONLY || 0) - activeRemuxCount),
    },
    {id: 'FOREIGN', label: 'Foreign Protected', count: counts.foreign_total || 0},
    {id: 'REVIEW_REQUIRED', label: 'Review Required', count: counts.by_status.REVIEW_REQUIRED || 0},
    {
      id: 'CORRUPT_FILE',
      label: 'Corrupt Files',
      count: counts.by_status.CORRUPT_FILE || 0,
    },
    {
      id: 'VIDEO_TRANSCODE_NEEDED',
      label: 'Video Transcode',
      count: counts.by_status.VIDEO_TRANSCODE_NEEDED || 0,
    },
    {
      id: 'DIRECT_PLAY_READY',
      label: 'Direct Play Ready',
      count: counts.by_status.DIRECT_PLAY_READY || 0,
    },
  ];

  const radarrWebhook = 'http://media-medic:3090/api/webhooks/radarr';
  const sonarrWebhook = 'http://media-medic:3090/api/webhooks/sonarr';
  const originActionCount =
    selectedReviewRequired.length > 0 ? selectedReviewRequired.length : selectedVideos.length;

  return (
    <section aria-label="Movies and TV workspace" className="space-y-5">
      {/* Header & CommandBar */}
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-[22px] font-semibold tracking-tight text-foreground">
            Movies &amp; TV
          </h1>
          <p className="text-[13px] text-muted-foreground mt-0.5">
            Roku Direct Play inspector, Foreign-Film shield, interactive stream planner, and Radarr/Sonarr feed.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            disabled={scanning}
            onClick={() => void handleScan()}
            className="arena-btn-secondary h-[34px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-50"
          >
            <ScanSearch className={cn('h-3.5 w-3.5', scanning && 'animate-spin')} aria-hidden="true" />
            <span>{scanning ? 'Scanning…' : 'Scan Movies & TV'}</span>
          </button>

          <button
            type="button"
            disabled={syncingArr}
            onClick={() => void handleSyncArr()}
            className="arena-btn-secondary h-[34px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-50"
          >
            <RefreshCw className={cn('h-3.5 w-3.5', syncingArr && 'animate-spin')} aria-hidden="true" />
            <span>{syncingArr ? 'Syncing…' : 'Sync Arr'}</span>
          </button>
        </div>
      </div>

      {/* Compact Dropzone */}
      <MediaDropzone
        variant="compact"
        uploading={uploading}
        progress={uploadProgress}
        onFilesSelected={onFilesSelected}
      />

      {/* Segmented Status Filters */}
      <div className="overflow-x-auto pb-1">
        <ArenaSegmentedControl
          options={filterOptions}
          value={filter}
          onChange={setFilter}
          ariaLabel="Filter videos by Roku compatibility"
        />
      </div>

      {/* Video Inspector Table */}
      <div className="arena-card overflow-hidden">
        {loading ? (
          <div className="p-6 text-[13px] text-muted-foreground">Loading video inspector…</div>
        ) : videos.length === 0 ? (
          <div className="px-6 py-10 text-center space-y-3">
            <Film className="h-8 w-8 text-muted-foreground mx-auto" aria-hidden="true" />
            <div className="space-y-1">
              <p className="text-[14px] font-medium text-foreground">
                No inspected videos match this filter
              </p>
              <p className="text-[12px] text-muted-foreground">
                Drop an MKV/MP4 file above or run a Movies &amp; TV library scan.
              </p>
            </div>
            <button
              type="button"
              onClick={() => void handleScan()}
              className="arena-btn-primary h-[34px] px-4 text-[12px] cursor-pointer"
            >
              Scan Movies &amp; TV
            </button>
          </div>
        ) : (
          <>
            {/* Compact Inline Command Bar */}
            <div className="px-4 py-2.5 border-b border-border flex flex-wrap items-center justify-between gap-2.5 bg-[var(--arena-bg)]">
              <div className="flex items-center gap-2 text-[12px] text-muted-foreground arena-tabular">
                <span>
                  {videos.length} video{videos.length === 1 ? '' : 's'}
                </span>
                {remuxableVideos.length > 0 && (
                  <>
                    <span aria-hidden="true">·</span>
                    <span>{remuxableVideos.length} remuxable</span>
                  </>
                )}
                {selection.count > 0 && (
                  <>
                    <span aria-hidden="true">·</span>
                    <span className="font-medium text-foreground">
                      {selection.count} selected
                    </span>
                  </>
                )}
              </div>

              <div className="flex flex-wrap items-center gap-2">
                <button
                  type="button"
                  disabled={headerTargetIds.length === 0 || bulkBusy}
                  onClick={handleToggleHeaderSelectAll}
                  className="arena-btn-secondary h-[30px] px-2.5 text-[12px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-40"
                >
                  {headerAllSelected ? (
                    <>
                      <X className="h-3.5 w-3.5" aria-hidden="true" />
                      <span>Clear Selection</span>
                    </>
                  ) : (
                    <span className="arena-tabular">
                      Select All ({headerTargetIds.length})
                    </span>
                  )}
                </button>

                {selection.count > 0 && !headerAllSelected && (
                  <button
                    type="button"
                    disabled={bulkBusy}
                    onClick={selection.clear}
                    className="arena-btn-secondary h-[30px] px-2.5 text-[12px] font-medium inline-flex items-center gap-1 whitespace-nowrap cursor-pointer disabled:opacity-40"
                  >
                    <X className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>Clear Selection</span>
                  </button>
                )}

                {filter === 'VIDEO_TRANSCODE_NEEDED' ? (
<button
                  type="button"
                  disabled={selectedTranscodeable.length === 0 || bulkBusy}
                  onClick={() => void handleBulkQueueTranscode()}
                  className="arena-btn-primary h-[30px] px-3 text-[12px] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-40"
                >
                  <Play className="h-3 w-3" aria-hidden="true" />
                  <span className="arena-tabular">
                    Queue Transcode ({selectedTranscodeable.length})
                  </span>
                </button>
) : (
<button
                  type="button"
                  disabled={selectedRemuxable.length === 0 || bulkBusy}
                  onClick={() => void handleBulkQueueRemux()}
                  className="arena-btn-primary h-[30px] px-3 text-[12px] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-40"
                >
                  <Play className="h-3 w-3" aria-hidden="true" />
                  <span className="arena-tabular">
                    Queue Selected ({selectedRemuxable.length})
                  </span>
                </button>
)}
                {selectedReviewRequired.length > 0 ? (
                  <button
                    type="button"
                    disabled={bulkBusy}
                    onClick={() => setOriginPickerOpen(true)}
                    className="arena-btn-secondary h-[30px] px-3 text-[12px] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-40"
                  >
                    <Globe className="h-3 w-3" aria-hidden="true" />
                    <span className="arena-tabular">
                      Confirm Origin ({selectedReviewRequired.length})
                    </span>
                  </button>
                ) : null}
                {filter !== 'VIDEO_TRANSCODE_NEEDED' && selectedTranscodeable.length > 0 ? (
                  <button
                    type="button"
                    disabled={bulkBusy}
                    onClick={() => void handleBulkQueueTranscode()}
                    className="arena-btn-secondary h-[30px] px-3 text-[12px] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-40"
                  >
                    <Play className="h-3 w-3" aria-hidden="true" />
                    <span className="arena-tabular">
                      Queue Transcode ({selectedTranscodeable.length})
                    </span>
                  </button>
                ) : null}
              </div>
            </div>

            <div className="overflow-x-auto">
              <table className="w-full text-left border-collapse text-[13px]">
                <thead>
                  <tr className="border-b border-border text-[12px] text-muted-foreground">
                    <th className="py-2.5 pl-4 pr-2 w-10">
                      <ArenaCheckbox
                        checked={headerAllSelected}
                        indeterminate={headerIndeterminate}
                        disabled={headerTargetIds.length === 0}
                        ariaLabel={
                          headerAllSelected
                            ? 'Clear video selection'
                            : remuxableIdList.length > 0
                              ? `Select all ${remuxableIdList.length} remuxable videos in view`
                              : `Select all ${selectableIdList.length} visible videos`
                        }
                        title={
                          headerAllSelected
                            ? 'Clear selection'
                            : remuxableIdList.length > 0
                              ? `Select all ${remuxableIdList.length} remuxable videos (Shift+Click rows for range)`
                              : 'Select all visible videos'
                        }
                        onToggle={handleToggleHeaderSelectAll}
                      />
                    </th>
                    <th className="py-2.5 px-3 font-medium">Title · Size · Resolution</th>
                    <th className="py-2.5 px-3 font-medium">Roku Status</th>
                    <th className="py-2.5 px-3 font-medium">Origin / Shield</th>
                    <th className="py-2.5 px-3 font-medium">Audio Plan</th>
                    <th className="py-2.5 pl-3 pr-4 text-right font-medium">Action</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-border">
                  {videos.map((video) => {
                    const idStr = String(video.id);
                    const selected = selection.isSelected(idStr);
                    const activeJob = activeJobMap.get(video.id);
                    const isCorrupt = video.roku_status === 'CORRUPT_FILE';
                    const corruptTooltip = getCorruptTooltip(video);
                    const st = activeJob
                      ? activeJob.status === 'running'
                        ? {
                            label: activeJob.stage === 'swapping' ? 'Swapping' : 'Remuxing',
                            tone: 'neutral' as const,
                          }
                        : {label: 'Queued', tone: 'warning' as const}
                      : rokuStatusMeta(video.roku_status);
                    const audio = getAudioSummary(video);
                    const selectable = !activeJob && !isCorrupt;
                    return (
                      <tr
                        key={video.id}
                        className={cn(
                          'hover:bg-[var(--arena-surface-hover)] arena-transition',
                          selected && 'bg-[var(--arena-surface-subtle)]',
                          isCorrupt && 'bg-[var(--arena-red-1)]/60',
                        )}
                      >
                        <td className="py-3 pl-4 pr-2 align-middle">
                          <ArenaCheckbox
                            checked={selected}
                            disabled={!selectable}
                            title={
                              isCorrupt
                                ? corruptTooltip
                                : activeJob
                                  ? 'Already queued or remuxing'
                                  : 'Click to select · Shift+Click for range'
                            }
                            ariaLabel={`Select ${video.title}`}
                            onToggle={(shiftKey) => selection.toggle(idStr, shiftKey)}
                          />
                        </td>

                        <td className="py-3 px-3 min-w-[220px]">
                          <div className="font-medium text-foreground">
                            {video.title}
                            {video.year ? (
                              <span className="text-muted-foreground font-normal ml-1.5 arena-tabular">
                                ({video.year})
                              </span>
                            ) : null}
                          </div>
                          <div className="text-[11px] text-muted-foreground arena-tabular mt-0.5">
                            {formatBytes(video.size_bytes)} · {getResolutionHdr(video)}
                            {video.source === 'intake' ? ' · Intake' : ''}
                          </div>
                        </td>

                        <td className="py-3 px-3 whitespace-nowrap">
                          <ArenaBadge tone={st.tone} title={corruptTooltip}>
                            {isCorrupt && !activeJob && (
                              <AlertTriangle className="h-3 w-3" aria-hidden="true" />
                            )}
                            <span>{st.label}</span>
                          </ArenaBadge>
                        </td>

                        <td className="py-3 px-3 whitespace-nowrap">
                          {video.is_foreign_film ? (
                            <ArenaBadge tone="info">
                              <Shield className="h-3 w-3" aria-hidden="true" />
                              <span>
                                {video.origin_lang_name} ({video.origin_source})
                              </span>
                            </ArenaBadge>
                          ) : (
                            <span className="text-[12px] text-muted-foreground">
                              {video.origin_lang_name} · {video.origin_source}
                            </span>
                          )}
                        </td>

                        <td className="py-3 px-3 text-[12px] whitespace-nowrap">
                          <span className="text-muted-foreground">{audio.before}</span>
                          <span className="mx-1.5 text-muted-foreground" aria-hidden="true">
                            -&gt;
                          </span>
                          <span
                            className={cn(
                              'font-medium',
                              isCorrupt ? 'text-[var(--arena-red-3)]' : 'text-foreground',
                            )}
                          >
                            {audio.after}
                          </span>
                        </td>

                        <td className="py-3 pl-3 pr-4 text-right whitespace-nowrap">
                          <button
                            type="button"
                            disabled={isCorrupt}
                            title={isCorrupt ? corruptTooltip : undefined}
                            onClick={() => onOpenPlanner(video)}
                            className="arena-btn-secondary h-[30px] px-3 text-[12px] font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 disabled:cursor-not-allowed"
                          >
                            <SlidersHorizontal className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>{isCorrupt ? 'Corrupt' : 'Plan / Remux'}</span>
                          </button>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </>
        )}
      </div>

      {/* Collapsible Radarr & Sonarr Integration Disclosure */}
      <ArenaDisclosure
        title="Radarr & Sonarr Webhooks and Imports"
        subtitle="Webhook endpoints, connection tests, auto-remux policy, and recent import events"
        icon={Webhook}
        badge={
          <ArenaBadge
            tone={
              systemInfo?.integrations.radarr.status === 'connected' ||
              systemInfo?.integrations.sonarr.status === 'connected'
                ? 'success'
                : 'neutral'
            }
          >
            {events.length} recent
          </ArenaBadge>
        }
      >
        <div className="space-y-4">
          <div className="grid grid-cols-1 lg:grid-cols-2 gap-3">
            {[
              {key: 'radarr', label: 'Radarr Webhook URL', url: radarrWebhook},
              {key: 'sonarr', label: 'Sonarr Webhook URL', url: sonarrWebhook},
            ].map((hook) => (
              <div key={hook.key} className="arena-card p-3 space-y-1.5">
                <div className="text-[12px] font-medium text-foreground">{hook.label}</div>
                <div className="flex items-center gap-2">
                  <code className="arena-input flex-1 px-2.5 py-1.5 text-[11px] font-mono truncate">
                    {hook.url}
                  </code>
                  <button
                    type="button"
                    onClick={() => void handleCopyWebhook(hook.key, hook.url)}
                    className="arena-btn-secondary h-[30px] px-2.5 text-[11px] inline-flex items-center gap-1 cursor-pointer shrink-0"
                  >
                    {copiedKey === hook.key ? (
                      <Check className="h-3.5 w-3.5 text-[var(--arena-green-3)]" aria-hidden="true" />
                    ) : (
                      <Copy className="h-3.5 w-3.5" aria-hidden="true" />
                    )}
                    <span>{copiedKey === hook.key ? 'Copied' : 'Copy'}</span>
                  </button>
                </div>
              </div>
            ))}
          </div>

          <div className="arena-card p-3.5 flex flex-wrap items-center justify-between gap-4">
            <ArenaSwitch
              checked={Boolean(runtimeSettings?.arr_auto_remux_on_import)}
              onChange={(next) => void handleToggleAutoRemux(next)}
              label="Auto-Remux Audio on Import"
              description="Automatically queue Roku audio remux when Radarr/Sonarr imports a new file."
              className="flex-1 min-w-[260px]"
            />
            <button
              type="button"
              onClick={onRefreshSystemInfo}
              className="arena-btn-secondary h-[32px] px-3 text-[12px] font-medium whitespace-nowrap cursor-pointer"
            >
              Test Arr Connections
            </button>
          </div>

          {events.length > 0 && (
            <div className="space-y-1.5">
              <div className="text-[12px] font-semibold text-foreground">Recent Imports</div>
              <div className="divide-y divide-border arena-card overflow-hidden text-[12px]">
                {events.slice(0, 8).map((ev) => (
                  <div
                    key={ev.id}
                    className="px-3 py-2 flex flex-wrap items-center justify-between gap-2"
                  >
                    <div className="min-w-0">
                      <span className="font-medium text-foreground">
                        {ev.title || ev.file_path || ev.event_type}
                      </span>
                      <span className="text-muted-foreground ml-2 uppercase text-[11px]">
                        {ev.source} · {ev.event_type}
                      </span>
                    </div>
                    <ArenaBadge tone={ev.status === 'processed' ? 'success' : 'neutral'}>
                      {ev.action_taken || ev.status}
                    </ArenaBadge>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>
      </ArenaDisclosure>

      {/* Floating Bottom-Center Bulk Action Bar */}
      <BulkActionBar
        selectedCount={selection.count}
        totalSelectableCount={headerTargetIds.length}
        onSelectAll={() => selection.selectIds(headerTargetIds)}
        onClear={selection.clear}
      >
        {filter === 'VIDEO_TRANSCODE_NEEDED' || (selectedTranscodeable.length > 0 && selectedRemuxable.length === 0) ? (
<button
          type="button"
          disabled={selectedTranscodeable.length === 0 || bulkBusy}
          onClick={() => void handleBulkQueueTranscode()}
          className="arena-btn-primary h-[30px] px-3 text-[12px] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-50"
        >
          <Play className="h-3 w-3" aria-hidden="true" />
          <span className="arena-tabular">Queue Transcode ({selectedTranscodeable.length})</span>
        </button>
) : (
<>
<button
          type="button"
          disabled={bulkBusy}
          onClick={() => void handleBulkQueueRemux()}
          className="arena-btn-primary h-[30px] px-3 text-[12px] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-50"
        >
          <Play className="h-3 w-3" aria-hidden="true" />
          <span className="arena-tabular">Queue Selected ({selectedRemuxable.length})</span>
        </button>
{selectedTranscodeable.length > 0 ? (
<button
          type="button"
          disabled={bulkBusy}
          onClick={() => void handleBulkQueueTranscode()}
          className="arena-btn-secondary h-[30px] px-3 text-[12px] inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-50"
        >
          <Play className="h-3 w-3" aria-hidden="true" />
          <span className="arena-tabular">Queue Transcode ({selectedTranscodeable.length})</span>
        </button>
) : null}
</>
)}

        {originPickerOpen ? (
          <div className="inline-flex items-center gap-1.5">
            <select
              aria-label="Origin language for selected videos"
              value={originLang}
              onChange={(e) => setOriginLang(e.target.value)}
              className="arena-input h-[30px] px-2 text-[12px] cursor-pointer"
            >
              {ORIGIN_LANG_OPTIONS.map((opt) => (
                <option key={opt.code} value={opt.code}>
                  {opt.label}
                </option>
              ))}
            </select>
            <button
              type="button"
              disabled={bulkBusy}
              onClick={() => void handleBulkConfirmOrigin()}
              className="arena-btn-primary arena-tabular h-[30px] px-2.5 text-[12px] whitespace-nowrap cursor-pointer disabled:opacity-50"
            >
              Apply ({originActionCount})
            </button>
            <button
              type="button"
              disabled={bulkBusy}
              onClick={() => setOriginPickerOpen(false)}
              className="arena-btn-secondary h-[30px] px-2 text-[11px] cursor-pointer"
            >
              Cancel
            </button>
          </div>
        ) : (
          <button
            type="button"
            disabled={bulkBusy}
            onClick={() => setOriginPickerOpen(true)}
            className="arena-btn-secondary h-[30px] px-2.5 text-[12px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-50"
          >
            <Globe className="h-3 w-3" aria-hidden="true" />
            <span className="arena-tabular">Confirm Origin ({originActionCount})</span>
          </button>
        )}

        <button
          type="button"
          disabled={bulkBusy}
          onClick={() => void handleBulkReinspect()}
          className="arena-btn-secondary h-[30px] px-2.5 text-[12px] font-medium inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer disabled:opacity-50"
        >
          <RefreshCw className={cn('h-3 w-3', bulkBusy && 'animate-spin')} aria-hidden="true" />
          <span className="arena-tabular">Re-Inspect ({selection.count})</span>
        </button>
      </BulkActionBar>
    </section>
  );
}
