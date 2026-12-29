import {AnimatePresence, motion} from 'motion/react';
import React, {useCallback, useEffect, useState} from 'react';
import {ActivityToastStack} from './components/ActivityToastStack';
import {ArenaButton, ArenaSegmentedControl} from './components/ArenaControls';
import {ArenaShell, type HubSection, type NavTarget} from './components/ArenaShell';
import {AudioQuickFixFlyout} from './components/AudioQuickFixFlyout';
import {C4RebuildToast} from './components/C4RebuildToast';
import {
  GlobalDragOverlay,
  MediaDropzone,
  type ActiveUploadProgress,
} from './components/MediaDropzone';
import {MusicBatchToast} from './components/MusicBatchToast';
import {SetupWizard} from './components/pipeline/SetupWizard';
import {ScanProgressToast} from './components/ScanProgressToast';
import {TopBar, type JellyfinDiagnosticNotice} from './components/TopBar';
import {VideoPlanDrawer} from './components/VideoPlanDrawer';
import {VideoQueueToast} from './components/VideoQueueToast';
import {ActivityProvider, useActivity} from './context/ActivityContext';
import {useTheme} from './hooks/use-theme';
import {usePipelineStream} from './hooks/usePipelineStream';
import {
  fetchAuditSummary,
  fetchIntakeItems,
  fetchMusicAuditFindings,
  fetchMusicFolders,
  fetchProposals,
  fetchRuntimeSettings,
  fetchSyncStatus,
  fetchSystemInfo,
  fetchVideoLibrary,
  fetchVideoPlan,
  formatJellyfinErrorMessage,
  inspectIntakePath,
  runMusicAudit,
  scanVideoLibraries,
  syncArrLibraries,
  triggerC4Rebuild,
  triggerJellyfinRefreshScope,
  triggerMusicSovereigntyScan,
  triggerScan,
  uploadIntakeFileWithProgress,
  type AuditSummary,
  type FolderRoleFilter,
  type IntakeInspectResponse,
  type IntakeItemRecord,
  type MusicFoldersResponse,
  type MusicScanResponse,
  type ProposalCounts,
  type RuntimeSettingsRecord,
  type SyncStatusResponse,
  type SystemInfoResponse,
  type VideoFileRecord,
} from './lib/api';
import {viewCrossfadeVariants} from './lib/motion';
import {cn} from './lib/utils';
import {Aliases} from './pages/Aliases';
import {DiscNormalizerView} from './pages/DiscNormalizerView';
import {ExecuteBatch} from './pages/ExecuteBatch';
import {FoldersExplorer} from './pages/FoldersExplorer';
import {IntakeHub} from './pages/IntakeHub';
import {JobsAndRollback} from './pages/JobsAndRollback';
import {MusicAnomalyAuditor} from './pages/MusicAnomalyAuditor';
import {PipelineWorkspace, type PipelineSubTab} from './pages/PipelineWorkspace';
import {SettingsIntegrations} from './pages/SettingsIntegrations';
import {TriageQueue} from './pages/TriageQueue';
import {VideoHubOverview} from './pages/VideoHubOverview';

type MusicTabId = 'folders' | 'auditor' | 'discs' | 'triage' | 'apply' | 'aliases';
type VideoTabId = 'library' | 'jobs';

class PipelineErrorBoundary extends React.Component<
  {children: React.ReactNode; onReset?: () => void},
  {error: Error | null}
> {
  constructor(props: {children: React.ReactNode; onReset?: () => void}) {
    super(props);
    this.state = {error: null};
  }
  static getDerivedStateFromError(error: Error) {
    return {error};
  }
  componentDidCatch(error: Error) {
    console.error('[PipelineWorkspace crash]', error);
  }
  render() {
    if (this.state.error) {
      return (
        <div className="arena-card p-6 space-y-3 border-[var(--arena-red-2)]">
          <div className="text-sm font-semibold text-foreground">
            Pipeline UI encountered an error
          </div>
          <pre className="text-xs text-muted-foreground whitespace-pre-wrap break-all">
            {this.state.error.message}
          </pre>
          <ArenaButton
            variant="secondary"
            size="sm"
            onClick={() => {
              this.setState({error: null});
              this.props.onReset?.();
            }}
          >
            Reload Pipeline View
          </ArenaButton>
        </div>
      );
    }
    return this.props.children;
  }
}

function AppShell() {
  const {mode, resolvedTheme, setMode} = useTheme();
  const pipelineStream = usePipelineStream();
  const {
    activeVideoJobsCount,
    startActivity,
    updateActivity,
    completeActivity,
    failActivity,
    pushNotice,
    refreshVideoJobsNow,
  } = useActivity();

  // Confirmed launch behavior: open directly on Live Pipeline (10-step service stream)
  const [activeSection, setActiveSection] = useState<HubSection>('pipeline');
  const [pipelineSubTab, setPipelineSubTab] = useState<PipelineSubTab>('live');
  const [videoTab, setVideoTab] = useState<VideoTabId>('library');
  const [musicTab, setMusicTab] = useState<MusicTabId>('folders');

  // Global search / quick path input
  const [globalSearch, setGlobalSearch] = useState('');
  const [debouncedSearch, setDebouncedSearch] = useState('');
  const [inspectingPath, setInspectingPath] = useState(false);

  // Core runtime & sync state
  const [systemInfo, setSystemInfo] = useState<SystemInfoResponse | null>(null);
  const [syncStatus, setSyncStatus] = useState<SyncStatusResponse | null>(null);
  const [jellyfinDiagnostic, setJellyfinDiagnostic] =
    useState<JellyfinDiagnosticNotice | null>(null);
  const [runtimeSettings, setRuntimeSettings] = useState<RuntimeSettingsRecord | null>(null);
  const [summary, setSummary] = useState<AuditSummary | null>(null);

  // Music Folder Sovereignty & counts
  const [folderRoleFilter, setFolderRoleFilter] = useState<FolderRoleFilter>('ALL');
  const [folderSearch, setFolderSearch] = useState('');
  const [foldersResponse, setFoldersResponse] = useState<MusicFoldersResponse | null>(null);
  const [lastMusicScan, setLastMusicScan] = useState<MusicScanResponse | null>(null);
  const [foldersLoading, setFoldersLoading] = useState(true);
  const [pendingProposalsCount, setPendingProposalsCount] = useState(0);
  const [readyToApplyCount, setReadyToApplyCount] = useState(0);
  const [musicFindingsCount, setMusicFindingsCount] = useState(0);

  // Video badge counts + refresh triggers
  const [videoNeedsActionCount, setVideoNeedsActionCount] = useState(0);
  const [videoRefreshToken, setVideoRefreshToken] = useState(0);

  // Intake items & multi-file batch queue flyout state
  const [intakeItems, setIntakeItems] = useState<IntakeItemRecord[]>([]);
  const [uploading, setUploading] = useState(false);
  const [uploadProgress, setUploadProgress] = useState<ActiveUploadProgress | null>(null);
  const [intakeBatch, setIntakeBatch] = useState<IntakeInspectResponse[]>([]);
  const [activeBatchIdx, setActiveBatchIdx] = useState(0);
  const [intakeFlyoutOpen, setIntakeFlyoutOpen] = useState(false);

  // Direct library video planner drawer
  const [libraryPlannerVideo, setLibraryPlannerVideo] = useState<VideoFileRecord | null>(null);

  // Busy flags for 1-click actions
  const [busyActions, setBusyActions] = useState<{
    videoScan?: boolean;
    musicScan?: boolean;
    arrSync?: boolean;
    musicAudit?: boolean;
    jellyfinRefresh?: boolean;
    control4Mark?: boolean;
  }>({});

  const navigateTo = useCallback((target: NavTarget) => {
    if (target === 'intake') {
      setActiveSection('pipeline');
      setPipelineSubTab('intake');
      return;
    }
    if (target === 'jobs') {
      setActiveSection('video');
      setVideoTab('jobs');
      return;
    }
    setActiveSection(target);
  }, []);

  const notify = useCallback(
    (message: string, tone: 'success' | 'danger' | 'info' = 'info') => {
      pushNotice(message, tone);
    },
    [pushNotice],
  );

  useEffect(() => {
    const timer = window.setTimeout(() => setDebouncedSearch(globalSearch), 150);
    return () => window.clearTimeout(timer);
  }, [globalSearch]);

  const loadSystemAndSync = useCallback(async () => {
    const [info, sync, rt] = await Promise.all([
      fetchSystemInfo().catch(() => null),
      fetchSyncStatus().catch(() => null),
      fetchRuntimeSettings().catch(() => null),
    ]);
    if (info) setSystemInfo(info);
    if (sync) setSyncStatus(sync);
    if (rt) setRuntimeSettings(rt);
  }, []);

  useEffect(() => {
    const onC4Finished = () => {
      void loadSystemAndSync();
    };
    const onVisibilityChange = () => {
      if (document.visibilityState === 'visible') {
        void fetchSyncStatus()
          .then((next) => setSyncStatus(next))
          .catch(() => undefined);
      }
    };
    window.addEventListener('mm:c4-rebuild-finished', onC4Finished);
    document.addEventListener('visibilitychange', onVisibilityChange);
    return () => {
      window.removeEventListener('mm:c4-rebuild-finished', onC4Finished);
      document.removeEventListener('visibilitychange', onVisibilityChange);
    };
  }, [loadSystemAndSync]);

  const loadBadgesAndCounts = useCallback(async () => {
    const [videoRes, auditRes, proposalsRes, intakeRes, sumRes] = await Promise.all([
      fetchVideoLibrary().catch(() => null),
      fetchMusicAuditFindings({status: 'open', pageSize: 1}).catch(() => null),
      fetchProposals('pending', 'all', '').catch(() => null),
      fetchIntakeItems(25).catch(() => null),
      fetchAuditSummary().catch(() => null),
    ]);

    if (videoRes) {
      const remux = videoRes.counts.by_status.REMUX_AUDIO_ONLY || 0;
      const review = videoRes.counts.by_status.REVIEW_REQUIRED || 0;
      const transcode = videoRes.counts.by_status.VIDEO_TRANSCODE_NEEDED || 0;
      setVideoNeedsActionCount(remux + review + transcode);
    }
    if (auditRes) {
      setMusicFindingsCount(auditRes.counts.by_status.open || 0);
    }
    if (proposalsRes) {
      setPendingProposalsCount(proposalsRes.counts.pending);
      setReadyToApplyCount(proposalsRes.counts.approved + proposalsRes.counts.edited);
    }
    if (intakeRes) {
      setIntakeItems(intakeRes.items);
    }
    if (sumRes) {
      setSummary(sumRes);
    }
  }, []);

  const loadFolders = useCallback(async (role: FolderRoleFilter, query: string) => {
    setFoldersLoading(true);
    try {
      const res = await fetchMusicFolders(role, query);
      setFoldersResponse(res);
    } catch {
      // handled gracefully by FoldersExplorer
    } finally {
      setFoldersLoading(false);
    }
  }, []);

  // Boot load
  useEffect(() => {
    void Promise.all([loadSystemAndSync(), loadBadgesAndCounts(), loadFolders('ALL', '')]);
  }, [loadSystemAndSync, loadBadgesAndCounts, loadFolders]);

  // Refetch Music folders on filter/search
  useEffect(() => {
    const q = folderSearch || (debouncedSearch.startsWith('/') ? '' : debouncedSearch);
    void loadFolders(folderRoleFilter, q);
  }, [folderRoleFilter, folderSearch, debouncedSearch, loadFolders]);

  // Multi-file upload handler: streams files sequentially with live progress in Activity Toast
  const handleFilesSelected = useCallback(
    async (files: File[]) => {
      if (files.length === 0 || uploading) return;
      setUploading(true);
      const uploadedBatch: IntakeInspectResponse[] = [];
      let failedCount = 0;

      for (let i = 0; i < files.length; i += 1) {
        const file = files[i];
        const actId = startActivity({
          kind: 'upload',
          label: file.name,
          stage: files.length > 1 ? `Uploading ${i + 1}/${files.length}` : 'Uploading',
          percent: 0,
        });

        setUploadProgress({
          filename: file.name,
          fileIndex: i + 1,
          totalFiles: files.length,
          percent: 0,
          mbps: 0,
        });

        try {
          const result = await uploadIntakeFileWithProgress(file, (prog) => {
            setUploadProgress({
              filename: file.name,
              fileIndex: i + 1,
              totalFiles: files.length,
              percent: prog.percent,
              mbps: prog.mbps,
            });
            updateActivity(actId, {
              percent: Math.round(prog.percent),
              detail: `${prog.mbps.toFixed(1)} MB/s`,
            });
          });
          uploadedBatch.push(result);
          completeActivity(actId, 'Ready for inspection', 'Inspected');
        } catch (err) {
          failedCount += 1;
          failActivity(
            actId,
            err instanceof Error ? err.message : `Failed to upload ${file.name}`,
          );
        }
      }

      setUploading(false);
      setUploadProgress(null);

      if (uploadedBatch.length > 0) {
        setLibraryPlannerVideo(null);
        setIntakeBatch(uploadedBatch);
        setActiveBatchIdx(0);
        setIntakeFlyoutOpen(true);
        setVideoRefreshToken((v) => v + 1);
        void loadBadgesAndCounts();
        if (failedCount > 0) {
          pushNotice(
            `Inspected ${uploadedBatch.length} media file(s) (${failedCount} skipped)`,
            'info',
          );
        }
      }
    },
    [
      uploading,
      startActivity,
      updateActivity,
      completeActivity,
      failActivity,
      pushNotice,
      loadBadgesAndCounts,
    ],
  );

  // Instant server path inspection (/media/... or /staging/...)
  const handleInspectServerPath = useCallback(
    async (serverPath: string) => {
      setInspectingPath(true);
      const actId = startActivity({
        kind: 'scan',
        label: serverPath.split('/').pop() || serverPath,
        stage: 'Probing',
        percent: null,
      });
      try {
        const res = await inspectIntakePath(serverPath);
        setLibraryPlannerVideo(null);
        setIntakeBatch([res]);
        setActiveBatchIdx(0);
        setIntakeFlyoutOpen(true);
        setVideoRefreshToken((v) => v + 1);
        void loadBadgesAndCounts();
        completeActivity(actId, `Inspected ${res.intake.filename}`, 'Inspected');
      } catch (err) {
        failActivity(
          actId,
          err instanceof Error ? err.message : 'Unable to inspect server path',
        );
      } finally {
        setInspectingPath(false);
      }
    },
    [startActivity, completeActivity, failActivity, loadBadgesAndCounts],
  );

  // Open an existing intake item from the Recent Intake table
  const handleOpenIntakeItem = useCallback(
    async (item: IntakeItemRecord) => {
      if (item.kind === 'video' && item.video_file_id) {
        try {
          const plan = await fetchVideoPlan(item.video_file_id);
          setLibraryPlannerVideo(null);
          setIntakeBatch([
            {
              intake: item,
              kind: 'video',
              video: plan.video,
              plan,
            },
          ]);
          setActiveBatchIdx(0);
          setIntakeFlyoutOpen(true);
        } catch (err) {
          notify(err instanceof Error ? err.message : 'Unable to load video plan', 'danger');
        }
      } else {
        setLibraryPlannerVideo(null);
        setIntakeBatch([
          {
            intake: item,
            kind: 'audio',
            audio: {
              format_detected: item.format_detected || item.extension.replace('.', ''),
              format_mismatch: item.anomalies.some((a) => a.code === 'FORMAT_MISMATCH'),
              tags: item.tags,
              anomalies: item.anomalies,
            },
          },
        ]);
        setActiveBatchIdx(0);
        setIntakeFlyoutOpen(true);
      }
    },
    [notify],
  );

  // 1-Click global actions routed through ActivityContext
  const handleScanVideos = useCallback(async () => {
    setBusyActions((b) => ({...b, videoScan: true}));
    const actId = startActivity({
      kind: 'scan',
      label: 'Movies & TV Scan',
      stage: 'Scanning',
      percent: null,
      detail: 'Probing /media/movies & /media/tv',
    });
    try {
      const res = await scanVideoLibraries('all', false);
      setVideoRefreshToken((v) => v + 1);
      await Promise.all([loadBadgesAndCounts(), loadSystemAndSync()]);
      completeActivity(actId, `${res.total_scanned} video files audited`);
    } catch (err) {
      failActivity(actId, err instanceof Error ? err.message : 'Video scan failed');
    } finally {
      setBusyActions((b) => ({...b, videoScan: false}));
    }
  }, [startActivity, completeActivity, failActivity, loadBadgesAndCounts, loadSystemAndSync]);

  const handleScanMusic = useCallback(async () => {
    setBusyActions((b) => ({...b, musicScan: true}));
    const actId = startActivity({
      kind: 'scan',
      label: 'Music Library Scan',
      stage: 'Scanning',
      percent: null,
      detail: 'Indexing folders & tags',
    });
    try {
      window.dispatchEvent(new Event('mm:scan-started'));
      const [sovRes] = await Promise.all([
        triggerMusicSovereigntyScan(),
        triggerScan().catch(() => null),
      ]);
      setLastMusicScan(sovRes);
      await Promise.all([
        loadFolders(folderRoleFilter, folderSearch),
        loadBadgesAndCounts(),
        loadSystemAndSync(),
      ]);
      completeActivity(
        actId,
        `${sovRes.folders_scanned} folders · ${sovRes.tracks_indexed} tracks`,
      );
    } catch (err) {
      failActivity(actId, err instanceof Error ? err.message : 'Music scan failed');
    } finally {
      setBusyActions((b) => ({...b, musicScan: false}));
    }
  }, [
    startActivity,
    completeActivity,
    failActivity,
    folderRoleFilter,
    folderSearch,
    loadFolders,
    loadBadgesAndCounts,
    loadSystemAndSync,
  ]);

  const handleSyncArr = useCallback(async () => {
    setBusyActions((b) => ({...b, arrSync: true}));
    const actId = startActivity({
      kind: 'arr_sync',
      label: 'Radarr & Sonarr Sync',
      stage: 'Syncing',
      percent: null,
    });
    try {
      const res = await syncArrLibraries();
      const total =
        res.radarr.synced_movies + res.sonarr.synced_series + res.sonarr.synced_episodes;
      setVideoRefreshToken((v) => v + 1);
      await Promise.all([loadBadgesAndCounts(), loadSystemAndSync()]);
      completeActivity(actId, `${total} records synced`);
    } catch (err) {
      failActivity(actId, err instanceof Error ? err.message : 'Arr sync failed');
    } finally {
      setBusyActions((b) => ({...b, arrSync: false}));
    }
  }, [startActivity, completeActivity, failActivity, loadBadgesAndCounts, loadSystemAndSync]);

  const handleRunMusicAudit = useCallback(async () => {
    setBusyActions((b) => ({...b, musicAudit: true}));
    const actId = startActivity({
      kind: 'scan',
      label: 'Music Anomaly Audit',
      stage: 'Auditing',
      percent: null,
    });
    try {
      const res = await runMusicAudit();
      setMusicFindingsCount(res.total_open);
      setActiveSection('music');
      setMusicTab('auditor');
      completeActivity(actId, `${res.total_open} open finding(s)`);
    } catch (err) {
      failActivity(actId, err instanceof Error ? err.message : 'Music audit failed');
    } finally {
      setBusyActions((b) => ({...b, musicAudit: false}));
    }
  }, [startActivity, completeActivity, failActivity]);

  const handleRefreshJellyfin = useCallback(
    async (scope: 'music' | 'video') => {
      setBusyActions((b) => ({...b, jellyfinRefresh: true}));
      const label = scope === 'music' ? 'Jellyfin Music Refresh' : 'Jellyfin Video Refresh';
      const actId = startActivity({
        kind: 'jellyfin',
        label,
        stage: 'Triggering',
        percent: null,
      });
      try {
        const res = await triggerJellyfinRefreshScope(scope);
        const msg =
          res.message ||
          (res.already_running ? 'Jellyfin scan already running' : 'Refresh triggered');
        setJellyfinDiagnostic({
          tone: res.already_running ? 'info' : 'success',
          text: msg,
        });
        await loadSystemAndSync();
        completeActivity(actId, msg, res.already_running ? 'Running' : 'Triggered');
      } catch (err) {
        const msg = formatJellyfinErrorMessage(err);
        setJellyfinDiagnostic({tone: 'danger', text: msg});
        failActivity(actId, msg);
      } finally {
        setBusyActions((b) => ({...b, jellyfinRefresh: false}));
      }
    },
    [startActivity, completeActivity, failActivity, loadSystemAndSync],
  );

  const handleRebuildControl4 = useCallback(async () => {
    setBusyActions((b) => ({...b, control4Mark: true}));
    try {
      await triggerC4Rebuild();
      window.dispatchEvent(new Event('mm:c4-rebuild-started'));
    } catch (err) {
      window.dispatchEvent(new Event('mm:c4-rebuild-updated'));
      pushNotice(
        'Control4 Rebuild Pre-Flight Failed',
        'danger',
        err instanceof Error ? err.message : 'Unable to start Control4 DB rebuild',
      );
    } finally {
      setBusyActions((b) => ({...b, control4Mark: false}));
    }
  }, [pushNotice]);

  const handleProposalCountsChange = useCallback((counts: ProposalCounts) => {
    setPendingProposalsCount(counts.pending);
    setReadyToApplyCount(counts.approved + counts.edited);
  }, []);

  const videoTabs: Array<{id: VideoTabId; label: string; count?: number}> = [
    {id: 'library', label: 'Movies & TV Library', count: videoNeedsActionCount},
    {id: 'jobs', label: 'Jobs & Rollback', count: activeVideoJobsCount},
  ];

  const musicTabs: Array<{id: MusicTabId; label: string; count?: number}> = [
    {id: 'folders', label: 'Folders'},
    {id: 'auditor', label: 'Anomaly Auditor', count: musicFindingsCount},
    {id: 'discs', label: 'Disc Normalizer'},
    {id: 'triage', label: 'Triage Queue', count: pendingProposalsCount},
    {id: 'apply', label: 'Apply Batch', count: readyToApplyCount},
    {id: 'aliases', label: 'Aliases'},
  ];

  const activeIntakeItem =
    intakeFlyoutOpen && intakeBatch[activeBatchIdx] ? intakeBatch[activeBatchIdx] : null;

  const activePipelineCount = (pipelineStream.traces ?? []).filter((t) => t.status === 'active').length;
  const openIntakeCount = intakeItems.filter((i) => i.status !== 'committed').length;
  const gatekeeperDrift = Boolean(
    pipelineStream.stackAudit && !pipelineStream.stackAudit.gatekeeper_compliant,
  );
  const doctorIssuesCount = gatekeeperDrift
    ? Math.max(1, pipelineStream.stackAudit?.gatekeeper_violations?.length ?? 1)
    : 0;

  const navBadges = {
    pipeline: activePipelineCount,
    video: videoNeedsActionCount + activeVideoJobsCount,
    music: musicFindingsCount + pendingProposalsCount,
    doctor: doctorIssuesCount,
  };

  return (
    <ArenaShell
      activeSection={activeSection}
      onSelectSection={setActiveSection}
      gatekeeperDrift={gatekeeperDrift}
      badges={navBadges}
      topBar={
        <TopBar
          activeSection={activeSection}
          onSelectSection={setActiveSection}
          badges={navBadges}
          gatekeeperDrift={gatekeeperDrift}
          sseState={pipelineStream.connectionState}
          searchQuery={globalSearch}
          onSearchChange={setGlobalSearch}
          onInspectServerPath={handleInspectServerPath}
          inspectingPath={inspectingPath}
          themeMode={mode}
          resolvedTheme={resolvedTheme}
          onSelectTheme={setMode}
          systemInfo={systemInfo}
          syncStatus={syncStatus}
          jellyfinDiagnostic={jellyfinDiagnostic}
          refreshingJellyfin={Boolean(busyActions.jellyfinRefresh)}
          syncingArr={Boolean(busyActions.arrSync)}
          markingControl4={Boolean(busyActions.control4Mark)}
          onRefreshJellyfin={(scope) => void handleRefreshJellyfin(scope)}
          onSyncArr={() => void handleSyncArr()}
          onRebuildControl4={() => void handleRebuildControl4()}
        />
      }
      overlay={
        <>
          <GlobalDragOverlay onFilesDropped={(files) => void handleFilesSelected(files)} />

          {/* Intake Batch Video Stream Planner Drawer */}
          {activeIntakeItem?.kind === 'video' && activeIntakeItem.intake.video_file_id && (
            <VideoPlanDrawer
              videoId={activeIntakeItem.intake.video_file_id}
              initialVideo={activeIntakeItem.video}
              initialPlan={activeIntakeItem.plan}
              intakeId={activeIntakeItem.intake.intake_id}
              intakeFilename={activeIntakeItem.intake.filename}
              batchIndex={activeBatchIdx}
              batchCount={intakeBatch.length}
              onSelectBatchIndex={setActiveBatchIdx}
              onJobQueued={() => {
                void refreshVideoJobsNow();
                void loadBadgesAndCounts();
              }}
              onVideoUpdated={() => {
                setVideoRefreshToken((v) => v + 1);
                void loadBadgesAndCounts();
              }}
              onNotify={notify}
              onClose={() => setIntakeFlyoutOpen(false)}
            />
          )}

          {/* Intake Batch Audio Quick Tag & Fix Drawer */}
          {activeIntakeItem?.kind === 'audio' && (
            <AudioQuickFixFlyout
              item={activeIntakeItem}
              batchIndex={activeBatchIdx}
              batchCount={intakeBatch.length}
              onSelectBatchIndex={setActiveBatchIdx}
              onUpdated={(updated) => {
                setIntakeBatch((prev) =>
                  prev.map((entry, idx) => (idx === activeBatchIdx ? updated : entry)),
                );
                void loadBadgesAndCounts();
              }}
              onNotify={notify}
              onClose={() => setIntakeFlyoutOpen(false)}
            />
          )}

          {/* Library Video Stream Planner Drawer */}
          {libraryPlannerVideo && !intakeFlyoutOpen && (
            <VideoPlanDrawer
              videoId={libraryPlannerVideo.id}
              initialVideo={libraryPlannerVideo}
              onJobQueued={() => {
                void refreshVideoJobsNow();
                void loadBadgesAndCounts();
              }}
              onVideoUpdated={() => {
                setVideoRefreshToken((v) => v + 1);
                void loadBadgesAndCounts();
              }}
              onNotify={notify}
              onClose={() => setLibraryPlannerVideo(null)}
            />
          )}

          {/* Single Coordinated Bottom-Right Toast Stack */}
          <aside
            aria-label="Background progress and notifications"
            className="fixed max-[520px]:bottom-[68px] bottom-4 right-4 z-50 flex flex-col gap-2.5 items-end pointer-events-none w-[360px] max-w-[calc(100vw-2rem)]"
          >
            <MusicBatchToast />
            <C4RebuildToast />
            <VideoQueueToast />
            <ScanProgressToast />
            <ActivityToastStack />
          </aside>
        </>
      }
    >
      <AnimatePresence mode="wait">
        <motion.div
          key={activeSection}
          variants={viewCrossfadeVariants}
          initial="hidden"
          animate="visible"
          exit="exit"
        >
          {activeSection === 'pipeline' && (
            <PipelineErrorBoundary onReset={() => void pipelineStream.refreshNow()}>
              <PipelineWorkspace
                stream={pipelineStream}
                subTab={pipelineSubTab}
                onSelectSubTab={setPipelineSubTab}
                onOpenDoctor={() => setActiveSection('doctor')}
                onNotify={notify}
                intakeCount={openIntakeCount}
                intakeContent={
                  <IntakeHub
                    systemInfo={systemInfo}
                    syncStatus={syncStatus}
                    intakeItems={intakeItems}
                    uploading={uploading}
                    uploadProgress={uploadProgress}
                    inspectingPath={inspectingPath}
                    busyActions={busyActions}
                    videoNeedsRemuxCount={videoNeedsActionCount}
                    musicFindingsCount={musicFindingsCount}
                    activeJobsCount={activeVideoJobsCount}
                    onFilesSelected={(files) => void handleFilesSelected(files)}
                    onInspectPath={handleInspectServerPath}
                    onOpenIntakeItem={(item) => void handleOpenIntakeItem(item)}
                    onScanVideos={() => void handleScanVideos()}
                    onScanMusic={() => void handleScanMusic()}
                    onSyncArr={() => void handleSyncArr()}
                    onRunMusicAudit={() => void handleRunMusicAudit()}
                    onNavigate={navigateTo}
                    onIntakeCleared={() => void loadBadgesAndCounts()}
                  />
                }
              />
            </PipelineErrorBoundary>
          )}

          {activeSection === 'video' && (
            <section aria-label="Video workspace" className="space-y-5">
              <div className="overflow-x-auto pb-0.5">
                <ArenaSegmentedControl
                  options={videoTabs}
                  value={videoTab}
                  onChange={setVideoTab}
                  ariaLabel="Video workspace views"
                />
              </div>
              {videoTab === 'library' ? (
                <VideoHubOverview
                  systemInfo={systemInfo}
                  runtimeSettings={runtimeSettings}
                  searchQuery={debouncedSearch}
                  uploading={uploading}
                  uploadProgress={uploadProgress}
                  refreshToken={videoRefreshToken}
                  onFilesSelected={(files) => void handleFilesSelected(files)}
                  onOpenPlanner={(video) => {
                    setIntakeFlyoutOpen(false);
                    setLibraryPlannerVideo(video);
                  }}
                  onRuntimeSettingsUpdated={setRuntimeSettings}
                  onJobsChanged={() => {
                    void refreshVideoJobsNow();
                    void loadBadgesAndCounts();
                  }}
                  onRefreshSystemInfo={() => void loadSystemAndSync()}
                  onNotify={notify}
                />
              ) : (
                <JobsAndRollback
                  onRefreshSystemInfo={() => void loadSystemAndSync()}
                  onNotify={notify}
                />
              )}
            </section>
          )}

          {activeSection === 'music' && (
            <section aria-label="Music workspace" className="space-y-5">
              <div className="space-y-3">
                <div className="flex flex-wrap items-end justify-between gap-3">
                  <div>
                    <h1 className="text-[20px] font-semibold tracking-tight text-foreground">
                      Music
                    </h1>
                    <p className="text-[12.5px] text-muted-foreground mt-0.5">
                      Folder Sovereignty explorer, SQLite anomaly auditor, disc normalizer, and keyboard triage.
                    </p>
                  </div>
                </div>

                <MediaDropzone
                  variant="compact"
                  uploading={uploading}
                  progress={uploadProgress}
                  onFilesSelected={(files) => void handleFilesSelected(files)}
                />

                <div className="overflow-x-auto pb-1">
                  <ArenaSegmentedControl
                    options={musicTabs}
                    value={musicTab}
                    onChange={setMusicTab}
                    ariaLabel="Music tools"
                  />
                </div>
              </div>

              <div className={cn('min-w-0')}>
                {musicTab === 'folders' && (
                  <FoldersExplorer
                    systemInfo={systemInfo}
                    foldersResponse={foldersResponse}
                    lastScan={lastMusicScan}
                    roleFilter={folderRoleFilter}
                    onRoleFilterChange={setFolderRoleFilter}
                    searchQuery={folderSearch}
                    onSearchChange={setFolderSearch}
                    loading={foldersLoading}
                    scanning={Boolean(busyActions.musicScan)}
                    onTriggerScan={() => void handleScanMusic()}
                    onFindingsApplied={() => {
                      void loadBadgesAndCounts();
                      void loadSystemAndSync();
                    }}
                  />
                )}

                {musicTab === 'auditor' && (
                  <MusicAnomalyAuditor
                    onTriggerScan={() => void handleScanMusic()}
                    onFindingsApplied={() => {
                      void loadBadgesAndCounts();
                      void loadSystemAndSync();
                    }}
                  />
                )}

                {musicTab === 'discs' && (
                  <DiscNormalizerView onTriggerScan={() => void handleScanMusic()} />
                )}

                {musicTab === 'triage' && (
                  <TriageQueue
                    summary={summary}
                    onTriggerScan={() => void handleScanMusic()}
                    onCountsChange={handleProposalCountsChange}
                  />
                )}

                {musicTab === 'apply' && (
                  <ExecuteBatch
                    onNavigateTriage={() => setMusicTab('triage')}
                    onNavigateHistory={() => navigateTo('jobs')}
                    onBatchComplete={() => {
                      void loadBadgesAndCounts();
                      void loadSystemAndSync();
                    }}
                  />
                )}

                {musicTab === 'aliases' && <Aliases />}
              </div>
            </section>
          )}

          {activeSection === 'doctor' && (
            <section aria-label="Pipeline Doctor and Stack Setup" className="space-y-4">
              <div>
                <h1 className="text-[20px] font-semibold tracking-tight text-foreground">
                  Pipeline Doctor
                </h1>
                <p className="text-[12.5px] text-muted-foreground mt-0.5">
                  10-step stack parity audit covering Prowlarr, downloaders, Sonarr/Radarr webhooks, Jellyfin Gatekeeper, C: staging topology, and Bazarr.
                </p>
              </div>
              <SetupWizard
                onStackChanged={() => {
                  void pipelineStream.refreshNow();
                  void loadSystemAndSync();
                }}
                onNotify={notify}
              />
            </section>
          )}

          {activeSection === 'settings' && (
            <SettingsIntegrations
              systemInfo={systemInfo}
              syncStatus={syncStatus}
              runtimeSettings={runtimeSettings}
              onRuntimeSettingsUpdated={setRuntimeSettings}
              onRefreshSystemInfo={() => void loadSystemAndSync()}
              onRefreshJellyfin={(scope) => void handleRefreshJellyfin(scope)}
              onSyncArr={() => void handleSyncArr()}
              onMarkControl4Scanned={() => void handleRebuildControl4()}
              onNotify={notify}
            />
          )}
        </motion.div>
      </AnimatePresence>
    </ArenaShell>
  );
}

export default function App() {
  return (
    <ActivityProvider>
      <AppShell />
    </ActivityProvider>
  );
}
