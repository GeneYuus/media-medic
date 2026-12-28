from __future__ import annotations

import json
import os
import threading
from collections import defaultdict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from fastapi import BackgroundTasks, Body, FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from .arr_client import (
    handle_radarr_webhook,
    handle_sonarr_webhook,
    list_arr_events,
    sync_arr_libraries,
    verify_webhook_secret,
)
from .config import (
    get_settings,
    redact_notification_config_for_api,
    redact_settings_for_api,
    resolve_static_dir,
)
from .db import db_session, get_db_path, init_db
from .intake import router as intake_router
from .models import (
    AlbumBlock,
    AliasCreateRequest,
    AliasesResponse,
    AliasUpdateRequest,
    ArtistAliasEntry,
    ArtistChannel,
    ArtistVariantCount,
    AuditAlbumsResponse,
    AuditArtistsResponse,
    AuditSummary,
    BatchApproveRequest,
    BatchApproveResponse,
    Control4AckResponse,
    DiscModeLiteral,
    DiscNormalizationPreviewResponse,
    DismissFindingRequest,
    DownloadCompleteWebhookRequest,
    ExecuteBatchRequest,
    ExecutionBatchListResponse,
    ExecutionBatchRecord,
    ExecutionPreflightResponse,
    FilterType,
    GenerateProposalsRequest,
    GenerateProposalsResponse,
    HealthResponse,
    IssueType,
    JellyfinSyncResponse,
    MaintenanceClearRequest,
    MusicApplyRequest,
    MusicAuditFindingRecord,
    MusicAuditFindingsResponse,
    MusicAuditRunResponse,
    MusicFoldersResponse,
    MusicRollbackBatchRecord,
    MusicRollbackExecuteResponse,
    MusicRollbackListResponse,
    MusicScanResponse,
    NotificationConfigPatch,
    NotificationTestRequest,
    PathMapTestRequest,
    ProwlarrWatchdogConfigPatch,
    ProwlarrWatchdogReenableRequest,
    ProwlarrWatchdogRunRequest,
    ProposalKindFilter,
    ProposalListResponse,
    ProposalPatchRequest,
    ProposalRecord,
    ProposalStatusFilter,
    RollbackBatchResponse,
    ScanRunStatus,
    ArrEventsResponse,
    ArrSyncResponse,
    StackProvisionHistoryResponse,
    StackProvisionRequest,
    SyncStatusResponse,
    SystemInfoResponse,
    TrackRecord,
    VideoJobBackupDeleteResponse,
    VideoJobCreateRequest,
    VideoJobCreateResponse,
    VideoJobListResponse,
    VideoJobRecord,
    VideoJobRollbackResponse,
    VideoLibraryResponse,
    VideoOriginOverrideRequest,
    VideoReprobeRequest,
    VideoReprobeResponse,
    VideoScanRequest,
    VideoScanResponse,
)
from .disc_normalizer import build_disc_normalization_preview
from .music_auditor import (
    dismiss_music_audit_finding,
    list_music_audit_findings,
    reopen_music_audit_finding,
    run_music_audit,
)
from .music_sovereignty import list_music_folders, scan_music_sovereignty
from .system_info import build_system_info
from .proposals import (
    batch_approve_proposals,
    delete_alias_entry,
    generate_proposals,
    list_aliases,
    list_proposals,
    update_alias_entry,
    update_proposal,
    upsert_alias_mapping,
)
from .rollback import (
    build_execution_preflight,
    execute_approved_batch,
    finish_atomic_batch_live,
    get_execution_batch,
    get_music_rollback_batch,
    get_unified_live_batch,
    list_execution_batches,
    list_music_rollback_batches,
    recover_orphaned_batches,
    resume_music_apply_batch,
    rollback_execution_batch,
    rollback_music_batch,
    start_music_apply_job,
)
from .scanner import (
    create_scan_run,
    execute_scan,
    get_mount_statuses,
    is_missing_or_noisy_album_artist,
    normalize_album_key,
    normalize_artist_key,
)
from .sync import (
    JellyfinScope,
    JellyfinSyncError,
    async_poll_jellyfin_scan_status,
    async_trigger_jellyfin_refresh,
    get_sync_status,
    mark_control4_scanned,
)
from .c4_rebuild import C4PreflightError, get_c4_rebuild_status, start_c4_rebuild
from .video_auditor import (
    get_video_plan,
    list_video_library,
    override_video_origin,
    reprobe_video_files,
    scan_video_libraries,
)
from .video_worker import (
    InsufficientDiskSpaceError,
    delete_job_backup,
    get_auto_wipe_backup_pref,
    get_staging_backups_usage,
    purge_all_video_backups,
    set_auto_wipe_backup_pref,
    enqueue_video_jobs,
    get_video_job,
    get_video_worker,
    list_video_jobs,
    rollback_video_job,
)

_scan_lock = threading.Lock()
_active_scan_id: Optional[int] = None
_db_journal_mode: str = "wal"


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _db_journal_mode
    _db_journal_mode = init_db()
    _load_persisted_runtime_settings(get_db_path())
    recover_orphaned_batches(db_path=get_db_path())
    notif_hub = get_notification_hub()
    notif_hub.set_sse_publisher(get_event_hub().publish)
    await notif_hub.start(db_path=get_db_path(), attach_listeners=True)
    worker = get_video_worker()
    await worker.start(db_path=get_db_path())
    watchdog = get_prowlarr_watchdog_scheduler()
    await watchdog.start(db_path=get_db_path())
    bridge = get_download_bridge()
    await bridge.start(db_path=get_db_path())
    try:
        _start_outbound_notifier(get_db_path)
        yield
    finally:
        await bridge.stop()
        await watchdog.stop()
        await worker.stop()
        await notif_hub.stop()


app = FastAPI(
    title="MM — Media Medic",
    version="1.0.0-pass13",
    lifespan=lifespan,
)
app.include_router(intake_router)
from .maintenance import (
    archive_and_clear_list,
    list_archive_logs,
    read_archive_log,
)
from .download_bridge import (
    generate_portable_hook_script,
    get_download_bridge,
)
from .notifications import (
    get_notification_hub,
    list_notification_deliveries,
)
from .pipeline_tracer import (
    get_pipeline_trace_detail,
    list_pipeline_traces,
)
from .prowlarr_watchdog import (
    get_prowlarr_watchdog_history,
    get_prowlarr_watchdog_scheduler,
    get_prowlarr_watchdog_status,
    get_watchdog_config_dict,
    reenable_prowlarr_indexer,
)
from .stack_provisioner import (
    audit_stack_health,
    list_stack_provision_history,
    provision_stack,
    test_arr_path_mapping,
)
from .webhook_tracker import (
    router as webhook_tracker_router,
    apply_runtime_settings_patch as _apply_runtime_settings_patch,
    get_event_hub,
    load_persisted_runtime_settings as _load_persisted_runtime_settings,
    save_persisted_runtime_settings as _save_persisted_runtime_settings,
    start_outbound_notifier as _start_outbound_notifier,
    webhook_live_event_generator,
    _parse_last_event_id,
)
app.include_router(webhook_tracker_router)


def _row_to_scan_status(row) -> ScanRunStatus:
    if row is None:
        return ScanRunStatus(status="idle")
    return ScanRunStatus(
        id=row["id"],
        status=row["status"],
        started_at=row["started_at"],
        completed_at=row["completed_at"],
        total_files=row["total_files"],
        scanned_files=row["scanned_files"],
        current_root=row["current_root"],
        error_message=row["error_message"],
    )


def _get_latest_completed_run_id(conn) -> Optional[int]:
    row = conn.execute(
        "SELECT id FROM scan_runs WHERE status = 'completed' ORDER BY id DESC LIMIT 1"
    ).fetchone()
    return int(row["id"]) if row else None


def _background_scan_worker(run_id: int) -> None:
    global _active_scan_id
    try:
        execute_scan(db_path=get_db_path(), run_id=run_id)
    finally:
        with _scan_lock:
            if _active_scan_id == run_id:
                _active_scan_id = None


def _build_audit_views(conn, run_id: int) -> tuple[list[ArtistChannel], list[AlbumBlock]]:
    track_rows = conn.execute(
        """
        SELECT id, path, library_root, folder_path, format, artist, album_artist,
               album, title, track_no, disc_no, year, bitrate, mtime, file_size
        FROM tracks
        WHERE scan_run_id = ?
        ORDER BY library_root, album, disc_no, track_no, path
        """,
        (run_id,),
    ).fetchall()

    issue_rows = conn.execute(
        """
        SELECT issue_type, entity_key, display_name, summary, details_json
        FROM audit_issues
        WHERE scan_run_id = ?
        """,
        (run_id,),
    ).fetchall()

    split_issues_by_key: dict[str, dict] = {}
    duplicate_issues_by_artist: dict[str, dict] = {}
    missing_track_ids: set[int] = set()

    for issue in issue_rows:
        details = json.loads(issue["details_json"])
        if issue["issue_type"] == "split_album":
            split_issues_by_key[issue["entity_key"]] = details
        elif issue["issue_type"] == "artist_duplicate":
            duplicate_issues_by_artist[details["artist_key"]] = details
        elif issue["issue_type"] == "missing_album_artist":
            missing_track_ids.add(int(details["track_id"]))

    # Group tracks into album blocks
    album_groups: dict[str, list] = defaultdict(list)
    for row in track_rows:
        alb_norm = normalize_album_key(row["album"]) or f"__untagged__::{row['folder_path']}"
        key = f"{row['library_root']}::{alb_norm}"
        album_groups[key].append(row)

    album_blocks: list[AlbumBlock] = []
    albums_by_artist_key: dict[str, list[AlbumBlock]] = defaultdict(list)
    artist_variant_counts: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    artist_track_counts: dict[str, int] = defaultdict(int)
    artist_missing_counts: dict[str, int] = defaultdict(int)

    for album_key, rows in album_groups.items():
        tracks: list[TrackRecord] = []
        formats_set: set[str] = set()
        distinct_aa: set[str] = set()
        distinct_artists: set[str] = set()
        album_issue_types: set[IssueType] = set()
        album_issue_reasons: list[str] = []

        split_detail = split_issues_by_key.get(album_key)
        if split_detail:
            album_issue_types.add("split_album")
            album_issue_reasons.extend(split_detail.get("reasons", []))

        has_missing_aa = False
        has_dup_artist = False

        for r in rows:
            t_issues: list[str] = []
            if split_detail:
                t_issues.append("split_album")
            is_missing, _ = is_missing_or_noisy_album_artist(r["album_artist"], r["artist"])
            if r["id"] in missing_track_ids or is_missing:
                t_issues.append("missing_album_artist")
                has_missing_aa = True

            primary_name = (r["album_artist"] or r["artist"] or "Unknown Artist").strip()
            artist_key = normalize_artist_key(primary_name) or "unknown"
            if artist_key in duplicate_issues_by_artist:
                t_issues.append("artist_duplicate")
                has_dup_artist = True

            if r["album_artist"] and r["album_artist"].strip():
                distinct_aa.add(r["album_artist"].strip())
                artist_variant_counts[normalize_artist_key(r["album_artist"]) or "unknown"][r["album_artist"]] += 1
            if r["artist"] and r["artist"].strip():
                distinct_artists.add(r["artist"].strip())
                a_key = normalize_artist_key(r["artist"]) or "unknown"
                if r["artist"] != r["album_artist"]:
                    artist_variant_counts[a_key][r["artist"]] += 1

            artist_track_counts[artist_key] += 1
            if is_missing:
                artist_missing_counts[artist_key] += 1

            formats_set.add(r["format"].upper())
            tracks.append(
                TrackRecord(
                    id=r["id"],
                    path=r["path"],
                    library_root=r["library_root"],
                    folder_path=r["folder_path"],
                    format=r["format"].upper(),
                    artist=r["artist"],
                    album_artist=r["album_artist"],
                    album=r["album"],
                    title=r["title"],
                    track_no=r["track_no"],
                    disc_no=r["disc_no"],
                    year=r["year"],
                    bitrate=r["bitrate"],
                    mtime=r["mtime"],
                    file_size=r["file_size"],
                    issues=t_issues,
                )
            )

        if has_missing_aa:
            album_issue_types.add("missing_album_artist")
            album_issue_reasons.append("One or more tracks lack a clean Album Artist tag")
        if has_dup_artist:
            album_issue_types.add("artist_duplicate")
            album_issue_reasons.append("Associated artist has multiple spelling/token variants")

        years = [r["year"] for r in rows if r["year"]]
        album_title = rows[0]["album"] or Path(rows[0]["folder_path"]).name or "(Untitled Album)"
        display_aa = sorted(distinct_aa)[0] if len(distinct_aa) == 1 else (
            "Multiple Album Artists" if len(distinct_aa) > 1 else (sorted(distinct_artists)[0] if distinct_artists else "(Missing Album Artist)")
        )

        block = AlbumBlock(
            album_key=album_key,
            album=album_title,
            album_artist=display_aa,
            library_root=rows[0]["library_root"],
            folder_path=rows[0]["folder_path"],
            year=min(years) if years else None,
            track_count=len(tracks),
            formats=sorted(formats_set),
            issue_types=sorted(album_issue_types),
            issue_reasons=album_issue_reasons,
            distinct_album_artists=sorted(distinct_aa) if distinct_aa else ["(missing)"],
            distinct_artists=sorted(distinct_artists),
            tracks=tracks,
        )
        album_blocks.append(block)

        # Assign album block to primary artist channel
        anchor_artist = sorted(distinct_aa)[0] if distinct_aa else (sorted(distinct_artists)[0] if distinct_artists else "Unknown Artist")
        anchor_key = normalize_artist_key(anchor_artist) or "unknown"
        albums_by_artist_key[anchor_key].append(block)

    # Build artist channels
    all_artist_keys = set(albums_by_artist_key.keys()) | set(duplicate_issues_by_artist.keys())
    artist_channels: list[ArtistChannel] = []
    for a_key in sorted(all_artist_keys):
        dup_detail = duplicate_issues_by_artist.get(a_key)
        if dup_detail:
            raw_variants = [
                ArtistVariantCount(name=v["name"], track_count=v["track_count"])
                for v in dup_detail.get("variants", [])
            ]
            canonical_display = dup_detail.get("canonical_guess") or (raw_variants[0].name if raw_variants else a_key)
        else:
            v_map = artist_variant_counts.get(a_key, {})
            sorted_v = sorted(v_map.items(), key=lambda kv: (-kv[1], kv[0].lower()))
            raw_variants = [ArtistVariantCount(name=n, track_count=c) for n, c in sorted_v]
            canonical_display = raw_variants[0].name if raw_variants else "Unknown Artist"

        channel_albums = sorted(
            albums_by_artist_key.get(a_key, []),
            key=lambda b: (0 if b.issue_types else 1, b.album.lower()),
        )
        split_count = sum(1 for b in channel_albums if "split_album" in b.issue_types)
        missing_count = artist_missing_counts.get(a_key, 0)
        has_dups = len(raw_variants) > 1 or dup_detail is not None

        channel_issues: set[IssueType] = set()
        if split_count > 0:
            channel_issues.add("split_album")
        if has_dups:
            channel_issues.add("artist_duplicate")
        if missing_count > 0:
            channel_issues.add("missing_album_artist")

        artist_channels.append(
            ArtistChannel(
                artist_key=a_key,
                canonical_display=canonical_display,
                raw_variants=raw_variants,
                variant_count=len(raw_variants),
                track_count=artist_track_counts.get(a_key, sum(b.track_count for b in channel_albums)),
                album_count=len(channel_albums),
                split_album_count=split_count,
                missing_album_artist_count=missing_count,
                has_duplicate_variants=has_dups,
                issue_types=sorted(channel_issues),
                albums=channel_albums,
            )
        )

    artist_channels.sort(
        key=lambda ch: (
            0 if ch.issue_types else 1,
            -len(ch.issue_types),
            -ch.split_album_count,
            ch.canonical_display.lower(),
        )
    )
    album_blocks.sort(
        key=lambda b: (0 if b.issue_types else 1, -len(b.issue_types), b.album.lower())
    )
    return artist_channels, album_blocks


@app.get("/api/health", response_model=HealthResponse)
def health() -> HealthResponse:
    mounts = get_mount_statuses()
    mode = "read-write" if any(m.writable for m in mounts) else "read-only"
    cfg = get_settings()
    return HealthResponse(
        status="ok",
        service="media-medic",
        app_name=cfg.app_name,
        short_name=cfg.app_short,
        pass_stage="mm-pass-1",
        mode=mode,
        db_mode=_db_journal_mode,
        mounts=mounts,
    )


# ---------------------------------------------------------------------------
# MM Pass 1 Endpoints — System Info & Music Folder Sovereignty
# ---------------------------------------------------------------------------


@app.get("/api/system/info", response_model=SystemInfoResponse)
def api_system_info() -> SystemInfoResponse:
    return SystemInfoResponse(**build_system_info())


@app.post("/api/music/scan", response_model=MusicScanResponse)
def api_music_scan() -> MusicScanResponse:
    return MusicScanResponse(**scan_music_sovereignty(db_path=get_db_path()))


@app.get("/api/music/folders", response_model=MusicFoldersResponse)
def api_music_folders(
    role: Optional[str] = Query(None, max_length=64),
    q: str = Query("", max_length=200),
) -> MusicFoldersResponse:
    return MusicFoldersResponse(
        **list_music_folders(db_path=get_db_path(), role=role, q=q)
    )


# ---------------------------------------------------------------------------
# MM Pass 2 Endpoints — Music Anomaly Auditor & Disc/Box-Set Normalization
# ---------------------------------------------------------------------------


@app.post("/api/music/audit/run", response_model=MusicAuditRunResponse)
def api_music_audit_run() -> MusicAuditRunResponse:
    return MusicAuditRunResponse(**run_music_audit(db_path=get_db_path()))


@app.get("/api/music/audit/findings", response_model=MusicAuditFindingsResponse)
def api_music_audit_findings(
    code: Optional[str] = Query(None, max_length=64),
    severity: Optional[str] = Query(None, max_length=16),
    status: str = Query("open", max_length=16),
    q: str = Query("", max_length=200),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
) -> MusicAuditFindingsResponse:
    try:
        payload = list_music_audit_findings(
            db_path=get_db_path(),
            code=code,
            severity=severity,
            status=status,
            q=q,
            page=page,
            page_size=page_size,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return MusicAuditFindingsResponse(**payload)


@app.post("/api/music/audit/findings/{finding_id}/dismiss", response_model=MusicAuditFindingRecord)
def api_dismiss_music_audit_finding(
    finding_id: int,
    payload: Optional[DismissFindingRequest] = None,
) -> MusicAuditFindingRecord:
    req = payload or DismissFindingRequest()
    updated = dismiss_music_audit_finding(
        finding_id,
        reason=req.reason,
        db_path=get_db_path(),
    )
    if updated is None:
        raise HTTPException(status_code=404, detail="Audit finding not found")
    return MusicAuditFindingRecord(**updated)


@app.post("/api/music/audit/findings/{finding_id}/reopen", response_model=MusicAuditFindingRecord)
def api_reopen_music_audit_finding(
    finding_id: int,
) -> MusicAuditFindingRecord:
    updated = reopen_music_audit_finding(
        finding_id,
        db_path=get_db_path(),
    )
    if updated is None:
        raise HTTPException(status_code=404, detail="Audit finding not found")
    return MusicAuditFindingRecord(**updated)


@app.get("/api/music/disc-normalization/preview", response_model=DiscNormalizationPreviewResponse)
def api_disc_normalization_preview(
    mode: DiscModeLiteral = Query("TAG_ONLY"),
    only_actionable: bool = Query(True),
) -> DiscNormalizationPreviewResponse:
    try:
        payload = build_disc_normalization_preview(
            db_path=get_db_path(),
            mode=mode,
            only_actionable=only_actionable,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return DiscNormalizationPreviewResponse(**payload)


@app.post("/api/scan", response_model=ScanRunStatus, status_code=202)
def trigger_scan(background_tasks: BackgroundTasks) -> ScanRunStatus:
    global _active_scan_id
    with _scan_lock:
        if _active_scan_id is not None:
            with db_session() as conn:
                row = conn.execute(
                    "SELECT * FROM scan_runs WHERE id = ?", (_active_scan_id,)
                ).fetchone()
                if row and row["status"] == "running":
                    return _row_to_scan_status(row)

        run_id = create_scan_run(get_db_path())
        _active_scan_id = run_id

    background_tasks.add_task(_background_scan_worker, run_id)
    with db_session() as conn:
        row = conn.execute("SELECT * FROM scan_runs WHERE id = ?", (run_id,)).fetchone()
    return _row_to_scan_status(row)


@app.get("/api/scan/status", response_model=ScanRunStatus)
def scan_status() -> ScanRunStatus:
    with db_session() as conn:
        row = conn.execute("SELECT * FROM scan_runs ORDER BY id DESC LIMIT 1").fetchone()
    return _row_to_scan_status(row)


@app.get("/api/audit/summary", response_model=AuditSummary)
def audit_summary() -> AuditSummary:
    mounts = get_mount_statuses()
    mode = "read-write" if any(m.writable for m in mounts) else "read-only"
    with db_session() as conn:
        last_run_row = conn.execute(
            "SELECT * FROM scan_runs ORDER BY id DESC LIMIT 1"
        ).fetchone()
        completed_id = _get_latest_completed_run_id(conn)
        if completed_id is None:
            return AuditSummary(
                mode=mode,
                last_scan_run=_row_to_scan_status(last_run_row) if last_run_row else None,
                mounts=mounts,
            )

        total_tracks = int(
            conn.execute(
                "SELECT COUNT(*) FROM tracks WHERE scan_run_id = ?", (completed_id,)
            ).fetchone()[0]
        )
        split_albums_count = int(
            conn.execute(
                "SELECT COUNT(*) FROM audit_issues WHERE scan_run_id = ? AND issue_type = 'split_album'",
                (completed_id,),
            ).fetchone()[0]
        )
        missing_aa_count = int(
            conn.execute(
                "SELECT COUNT(*) FROM audit_issues WHERE scan_run_id = ? AND issue_type = 'missing_album_artist'",
                (completed_id,),
            ).fetchone()[0]
        )
        dup_rows = conn.execute(
            "SELECT details_json FROM audit_issues WHERE scan_run_id = ? AND issue_type = 'artist_duplicate'",
            (completed_id,),
        ).fetchall()
        dup_groups = len(dup_rows)
        dup_variants = sum(len(json.loads(r["details_json"]).get("variants", [])) for r in dup_rows)

        channels, albums = _build_audit_views(conn, completed_id)

        return AuditSummary(
            mode=mode,
            total_tracks=total_tracks,
            total_artists=len(channels),
            total_albums=len(albums),
            split_albums_count=split_albums_count,
            duplicate_artist_groups_count=dup_groups,
            duplicate_artist_variants_count=dup_variants,
            missing_album_artist_count=missing_aa_count,
            last_scan_run=_row_to_scan_status(last_run_row) if last_run_row else None,
            mounts=mounts,
        )


@app.get("/api/audit/artists", response_model=AuditArtistsResponse)
def audit_artists(
    filter_type: FilterType = Query("all", alias="filter"),
    q: str = Query("", max_length=200),
) -> AuditArtistsResponse:
    with db_session() as conn:
        completed_id = _get_latest_completed_run_id(conn)
        if completed_id is None:
            return AuditArtistsResponse(items=[], total=0, filter=filter_type, query=q)
        channels, _ = _build_audit_views(conn, completed_id)

    filtered = channels
    if filter_type != "all":
        filtered = [ch for ch in filtered if filter_type in ch.issue_types]
    query_norm = q.strip().lower()
    if query_norm:
        filtered = [
            ch
            for ch in filtered
            if query_norm in ch.canonical_display.lower()
            or any(query_norm in v.name.lower() for v in ch.raw_variants)
            or any(
                query_norm in alb.album.lower() or query_norm in alb.folder_path.lower()
                for alb in ch.albums
            )
        ]

    return AuditArtistsResponse(
        items=filtered, total=len(filtered), filter=filter_type, query=q
    )


@app.get("/api/audit/albums", response_model=AuditAlbumsResponse)
def audit_albums(
    filter_type: FilterType = Query("all", alias="filter"),
    q: str = Query("", max_length=200),
) -> AuditAlbumsResponse:
    with db_session() as conn:
        completed_id = _get_latest_completed_run_id(conn)
        if completed_id is None:
            return AuditAlbumsResponse(items=[], total=0, filter=filter_type, query=q)
        _, albums = _build_audit_views(conn, completed_id)

    filtered = albums
    if filter_type != "all":
        filtered = [b for b in filtered if filter_type in b.issue_types]
    query_norm = q.strip().lower()
    if query_norm:
        filtered = [
            b
            for b in filtered
            if query_norm in b.album.lower()
            or query_norm in b.album_artist.lower()
            or query_norm in b.folder_path.lower()
            or any(
                query_norm in (t.artist or "").lower()
                or query_norm in (t.title or "").lower()
                or query_norm in t.path.lower()
                for t in b.tracks
            )
        ]

    return AuditAlbumsResponse(
        items=filtered, total=len(filtered), filter=filter_type, query=q
    )


# ---------------------------------------------------------------------------
# Pass 2 Endpoints — Normalization Proposals & Canonical Artist Aliases
# ---------------------------------------------------------------------------


@app.post("/api/proposals/generate", response_model=GenerateProposalsResponse)
def api_generate_proposals(
    payload: Optional[GenerateProposalsRequest] = None,
) -> GenerateProposalsResponse:
    req = payload or GenerateProposalsRequest()
    with db_session() as conn:
        return generate_proposals(
            conn,
            similarity_threshold=req.similarity_threshold,
            use_musicbrainz=req.use_musicbrainz,
            use_acoustid=req.use_acoustid,
            preserve_reviewed=req.preserve_reviewed,
        )


@app.get("/api/proposals", response_model=ProposalListResponse)
def api_list_proposals(
    status: ProposalStatusFilter = Query("pending"),
    kind: ProposalKindFilter = Query("all"),
    q: str = Query("", max_length=200),
) -> ProposalListResponse:
    with db_session() as conn:
        return list_proposals(conn, status=status, kind=kind, q=q)


@app.post("/api/proposals/batch-approve", response_model=BatchApproveResponse)
def api_batch_approve_proposals(
    payload: Optional[BatchApproveRequest] = None,
) -> BatchApproveResponse:
    req = payload or BatchApproveRequest()
    with db_session() as conn:
        return batch_approve_proposals(
            conn,
            proposal_ids=req.proposal_ids,
            min_confidence=req.min_confidence,
        )


@app.patch("/api/proposals/{proposal_id}", response_model=ProposalRecord)
def api_patch_proposal(
    proposal_id: int,
    payload: ProposalPatchRequest,
) -> ProposalRecord:
    with db_session() as conn:
        try:
            updated = update_proposal(conn, proposal_id, payload)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if updated is None:
            raise HTTPException(status_code=404, detail="Proposal not found")
        return updated


@app.get("/api/aliases", response_model=AliasesResponse)
def api_list_aliases(q: str = Query("", max_length=200)) -> AliasesResponse:
    with db_session() as conn:
        return list_aliases(conn, q=q)


@app.post("/api/aliases", response_model=ArtistAliasEntry, status_code=201)
def api_create_alias(payload: AliasCreateRequest) -> ArtistAliasEntry:
    with db_session() as conn:
        try:
            return upsert_alias_mapping(
                conn,
                canonical_name=payload.canonical_name,
                alias_name=payload.alias_name,
                source=payload.source,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.patch("/api/aliases/{alias_id}", response_model=ArtistAliasEntry)
def api_update_alias(
    alias_id: int,
    payload: AliasUpdateRequest,
) -> ArtistAliasEntry:
    with db_session() as conn:
        try:
            updated = update_alias_entry(
                conn,
                alias_id=alias_id,
                canonical_name=payload.canonical_name,
                alias_name=payload.alias_name,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if updated is None:
            raise HTTPException(status_code=404, detail="Alias not found")
        return updated


@app.delete("/api/aliases/{alias_id}")
def api_delete_alias(alias_id: int) -> dict[str, bool]:
    with db_session() as conn:
        deleted = delete_alias_entry(conn, alias_id)
        if not deleted:
            raise HTTPException(status_code=404, detail="Alias not found")
        return {"deleted": True}


# ---------------------------------------------------------------------------
# Pass 3 Endpoints — Atomic Batch Execution, Rollback Ledger & Downstream Sync
# ---------------------------------------------------------------------------


@app.get("/api/batches/live")
def api_batches_live() -> dict:
    return get_unified_live_batch(db_path=get_db_path())

@app.get("/api/batches/preflight", response_model=ExecutionPreflightResponse)
def api_batches_preflight() -> ExecutionPreflightResponse:
    with db_session() as conn:
        return build_execution_preflight(conn)


@app.post("/api/batches/execute", response_model=ExecutionBatchRecord, status_code=201)
def api_execute_batch(
    payload: Optional[ExecuteBatchRequest] = None,
) -> ExecutionBatchRecord:
    req = payload or ExecuteBatchRequest()
    with db_session() as conn:
        try:
            try:
                _res = execute_approved_batch(
                    conn,
                    proposal_ids=req.proposal_ids,
                    optimize_artwork=req.optimize_artwork,
                    mirror_control4=req.mirror_control4,
                    relocate_files=req.relocate_files,
                )
                finish_atomic_batch_live(
                    _res.status,
                    batch_id=_res.id,
                    total=_res.total_items,
                    succeeded=_res.succeeded_items,
                    failed=_res.failed_items,
                    art_optimized=_res.artwork_optimized_count,
                )
                return _res
            except Exception as _exc:
                finish_atomic_batch_live("failed", error=str(_exc))
                raise
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/batches", response_model=ExecutionBatchListResponse)
def api_list_batches() -> ExecutionBatchListResponse:
    with db_session() as conn:
        return list_execution_batches(conn)


@app.get("/api/batches/{batch_id}", response_model=ExecutionBatchRecord)
def api_get_batch(batch_id: int) -> ExecutionBatchRecord:
    with db_session() as conn:
        batch = get_execution_batch(conn, batch_id)
        if batch is None:
            raise HTTPException(status_code=404, detail="Execution batch not found")
        return batch


@app.post("/api/batches/{batch_id}/rollback", response_model=RollbackBatchResponse)
def api_rollback_batch(batch_id: int) -> RollbackBatchResponse:
    with db_session() as conn:
        try:
            result = rollback_execution_batch(conn, batch_id)
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if result is None:
            raise HTTPException(status_code=404, detail="Execution batch not found")
        return result


# ---------------------------------------------------------------------------
# MM Pass 3 Endpoints — Safe Music Apply Jobs, Atomic Rollback & Dual Sync
# ---------------------------------------------------------------------------


@app.post("/api/music/apply", response_model=MusicRollbackBatchRecord)
def api_music_apply(
    payload: Optional[MusicApplyRequest] = None,
    wait: Optional[bool] = Query(None),
) -> MusicRollbackBatchRecord:
    req = payload or MusicApplyRequest()
    should_wait = req.wait if wait is None else bool(wait)
    raw_items = (
        [item.model_dump(exclude_none=True) for item in req.items]
        if req.items is not None
        else None
    )
    try:
        batch = start_music_apply_job(
            db_path=get_db_path(),
            items=raw_items,
            finding_ids=req.finding_ids,
            proposal_ids=req.proposal_ids,
            description=req.description,
            relocate_files=req.relocate_files,
            strip_mb_ids=req.strip_mb_ids,
            trigger_jellyfin_refresh_flag=req.trigger_jellyfin_refresh,
            wait=should_wait,
        )
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return MusicRollbackBatchRecord(**batch)


@app.get("/api/music/jobs/{job_id}", response_model=MusicRollbackBatchRecord)
def api_music_job_status(job_id: str) -> MusicRollbackBatchRecord:
    batch = get_music_rollback_batch(
        db_path=get_db_path(),
        job_id=job_id,
        include_items=True,
    )
    if batch is None:
        raise HTTPException(status_code=404, detail="Music apply job not found")
    return MusicRollbackBatchRecord(**batch)


@app.get("/api/music/rollback", response_model=MusicRollbackListResponse)
def api_music_rollback_list(
    limit: int = Query(50, ge=1, le=200),
) -> MusicRollbackListResponse:
    return MusicRollbackListResponse(
        **list_music_rollback_batches(db_path=get_db_path(), limit=limit)
    )


@app.get("/api/music/rollback/{batch_id}", response_model=MusicRollbackBatchRecord)
def api_music_rollback_detail(batch_id: int) -> MusicRollbackBatchRecord:
    batch = get_music_rollback_batch(
        db_path=get_db_path(),
        batch_id=batch_id,
        include_items=True,
    )
    if batch is None:
        raise HTTPException(status_code=404, detail="Music rollback batch not found")
    return MusicRollbackBatchRecord(**batch)


@app.post("/api/music/rollback/{batch_id}", response_model=MusicRollbackExecuteResponse)
def api_music_rollback_execute(batch_id: int) -> MusicRollbackExecuteResponse:
    try:
        result = rollback_music_batch(batch_id, db_path=get_db_path())
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if result is None:
        raise HTTPException(status_code=404, detail="Music rollback batch not found")
    return MusicRollbackExecuteResponse(**result)


@app.post("/api/music/rollback/{batch_id}/resume", response_model=MusicRollbackBatchRecord)
def api_music_rollback_resume(
    batch_id: int,
    wait: bool = Query(False),
) -> MusicRollbackBatchRecord:
    try:
        resumed = resume_music_apply_batch(
            batch_id,
            db_path=get_db_path(),
            wait=wait,
        )
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if resumed is None:
        raise HTTPException(status_code=404, detail="Music rollback batch not found")
    return MusicRollbackBatchRecord(**resumed)


@app.get("/api/sync/status", response_model=SyncStatusResponse)
async def api_sync_status() -> SyncStatusResponse:
    jf_poll = await async_poll_jellyfin_scan_status()
    with db_session() as conn:
        return get_sync_status(conn, poll_jellyfin=False, jellyfin_poll_result=jf_poll)


@app.post("/api/sync/jellyfin/refresh", response_model=JellyfinSyncResponse)
async def api_sync_jellyfin_refresh(
    scope: JellyfinScope = Query("music"),
) -> JellyfinSyncResponse:
    try:
        return await async_trigger_jellyfin_refresh(
            scope=scope,
            db_path=get_db_path(),
            check_active_scan=True,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except JellyfinSyncError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@app.post("/api/sync/jellyfin", response_model=JellyfinSyncResponse)
async def api_sync_jellyfin() -> JellyfinSyncResponse:
    try:
        return await async_trigger_jellyfin_refresh(
            scope="music",
            db_path=get_db_path(),
            check_active_scan=True,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except JellyfinSyncError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@app.post("/api/sync/control4/mark-scanned", response_model=Control4AckResponse)
def api_sync_control4_mark_scanned() -> Control4AckResponse:
    return Control4AckResponse(**mark_control4_scanned(db_path=get_db_path()))


@app.post("/api/sync/control4/rebuild")
def api_sync_control4_rebuild() -> dict:
    db_path = get_db_path()
    try:
        return start_c4_rebuild(
            on_complete=lambda: mark_control4_scanned(db_path=db_path),
            db_path=db_path,
        )
    except C4PreflightError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@app.get("/api/sync/control4/rebuild/status")
def api_sync_control4_rebuild_status() -> dict:
    return get_c4_rebuild_status()


# ---------------------------------------------------------------------------
# MM Pass 4 Routes — Radarr/Sonarr Integration, Video Inspector & Foreign-Film Engine
# ---------------------------------------------------------------------------


@app.post("/api/webhooks/radarr")
async def api_webhook_radarr(
    request: Request,
    payload: dict = Body(...),
) -> dict:
    try:
        verify_webhook_secret(request.headers)
        return handle_radarr_webhook(payload, db_path=get_db_path())
    except PermissionError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/webhooks/sonarr")


@app.post("/api/webhooks/seerr")
async def api_webhook_seerr(
    request: Request,
    payload: dict = Body(...),
) -> dict:
    try:
        verify_webhook_secret(request.headers)
    except PermissionError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc

    event = str(
        payload.get("notification_type")
        or payload.get("event")
        or payload.get("type")
        or "test"
    )
    ev_lower = event.lower()
    if "test" in ev_lower:
        return {"ok": True, "source": "seerr", "event": event, "ignored": "test_notification"}

    media = payload.get("media") if isinstance(payload.get("media"), dict) else {}
    req_info = payload.get("request") if isinstance(payload.get("request"), dict) else {}
    subject = str(
        payload.get("subject")
        or media.get("tmdbId")
        or media.get("tvdbId")
        or payload.get("message")
        or "Seerr Event"
    ).strip()
    media_type = str(media.get("media_type") or payload.get("media_type") or "movie").lower()
    if media_type not in ("movie", "tv"):
        media_type = "tv" if "series" in ev_lower or "tv" in ev_lower else "movie"
    arr_source = "sonarr" if media_type == "tv" else "radarr"
    ext_id = media.get("tvdbId") if media_type == "tv" and media.get("tvdbId") else media.get("tmdbId")

    stage = "seerr_requested"
    status = "active"
    pct = 5.0
    if "fail" in ev_lower or "declin" in ev_lower:
        stage = "failed"
        status = "failed"
        pct = 0.0
    elif "avail" in ev_lower:
        stage = "ready"
        status = "ready"
        pct = 100.0
    elif "approv" in ev_lower:
        stage = "seerr_approved"
        pct = 10.0

    import json, re, sqlite3
    from datetime import datetime, timezone
    from .webhook_tracker import get_event_hub

    def _norm(s: str) -> str:
        s = re.sub(r"[._-]+", " ", s.lower())
        s = re.sub(r"\(\d{4}\)", "", s)
        return re.sub(r"[^a-z0-9]+", " ", s).strip()

    now = datetime.now(timezone.utc).isoformat()
    norm_subject = _norm(subject)
    trace_key = f"seerr:{media_type}:{ext_id or norm_subject or 'unknown'}"

    conn = sqlite3.connect(str(get_db_path()))
    try:
        rows = conn.execute(
            "SELECT id, trace_key, title, media_type, arr_source, stages_json, progress_pct, status FROM pipeline_traces ORDER BY id DESC LIMIT 80"
        ).fetchall()
        matched = None
        for r in rows:
            r_type = str(r[3] or "movie").lower()
            same_type = (r_type == media_type)
            if r[1] == trace_key or (same_type and norm_subject and norm_subject in _norm(str(r[2] or ""))):
                matched = r
                break

        if matched:
            tid, existing_key, _, _, existing_arr, stages_raw, cur_pct, cur_status = matched
            try:
                parsed_stages = json.loads(stages_raw or "{}")
            except Exception:
                parsed_stages = {}
            if isinstance(parsed_stages, dict):
                stages = parsed_stages
            elif isinstance(parsed_stages, list):
                stages = {"history": parsed_stages}
            else:
                stages = {}
            stages["seerr"] = {"event": event, "stage": stage, "arr_source": arr_source, "at": now}
            new_pct = max(float(cur_pct or 0.0), pct)
            new_status = "failed" if status == "failed" else (cur_status or status)
            conn.execute(
                "UPDATE pipeline_traces SET media_type = ?, arr_source = COALESCE(arr_source, ?), current_stage = ?, status = ?, progress_pct = ?, stages_json = ?, updated_at = ? WHERE id = ?",
                (media_type, arr_source, stage, new_status, new_pct, json.dumps(stages), now, tid),
            )
            trace_key = existing_key
        else:
            stages = {"seerr": {"event": event, "stage": stage, "arr_source": arr_source, "at": now}}
            conn.execute(
                """
                INSERT INTO pipeline_traces
                (trace_key, title, media_type, source_client, arr_source, current_stage, status, progress_pct, started_at, updated_at, stages_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (trace_key, subject, media_type, "seerr", arr_source, stage, status, pct, now, now, json.dumps(stages)),
            )
        trace_row = conn.execute(
            "SELECT * FROM pipeline_traces WHERE trace_key = ? ORDER BY id DESC LIMIT 1",
            (trace_key,),
        ).fetchone()
        trace_dict = (
            {col[0]: trace_row[i] for i, col in enumerate(conn.execute("PRAGMA table_info(pipeline_traces)").fetchall())}
            if trace_row is not None
            else None
        )
        conn.commit()
    finally:
        conn.close()

    if trace_dict:
        try:
            from .notifications import get_notification_hub
            get_notification_hub().handle_pipeline_trace_update(trace_dict)
        except Exception:
            pass

    get_event_hub().publish("seerr_event", {
        "trace_key": trace_key,
        "title": subject,
        "media_type": media_type,
        "arr_source": arr_source,
        "event": event,
        "stage": stage,
    })

    return {
        "ok": True,
        "source": "seerr",
        "trace_key": trace_key,
        "event": event,
        "subject": subject,
        "media_type": media_type,
        "arr_source": arr_source,
        "tmdb_id": media.get("tmdbId"),
        "tvdb_id": media.get("tvdbId"),
        "requested_by": req_info.get("requestedBy_username") or payload.get("requestedBy"),
    }


async def api_webhook_seerr(
    request: Request,
    payload: dict = Body(...),
) -> dict:
    try:
        verify_webhook_secret(request.headers)
    except PermissionError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc

    event = str(
        payload.get("notification_type")
        or payload.get("event")
        or payload.get("type")
        or "test"
    )
    ev_lower = event.lower()
    if "test" in ev_lower:
        return {"ok": True, "source": "seerr", "event": event, "ignored": "test_notification"}

    media = payload.get("media") if isinstance(payload.get("media"), dict) else {}
    req_info = payload.get("request") if isinstance(payload.get("request"), dict) else {}
    subject = str(
        payload.get("subject")
        or media.get("tmdbId")
        or payload.get("message")
        or "Seerr Event"
    ).strip()
    media_type = str(media.get("media_type") or payload.get("media_type") or "movie").lower()
    tmdb_id = media.get("tmdbId")

    stage = "seerr_requested"
    status = "active"
    pct = 5.0
    if "fail" in ev_lower or "declin" in ev_lower:
        stage = "failed"
        status = "failed"
        pct = 0.0
    elif "avail" in ev_lower:
        stage = "ready"
        status = "ready"
        pct = 100.0
    elif "approv" in ev_lower:
        stage = "seerr_approved"
        pct = 10.0

    import json, re, sqlite3
    from datetime import datetime, timezone
    from .webhook_tracker import get_event_hub

    def _norm(s: str) -> str:
        s = re.sub(r"[\._\-]+", " ", s.lower())
        s = re.sub(r"\(\d{4}\)", "", s)
        return re.sub(r"[^a-z0-9]+", " ", s).strip()

    now = datetime.now(timezone.utc).isoformat()
    norm_subject = _norm(subject)
    trace_key = f"seerr:{media_type}:{tmdb_id or norm_subject or 'unknown'}"

    conn = sqlite3.connect(str(get_db_path()))
    try:
        rows = conn.execute(
            "SELECT id, trace_key, title, stages_json, progress_pct, status FROM pipeline_traces ORDER BY id DESC LIMIT 50"
        ).fetchall()
        matched = None
        for r in rows:
            if r[1] == trace_key or (norm_subject and norm_subject in _norm(str(r[2] or ""))):
                matched = r
                break

        if matched:
            tid, existing_key, _, stages_raw, cur_pct, cur_status = matched
            try:
                stages = json.loads(stages_raw or "{}")
            except Exception:
                stages = {}
            stages["seerr"] = {"event": event, "stage": stage, "at": now}
            new_pct = max(float(cur_pct or 0.0), pct)
            new_status = "failed" if status == "failed" else (cur_status or status)
            conn.execute(
                "UPDATE pipeline_traces SET current_stage = ?, status = ?, progress_pct = ?, stages_json = ?, updated_at = ? WHERE id = ?",
                (stage, new_status, new_pct, json.dumps(stages), now, tid),
            )
            trace_key = existing_key
        else:
            stages = {"seerr": {"event": event, "stage": stage, "at": now}}
            conn.execute(
                """
                INSERT INTO pipeline_traces
                (trace_key, title, media_type, source_client, current_stage, status, progress_pct, started_at, updated_at, stages_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (trace_key, subject, media_type, "seerr", stage, status, pct, now, now, json.dumps(stages)),
            )
        conn.commit()
    finally:
        conn.close()

    get_event_hub().publish("seerr_event", {
        "trace_key": trace_key,
        "title": subject,
        "media_type": media_type,
        "event": event,
        "stage": stage,
    })

    return {
        "ok": True,
        "source": "seerr",
        "trace_key": trace_key,
        "event": event,
        "subject": subject,
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "requested_by": req_info.get("requestedBy_username") or payload.get("requestedBy"),
    }



import os as _os
import urllib.request as _urlrequest

def _parse_seerr_profile_ids(env_name: str, default: set[int]) -> set[int]:
    raw = _os.environ.get(env_name, "").strip()
    if not raw:
        return default
    ids = {int(x.strip()) for x in raw.split(",") if x.strip().isdigit()}
    return ids or default

def _arr_http_json(url: str, api_key: str, method: str = "GET", body: dict | None = None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = _urlrequest.Request(
        url, data=data, method=method,
        headers={"X-Api-Key": api_key, "Content-Type": "application/json", "Accept": "application/json"},
    )
    with _urlrequest.urlopen(req, timeout=10) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
        return json.loads(raw) if raw.strip() else {}

def _maybe_trigger_seerr_profile_search(payload: dict) -> dict:
    event = str(payload.get("notification_type") or payload.get("eventType") or payload.get("event") or "").upper()
    if event not in {"MEDIA_APPROVED", "MEDIA_AUTO_APPROVED"}:
        return {"triggered": False, "reason": f"ignored_event:{event or 'unknown'}"}
    media = payload.get("media") if isinstance(payload.get("media"), dict) else {}
    mtype = str(media.get("media_type") or payload.get("media_type") or "").lower()
    tmdb_id = media.get("tmdbId") or media.get("tmdb_id")
    tvdb_id = media.get("tvdbId") or media.get("tvdb_id")
    r_url = _os.environ.get("RADARR_URL", "http://radarr:7878").rstrip("/")
    r_key = _os.environ.get("RADARR_API_KEY", "").strip()
    s_url = _os.environ.get("SONARR_URL", "http://sonarr:8989").rstrip("/")
    s_key = _os.environ.get("SONARR_API_KEY", "").strip()
    try:
        if mtype == "movie" and tmdb_id and r_key:
            auto_ids = _parse_seerr_profile_ids("MEDIA_MEDIC_SEERR_AUTO_MOVIE_PROFILES", {4, 6})
            rows = _arr_http_json(f"{r_url}/api/v3/movie?tmdbId={tmdb_id}", r_key)
            mv = rows[0] if isinstance(rows, list) and rows else None
            if not mv:
                return {"triggered": False, "reason": "movie_not_in_radarr"}
            pid = int(mv.get("qualityProfileId") or 0)
            if pid not in auto_ids:
                return {"triggered": False, "reason": f"manual_profile:{pid}"}
            if mv.get("hasFile"):
                return {"triggered": False, "reason": "already_has_file"}
            q = _arr_http_json(f"{r_url}/api/v3/queue?pageSize=100", r_key)
            if any(int(r.get("movieId") or 0) == int(mv["id"]) for r in (q.get("records") or [])):
                return {"triggered": False, "reason": "already_in_queue"}
            cmd = _arr_http_json(f"{r_url}/api/v3/command", r_key, "POST", {"name": "MoviesSearch", "movieIds": [int(mv["id"])]})
            return {"triggered": True, "target": "radarr", "movie_id": mv["id"], "profile_id": pid, "command_id": cmd.get("id")}
        if mtype in {"tv", "series"} and tvdb_id and s_key:
            auto_ids = _parse_seerr_profile_ids("MEDIA_MEDIC_SEERR_AUTO_TV_PROFILES", {4, 6})
            rows = _arr_http_json(f"{s_url}/api/v3/series?tvdbId={tvdb_id}", s_key)
            sr = rows[0] if isinstance(rows, list) and rows else None
            if not sr:
                return {"triggered": False, "reason": "series_not_in_sonarr"}
            pid = int(sr.get("qualityProfileId") or 0)
            if pid not in auto_ids:
                return {"triggered": False, "reason": f"manual_profile:{pid}"}
            st = sr.get("statistics") or {}
            if int(st.get("episodeFileCount") or 0) > 0 and int(st.get("percentOfEpisodes") or 0) >= 100:
                return {"triggered": False, "reason": "series_complete"}
            q = _arr_http_json(f"{s_url}/api/v3/queue?pageSize=100", s_key)
            if any(int(r.get("seriesId") or 0) == int(sr["id"]) for r in (q.get("records") or [])):
                return {"triggered": False, "reason": "already_in_queue"}
            cmd = _arr_http_json(f"{s_url}/api/v3/command", s_key, "POST", {"name": "SeriesSearch", "seriesId": int(sr["id"])})
            return {"triggered": True, "target": "sonarr", "series_id": sr["id"], "profile_id": pid, "command_id": cmd.get("id")}
    except Exception as exc:
        return {"triggered": False, "reason": f"arr_lookup_error:{exc}"}
    return {"triggered": False, "reason": "unsupported_or_missing_ids"}

async def api_webhook_seerr(
    request: Request,
    payload: dict = Body(...),
) -> dict:
    try:
        verify_webhook_secret(request.headers)
    except PermissionError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc

    event = str(
        payload.get("notification_type")
        or payload.get("event")
        or payload.get("type")
        or "test"
    )
    media = payload.get("media") if isinstance(payload.get("media"), dict) else {}
    req_info = payload.get("request") if isinstance(payload.get("request"), dict) else {}
    subject = str(
        payload.get("subject")
        or media.get("tmdbId")
        or payload.get("message")
        or "Seerr Event"
    )
    media_type = str(media.get("media_type") or payload.get("media_type") or "movie")
    tmdb_id = media.get("tmdbId")

    try:
        import sqlite3
        from datetime import datetime, timezone
        from .webhook_tracker import get_event_hub

        db_path = get_db_path()
        now = datetime.now(timezone.utc).isoformat()
        trace_key = f"seerr:{media_type}:{tmdb_id or subject.lower().strip()}"
        stage = "requested"
        ev_lower = event.lower()
        if "fail" in ev_lower or "declin" in ev_lower:
            stage = "failed"
        elif "avail" in ev_lower:
            stage = "ready"
        elif "approv" in ev_lower:
            stage = "queued"

        conn = sqlite3.connect(str(db_path))
        try:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(pipeline_traces)").fetchall()}
            if cols:
                existing = conn.execute(
                    "SELECT id FROM pipeline_traces WHERE trace_key = ?",
                    (trace_key,),
                ).fetchone()
                if existing:
                    conn.execute(
                        "UPDATE pipeline_traces SET stage = ?, updated_at = ? WHERE id = ?",
                        (stage, now, existing[0]),
                    )
                else:
                    conn.execute(
                        "INSERT INTO pipeline_traces (trace_key, title, media_type, source_client, stage, status, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (trace_key, subject, media_type, "seerr", stage, "active" if stage != "failed" else "failed", now),
                    )
                conn.commit()
        finally:
            conn.close()

        get_event_hub().publish("seerr_event", {
            "trace_key": trace_key,
            "title": subject,
            "media_type": media_type,
            "event": event,
            "stage": stage,
        })
    except Exception:
        pass

    profile_search = _maybe_trigger_seerr_profile_search(payload)
    return { "profile_search": profile_search,
        "ok": True,
        "source": "seerr",
        "event": event,
        "subject": subject,
        "media_type": media_type,
        "tmdb_id": tmdb_id,
        "requested_by": req_info.get("requestedBy_username") or payload.get("requestedBy"),
    }

async def api_webhook_sonarr(
    request: Request,
    payload: dict = Body(...),
) -> dict:
    try:
        verify_webhook_secret(request.headers)
        return handle_sonarr_webhook(payload, db_path=get_db_path())
    except PermissionError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/arr/sync", response_model=ArrSyncResponse)
def api_arr_sync() -> ArrSyncResponse:
    return ArrSyncResponse(**sync_arr_libraries(db_path=get_db_path()))


@app.get("/api/arr/events", response_model=ArrEventsResponse)
def api_arr_events(
    source: Optional[str] = Query(default=None),
    limit: int = Query(50, ge=1, le=200),
) -> ArrEventsResponse:
    return ArrEventsResponse(**list_arr_events(source=source, limit=limit, db_path=get_db_path()))


@app.post("/api/video/scan", response_model=VideoScanResponse)
def api_video_scan(
    req: Optional[VideoScanRequest] = Body(default=None),
) -> VideoScanResponse:
    lib = req.library if req else "all"
    force = req.force_reprobe if req else False
    return VideoScanResponse(
        **scan_video_libraries(
            library_filter=lib,
            force_reprobe=force,
            db_path=get_db_path(),
        )
    )


@app.post("/api/video/reprobe", response_model=VideoReprobeResponse)
def api_video_reprobe(
    req: VideoReprobeRequest,
) -> VideoReprobeResponse:
    return VideoReprobeResponse(
        **reprobe_video_files(
            req.video_file_ids,
            db_path=get_db_path(),
        )
    )


@app.get("/api/video/library", response_model=VideoLibraryResponse)
def api_video_library(
    status: Optional[str] = Query(default=None),
    foreign: Optional[bool] = Query(default=None),
    library: Optional[str] = Query(default=None),
    q: str = Query(default=""),
    limit: int = Query(200, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> VideoLibraryResponse:
    return VideoLibraryResponse(
        **list_video_library(
            status=status,
            foreign=foreign,
            library=library,
            q=q,
            limit=limit,
            offset=offset,
            db_path=get_db_path(),
        )
    )


@app.get("/api/video/{video_id}/plan")
def api_video_plan(
    video_id: int,
    keep_lossless: Optional[bool] = Query(default=None),
    default_audio: Optional[str] = Query(default=None),
) -> dict:
    plan = get_video_plan(
        video_id,
        keep_lossless=keep_lossless,
        foreign_default_audio=default_audio,
        db_path=get_db_path(),
    )
    if plan is None:
        raise HTTPException(status_code=404, detail="Video file not found")
    return plan


@app.patch("/api/video/{video_id}/origin")
@app.post("/api/video/files/{video_id}/confirm-origin")
def api_video_override_origin(
    video_id: int,
    req: VideoOriginOverrideRequest,
) -> dict:
    try:
        updated = override_video_origin(
            video_id,
            origin_lang=req.origin_lang,
            default_audio=req.default_audio,
            db_path=get_db_path(),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if updated is None:
        raise HTTPException(status_code=404, detail="Video file not found")
    return updated


@app.get("/api/settings/runtime")
def api_get_runtime_settings() -> dict:
    return redact_settings_for_api(get_settings())


@app.patch("/api/settings/runtime")
def api_patch_runtime_settings(payload: dict = Body(...)) -> dict:
    try:
        _apply_runtime_settings_patch(get_db_path(), payload)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    get_prowlarr_watchdog_scheduler().notify_config_changed()
    get_download_bridge().notify_config_changed()
    return redact_settings_for_api(get_settings())


# ---------------------------------------------------------------------------
# MM Pass 5 Routes — Video Remux & Conversion Worker, Rollback & Backup Cleanup
# ---------------------------------------------------------------------------


@app.post("/api/video/jobs", response_model=VideoJobCreateResponse)
def api_create_video_jobs(req: VideoJobCreateRequest):
    ids = req.resolved_ids()
    if not ids:
        raise HTTPException(status_code=400, detail="Provide at least one video_file_id")
    try:
        result = enqueue_video_jobs(
            ids,
            allow_video_transcode=req.allow_video_transcode,
            hw_accel=req.hw_accel,
            keep_lossless=req.keep_lossless,
            foreign_default_audio=req.foreign_default_audio,
            db_path=get_db_path(),
        )
        return VideoJobCreateResponse(**result)
    except InsufficientDiskSpaceError as exc:
        return JSONResponse(
            status_code=507,
            content={
                "detail": str(exc),
                "error_code": exc.error_code,
                "preflight": exc.preflight,
            },
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/video/jobs", response_model=VideoJobListResponse)
def api_list_video_jobs(
    status: Optional[str] = Query(default=None),
    limit: int = Query(100, ge=1, le=500),
) -> VideoJobListResponse:
    return VideoJobListResponse(
        **list_video_jobs(status=status, limit=limit, db_path=get_db_path())
    )


@app.get("/api/video/jobs/{job_id}", response_model=VideoJobRecord)
def api_get_video_job(job_id: int) -> VideoJobRecord:
    job = get_video_job(job_id, db_path=get_db_path())
    if job is None:
        raise HTTPException(status_code=404, detail="Video job not found")
    return VideoJobRecord(**job)


@app.post("/api/video/jobs/{job_id}/cancel", response_model=VideoJobRecord)
async def api_cancel_video_job(job_id: int) -> VideoJobRecord:
    try:
        job = await get_video_worker().cancel_job(job_id, db_path=get_db_path())
        return VideoJobRecord(**job)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/video/jobs/{job_id}/rollback", response_model=VideoJobRollbackResponse)
def api_rollback_video_job(job_id: int) -> VideoJobRollbackResponse:
    try:
        result = rollback_video_job(job_id, db_path=get_db_path())
        return VideoJobRollbackResponse(**result)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc



@app.get("/api/video/backups/prefs")
def api_get_video_backup_prefs() -> dict:
    enabled = get_auto_wipe_backup_pref()
    return {
        "auto_wipe_swap_backups": enabled,
        "auto_wipe_backup_after_swap": enabled,
        "backups_usage": get_staging_backups_usage(),
    }


@app.put("/api/video/backups/prefs")
def api_set_video_backup_prefs(payload: dict) -> dict:
    if "auto_wipe_swap_backups" in payload:
        enabled = bool(payload.get("auto_wipe_swap_backups", False))
    else:
        enabled = bool(payload.get("auto_wipe_backup_after_swap", False))
    return set_auto_wipe_backup_pref(enabled)


@app.get("/api/video/backups/usage")
def api_get_video_backups_usage() -> dict:
    return get_staging_backups_usage()


@app.delete("/api/video/backups/purge")
def api_purge_video_backups() -> dict:
    return purge_all_video_backups(db_path=get_db_path())

@app.delete("/api/video/jobs/{job_id}/backup", response_model=VideoJobBackupDeleteResponse)
def api_delete_video_job_backup(job_id: int) -> VideoJobBackupDeleteResponse:
    try:
        result = delete_job_backup(job_id, db_path=get_db_path())
        return VideoJobBackupDeleteResponse(**result)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


# ---------------------------------------------------------------------------
# MM Pass 9 Routes — Stack Audit, Gatekeeper Provisioner & Path-Map Tester
# ---------------------------------------------------------------------------


@app.get("/api/stack/audit")
@app.get("/api/stack/status")
def api_stack_audit() -> dict:
    return audit_stack_health(settings=get_settings(), db_path=get_db_path())


@app.post("/api/stack/provision")
def api_stack_provision(req: StackProvisionRequest = Body(default_factory=StackProvisionRequest)) -> dict:
    return provision_stack(
        settings=get_settings(),
        db_path=get_db_path(),
        dry_run=req.dry_run,
        enforce_gatekeeper=req.enforce_gatekeeper,
        enforce_webhooks=req.enforce_webhooks,
        normalize_sonarr_seasons=req.normalize_sonarr_seasons,
        actor=req.actor,
    )


@app.post("/api/stack/path-maps/test")
def api_stack_test_path_map(req: PathMapTestRequest) -> dict:
    try:
        return test_arr_path_mapping(
            req.path,
            library_type=req.library_type,
            settings=get_settings(),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/stack/history", response_model=StackProvisionHistoryResponse)
def api_stack_history(limit: int = Query(50, ge=1, le=200)) -> StackProvisionHistoryResponse:
    return StackProvisionHistoryResponse(
        **list_stack_provision_history(db_path=get_db_path(), limit=limit)
    )


# ---------------------------------------------------------------------------
# MM Pass 10 Routes — Native Cross-Platform Prowlarr Indexer Watchdog
# ---------------------------------------------------------------------------


@app.get("/api/watchdog/prowlarr/status")
async def api_prowlarr_watchdog_status() -> dict:
    return await get_prowlarr_watchdog_status(
        db_path=get_db_path(),
        settings=get_settings(),
        scheduler=get_prowlarr_watchdog_scheduler(),
    )


@app.post("/api/watchdog/prowlarr/run")
async def api_prowlarr_watchdog_run(
    req: ProwlarrWatchdogRunRequest = Body(default_factory=ProwlarrWatchdogRunRequest),
) -> dict:
    return await get_prowlarr_watchdog_scheduler().trigger_sweep(
        trigger_source="manual",
        dry_run=req.dry_run,
        auto_reenable_probe=req.auto_reenable_probe,
        db_path=get_db_path(),
        settings=get_settings(),
    )


@app.get("/api/watchdog/prowlarr/history")
def api_prowlarr_watchdog_history(
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
    events_limit: int = Query(100, ge=1, le=500),
    outcome: Optional[str] = Query(default=None),
) -> dict:
    return get_prowlarr_watchdog_history(
        db_path=get_db_path(),
        limit=limit,
        offset=offset,
        events_limit=events_limit,
        outcome=outcome,
    )


@app.post("/api/watchdog/prowlarr/indexers/{indexer_id}/reenable")
async def api_prowlarr_watchdog_reenable(
    indexer_id: int,
    req: ProwlarrWatchdogReenableRequest = Body(default_factory=ProwlarrWatchdogReenableRequest),
) -> dict:
    result = await reenable_prowlarr_indexer(
        indexer_id,
        test_first=req.test_first,
        db_path=get_db_path(),
        settings=get_settings(),
    )
    if result.get("status") == "not_found":
        raise HTTPException(status_code=404, detail=result.get("reason") or "Indexer not found")
    return result


@app.patch("/api/watchdog/prowlarr/config")
def api_prowlarr_watchdog_patch_config(req: ProwlarrWatchdogConfigPatch) -> dict:
    patch_payload: dict = {}
    if req.enabled is not None:
        patch_payload["prowlarr_watchdog_enabled"] = req.enabled
    if req.interval_minutes is not None:
        patch_payload["prowlarr_watchdog_interval_minutes"] = req.interval_minutes
    if req.timeout_seconds is not None:
        patch_payload["prowlarr_watchdog_timeout_seconds"] = req.timeout_seconds
    if req.protect_usenet is not None:
        patch_payload["prowlarr_watchdog_protect_usenet"] = req.protect_usenet
    if req.protected_names is not None:
        patch_payload["prowlarr_watchdog_protected_names"] = req.protected_names
    if req.auto_reenable_probe is not None:
        patch_payload["prowlarr_watchdog_auto_reenable_probe"] = req.auto_reenable_probe

    try:
        _apply_runtime_settings_patch(get_db_path(), patch_payload)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    scheduler = get_prowlarr_watchdog_scheduler()
    scheduler.notify_config_changed()
    return {
        "ok": True,
        "config": get_watchdog_config_dict(get_settings()),
        "scheduler": scheduler.get_state(),
    }


# ---------------------------------------------------------------------------
# MM Pass 11 Routes — Download Client Bridge & Unified Pipeline Tracer
# ---------------------------------------------------------------------------


@app.get("/api/pipeline/traces")
def api_pipeline_traces(
    status: Optional[str] = Query(default=None),
    media_type: Optional[str] = Query(default=None),
    active_only: bool = Query(default=False),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict:
    return list_pipeline_traces(
        db_path=get_db_path(),
        status=status,
        media_type=media_type,
        active_only=active_only,
        limit=limit,
        offset=offset,
    )


@app.get("/api/pipeline/traces/{trace_id}")
def api_pipeline_trace_detail(trace_id: int) -> dict:
    detail = get_pipeline_trace_detail(trace_id, db_path=get_db_path())
    if detail is None:
        raise HTTPException(status_code=404, detail=f"Pipeline trace id={trace_id} not found")
    return detail


@app.get("/api/pipeline/downloads")
async def api_pipeline_downloads() -> dict:
    return await get_download_bridge().get_live_downloads_snapshot(
        db_path=get_db_path(),
        settings=get_settings(),
    )


@app.post("/api/pipeline/download-complete")
async def api_pipeline_download_complete(
    request: Request,
    req: DownloadCompleteWebhookRequest = Body(default_factory=DownloadCompleteWebhookRequest),
) -> dict:
    cfg = get_settings()
    try:
        verify_webhook_secret(request.headers, settings=cfg)
    except PermissionError as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc

    return await get_download_bridge().handle_download_complete_webhook(
        client_type=req.client,
        external_id=req.external_id,
        title=req.title,
        category=req.category,
        status=req.status,
        target_arr=req.target_arr,
        settle_delay_seconds=req.settle_delay_seconds,
        db_path=get_db_path(),
        settings=cfg,
    )


@app.get("/api/pipeline/hook-scripts/{client}")
def api_pipeline_hook_script(
    client: str,
    raw: bool = Query(default=False),
):
    try:
        bundle = generate_portable_hook_script(client, settings=get_settings())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    if raw:
        return PlainTextResponse(
            content=bundle["script"],
            media_type="text/plain; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="{bundle["filename"]}"'
            },
        )
    return bundle


# ---------------------------------------------------------------------------
# MM Pass 12 Routes — Multi-Channel Notifications & Unified Resumable SSE Hub
# ---------------------------------------------------------------------------


@app.get("/api/pipeline/live")
async def api_pipeline_live(
    request: Request,
    poll_interval: float = Query(1.0, ge=0.25, le=10.0),
    once: bool = Query(False),
    last_event_id: Optional[int] = Query(default=None, ge=0),
) -> StreamingResponse:
    resolved_last_id = _parse_last_event_id(
        request.headers.get("last-event-id") if request is not None else None,
        last_event_id,
    )
    return StreamingResponse(
        webhook_live_event_generator(
            db_path=get_db_path(),
            poll_interval=poll_interval,
            once=once,
            last_event_id=resolved_last_id,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/api/notifications/config")
def api_notifications_get_config() -> dict:
    return redact_notification_config_for_api(get_settings())


@app.patch("/api/notifications/config")
def api_notifications_patch_config(req: NotificationConfigPatch) -> dict:
    patch_payload = req.model_dump(exclude_none=True)
    try:
        _apply_runtime_settings_patch(get_db_path(), patch_payload)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return redact_notification_config_for_api(get_settings())


@app.post("/api/notifications/test")
async def api_notifications_test(
    req: NotificationTestRequest = Body(default_factory=NotificationTestRequest),
) -> dict:
    try:
        return await get_notification_hub().send_test_notification(
            channel=req.channel,
            animate=req.animate,
            db_path=get_db_path(),
            settings=get_settings(),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/api/notifications/deliveries")
def api_notifications_deliveries(
    channel: Optional[str] = Query(default=None),
    status: Optional[str] = Query(default=None),
    trace_id: Optional[str] = Query(default=None),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> dict:
    return list_notification_deliveries(
        db_path=get_db_path(),
        channel=channel,
        status=status,
        trace_id=trace_id,
        limit=limit,
        offset=offset,
    )


# ---------------------------------------------------------------------------
# MM Pass 13 Routes — Safe Archive-Before-Clear Queue & History Maintenance
# ---------------------------------------------------------------------------


@app.post("/api/maintenance/clear")
def api_maintenance_clear(req: MaintenanceClearRequest) -> dict:
    try:
        return archive_and_clear_list(
            req.scope,
            include_queued=req.include_queued,
            actor=req.actor,
            note=req.note,
            db_path=get_db_path(),
            settings=get_settings(),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except OSError as exc:
        raise HTTPException(status_code=500, detail=f"Archive log write failed: {exc}") from exc


@app.get("/api/maintenance/archives")
def api_maintenance_archives(
    scope: Optional[str] = Query(default=None),
    limit: int = Query(50, ge=1, le=200),
) -> dict:
    return list_archive_logs(scope=scope, limit=limit, db_path=get_db_path())


@app.get("/api/maintenance/archives/{filename:path}")
def api_maintenance_archive_detail(
    filename: str,
    request: Request,
    download: bool = Query(default=False),
):
    raw_path = request.scope.get("raw_path")
    raw_tail = ""
    if isinstance(raw_path, (bytes, bytearray)):
        raw_str = raw_path.decode("utf-8", errors="ignore").split("?", 1)[0]
        prefix = "/api/maintenance/archives/"
        if prefix in raw_str:
            raw_tail = raw_str.split(prefix, 1)[1]
    raw_tail_lower = raw_tail.lower()
    if (
        not filename
        or ".." in filename
        or "/" in filename
        or "\\" in filename
        or ".." in raw_tail
        or "/" in raw_tail
        or "\\" in raw_tail
        or "%2f" in raw_tail_lower
        or "%5c" in raw_tail_lower
        or "%2e%2e" in raw_tail_lower
    ):
        raise HTTPException(status_code=400, detail="Invalid archive log filename")
    try:
        entry = read_archive_log(filename, db_path=get_db_path())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    if download:
        return PlainTextResponse(
            content=json.dumps(entry["content"], indent=2, ensure_ascii=False) + "\n",
            media_type="application/json; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="{entry["filename"]}"'
            },
        )
    return entry


@app.api_route(
    "/api/{rest:path}",
    methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
    include_in_schema=False,
)
@app.api_route(
    "/api",
    methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
    include_in_schema=False,
)
def api_not_found(rest: str = ""):
    raise HTTPException(status_code=404, detail="Not Found")


# Mount built React/Vite SPA static bundle in production container
_static_dir = resolve_static_dir()
if _static_dir.exists() and (_static_dir / "index.html").exists():
    assets_dir = _static_dir / "assets"
    if assets_dir.exists():
        app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="assets")

    @app.get("/{full_path:path}")
    def serve_spa(full_path: str):
        normalized = full_path.lstrip("/")
        if normalized == "api" or normalized.startswith("api/"):
            raise HTTPException(status_code=404, detail="Not Found")
        candidate = (_static_dir / normalized).resolve()
        try:
            candidate.relative_to(_static_dir.resolve())
            if candidate.is_file():
                return FileResponse(str(candidate))
        except ValueError:
            pass
        return FileResponse(str(_static_dir / "index.html"))
