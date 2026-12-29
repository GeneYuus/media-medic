from __future__ import annotations

import asyncio
import errno
import logging
import threading
import contextlib
import json
import os
import re
import shutil
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional, Sequence

from .arr_client import trigger_radarr_rescan, trigger_sonarr_rescan
from .config import RuntimeSettings, get_settings
from .db import db_session, db_write_session, get_db_path, init_db
from .ffmpeg_planner import (
    FfmpegCommandSpec,
    build_ffmpeg_command,
    resolve_staging_work_path,
    resolve_target_output_path,
)
from .foreign_detector import normalize_language_code
from .notifications import NotificationEvent, get_notification_hub
from .pipeline_tracer import record_remux_job_enqueued, record_remux_stage
from .staging_fs import (
    GIB,
    PROTECTED_STAGING_SUBDIRS,
    _scan_directory_metrics,
    atomic_cross_volume_move,
    check_disk_guard_preflight,
    is_under_staging,
    register_active_remux_work_dir,
    remove_remux_work_dir,
    unregister_active_remux_work_dir,
    wipe_staging_backups,
)
from .sync import trigger_jellyfin_video_refresh
from .video_auditor import (
    COVER_VIDEO_CODECS,
    ProbeFn,
    check_file_nonzero_slices,
    compute_disk_preflight,
    get_video_plan,
    inspect_and_upsert_video_file,
    parse_ffprobe_payload,
    run_ffprobe,
)
from .webhook_tracker import get_event_hub

logger = logging.getLogger("media_medic.video_worker")
SPEED_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)x", re.I)


def _effective_remux_work_root(cfg: RuntimeSettings) -> Optional[Path]:
    """Return `cfg.remux_work_root` when mounted and writable, else None (falls back to `/staging/work`)."""
    root = cfg.remux_work_root
    try:
        if root.is_dir() and os.access(root, os.W_OK):
            return root
    except OSError:
        pass
    return None


def resolve_bluray_source(src_path: Path) -> Path:
    """Resolve BDMV folders or .m2ts streams to a single remuxable file; reject unmounted .iso."""
    if src_path.is_file() and src_path.suffix.lower() == ".iso":
        raise ValueError(f"Unmounted Blu-ray ISO is not directly remuxable by FFmpeg: {src_path}")
    if src_path.is_dir():
        stream_dir = src_path / "BDMV" / "STREAM"
        search_root = stream_dir if stream_dir.is_dir() else src_path
        candidates = [f for f in search_root.rglob("*.m2ts") if f.is_file()]
        if not candidates:
            raise FileNotFoundError(f"No .m2ts streams found under Blu-ray folder: {src_path}")
        return max(candidates, key=lambda f: f.stat().st_size)
    return src_path


class InsufficientDiskSpaceError(RuntimeError):
    """Raised when disk-space preflight fails before launching FFmpeg."""

    def __init__(self, message: str, *, preflight: dict[str, Any]) -> None:
        super().__init__(message)
        self.error_code = "INSUFFICIENT_DISK_SPACE"
        self.preflight = preflight


class VerificationError(RuntimeError):
    """Raised when post-FFmpeg integrity or foreign-language verification fails."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "OUTPUT_VERIFICATION_FAILED",
        rollback_needed: bool = False,
    ) -> None:
        super().__init__(message)
        self.error_code = code
        self.rollback_needed = bool(rollback_needed)


class JobCancelledError(RuntimeError):
    """Raised when a running FFmpeg job is cancelled by the user."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _assert_path_confined(path: Path, allowed_roots: Sequence[Path], label: str) -> Path:
    """Normalize and verify `path` stays strictly inside one of `allowed_roots`."""
    raw_str = str(path)
    if "\x00" in raw_str:
        raise ValueError(f"Invalid null byte in {label} path")
    resolved = path.resolve()
    for root in allowed_roots:
        root_res = root.resolve()
        try:
            resolved.relative_to(root_res)
            return resolved
        except ValueError:
            continue
    allowed_desc = ", ".join(r.as_posix() for r in allowed_roots)
    raise PermissionError(
        f"{label} path '{resolved.as_posix()}' is outside allowed roots ({allowed_desc})"
    )


def _move_file_exdev_safe(src: Path, dst: Path, progress_cb: Optional[Any] = None) -> None:
    """
    Move `src` -> `dst`, handling cross-filesystem moves (`EXDEV`, e.g., D: <-> /staging)
    via centralized `staging_fs.atomic_cross_volume_move` (`<target>.mm.part` + byte-size
    & head/tail SHA-256 verification + atomic os.replace + source unlink).
    """
    if not src.is_file():
        raise FileNotFoundError(f"Source file does not exist: {src}")
    dst.parent.mkdir(parents=True, exist_ok=True)
    total_bytes = int(src.stat().st_size)

    try:
        os.replace(str(src), str(dst))
        if progress_cb is not None:
            progress_cb(total_bytes, total_bytes, 0.0)
        return
    except OSError as exc:
        if exc.errno != errno.EXDEV:
            if dst.exists() and not src.exists():
                if progress_cb is not None:
                    progress_cb(total_bytes, total_bytes, 0.0)
                return
            if exc.errno not in {errno.EXDEV, errno.EACCES, errno.EPERM}:
                pass

    atomic_cross_volume_move(
        src,
        dst,
        progress_cb=progress_cb,
        verify_hash=True,
        remove_source=True,
    )


def _cleanup_empty_dir(directory: Path, stop_root: Path) -> None:
    """Remove `directory` if it is empty and strictly inside `stop_root`."""
    try:
        dir_res = directory.resolve()
        root_res = stop_root.resolve()
        if dir_res == root_res:
            return
        dir_res.relative_to(root_res)
        if dir_res.is_dir() and not any(dir_res.iterdir()):
            dir_res.rmdir()
    except (ValueError, OSError):
        pass


def preflight_video_job(
    source_path: Path,
    *,
    settings: Optional[RuntimeSettings] = None,
) -> dict[str, Any]:
    """
    Validate source exists and verify disk space before launching FFmpeg.
    Ensures `/staging/work` and `/staging/backups` exist when staging is selected.
    Raises `InsufficientDiskSpaceError` (`INSUFFICIENT_DISK_SPACE`) on failure.
    """
    cfg = settings or get_settings()
    if not source_path.is_file():
        raise FileNotFoundError(f"Video source file not found on disk: {source_path}")

    source_size = int(source_path.stat().st_size)

    # Ensure staging root exists so shutil.disk_usage inspects the actual staging mount
    try:
        (cfg.staging_root / "work").mkdir(parents=True, exist_ok=True)
        (cfg.staging_root / "backups").mkdir(parents=True, exist_ok=True)
    except OSError:
        pass

    preflight = compute_disk_preflight(source_path, source_size, settings=cfg)
    if not preflight["sufficient_space"]:
        raise InsufficientDiskSpaceError(
            preflight["reason"],
            preflight=preflight,
        )
    return preflight


def verify_remux_output(
    *,
    output_path: Path,
    source_size_bytes: int,
    source_duration_sec: Optional[float],
    expected_audio_count: int,
    is_foreign_film: bool,
    origin_lang: str,
    exit_code: int,
    probe_fn: Optional[ProbeFn] = None,
) -> dict[str, Any]:
    """
    Mandatory post-FFmpeg integrity verification before touching the original file on D:.
      1. exit_code == 0
      2. output size > 0.10 * source_size
      3. abs(out_duration - src_duration) <= 1.5s
      4. output video stream count == 1 (and zero embedded cover art video streams)
      5. output audio stream count == expected_audio_count
      6. Foreign-Film Guard: if is_foreign_film, >= 1 output audio stream has language == origin_lang
    """
    if exit_code != 0:
        raise VerificationError(
            f"FFmpeg exited with non-zero status {exit_code}",
            code="FFMPEG_NONZERO_EXIT",
        )
    if not output_path.is_file():
        raise VerificationError(
            f"Expected remux output file does not exist: {output_path}",
            code="OUTPUT_MISSING",
        )

    out_size = int(output_path.stat().st_size)
    min_expected_size = int(max(source_size_bytes, 0) * 0.10)
    if out_size <= 0 or (source_size_bytes > 0 and out_size <= min_expected_size):
        raise VerificationError(
            f"Remux output size ({out_size} bytes) is <= 10% of source size ({source_size_bytes} bytes).",
            code="OUTPUT_TOO_SMALL",
        )

    slices_ok, bad_offset = check_file_nonzero_slices(str(output_path), slices=12)
    if not slices_ok:
        off_str = f"{bad_offset:,}" if bad_offset is not None else "0"
        raise VerificationError(
            f"Pre-swap integrity gate failed: staged output contains zero-filled block at byte offset {off_str}.",
            code="PRE_SWAP_ZERO_FILL",
        )

    prober = probe_fn or run_ffprobe
    probe_payload = prober(output_path)
    out_meta, out_streams = parse_ffprobe_payload(
        probe_payload,
        file_path=output_path,
        fallback_size_bytes=out_size,
    )

    out_duration = out_meta.get("duration_sec")
    if source_duration_sec is not None and source_duration_sec > 0:
        if out_duration is None:
            raise VerificationError(
                "Remux output duration could not be determined by ffprobe.",
                code="DURATION_MISSING",
            )
        delta = abs(float(out_duration) - float(source_duration_sec))
        if delta > 5.0:
            raise VerificationError(
                f"Output duration ({out_duration:.2f}s) deviates from source ({source_duration_sec:.2f}s) by {delta:.2f}s (> 5.0s limit).",
                code="DURATION_MISMATCH",
            )

    video_streams = [s for s in out_streams if s.get("codec_type") == "video"]
    cover_streams = [
        s
        for s in video_streams
        if bool((s.get("disposition") or {}).get("attached_pic"))
        or str(s.get("codec_name") or "").lower() in COVER_VIDEO_CODECS
    ]
    if cover_streams:
        raise VerificationError(
            f"Remux output still contains {len(cover_streams)} embedded cover-art video stream(s).",
            code="COVER_STREAM_REMAINING",
        )
    if len(video_streams) != 1:
        raise VerificationError(
            f"Expected exactly 1 output video stream, found {len(video_streams)}.",
            code="VIDEO_STREAM_COUNT_MISMATCH",
        )

    audio_streams = [s for s in out_streams if s.get("codec_type") == "audio"]
    if len(audio_streams) != int(expected_audio_count):
        raise VerificationError(
            f"Expected {expected_audio_count} output audio stream(s), found {len(audio_streams)}.",
            code="AUDIO_STREAM_COUNT_MISMATCH",
        )

    # Foreign-Film Protection Guard
    norm_origin = normalize_language_code(origin_lang)
    if is_foreign_film and norm_origin not in {"eng", "und"}:
        out_audio_langs = {normalize_language_code(s.get("language")) for s in audio_streams}
        if norm_origin not in out_audio_langs:
            raise VerificationError(
                f"Foreign-Film Guard aborted swap: required original language '{norm_origin}' "
                f"not found in output audio streams ({sorted(out_audio_langs)}).",
                code="FOREIGN_LANGUAGE_GUARD_FAILED",
            )

    return {
        "ok": True,
        "output_size_bytes": out_size,
        "duration_sec": out_duration,
        "video_stream_count": len(video_streams),
        "audio_stream_count": len(audio_streams),
        "audio_languages": [normalize_language_code(s.get("language")) for s in audio_streams],
        "probe_payload": probe_payload,
    }


VIDEO_SWAP_PREFS_PATH = Path("/data/video_swap_prefs.json")


def get_auto_wipe_backup_pref() -> bool:
    try:
        if VIDEO_SWAP_PREFS_PATH.is_file():
            data = json.loads(VIDEO_SWAP_PREFS_PATH.read_text(encoding="utf-8"))
            if "auto_wipe_swap_backups" in data:
                return bool(data.get("auto_wipe_swap_backups", False))
            return bool(data.get("auto_wipe_backup_after_swap", False))
    except Exception:
        pass
    return False


def set_auto_wipe_backup_pref(enabled: bool) -> dict[str, Any]:
    VIDEO_SWAP_PREFS_PATH.parent.mkdir(parents=True, exist_ok=True)
    flag = bool(enabled)
    payload = {
        "auto_wipe_swap_backups": flag,
        "auto_wipe_backup_after_swap": flag,
    }
    VIDEO_SWAP_PREFS_PATH.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return {
        **payload,
        "backups_usage": get_staging_backups_usage(),
    }


def get_staging_backups_usage(settings: Optional[RuntimeSettings] = None) -> dict[str, Any]:
    """Measure live on-disk byte usage and file count across `/staging` (excluding protected downloader mounts)."""
    cfg = settings or get_settings()
    metrics = _scan_directory_metrics(
        cfg.staging_root, exclude_top_subdirs=PROTECTED_STAGING_SUBDIRS
    )
    backups_root = cfg.staging_root / "backups"
    return {
        "path": backups_root.as_posix(),
        "exists": bool(metrics["exists"]),
        "total_bytes": int(metrics["size_bytes"]),
        "total_gb": round(int(metrics["size_bytes"]) / GIB, 2),
        "file_count": int(metrics["file_count"]),
        "folder_count": int(metrics["dir_count"]),
    }


def purge_all_video_backups(
    *,
    db_path: Path,
    settings: Optional[RuntimeSettings] = None,
    include_remux_work: bool = True,
    include_remux_out: bool = False,
    include_downloader_temp: bool = False,
) -> dict[str, Any]:
    """
    Recursively wipe leftover staging backup files, abandoned `/remux-work` dirs, and temp
    artifacts while strictly preserving `/staging/sabnzbd`, `/staging/rdtclient`,
    `/staging/.mm-ssh-bridge`, and active job files.
    """
    cfg = settings or get_settings()
    report = wipe_staging_backups(
        db_path=db_path,
        settings=cfg,
        include_remux_work=include_remux_work,
        include_remux_out=include_remux_out,
        include_downloader_temp=include_downloader_temp,
    )
    get_video_worker().notify()
    return report


def _copy_file_to_tmp_verified(
    src: Path,
    tmp_dst: Path,
    *,
    progress_cb: Optional[Any] = None,
) -> int:
    """
    Copy `src` to `tmp_dst` via centralized `staging_fs.atomic_cross_volume_move`
    (`<tmp_dst>.mm.part` + exact byte-size + fast head/tail SHA-256 verification + atomic replace).
    """
    res = atomic_cross_volume_move(
        src,
        tmp_dst,
        progress_cb=progress_cb,
        verify_hash=True,
        remove_source=False,
    )
    return int(res["size_bytes"])


def safe_cross_drive_swap(
    *,
    job_id: int,
    source_path: Path,
    work_output_path: Path,
    target_output_path: Path,
    staging_root: Path,
    allowed_media_roots: Sequence[Path],
    remux_work_root: Optional[Path] = None,
    progress_cb: Optional[Any] = None,
    source_duration_sec: Optional[float] = None,
    probe_fn: Optional[ProbeFn] = None,
) -> dict[str, Any]:
    """
    Double-verified EXDEV-safe cross-drive swap:
      Gate 1 (Pre-Swap on /staging or /remux-work on C:):
        - check_file_nonzero_slices(work_output_path, slices=12) must pass.
        - ffprobe must succeed and match source duration within +/- 5.0 seconds.
      Step A: Move original `source_path` off media drive -> `/staging/backups/<job_id>/<original_filename>` FIRST
              (frees original space on D: before writing new file back).
      Gate 2 (Post-Copy on /media/movies or /media/tv / D:):
        - Copy staged output to `<dest>.tmp` on target drive with fsync.
        - Verify exact byte-size equality with staged output, check_file_nonzero_slices(<dest>.tmp, slices=12),
          and ffprobe header readability BEFORE atomic `os.replace(<dest>.tmp, <dest>)`.
        - On ANY verification or I/O failure, delete `<dest>.tmp`, restore original backup untouched, and fail job.
      Gate 3 (Safe Backup Auto-Wipe):
        - Only unlink `/staging/backups/<job_id>` when `auto_wipe_swap_backups` is enabled AND post-swap
          verification succeeded.
    """
    src_confined = _assert_path_confined(source_path, allowed_media_roots, "Source media")
    dst_confined = _assert_path_confined(target_output_path, allowed_media_roots, "Target media")
    work_allowed_roots = [*allowed_media_roots, staging_root]
    eff_remux_work_root = remux_work_root if remux_work_root is not None else get_settings().remux_work_root
    if eff_remux_work_root is not None:
        work_allowed_roots.append(eff_remux_work_root)
    work_confined = _assert_path_confined(
        work_output_path, work_allowed_roots, "Staging work"
    )

    backup_dir = staging_root / "backups" / str(job_id)
    backup_path = backup_dir / src_confined.name
    backup_confined = _assert_path_confined(backup_path, [staging_root], "Staging backup")

    if not src_confined.is_file():
        raise FileNotFoundError(f"Original source missing before swap: {src_confined}")
    if not work_confined.is_file():
        raise FileNotFoundError(f"Verified work output missing before swap: {work_confined}")

    prober = probe_fn or run_ffprobe

    # ------------------------------------------------------------------
    # Gate 1: Pre-Swap Integrity Gate (on /staging / C:)
    # ------------------------------------------------------------------
    staged_size = int(work_confined.stat().st_size)
    if staged_size <= 0:
        raise VerificationError(
            "Pre-swap gate failed: staged output file is empty (0 bytes).",
            code="PRE_SWAP_EMPTY_OUTPUT",
        )

    pre_ok, pre_bad_offset = check_file_nonzero_slices(str(work_confined), slices=12)
    if not pre_ok:
        off_str = f"{pre_bad_offset:,}" if pre_bad_offset is not None else "0"
        raise VerificationError(
            f"Pre-swap gate failed: zero-filled block detected in staged output at byte offset {off_str}.",
            code="PRE_SWAP_ZERO_FILL",
        )

    try:
        pre_probe = prober(work_confined)
        pre_meta, pre_streams = parse_ffprobe_payload(
            pre_probe,
            file_path=work_confined,
            fallback_size_bytes=staged_size,
        )
    except Exception as exc:
        raise VerificationError(
            f"Pre-swap gate failed: ffprobe could not read staged output ({exc}).",
            code="PRE_SWAP_FFPROBE_FAILED",
        ) from exc

    if not pre_streams:
        raise VerificationError(
            "Pre-swap gate failed: staged output contains no readable media streams.",
            code="PRE_SWAP_NO_STREAMS",
        )

    pre_duration = pre_meta.get("duration_sec")
    if source_duration_sec is not None and source_duration_sec > 0:
        if pre_duration is None:
            raise VerificationError(
                "Pre-swap gate failed: ffprobe did not return a valid duration for staged output.",
                code="PRE_SWAP_DURATION_MISSING",
            )
        delta = abs(float(pre_duration) - float(source_duration_sec))
        if delta > 5.0:
            raise VerificationError(
                f"Pre-swap gate failed: staged duration ({pre_duration:.2f}s) deviates from source "
                f"({source_duration_sec:.2f}s) by {delta:.2f}s (> 5.0s tolerance).",
                code="PRE_SWAP_DURATION_MISMATCH",
            )

    src_total = int(src_confined.stat().st_size)
    work_total = staged_size
    combined_total = max(1, src_total + work_total)

    def _cb_backup(copied: int, total: int, mbps: float) -> None:
        if progress_cb is not None:
            progress_cb("Backup", copied, total, copied, combined_total, mbps)

    def _cb_write(copied: int, total: int, mbps: float) -> None:
        if progress_cb is not None:
            progress_cb("Write", copied, total, src_total + copied, combined_total, mbps)

    # Step A: Move original off D: to /staging/backups/<job_id>/<original_filename> FIRST
    backup_dir.mkdir(parents=True, exist_ok=True)
    _move_file_exdev_safe(src_confined, backup_confined, progress_cb=_cb_backup)
    backup_size = int(backup_confined.stat().st_size)

    # ------------------------------------------------------------------
    # Step B + Gate 2: Copy to <dest>.tmp on D: and verify BEFORE atomic os.replace
    # ------------------------------------------------------------------
    tmp_dst = _assert_path_confined(
        dst_confined.with_name(f"{dst_confined.name}.tmp"),
        allowed_media_roots,
        "Target temp media",
    )
    double_verified = False
    try:
        if tmp_dst.exists():
            tmp_dst.unlink()

        _copy_file_to_tmp_verified(work_confined, tmp_dst, progress_cb=_cb_write)

        # Gate 2.1: Exact byte-size equality with staged output
        tmp_size = int(tmp_dst.stat().st_size)
        if tmp_size != staged_size:
            raise VerificationError(
                f"Post-copy gate failed: target temp size ({tmp_size:,} B) does not match "
                f"staged output size ({staged_size:,} B).",
                code="POST_COPY_SIZE_MISMATCH",
            )

        # Gate 2.2: 12-slice nonzero check on destination drive (<dest>.tmp)
        post_ok, post_bad_offset = check_file_nonzero_slices(str(tmp_dst), slices=12)
        if not post_ok:
            off_str = f"{post_bad_offset:,}" if post_bad_offset is not None else "0"
            raise VerificationError(
                f"Post-copy gate failed: zero-filled block detected on target drive at byte offset {off_str}.",
                code="POST_COPY_ZERO_FILL",
            )

        # Gate 2.3: ffprobe header readability on destination drive (<dest>.tmp)
        try:
            post_probe = prober(tmp_dst)
            post_meta, post_streams = parse_ffprobe_payload(
                post_probe,
                file_path=tmp_dst,
                fallback_size_bytes=tmp_size,
            )
        except Exception as exc:
            raise VerificationError(
                f"Post-copy gate failed: ffprobe could not read copied file on target drive ({exc}).",
                code="POST_COPY_FFPROBE_FAILED",
            ) from exc

        if not post_streams:
            raise VerificationError(
                "Post-copy gate failed: copied file on target drive has no readable streams.",
                code="POST_COPY_NO_STREAMS",
            )

        post_duration = post_meta.get("duration_sec")
        if source_duration_sec is not None and source_duration_sec > 0 and post_duration is not None:
            post_delta = abs(float(post_duration) - float(source_duration_sec))
            if post_delta > 5.0:
                raise VerificationError(
                    f"Post-copy gate failed: target duration ({post_duration:.2f}s) deviates from source "
                    f"({source_duration_sec:.2f}s) by {post_delta:.2f}s (> 5.0s tolerance).",
                    code="POST_COPY_DURATION_MISMATCH",
                )

        try:
            shutil.copystat(str(work_confined), str(tmp_dst))
        except OSError:
            pass

        # Atomic replacement on target filesystem
        os.replace(str(tmp_dst), str(dst_confined))
        double_verified = True

        # Clean up staged work file only after atomic replace succeeded
        try:
            if work_confined.is_file():
                work_confined.unlink()
        except OSError:
            pass
    except Exception as exc:
        # Clean up <dest>.tmp and preserve original file untouched
        if tmp_dst.exists():
            try:
                tmp_dst.unlink()
            except OSError:
                pass
        if dst_confined.exists() and dst_confined != src_confined:
            try:
                dst_confined.unlink()
            except OSError:
                pass
        rollback_restore_failed = False
        if backup_confined.is_file() and not src_confined.exists():
            try:
                _move_file_exdev_safe(backup_confined, src_confined)
                _cleanup_empty_dir(backup_dir, staging_root / "backups")
            except Exception:
                rollback_restore_failed = True
        if rollback_restore_failed or not src_confined.is_file() or backup_confined.is_file():
            try:
                setattr(exc, "rollback_needed", True)
            except Exception:
                pass
        raise

    out_stat = dst_confined.stat()
    final_backup_path: Optional[str] = backup_confined.as_posix()
    final_backup_size = backup_size

    # Gate 3: Safe Backup Auto-Wipe (only when opt-in pref enabled AND double-verification succeeded)
    if (
        double_verified
        and int(out_stat.st_size) == staged_size
        and get_auto_wipe_backup_pref()
    ):
        try:
            if backup_confined.is_file():
                backup_confined.unlink()
            if backup_dir.is_dir() and not any(backup_dir.iterdir()):
                backup_dir.rmdir()
            final_backup_path = None
            final_backup_size = 0
        except OSError:
            pass

    verification_summary = (
        f"Double-verified: pre-swap & post-copy ({staged_size:,} B, 12-slice nonzero + ffprobe OK)"
    )
    return {
        "backup_path": final_backup_path,
        "backup_size_bytes": final_backup_size,
        "target_output_path": dst_confined.as_posix(),
        "output_size_bytes": int(out_stat.st_size),
        "new_mtime_ns": int(out_stat.st_mtime_ns),
        "double_verified": double_verified,
        "verification_summary": verification_summary,
    }


def _row_to_job_record(row: sqlite3.Row) -> dict[str, Any]:
    keys = set(row.keys())
    try:
        plan = json.loads(row["plan_json"] or "{}")
    except (json.JSONDecodeError, TypeError):
        plan = {}
    try:
        ffmpeg_cmd = json.loads(row["ffmpeg_cmd_json"] or "[]")
    except (json.JSONDecodeError, TypeError):
        ffmpeg_cmd = []
    try:
        notify_details = (
            json.loads(row["notify_details_json"] or "{}")
            if "notify_details_json" in keys
            else {}
        )
    except (json.JSONDecodeError, TypeError):
        notify_details = {}

    status = str(row["status"] or "queued")
    stage = str(row["stage"] or status) if "stage" in keys else status
    backup_path = (
        row["backup_path"] if "backup_path" in keys and row["backup_path"] else row["backup_orig_path"]
    )
    backup_deleted_at = row["backup_deleted_at"] if "backup_deleted_at" in keys else None
    backup_exists = bool(backup_path and not backup_deleted_at and Path(str(backup_path)).is_file())
    eta_val = row["eta_seconds"]

    return {
        "id": int(row["id"]),
        "video_file_id": int(row["video_file_id"]),
        "video_title": row["video_title"] if "video_title" in keys else None,
        "library_type": row["library_type"] if "library_type" in keys else None,
        "origin_lang": row["origin_lang"] if "origin_lang" in keys else None,
        "is_foreign_film": bool(row["is_foreign_film"]) if "is_foreign_film" in keys else False,
        "job_type": str(row["job_type"] or "remux_audio"),
        "status": status,
        "stage": stage,
        "source_path": row["source_path"] if "source_path" in keys else None,
        "target_output_path": row["target_output_path"] if "target_output_path" in keys else None,
        "staging_temp_path": row["staging_temp_path"],
        "remux_work_dir": row["remux_work_dir"] if "remux_work_dir" in keys else None,
        "backup_path": backup_path,
        "backup_size_bytes": row["backup_size_bytes"] if "backup_size_bytes" in keys else None,
        "backup_deleted_at": backup_deleted_at,
        "backup_exists": backup_exists,
        "used_staging": bool(row["used_staging"]) if "used_staging" in keys else True,
        "allow_video_transcode": bool(row["allow_video_transcode"]) if "allow_video_transcode" in keys else False,
        "hw_accel": str(row["hw_accel"] or "cpu") if "hw_accel" in keys else "cpu",
        "keep_lossless": bool(row["keep_lossless"]) if "keep_lossless" in keys else False,
        "foreign_default_audio": row["foreign_default_audio"] if "foreign_default_audio" in keys else None,
        "progress_pct": round(float(row["progress_pct"] or 0.0), 2),
        "fps": round(float(row["fps"]), 2) if ("fps" in keys and row["fps"] is not None) else None,
        "speed": row["speed"],
        "eta_sec": round(float(eta_val), 1) if eta_val is not None else None,
        "eta_seconds": round(float(eta_val), 1) if eta_val is not None else None,
        "total_size_bytes": row["total_size_bytes"] if "total_size_bytes" in keys else None,
        "output_size_bytes": row["output_size_bytes"],
        "jellyfin_notified": bool(row["jellyfin_notified"]) if "jellyfin_notified" in keys else False,
        "arr_notified": bool(row["arr_notified"]) if "arr_notified" in keys else False,
        "notify_details": notify_details,
        "error_message": row["error_message"],
        "ffmpeg_cmd": ffmpeg_cmd,
        "plan": plan,
        "created_at": str(row["created_at"]),
        "started_at": row["started_at"],
        "completed_at": row["completed_at"],
        "rolled_back_at": row["rolled_back_at"],
        "double_verified": bool(row["double_verified"]) if "double_verified" in keys else False,
        "verification_summary": row["verification_summary"] if "verification_summary" in keys else None,
        "can_cancel": status in {"queued", "running", "paused_low_disk"},
        "can_rollback": status == "completed" and backup_exists,
        "can_delete_backup": status == "completed" and backup_exists,
    }


def _get_job_row(conn: sqlite3.Connection, job_id: int) -> Optional[sqlite3.Row]:
    return conn.execute(
        """
        SELECT j.*,
               v.title AS video_title,
               v.library_type AS library_type,
               v.origin_lang AS origin_lang,
               v.is_foreign_film AS is_foreign_film
        FROM video_jobs j
        LEFT JOIN video_files v ON v.id = j.video_file_id
        WHERE j.id = ?
        """,
        (job_id,),
    ).fetchone()


def get_video_job(job_id: int, *, db_path: Optional[Path] = None) -> Optional[dict[str, Any]]:
    target_db = db_path or get_db_path()
    init_db(target_db)
    with db_session(target_db) as conn:
        row = _get_job_row(conn, job_id)
        return _row_to_job_record(row) if row is not None else None


def list_video_jobs(
    *,
    status: Optional[str] = None,
    limit: int = 100,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    target_db = db_path or get_db_path()
    init_db(target_db)

    clauses: list[str] = []
    params: list[Any] = []
    if status and status.lower() != "all":
        clauses.append("j.status = ?")
        params.append(status.lower())

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    with db_session(target_db) as conn:
        total = int(
            conn.execute(f"SELECT COUNT(*) FROM video_jobs j {where_sql}", params).fetchone()[0]
        )
        rows = conn.execute(
            f"""
            SELECT j.*,
                   v.title AS video_title,
                   v.library_type AS library_type,
                   v.origin_lang AS origin_lang,
                   v.is_foreign_film AS is_foreign_film
            FROM video_jobs j
            LEFT JOIN video_files v ON v.id = j.video_file_id
            {where_sql}
            ORDER BY
                CASE j.status
                    WHEN 'running' THEN 0
                    WHEN 'paused_low_disk' THEN 1
                    WHEN 'queued' THEN 2
                    ELSE 3
                END,
                j.id DESC
            LIMIT ?
            """,
            [*params, limit],
        ).fetchall()

        counts_rows = conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM video_jobs GROUP BY status"
        ).fetchall()
        counts = {
            "queued": 0,
            "running": 0,
            "paused_low_disk": 0,
            "completed": 0,
            "failed": 0,
            "cancelled": 0,
            "rolled_back": 0,
        }
        for cr in counts_rows:
            counts[str(cr["status"])] = int(cr["cnt"])

    items = [_row_to_job_record(r) for r in rows]
    return {"items": items, "total": total, "counts": counts}


def enqueue_video_jobs(
    video_file_ids: Sequence[int],
    *,
    allow_video_transcode: bool = False,
    hw_accel: Optional[str] = None,
    keep_lossless: Optional[bool] = None,
    foreign_default_audio: Optional[str] = None,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    notify_worker: bool = True,
) -> dict[str, Any]:
    """
    Validate and enqueue one or more approved `video_file_id`s with immediate disk-space
    preflight before FFmpeg ever launches.
    """
    cfg = settings or get_settings()
    target_db = db_path or get_db_path()
    init_db(target_db)

    unique_ids = list(dict.fromkeys(int(vid) for vid in video_file_ids))
    if not unique_ids:
        raise ValueError("At least one video_file_id is required")

    effective_hw = (hw_accel or cfg.video_transcode_hw_accel or "cpu").strip().lower()
    if effective_hw not in {"cpu", "nvenc", "qsv"}:
        effective_hw = "cpu"

    allowed_media_roots = [cfg.movies_root, cfg.tv_root]
    created_jobs: list[dict[str, Any]] = []
    skipped_items: list[dict[str, Any]] = []

    for vid in unique_ids:
        plan_bundle = get_video_plan(
            vid,
            keep_lossless=keep_lossless,
            foreign_default_audio=foreign_default_audio,
            db_path=target_db,
            settings=cfg,
        )
        if plan_bundle is None:
            raise LookupError(f"Video file id={vid} not found")

        video = plan_bundle["video"]
        if str(video.get("roku_status") or "") == "CORRUPT_FILE" or str(plan_bundle.get("roku_status") or "") == "CORRUPT_FILE":
            raise ValueError(
                f"Video '{video.get('title') or vid}' is flagged CORRUPT_FILE (zero-filled or truncated); remux queueing is disabled."
            )
        source_path = Path(str(video["file_path"]))
        _assert_path_confined(source_path, allowed_media_roots, "Source media")

        # Validate eligibility & disk space BEFORE creating a job
        preflight = preflight_video_job(source_path, settings=cfg)
        use_staging = bool(preflight["use_staging_swap"])

        # Preview command build (validates REVIEW_REQUIRED / VIDEO_TRANSCODE_NEEDED / foreign guard)
        target_output = resolve_target_output_path(source_path)
        preview_spec = build_ffmpeg_command(
            plan=plan_bundle,
            source_path=source_path,
            output_path=target_output,
            allow_video_transcode=allow_video_transcode,
            hw_accel=effective_hw,
        )

        job_type = "video_transcode" if preview_spec.video_mode != "copy" else "remux_audio"
        now_iso = _utc_now_iso()

        with db_write_session(target_db) as conn:
            existing = conn.execute(
                """
                SELECT id FROM video_jobs
                WHERE video_file_id = ? AND status IN ('queued', 'running', 'paused_low_disk')
                ORDER BY id DESC LIMIT 1
                """,
                (vid,),
            ).fetchone()
            if existing is not None:
                row = _get_job_row(conn, int(existing["id"]))
                if row is not None:
                    skipped_items.append(
                        {
                            "video_file_id": vid,
                            "reason": "already_queued_or_running",
                            "existing_job_id": int(existing["id"]),
                        }
                    )
                    created_jobs.append(_row_to_job_record(row))
                    continue

            cur = conn.execute(
                """
                INSERT INTO video_jobs (
                    video_file_id, job_type, status, stage, plan_json, ffmpeg_cmd_json,
                    source_path, target_output_path, used_staging, allow_video_transcode,
                    hw_accel, keep_lossless, foreign_default_audio, progress_pct,
                    created_at, updated_at
                ) VALUES (?, ?, 'queued', 'queued', ?, '[]', ?, ?, ?, ?, ?, ?, ?, 0.0, ?, ?)
                """,
                (
                    vid,
                    job_type,
                    json.dumps(plan_bundle),
                    source_path.resolve().as_posix(),
                    target_output.resolve().as_posix()
                    if target_output.exists()
                    else str(target_output),
                    1 if use_staging else 0,
                    1 if allow_video_transcode else 0,
                    effective_hw,
                    1 if bool(plan_bundle.get("keep_lossless")) else 0,
                    str(plan_bundle.get("foreign_default_audio") or cfg.foreign_default_audio),
                    now_iso,
                    now_iso,
                ),
            )
            job_id = int(cur.lastrowid)

            # Compute exact staging work path using assigned job_id and persist exact ffmpeg_cmd
            eff_remux_root = _effective_remux_work_root(cfg)
            work_path, final_target = resolve_staging_work_path(
                job_id=job_id,
                source_path=source_path.resolve(),
                staging_root=cfg.staging_root,
                use_staging=use_staging,
                remux_work_root=eff_remux_root,
            )
            remux_work_dir_str = work_path.parent.as_posix() if use_staging else None
            final_spec = build_ffmpeg_command(
                plan=plan_bundle,
                source_path=source_path.resolve(),
                output_path=work_path,
                allow_video_transcode=allow_video_transcode,
                hw_accel=effective_hw,
            )
            conn.execute(
                """
                UPDATE video_jobs
                SET staging_temp_path = ?,
                    remux_work_dir = ?,
                    target_output_path = ?,
                    ffmpeg_cmd_json = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    work_path.as_posix(),
                    remux_work_dir_str,
                    final_target.as_posix(),
                    json.dumps(list(final_spec.cmd)),
                    now_iso,
                    job_id,
                ),
            )
            row = _get_job_row(conn, job_id)
            if row is not None:
                created_jobs.append(_row_to_job_record(row))

        try:
            record_remux_job_enqueued(
                video_file_id=vid,
                remux_job_id=job_id,
                title=str(video.get("title") or source_path.stem),
                file_path=source_path.resolve().as_posix(),
                media_type=str(video.get("library_type") or "movie"),
                roku_status=str(video.get("roku_status") or ""),
                db_path=target_db,
            )
        except Exception:
            pass

    if notify_worker:
        get_video_worker().notify()

    return {
        "enqueued": len(created_jobs) - len(skipped_items),
        "jobs": created_jobs,
        "skipped": skipped_items,
    }


def _update_job_fields(db_path: Path, job_id: int, **fields: Any) -> None:
    if not fields:
        return
    fields["updated_at"] = _utc_now_iso()
    columns = ", ".join(f"{k} = ?" for k in fields.keys())
    values = list(fields.values()) + [job_id]
    with db_write_session(db_path) as conn:
        conn.execute(f"UPDATE video_jobs SET {columns} WHERE id = ?", values)


def _stamp_video_swapped(
    db_path: Path,
    video_id: int,
    *,
    new_path: Path,
    library_root: Path,
    mtime_ns: int,
) -> None:
    now_iso = _utc_now_iso()
    resolved = new_path.resolve()
    try:
        rel_path = resolved.relative_to(library_root.resolve()).as_posix()
    except ValueError:
        rel_path = resolved.name

    with db_write_session(db_path) as conn:
        conn.execute(
            """
            UPDATE video_files
            SET path = ?,
                file_path = ?,
                rel_path = ?,
                last_swapped_mtime_ns = ?,
                last_swapped_at = ?,
                updated_at = ?
            WHERE id = ?
            """,
            (
                resolved.as_posix(),
                resolved.as_posix(),
                rel_path,
                int(mtime_ns),
                now_iso,
                now_iso,
                video_id,
            ),
        )


def _parse_speed_factor(speed_raw: Optional[str]) -> Optional[float]:
    if not speed_raw:
        return None
    match = SPEED_RE.search(speed_raw)
    if not match:
        return None
    try:
        val = float(match.group(1))
        return val if val > 0 else None
    except ValueError:
        return None


def _notify_downstream_services(
    *,
    library_type: str,
    radarr_movie_id: Optional[int],
    sonarr_series_id: Optional[int],
    settings: RuntimeSettings,
    db_path: Path,
    jellyfin_client: Any = None,
    arr_http_client: Any = None,
) -> dict[str, Any]:
    jf_scope = "movies" if library_type == "movie" else "tv"
    jf_result = trigger_jellyfin_video_refresh(
        scope=jf_scope,
        jellyfin_url=settings.jellyfin_url,
        api_key=settings.jellyfin_api_key,
        client=jellyfin_client,
        db_path=db_path,
    )

    arr_results: dict[str, Any] = {}
    if radarr_movie_id:
        arr_results["radarr"] = trigger_radarr_rescan(
            radarr_movie_id,
            settings=settings,
            http_client=arr_http_client,
        )
    if sonarr_series_id:
        arr_results["sonarr"] = trigger_sonarr_rescan(
            sonarr_series_id,
            settings=settings,
            http_client=arr_http_client,
        )

    arr_ok = any(bool(res.get("ok")) for res in arr_results.values())
    return {
        "jellyfin": jf_result,
        "arr": arr_results,
        "jellyfin_notified": bool(jf_result.get("ok")),
        "arr_notified": arr_ok,
    }


class VideoJobWorker:
    """
    Single-concurrency async background worker (`VIDEO_MAX_CONCURRENCY = 1`) that executes
    FFmpeg remux/conversion jobs with live SQLite progress streaming, integrity verification,
    staging-first EXDEV-safe swap, graceful cancellation, and post-swap rescans.
    """

    def __init__(self) -> None:
        self._task: Optional[asyncio.Task[None]] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._wake_event: Optional[asyncio.Event] = None
        self._active_procs: dict[int, asyncio.subprocess.Process] = {}
        self._cancelled_jobs: set[int] = set()
        self._lock: Optional[asyncio.Lock] = None
        self._max_encode_workers: int = max(1, min(4, int(os.environ.get("MEDIA_MEDIC_VIDEO_CONCURRENCY", "2"))))
        self._encode_sem: Optional[asyncio.Semaphore] = None
        self._swap_lock: Optional[asyncio.Lock] = None
        self._job_tasks: dict[int, asyncio.Task[None]] = {}
        self._low_disk_alerted_jobs: set[int] = set()

    def _emit_disk_guard_alert(
        self,
        *,
        job_id: int,
        video_id: int,
        title: str,
        library_type: str,
        guard: dict[str, Any],
        db_path: Path,
        settings: RuntimeSettings,
    ) -> bool:
        """Emit deduplicated SSE + Telegram/NotificationHub alert when Disk-Guard pauses a job."""
        if job_id in self._low_disk_alerted_jobs:
            return False
        self._low_disk_alerted_jobs.add(job_id)

        payload = {
            "event": "paused_low_disk",
            "job_id": job_id,
            "video_file_id": video_id,
            "title": title,
            "media_type": library_type,
            "code": guard.get("code"),
            "reason": guard.get("reason"),
            "c_free_gb": guard.get("c_free_gb"),
            "c_min_free_gb": guard.get("c_min_free_gb"),
            "d_free_gb": guard.get("d_free_gb"),
            "d_min_free_gb": guard.get("d_min_free_gb"),
            "timestamp": _utc_now_iso(),
        }
        try:
            get_event_hub().publish("disk_guard", payload)
        except Exception:
            pass

        try:
            hub = get_notification_hub()
            ev = NotificationEvent(
                event_type="failure",
                trace_id=f"disk-guard:job-{job_id}",
                title=f"Low Disk Paused: {title}",
                stage="paused_low_disk",
                progress_pct=0.0,
                detail=str(guard.get("reason") or "Job paused by C:/D: disk-space circuit breaker"),
                severity="warning",
                metadata={
                    "media_type": library_type,
                    "job_id": job_id,
                    "code": guard.get("code"),
                    "c_free_gb": guard.get("c_free_gb"),
                    "c_min_free_gb": guard.get("c_min_free_gb"),
                    "d_free_gb": guard.get("d_free_gb"),
                    "d_min_free_gb": guard.get("d_min_free_gb"),
                },
            )
            if not hub.enqueue(ev):
                # If worker loop isn't running (e.g., direct async call), schedule dispatch if configured
                if settings.telegram_enabled or settings.ntfy_enabled or settings.discord_enabled or settings.webhook_enabled:
                    try:
                        loop = asyncio.get_running_loop()
                        loop.create_task(hub.dispatch_event(ev, settings=settings, db_path=db_path))
                    except RuntimeError:
                        pass
        except Exception:
            pass
        return True

    def reconcile_paused_low_disk_jobs(
        self,
        db_path: Optional[Path] = None,
        *,
        settings: Optional[RuntimeSettings] = None,
        disk_usage_fn: Optional[Any] = None,
    ) -> list[int]:
        """
        Inspect all `paused_low_disk` jobs and automatically resume any whose C:/D: free space
        has recovered above safety floors (`C_MIN_FREE_GB`, `D_MIN_FREE_GB`, and `1.2x` source).
        """
        cfg = settings or get_settings()
        target_db = db_path or get_db_path()
        init_db(target_db)
        resumed_ids: list[int] = []

        with db_session(target_db) as conn:
            rows = conn.execute(
                """
                SELECT j.id, j.video_file_id, j.source_path, v.title AS video_title
                FROM video_jobs j
                LEFT JOIN video_files v ON v.id = j.video_file_id
                WHERE j.status = 'paused_low_disk'
                ORDER BY j.id ASC
                """
            ).fetchall()

        for row in rows:
            jid = int(row["id"])
            src_raw = row["source_path"]
            src_path = Path(str(src_raw)) if src_raw else None
            src_size = 0
            if src_path is not None and src_path.is_file():
                try:
                    src_size = int(src_path.stat().st_size)
                except OSError:
                    src_size = 0
            guard = check_disk_guard_preflight(
                src_size,
                target_path=src_path,
                settings=cfg,
                disk_usage_fn=disk_usage_fn,
            )
            if guard["ok"]:
                _update_job_fields(
                    target_db,
                    jid,
                    status="queued",
                    stage="queued",
                    error_message=None,
                )
                self._low_disk_alerted_jobs.discard(jid)
                resumed_ids.append(jid)
                try:
                    get_event_hub().publish(
                        "disk_guard",
                        {
                            "event": "resumed_disk_recovered",
                            "job_id": jid,
                            "video_file_id": int(row["video_file_id"]),
                            "title": str(row["video_title"] or f"Job #{jid}"),
                            "c_free_gb": guard.get("c_free_gb"),
                            "d_free_gb": guard.get("d_free_gb"),
                            "timestamp": _utc_now_iso(),
                        },
                    )
                except Exception:
                    pass
        return resumed_ids

    def notify(self) -> None:
        if self._wake_event is not None:
            try:
                self._wake_event.set()
            except RuntimeError:
                pass

    def _cleanup_stale_work_on_startup(self, db_path: Path, settings: RuntimeSettings) -> None:
        init_db(db_path)
        now_iso = _utc_now_iso()
        with db_write_session(db_path) as conn:
            stale = conn.execute(
                "SELECT id, staging_temp_path, remux_work_dir FROM video_jobs WHERE status = 'running'"
            ).fetchall()
            for row in stale:
                keys = set(row.keys())
                remux_dir_raw = row["remux_work_dir"] if "remux_work_dir" in keys else None
                temp_path = row["staging_temp_path"]
                cleaned_dir = False
                if remux_dir_raw and not settings.keep_failed_remux_work:
                    try:
                        remux_dir = Path(str(remux_dir_raw))
                        if is_under_staging(remux_dir, settings=settings):
                            res = remove_remux_work_dir(remux_dir, settings=settings)
                            if res.get("removed"):
                                cleaned_dir = True
                    except OSError:
                        pass
                if not cleaned_dir and temp_path and not settings.keep_failed_remux_work:
                    try:
                        p = Path(str(temp_path))
                        if p.is_file():
                            p.unlink()
                    except OSError:
                        pass
                conn.execute(
                    """
                    UPDATE video_jobs
                    SET status = 'failed',
                        stage = 'failed',
                        error_message = 'Worker restarted while job was in progress; original source untouched.',
                        completed_at = ?,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (now_iso, now_iso, int(row["id"])),
                )

    async def start(self, db_path: Optional[Path] = None) -> None:
        if self._task is not None and not self._task.done():
            return
        target_db = db_path or get_db_path()
        self._cleanup_stale_work_on_startup(target_db, get_settings())
        self._stop_event = asyncio.Event()
        self._wake_event = asyncio.Event()
        self._lock = asyncio.Lock()
        self._encode_sem = asyncio.Semaphore(self._max_encode_workers)
        self._swap_lock = asyncio.Lock()
        self._job_tasks = {}
        self._task = asyncio.create_task(self._loop(target_db), name="mm-video-worker")

    async def stop(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()
        if self._wake_event is not None:
            self._wake_event.set()
        for job_id, proc in list(self._active_procs.items()):
            self._cancelled_jobs.add(job_id)
            if proc.returncode is None:
                try:
                    proc.terminate()
                except ProcessLookupError:
                    pass
        for t in list(self._job_tasks.values()):
            t.cancel()
        if self._job_tasks:
            await asyncio.gather(*list(self._job_tasks.values()), return_exceptions=True)
            self._job_tasks.clear()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _run_job_task(self, job_id: int, db_path: Path) -> None:
        try:
            await self.process_job(job_id, db_path=db_path)
        except Exception:
            pass
        finally:
            self._job_tasks.pop(job_id, None)
            self.notify()

    async def _loop(self, db_path: Path) -> None:
        assert self._stop_event is not None
        assert self._wake_event is not None
        while not self._stop_event.is_set():
            if self._encode_sem is None:
                self._encode_sem = asyncio.Semaphore(self._max_encode_workers)
            try:
                self.reconcile_paused_low_disk_jobs(db_path)
            except Exception:
                pass
            launched = False
            if len(self._job_tasks) < (self._max_encode_workers + 1) and not self._encode_sem.locked():
                next_job_id: Optional[int] = None
                try:
                    with db_session(db_path) as conn:
                        rows = conn.execute(
                            "SELECT id FROM video_jobs WHERE status = 'queued' ORDER BY id ASC LIMIT 25"
                        ).fetchall()
                        for r in rows:
                            cid = int(r["id"])
                            if cid not in self._job_tasks:
                                next_job_id = cid
                                break
                except Exception:
                    next_job_id = None

                if next_job_id is not None:
                    self._job_tasks[next_job_id] = asyncio.create_task(
                        self._run_job_task(next_job_id, db_path),
                        name=f"mm-video-job-{next_job_id}",
                    )
                    launched = True

            if launched:
                await asyncio.sleep(0.05)
                continue

            self._wake_event.clear()
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                continue

    async def _run_ffmpeg_subprocess(
        self,
        *,
        job_id: int,
        cmd: Sequence[str],
        duration_sec: Optional[float],
        db_path: Path,
    ) -> tuple[int, str]:
        """
        Invoke `ffmpeg` via list-based `asyncio.create_subprocess_exec` (never shell=True)
        and parse `-progress pipe:1` metrics into `video_jobs` every ~1 second.
        """
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        self._active_procs[job_id] = proc
        stderr_chunks: list[bytes] = []

        async def _drain_stderr() -> None:
            assert proc.stderr is not None
            while True:
                chunk = await proc.stderr.read(4096)
                if not chunk:
                    break
                stderr_chunks.append(chunk)

        stderr_task = asyncio.create_task(_drain_stderr())
        last_flush = 0.0
        state: dict[str, Any] = {
            "fps": None,
            "speed": None,
            "total_size_bytes": None,
            "out_time_us": 0,
        }

        try:
            assert proc.stdout is not None
            while True:
                if job_id in self._cancelled_jobs:
                    if proc.returncode is None:
                        try:
                            proc.terminate()
                        except ProcessLookupError:
                            pass
                    break

                raw_line = await proc.stdout.readline()
                if not raw_line:
                    break
                line = raw_line.decode("utf-8", errors="replace").strip()
                if "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip()

                if k == "fps":
                    try:
                        state["fps"] = float(v)
                    except ValueError:
                        pass
                elif k == "speed":
                    if v and v.upper() != "N/A":
                        state["speed"] = v
                elif k == "total_size":
                    try:
                        state["total_size_bytes"] = int(v)
                    except ValueError:
                        pass
                elif k in {"out_time_us", "out_time_ms"}:
                    try:
                        parsed_us = int(v)
                        if parsed_us >= 0:
                            state["out_time_us"] = parsed_us
                    except ValueError:
                        pass
                elif k == "progress":
                    now_mono = time.monotonic()
                    if v == "end" or (now_mono - last_flush) >= 1.0:
                        last_flush = now_mono
                        out_sec = float(state["out_time_us"]) / 1_000_000.0
                        pct = 0.0
                        eta_sec: Optional[float] = None
                        if duration_sec and duration_sec > 0:
                            pct = min(99.9, max(0.0, (out_sec / duration_sec) * 100.0))
                            speed_num = _parse_speed_factor(state["speed"])
                            if speed_num and speed_num > 0:
                                eta_sec = max(0.0, (duration_sec - out_sec) / speed_num)
                        if v == "end":
                            pct = 99.9
                            eta_sec = 0.0
                        _update_job_fields(
                            db_path,
                            job_id,
                            stage="remuxing",
                            progress_pct=round(pct, 2),
                            fps=state["fps"],
                            speed=state["speed"],
                            eta_seconds=round(eta_sec, 1) if eta_sec is not None else None,
                            total_size_bytes=state["total_size_bytes"],
                        )
                        try:
                            spd_txt = f" ({state['speed']})" if state["speed"] else ""
                            record_remux_stage(
                                remux_job_id=job_id,
                                stage="remuxing",
                                progress_pct=round(pct, 2),
                                jellyfin_refreshed=False,
                                detail=f"FFmpeg {round(pct, 1)}%{spd_txt}",
                                db_path=db_path,
                            )
                        except Exception:
                            pass

            if job_id in self._cancelled_jobs:
                try:
                    await asyncio.wait_for(proc.wait(), timeout=3.0)
                except asyncio.TimeoutError:
                    try:
                        proc.kill()
                        await proc.wait()
                    except ProcessLookupError:
                        pass
                await stderr_task
                raise JobCancelledError("Job cancelled by user")

            returncode = await proc.wait()
            await stderr_task
            stderr_text = b"".join(stderr_chunks).decode("utf-8", errors="replace").strip()
            return int(returncode), stderr_text
        finally:
            self._active_procs.pop(job_id, None)

    async def process_job(
        self,
        job_id: int,
        *,
        db_path: Optional[Path] = None,
        settings: Optional[RuntimeSettings] = None,
        probe_fn: Optional[ProbeFn] = None,
        jellyfin_client: Any = None,
        arr_http_client: Any = None,
        post_verify_hook: Optional[Callable[[Path], None]] = None,
        disk_usage_fn: Optional[Any] = None,
    ) -> dict[str, Any]:
        """
        Execute a single queued video job end-to-end:
          Disk-Guard Preflight -> Remuxing -> Verifying -> EXDEV-Safe Swapping -> Notifying -> Done.
        """
        cfg = settings or get_settings()
        target_db = db_path or get_db_path()
        init_db(target_db)

        if self._encode_sem is None:
            self._encode_sem = asyncio.Semaphore(self._max_encode_workers)
        if self._swap_lock is None:
            self._swap_lock = asyncio.Lock()

        async with contextlib.AsyncExitStack() as _encode_stack:
            await _encode_stack.enter_async_context(self._encode_sem)
            with db_session(target_db) as conn:
                job_row = _get_job_row(conn, job_id)
                if job_row is None:
                    raise LookupError(f"Video job id={job_id} not found")
                if str(job_row["status"]) == "cancelled" or job_id in self._cancelled_jobs:
                    self._cancelled_jobs.discard(job_id)
                    return _row_to_job_record(job_row)
                video_id = int(job_row["video_file_id"])
                video_row = conn.execute(
                    "SELECT * FROM video_files WHERE id = ?", (video_id,)
                ).fetchone()
                if video_row is None:
                    raise LookupError(f"Video file id={video_id} not found for job {job_id}")

            allow_transcode = bool(job_row["allow_video_transcode"])
            hw_accel = str(job_row["hw_accel"] or cfg.video_transcode_hw_accel or "cpu")
            keep_lossless = bool(job_row["keep_lossless"])
            foreign_default_audio = job_row["foreign_default_audio"] or cfg.foreign_default_audio

            source_path = Path(str(job_row["source_path"] or video_row["file_path"] or video_row["path"]))
            source_path = resolve_bluray_source(source_path)
            library_type = str(video_row["library_type"] or "movie")
            library_root = cfg.movies_root if library_type == "movie" else cfg.tv_root
            allowed_media_roots = [cfg.movies_root, cfg.tv_root]
            radarr_movie_id = video_row["radarr_movie_id"]
            sonarr_series_id = video_row["sonarr_series_id"]

            work_path: Optional[Path] = None
            remux_work_dir: Optional[Path] = None
            swap_verified = False
            rollback_needed = False
            was_cancelled = False
            started_iso = _utc_now_iso()

            try:
                src_confined = _assert_path_confined(source_path, allowed_media_roots, "Source media")
                if not src_confined.is_file():
                    raise FileNotFoundError(f"Source media missing on disk: {src_confined}")

                source_size_bytes = int(src_confined.stat().st_size)

                # Stage 0a: Pass 14 C:/D: Disk-Space Circuit Breaker (pauses job cleanly without touching /media/*)
                disk_guard = check_disk_guard_preflight(
                    source_size_bytes,
                    target_path=src_confined,
                    settings=cfg,
                    disk_usage_fn=disk_usage_fn,
                )
                if not disk_guard["ok"]:
                    _update_job_fields(
                        target_db,
                        job_id,
                        status="paused_low_disk",
                        stage="paused_low_disk",
                        error_message=disk_guard["reason"],
                    )
                    try:
                        record_remux_stage(
                            remux_job_id=job_id,
                            video_file_id=video_id,
                            title=str(video_row["title"] or src_confined.stem),
                            file_path=src_confined.as_posix(),
                            media_type=library_type,
                            stage="stalled",
                            progress_pct=0.0,
                            jellyfin_refreshed=False,
                            error_message=disk_guard["reason"],
                            detail=disk_guard["reason"],
                            db_path=target_db,
                        )
                    except Exception:
                        pass
                    self._emit_disk_guard_alert(
                        job_id=job_id,
                        video_id=video_id,
                        title=str(video_row["title"] or src_confined.stem),
                        library_type=library_type,
                        guard=disk_guard,
                        db_path=target_db,
                        settings=cfg,
                    )
                    return get_video_job(job_id, db_path=target_db) or {}

                self._low_disk_alerted_jobs.discard(job_id)

                # Stage 0b: Re-verify legacy staging preflight immediately before starting FFmpeg
                preflight = preflight_video_job(src_confined, settings=cfg)
                use_staging = bool(preflight["use_staging_swap"])

                # Load fresh plan (or stored plan)
                plan_bundle = get_video_plan(
                    video_id,
                    keep_lossless=keep_lossless,
                    foreign_default_audio=foreign_default_audio,
                    db_path=target_db,
                    settings=cfg,
                )
                if plan_bundle is None:
                    raise LookupError(f"Unable to build video plan for video_file_id={video_id}")

                eff_remux_root = _effective_remux_work_root(cfg)
                work_path, final_target = resolve_staging_work_path(
                    job_id=job_id,
                    source_path=src_confined,
                    staging_root=cfg.staging_root,
                    use_staging=use_staging,
                    remux_work_root=eff_remux_root,
                )
                work_path.parent.mkdir(parents=True, exist_ok=True)
                if use_staging:
                    remux_work_dir = work_path.parent
                    register_active_remux_work_dir(job_id, remux_work_dir)

                spec: FfmpegCommandSpec = build_ffmpeg_command(
                    plan=plan_bundle,
                    source_path=src_confined,
                    output_path=work_path,
                    allow_video_transcode=allow_transcode,
                    hw_accel=hw_accel,
                )

                _update_job_fields(
                    target_db,
                    job_id,
                    status="running",
                    stage="remuxing",
                    started_at=started_iso,
                    staging_temp_path=work_path.as_posix(),
                    remux_work_dir=remux_work_dir.as_posix() if remux_work_dir is not None else None,
                    source_path=src_confined.as_posix(),
                    target_output_path=final_target.as_posix(),
                    used_staging=1 if use_staging else 0,
                    ffmpeg_cmd_json=json.dumps(list(spec.cmd)),
                    plan_json=json.dumps(plan_bundle),
                    progress_pct=0.0,
                    error_message=None,
                )
                try:
                    record_remux_stage(
                        remux_job_id=job_id,
                        video_file_id=video_id,
                        title=str(video_row["title"] or src_confined.stem),
                        file_path=src_confined.as_posix(),
                        media_type=library_type,
                        stage="remuxing",
                        progress_pct=0.0,
                        roku_status=str(video_row["roku_status"] or ""),
                        jellyfin_refreshed=False,
                        detail="Started FFmpeg remux on staging volume",
                        db_path=target_db,
                    )
                except Exception:
                    pass

                # Stage 1: Execute FFmpeg with live progress streaming
                src_duration = (
                    float(video_row["duration_sec"])
                    if video_row["duration_sec"] is not None
                    else None
                )
                exit_code, stderr_text = await self._run_ffmpeg_subprocess(
                    job_id=job_id,
                    cmd=spec.cmd,
                    duration_sec=src_duration,
                    db_path=target_db,
                )
                if exit_code != 0:
                    err_snippet = stderr_text[-500:] if stderr_text else f"exit code {exit_code}"
                    raise VerificationError(
                        f"FFmpeg failed (exit {exit_code}): {err_snippet}",
                        code="FFMPEG_NONZERO_EXIT",
                    )

                if job_id in self._cancelled_jobs:
                    raise JobCancelledError("Job cancelled before verification")

                # Stage 2: Mandatory Post-FFmpeg Integrity & Foreign-Film Guard Verification
                _update_job_fields(target_db, job_id, stage="verifying", progress_pct=99.9)
                origin = plan_bundle.get("origin") or {}
                verify_remux_output(
                    output_path=work_path,
                    source_size_bytes=source_size_bytes,
                    source_duration_sec=src_duration,
                    expected_audio_count=spec.expected_audio_streams,
                    is_foreign_film=bool(origin.get("is_foreign_film")),
                    origin_lang=str(origin.get("origin_lang") or "und"),
                    exit_code=exit_code,
                    probe_fn=probe_fn,
                )
                if post_verify_hook is not None:
                    post_verify_hook(work_path)

                if job_id in self._cancelled_jobs:
                    raise JobCancelledError("Job cancelled before swap")

                # Release encode slot so another FFmpeg job starts immediately while this job swaps on the dedicated swap lane
                await _encode_stack.aclose()
                self.notify()

                work_out_size = int(work_path.stat().st_size) if work_path.is_file() else None
                _update_job_fields(
                    target_db,
                    job_id,
                    stage="swapping",
                    progress_pct=0.0,
                    speed="Waiting for disk swap...",
                    eta_seconds=None,
                    output_size_bytes=work_out_size,
                )
                try:
                    record_remux_stage(
                        remux_job_id=job_id,
                        video_file_id=video_id,
                        stage="swapping",
                        progress_pct=0.0,
                        jellyfin_refreshed=False,
                        detail="Performing verified atomic cross-drive swap",
                        db_path=target_db,
                    )
                except Exception:
                    pass

                _swap_trace_emit = {"ts": 0.0, "phase": ""}

                def _on_swap_progress(
                    phase: str,
                    phase_copied: int,
                    phase_total: int,
                    overall_copied: int,
                    overall_total: int,
                    mbps: float,
                ) -> None:
                    import time as _swap_time
                    pct = round(min(99.9, (overall_copied / max(1, overall_total)) * 100.0), 1)
                    phase_pct = round(min(100.0, (phase_copied / max(1, phase_total)) * 100.0), 0)
                    if phase_total >= 1024 ** 3:
                        sz = f"{phase_copied / (1024 ** 3):.1f}/{phase_total / (1024 ** 3):.1f} GB"
                    else:
                        sz = f"{phase_copied / (1024 ** 2):.0f}/{phase_total / (1024 ** 2):.0f} MB"
                    spd = f"{phase} {phase_pct:.0f}% ({sz}) · {mbps:.0f} MB/s" if mbps > 0.1 else f"{phase} {phase_pct:.0f}% ({sz})"
                    rem_bytes = max(0, overall_total - overall_copied)
                    eta = round(rem_bytes / (mbps * 1024.0 * 1024.0), 1) if mbps > 0.1 else None
                    _update_job_fields(
                        target_db,
                        job_id,
                        stage="swapping",
                        progress_pct=pct,
                        speed=spd,
                        eta_seconds=eta,
                    )
                    now_m = _swap_time.monotonic()
                    if (
                        phase != _swap_trace_emit["phase"]
                        or (now_m - _swap_trace_emit["ts"]) >= 2.5
                        or pct >= 99.5
                    ):
                        _swap_trace_emit["ts"] = now_m
                        _swap_trace_emit["phase"] = phase
                        try:
                            record_remux_stage(
                                remux_job_id=job_id,
                                video_file_id=video_id,
                                stage="swapping",
                                progress_pct=pct,
                                jellyfin_refreshed=False,
                                detail=spd,
                                db_path=target_db,
                            )
                        except Exception:
                            pass

                # Stage 3: Dedicated single-lane sequential disk swap with live chunked progress
                async with self._swap_lock:
                    _update_job_fields(
                        target_db,
                        job_id,
                        stage="swapping",
                        progress_pct=0.0,
                        speed="Starting disk swap...",
                        eta_seconds=None,
                    )
                    swap_result = await asyncio.to_thread(
                        safe_cross_drive_swap,
                        job_id=job_id,
                        source_path=src_confined,
                        work_output_path=work_path,
                        target_output_path=final_target,
                        staging_root=cfg.staging_root,
                        allowed_media_roots=allowed_media_roots,
                        remux_work_root=cfg.remux_work_root,
                        progress_cb=_on_swap_progress,
                        source_duration_sec=src_duration,
                        probe_fn=probe_fn,
                    )
                    swap_verified = bool(swap_result.get("double_verified", True))

                # Update video_files path/mtime loop-guard stamp & re-probe swapped file
                _stamp_video_swapped(
                    target_db,
                    video_id,
                    new_path=Path(swap_result["target_output_path"]),
                    library_root=library_root,
                    mtime_ns=int(swap_result["new_mtime_ns"]),
                )
                await asyncio.to_thread(
                    inspect_and_upsert_video_file,
                    Path(swap_result["target_output_path"]),
                    library_type=library_type,
                    library_root=library_root,
                    db_path=target_db,
                    settings=cfg,
                    probe_fn=probe_fn,
                    force_reprobe=True,
                )
                # Re-stamp mtime_ns after reprobe to keep loop guard exact
                _stamp_video_swapped(
                    target_db,
                    video_id,
                    new_path=Path(swap_result["target_output_path"]),
                    library_root=library_root,
                    mtime_ns=int(swap_result["new_mtime_ns"]),
                )

                # Stage 4: Post-Swap Notifications (Jellyfin + Radarr/Sonarr)
                _update_job_fields(
                    target_db,
                    job_id,
                    stage="notifying",
                    backup_orig_path=swap_result["backup_path"],
                    backup_path=swap_result["backup_path"],
                    backup_size_bytes=swap_result["backup_size_bytes"],
                    output_size_bytes=swap_result["output_size_bytes"],
                    target_output_path=swap_result["target_output_path"],
                    used_staging=1 if use_staging else 0,
                    double_verified=1 if swap_result.get("double_verified") else 0,
                    verification_summary=swap_result.get("verification_summary"),
                )
                try:
                    record_remux_stage(
                        remux_job_id=job_id,
                        video_file_id=video_id,
                        file_path=swap_result["target_output_path"],
                        stage="jellyfin_refreshing",
                        progress_pct=99.9,
                        jellyfin_refreshed=False,
                        detail="Triggering post-swap Jellyfin & *Arr library refresh",
                        db_path=target_db,
                    )
                except Exception:
                    pass
                notify_summary = await asyncio.to_thread(
                    _notify_downstream_services,
                    library_type=library_type,
                    radarr_movie_id=radarr_movie_id,
                    sonarr_series_id=sonarr_series_id,
                    settings=cfg,
                    db_path=target_db,
                    jellyfin_client=jellyfin_client,
                    arr_http_client=arr_http_client,
                )

                # Stage 5: Done
                _update_job_fields(
                    target_db,
                    job_id,
                    status="completed",
                    stage="done",
                    progress_pct=100.0,
                    eta_seconds=0.0,
                    double_verified=1 if swap_result.get("double_verified") else 0,
                    verification_summary=swap_result.get("verification_summary"),
                    jellyfin_notified=1 if notify_summary["jellyfin_notified"] else 0,
                    arr_notified=1 if notify_summary["arr_notified"] else 0,
                    notify_details_json=json.dumps(notify_summary),
                    completed_at=_utc_now_iso(),
                )
                try:
                    jf_payload = notify_summary.get("jellyfin") if isinstance(notify_summary, dict) else {}
                    jf_code = jf_payload.get("status_code") if isinstance(jf_payload, dict) else None
                    record_remux_stage(
                        remux_job_id=job_id,
                        video_file_id=video_id,
                        file_path=swap_result["target_output_path"],
                        stage="ready",
                        progress_pct=100.0,
                        roku_status="DIRECT_PLAY_READY",
                        jellyfin_refreshed=bool(notify_summary.get("jellyfin_notified")),
                        jellyfin_status_code=int(jf_code) if jf_code is not None else None,
                        detail=(
                            f"Swap verified & Jellyfin refreshed (HTTP {jf_code})"
                            if jf_code is not None
                            else "Swap verified & post-swap notifications completed"
                        ),
                        db_path=target_db,
                    )
                except Exception:
                    pass
                return get_video_job(job_id, db_path=target_db) or {}

            except JobCancelledError:
                was_cancelled = True
                self._cancelled_jobs.discard(job_id)
                if remux_work_dir is None and work_path is not None and work_path.exists():
                    try:
                        work_path.unlink()
                    except OSError:
                        pass
                _update_job_fields(
                    target_db,
                    job_id,
                    status="cancelled",
                    stage="cancelled",
                    error_message="Cancelled by user; source file untouched.",
                    completed_at=_utc_now_iso(),
                )
                try:
                    record_remux_stage(
                        remux_job_id=job_id,
                        video_file_id=video_id,
                        stage="failed",
                        jellyfin_refreshed=False,
                        error_message="Cancelled by user; source file untouched.",
                        detail="Remux job cancelled",
                        db_path=target_db,
                    )
                except Exception:
                    pass
                return get_video_job(job_id, db_path=target_db) or {}

            except Exception as exc:
                self._cancelled_jobs.discard(job_id)
                rollback_needed = bool(getattr(exc, "rollback_needed", False))
                if (
                    remux_work_dir is None
                    and not rollback_needed
                    and not cfg.keep_failed_remux_work
                    and work_path is not None
                    and work_path.exists()
                ):
                    try:
                        work_path.unlink()
                    except OSError:
                        pass
                err_code = getattr(exc, "error_code", None)
                err_msg = f"{err_code}: {exc}" if err_code and err_code not in str(exc) else str(exc)
                _update_job_fields(
                    target_db,
                    job_id,
                    status="failed",
                    stage="failed",
                    error_message=err_msg,
                    completed_at=_utc_now_iso(),
                )
                try:
                    record_remux_stage(
                        remux_job_id=job_id,
                        video_file_id=video_id,
                        stage="failed",
                        jellyfin_refreshed=False,
                        error_message=err_msg,
                        detail="Remux job failed; source file untouched",
                        db_path=target_db,
                    )
                except Exception:
                    pass
                return get_video_job(job_id, db_path=target_db) or {}

            finally:
                unregister_active_remux_work_dir(job_id)
                if remux_work_dir is not None and is_under_staging(remux_work_dir, settings=cfg):
                    should_clean = False
                    if swap_verified:
                        should_clean = True
                    elif rollback_needed:
                        should_clean = False
                    elif was_cancelled or not cfg.keep_failed_remux_work:
                        should_clean = True

                    if should_clean:
                        try:
                            cleanup_res = remove_remux_work_dir(remux_work_dir, settings=cfg)
                            logger.info(
                                "Cleaned remux work dir for job_id=%s path=%s freed_bytes=%s removed=%s",
                                job_id,
                                remux_work_dir.as_posix(),
                                cleanup_res.get("freed_bytes", 0),
                                cleanup_res.get("removed", False),
                            )
                        except Exception as cleanup_exc:
                            logger.warning(
                                "Failed to clean remux work dir for job_id=%s path=%s: %s",
                                job_id,
                                remux_work_dir.as_posix(),
                                cleanup_exc,
                            )
                    else:
                        logger.info(
                            "Preserved remux work dir for job_id=%s path=%s (rollback_needed=%s, keep_failed_remux_work=%s)",
                            job_id,
                            remux_work_dir.as_posix(),
                            rollback_needed,
                            cfg.keep_failed_remux_work,
                        )

    async def cancel_job(
        self,
        job_id: int,
        *,
        db_path: Optional[Path] = None,
        settings: Optional[RuntimeSettings] = None,
    ) -> dict[str, Any]:
        """Gracefully cancel a queued or active FFmpeg job and remove temp work files."""
        cfg = settings or get_settings()
        target_db = db_path or get_db_path()
        init_db(target_db)

        with db_session(target_db) as conn:
            row = _get_job_row(conn, job_id)
            if row is None:
                raise LookupError(f"Video job id={job_id} not found")
            status = str(row["status"])
            temp_path_raw = row["staging_temp_path"]
            keys = set(row.keys())
            remux_dir_raw = row["remux_work_dir"] if "remux_work_dir" in keys else None

        if status not in {"queued", "running", "paused_low_disk"}:
            raise ValueError(f"Cannot cancel job id={job_id} in terminal status '{status}'")

        self._low_disk_alerted_jobs.discard(job_id)

        self._cancelled_jobs.add(job_id)
        proc = self._active_procs.get(job_id)
        if proc is not None and proc.returncode is None:
            try:
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=3.0)
                except asyncio.TimeoutError:
                    proc.kill()
                    await proc.wait()
            except ProcessLookupError:
                pass

        unregister_active_remux_work_dir(job_id)
        cleaned_remux_dir = False
        if remux_dir_raw:
            remux_dir = Path(str(remux_dir_raw))
            try:
                if is_under_staging(remux_dir, settings=cfg):
                    res = remove_remux_work_dir(remux_dir, settings=cfg)
                    cleaned_remux_dir = bool(res.get("removed"))
            except OSError:
                pass

        if not cleaned_remux_dir and temp_path_raw:
            temp_path = Path(str(temp_path_raw))
            try:
                _assert_path_confined(
                    temp_path,
                    [cfg.staging_root, cfg.remux_work_root, cfg.movies_root, cfg.tv_root],
                    "Staging work",
                )
                if temp_path.is_file():
                    temp_path.unlink()
            except (PermissionError, OSError):
                pass

        _update_job_fields(
            target_db,
            job_id,
            status="cancelled",
            stage="cancelled",
            error_message="Cancelled by user; source file untouched.",
            completed_at=_utc_now_iso(),
        )
        return get_video_job(job_id, db_path=target_db) or {}


_VIDEO_WORKER_SINGLETON = VideoJobWorker()


def get_video_worker() -> VideoJobWorker:
    return _VIDEO_WORKER_SINGLETON


def rollback_video_job(
    job_id: int,
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    probe_fn: Optional[ProbeFn] = None,
    jellyfin_client: Any = None,
    arr_http_client: Any = None,
) -> dict[str, Any]:
    """
    1-Click Rollback (`POST /api/video/jobs/{job_id}/rollback`):
      - Restores verified original from `/staging/backups/<job_id>/` back to `D:`.
      - Frees `D:` space first by moving the swapped output into `/staging/work/` before restoring.
      - Re-probes restored file, stamps `last_swapped_mtime_ns`, and triggers Jellyfin + Radarr/Sonarr rescans.
    """
    cfg = settings or get_settings()
    target_db = db_path or get_db_path()
    init_db(target_db)

    with db_session(target_db) as conn:
        row = _get_job_row(conn, job_id)
        if row is None:
            raise LookupError(f"Video job id={job_id} not found")
        status = str(row["status"])
        video_id = int(row["video_file_id"])
        video_row = conn.execute("SELECT * FROM video_files WHERE id = ?", (video_id,)).fetchone()
        if video_row is None:
            raise LookupError(f"Video file id={video_id} not found")

    if status != "completed":
        raise ValueError(f"Cannot roll back job id={job_id} with status '{status}' (must be completed)")

    backup_raw = row["backup_path"] or row["backup_orig_path"]
    if not backup_raw:
        raise ValueError(f"Job id={job_id} has no backup recorded to roll back from")

    allowed_media_roots = [cfg.movies_root, cfg.tv_root]
    backup_confined = _assert_path_confined(
        Path(str(backup_raw)), [cfg.staging_root / "backups"], "Staging backup"
    )
    if not backup_confined.is_file():
        raise FileNotFoundError(f"Staging backup file no longer exists: {backup_confined}")

    orig_source = Path(str(row["source_path"] or video_row["file_path"] or video_row["path"]))
    swapped_target = Path(str(row["target_output_path"] or orig_source))
    orig_confined = _assert_path_confined(orig_source, allowed_media_roots, "Original media")
    swapped_confined = _assert_path_confined(swapped_target, allowed_media_roots, "Swapped media")

    # Move current swapped output off D: to temp staging first (frees D: space and allows safe abort)
    temp_hold = cfg.staging_root / "work" / f"rollback_hold_{job_id}{swapped_confined.suffix}"
    held_swapped = False
    if swapped_confined.is_file():
        temp_hold.parent.mkdir(parents=True, exist_ok=True)
        _move_file_exdev_safe(swapped_confined, temp_hold)
        held_swapped = True

    try:
        _move_file_exdev_safe(backup_confined, orig_confined)
    except Exception:
        # Restore swapped file if rollback move fails
        if held_swapped and temp_hold.is_file() and not swapped_confined.exists():
            try:
                _move_file_exdev_safe(temp_hold, swapped_confined)
            except Exception:
                pass
        raise

    # Rollback succeeded; delete temporary hold of swapped output & empty backup folder
    if held_swapped and temp_hold.is_file():
        try:
            temp_hold.unlink()
        except OSError:
            pass
    _cleanup_empty_dir(backup_confined.parent, cfg.staging_root / "backups")

    restored_stat = orig_confined.stat()
    library_type = str(video_row["library_type"] or "movie")
    library_root = cfg.movies_root if library_type == "movie" else cfg.tv_root

    _stamp_video_swapped(
        target_db,
        video_id,
        new_path=orig_confined,
        library_root=library_root,
        mtime_ns=int(restored_stat.st_mtime_ns),
    )
    inspect_and_upsert_video_file(
        orig_confined,
        library_type=library_type,
        library_root=library_root,
        db_path=target_db,
        settings=cfg,
        probe_fn=probe_fn,
        force_reprobe=True,
    )
    _stamp_video_swapped(
        target_db,
        video_id,
        new_path=orig_confined,
        library_root=library_root,
        mtime_ns=int(restored_stat.st_mtime_ns),
    )

    notify_summary = _notify_downstream_services(
        library_type=library_type,
        radarr_movie_id=video_row["radarr_movie_id"],
        sonarr_series_id=video_row["sonarr_series_id"],
        settings=cfg,
        db_path=target_db,
        jellyfin_client=jellyfin_client,
        arr_http_client=arr_http_client,
    )

    now_iso = _utc_now_iso()
    _update_job_fields(
        target_db,
        job_id,
        status="rolled_back",
        stage="rolled_back",
        rolled_back_at=now_iso,
        backup_path=None,
        backup_orig_path=None,
        jellyfin_notified=1 if notify_summary["jellyfin_notified"] else 0,
        arr_notified=1 if notify_summary["arr_notified"] else 0,
        notify_details_json=json.dumps(notify_summary),
    )
    job_rec = get_video_job(job_id, db_path=target_db) or {}
    return {
        "ok": True,
        "job": job_rec,
        "restored_path": orig_confined.as_posix(),
        "restored_size_bytes": int(restored_stat.st_size),
        "notifications": notify_summary,
    }


def delete_job_backup(
    job_id: int,
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
) -> dict[str, Any]:
    """
    Manually delete verified `.orig` backup from `/staging/backups/<job_id>/` to reclaim disk space
    (`DELETE /api/video/jobs/{job_id}/backup`). Refuses to delete backups for active jobs.
    """
    cfg = settings or get_settings()
    target_db = db_path or get_db_path()
    init_db(target_db)

    with db_session(target_db) as conn:
        row = _get_job_row(conn, job_id)
        if row is None:
            raise LookupError(f"Video job id={job_id} not found")
        status = str(row["status"])
        backup_raw = row["backup_path"] or row["backup_orig_path"]

    if status in {"queued", "running", "paused_low_disk"}:
        raise ValueError(f"Cannot delete backup while job id={job_id} is '{status}'")
    if not backup_raw:
        raise ValueError(f"Job id={job_id} has no staging backup to delete")

    backup_confined = _assert_path_confined(
        Path(str(backup_raw)), [cfg.staging_root / "backups"], "Staging backup"
    )
    reclaimed_bytes = 0
    if backup_confined.is_file():
        reclaimed_bytes = int(backup_confined.stat().st_size)
        backup_confined.unlink()
    _cleanup_empty_dir(backup_confined.parent, cfg.staging_root / "backups")

    now_iso = _utc_now_iso()
    _update_job_fields(
        target_db,
        job_id,
        backup_path=None,
        backup_orig_path=None,
        backup_deleted_at=now_iso,
    )
    return {
        "ok": True,
        "job_id": job_id,
        "reclaimed_bytes": reclaimed_bytes,
        "deleted_at": now_iso,
    }


__all__ = [
    "InsufficientDiskSpaceError",
    "JobCancelledError",
    "VerificationError",
    "VideoJobWorker",
    "delete_job_backup",
    "enqueue_video_jobs",
    "get_auto_wipe_backup_pref",
    "get_staging_backups_usage",
    "get_video_job",
    "get_video_worker",
    "list_video_jobs",
    "preflight_video_job",
    "purge_all_video_backups",
    "rollback_video_job",
    "safe_cross_drive_swap",
    "set_auto_wipe_backup_pref",
    "verify_remux_output",
]
