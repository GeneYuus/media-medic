from __future__ import annotations

import hashlib
import os
import shutil
import stat
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional, Sequence

from .config import RuntimeSettings, get_settings
from .db import db_session, db_write_session, get_db_path, init_db

GIB = 1024 ** 3
MM_PART_SUFFIX = ".mm.part"
HEAD_TAIL_HASH_CHUNK_BYTES = 1024 * 1024  # 1 MiB head + 1 MiB tail
DEFAULT_COPY_CHUNK_BYTES = 4 * 1024 * 1024  # 4 MiB streaming chunks

PROTECTED_STAGING_SUBDIRS: frozenset[str] = frozenset({"sabnzbd", "rdtclient"})
ACTIVE_JOB_STATUSES: frozenset[str] = frozenset({"queued", "running", "paused_low_disk"})

DiskUsageFn = Callable[[str], Any]


class DiskGuardPausedError(RuntimeError):
    """Raised when the C:/D: disk-space circuit breaker pauses job dispatch."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "PAUSED_LOW_DISK",
        preflight: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.error_code = code
        self.preflight = preflight or {}


class AtomicTransferError(IOError):
    """Raised when an atomic .mm.part cross-volume transfer fails verification or I/O."""

    def __init__(self, message: str, *, code: str = "ATOMIC_TRANSFER_FAILED") -> None:
        super().__init__(message)
        self.error_code = code


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _assert_path_confined(path: Path, allowed_roots: Sequence[Path], label: str) -> Path:
    raw = str(path)
    if "\x00" in raw:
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


def _is_dir_writable(path_obj: Path) -> bool:
    if not path_obj.exists() or not path_obj.is_dir():
        return False
    try:
        if hasattr(os, "statvfs"):
            st = os.statvfs(str(path_obj))
            st_rdonly = getattr(os, "ST_RDONLY", 1)
            if st.f_flag & st_rdonly:
                return False
    except OSError:
        return False
    return os.access(path_obj, os.W_OK)


def _make_writable(path: Path) -> None:
    """Clear read-only attributes best-effort so Windows/Docker bind mounts unlink cleanly."""
    try:
        mode = path.lstat().st_mode
        if stat.S_ISLNK(mode):
            return
        if stat.S_ISDIR(mode):
            os.chmod(path, mode | stat.S_IRUSR | stat.S_IWUSR | stat.S_IXUSR)
        else:
            os.chmod(path, mode | stat.S_IRUSR | stat.S_IWUSR)
    except OSError:
        pass


def _rmtree_onerror(func: Callable[..., Any], path_str: str, _exc_info: Any) -> None:
    """shutil.rmtree error handler that clears read-only attributes before retrying once."""
    try:
        p = Path(path_str)
        _make_writable(p)
        if p.parent.exists():
            _make_writable(p.parent)
        func(path_str)
    except OSError:
        raise


def get_disk_usage_for_path(
    path: Path,
    *,
    disk_usage_fn: Optional[DiskUsageFn] = None,
    walk_up: bool = True,
) -> Optional[dict[str, Any]]:
    """Measure live total/used/free bytes and GB for the filesystem hosting `path`."""
    probe = Path(path)
    if walk_up:
        while not probe.exists() and probe.parent != probe:
            probe = probe.parent
    if not probe.exists():
        return None
    fn = disk_usage_fn or shutil.disk_usage
    try:
        usage = fn(str(probe))
        total = max(0, int(getattr(usage, "total", usage[0])))
        used = max(0, int(getattr(usage, "used", usage[1])))
        free = max(0, int(getattr(usage, "free", usage[2])))
        used_pct = round((used / total) * 100.0, 1) if total > 0 else 0.0
        return {
            "probe_path": probe.as_posix(),
            "total_bytes": total,
            "used_bytes": used,
            "free_bytes": free,
            "total_gb": round(total / GIB, 2),
            "used_gb": round(used / GIB, 2),
            "free_gb": round(free / GIB, 2),
            "used_pct": used_pct,
        }
    except OSError:
        return None


def collect_volume_telemetry(
    settings: Optional[RuntimeSettings] = None,
    *,
    disk_usage_fn: Optional[DiskUsageFn] = None,
) -> dict[str, Any]:
    """
    Collect real-time free/used/total space for C: SSD mounts (`/staging`, `/remux-work`,
    `/remux-out`) and D: Media Library mounts (`/media/movies`, `/media/tv`, `/media/music`).
    """
    cfg = settings or get_settings()
    c_targets = [
        ("staging", cfg.staging_root),
        ("remux_work", cfg.remux_work_root),
        ("remux_out", cfg.remux_out_root),
    ]
    d_targets = [
        ("movies", cfg.movies_root),
        ("tv", cfg.tv_root),
        ("music", cfg.music_root),
    ]

    def _inspect_mount_list(
        targets: Sequence[tuple[str, Path]],
        min_free_gb: float,
    ) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
        mounts: dict[str, dict[str, Any]] = {}
        primary_usage: Optional[dict[str, Any]] = None
        for key, mount_path in targets:
            exists = mount_path.exists() and mount_path.is_dir()
            writable = _is_dir_writable(mount_path) if exists else False
            usage = get_disk_usage_for_path(
                mount_path, disk_usage_fn=disk_usage_fn, walk_up=True
            )
            if primary_usage is None and usage is not None:
                primary_usage = usage
            free_gb = usage["free_gb"] if usage else None
            below_floor = (
                free_gb is not None and min_free_gb > 0 and free_gb < min_free_gb
            )
            mounts[key] = {
                "key": key,
                "path": mount_path.as_posix(),
                "exists": exists,
                "writable": writable,
                "free_bytes": usage["free_bytes"] if usage else None,
                "used_bytes": usage["used_bytes"] if usage else None,
                "total_bytes": usage["total_bytes"] if usage else None,
                "free_gb": free_gb,
                "used_gb": usage["used_gb"] if usage else None,
                "total_gb": usage["total_gb"] if usage else None,
                "used_pct": usage["used_pct"] if usage else None,
                "min_free_gb": round(float(min_free_gb), 2),
                "below_floor": below_floor,
            }

        if primary_usage is None:
            summary = {
                "available": False,
                "status": "unavailable",
                "free_bytes": None,
                "used_bytes": None,
                "total_bytes": None,
                "free_gb": None,
                "used_gb": None,
                "total_gb": None,
                "used_pct": None,
                "min_free_gb": round(float(min_free_gb), 2),
                "below_floor": False,
                "mounts": mounts,
            }
        else:
            below = min_free_gb > 0 and primary_usage["free_gb"] < min_free_gb
            summary = {
                "available": True,
                "status": "low_disk" if below else "healthy",
                "free_bytes": primary_usage["free_bytes"],
                "used_bytes": primary_usage["used_bytes"],
                "total_bytes": primary_usage["total_bytes"],
                "free_gb": primary_usage["free_gb"],
                "used_gb": primary_usage["used_gb"],
                "total_gb": primary_usage["total_gb"],
                "used_pct": primary_usage["used_pct"],
                "min_free_gb": round(float(min_free_gb), 2),
                "below_floor": below,
                "mounts": mounts,
            }
        return mounts, summary

    _, c_summary = _inspect_mount_list(c_targets, cfg.c_min_free_gb)
    _, d_summary = _inspect_mount_list(d_targets, cfg.d_min_free_gb)

    return {
        "c": {**c_summary, "label": "C: SSD Staging"},
        "d": {**d_summary, "label": "D: Media Library"},
        "thresholds": {
            "c_min_free_gb": round(float(cfg.c_min_free_gb), 2),
            "d_min_free_gb": round(float(cfg.d_min_free_gb), 2),
            "c_preflight_multiplier": round(float(cfg.c_preflight_multiplier), 2),
            "staging_orphan_hours": round(float(cfg.staging_orphan_hours), 2),
        },
        "circuit_breaker_tripped": bool(c_summary["below_floor"] or d_summary["below_floor"]),
    }


def check_disk_guard_preflight(
    source_size_bytes: int,
    *,
    target_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    disk_usage_fn: Optional[DiskUsageFn] = None,
) -> dict[str, Any]:
    """
    Evaluate Pass 14 Section 14.1 disk-space circuit breaker prior to launching a remux
    or staged copy job:
      - C: free space must meet `C_MIN_FREE_GB` (default 25 GB) AND `>= 1.2x` source size.
      - D: free space must meet `D_MIN_FREE_GB` (default 50 GB).
    """
    cfg = settings or get_settings()
    safe_size = max(0, int(source_size_bytes or 0))
    c_min_gb = max(0.0, float(getattr(cfg, "c_min_free_gb", 25.0)))
    d_min_gb = max(0.0, float(getattr(cfg, "d_min_free_gb", 50.0)))
    c_mult = max(1.0, float(getattr(cfg, "c_preflight_multiplier", 1.2)))

    c_min_bytes = int(c_min_gb * GIB)
    d_min_bytes = int(d_min_gb * GIB)
    c_source_required_bytes = int(safe_size * c_mult)
    c_effective_required_bytes = max(c_min_bytes, c_source_required_bytes)

    c_usage = get_disk_usage_for_path(
        cfg.staging_root, disk_usage_fn=disk_usage_fn, walk_up=True
    )
    d_probe = target_path.parent if target_path is not None else cfg.movies_root
    d_usage = get_disk_usage_for_path(
        d_probe, disk_usage_fn=disk_usage_fn, walk_up=True
    )

    c_free_bytes = c_usage["free_bytes"] if c_usage else None
    d_free_bytes = d_usage["free_bytes"] if d_usage else None
    c_free_gb = c_usage["free_gb"] if c_usage else None
    d_free_gb = d_usage["free_gb"] if d_usage else None

    breach_code: Optional[str] = None
    reason = (
        f"Disk-Guard OK: C: {c_free_gb if c_free_gb is not None else 'n/a'} GB free "
        f"(floor {c_min_gb:.1f} GB, {c_mult:.2f}x source = {c_source_required_bytes / GIB:.2f} GB); "
        f"D: {d_free_gb if d_free_gb is not None else 'n/a'} GB free (floor {d_min_gb:.1f} GB)."
    )

    if c_free_bytes is None:
        breach_code = "LOW_DISK_C_UNAVAILABLE"
        reason = (
            f"Disk-Guard paused job: staging mount {cfg.staging_root.as_posix()} "
            f"disk usage is unavailable."
        )
    elif c_min_bytes > 0 and c_free_bytes < c_min_bytes:
        breach_code = "LOW_DISK_C_FLOOR"
        reason = (
            f"Disk-Guard paused job: C: staging free space ({c_free_gb:.2f} GB) "
            f"is below safety floor C_MIN_FREE_GB ({c_min_gb:.1f} GB)."
        )
    elif c_source_required_bytes > 0 and c_free_bytes < c_source_required_bytes:
        breach_code = "LOW_DISK_C_SOURCE_FIT"
        reason = (
            f"Disk-Guard paused job: C: staging free space ({c_free_gb:.2f} GB) "
            f"is below {c_mult:.2f}x source size ({c_source_required_bytes / GIB:.2f} GB)."
        )
    elif d_min_bytes > 0 and d_free_bytes is not None and d_free_bytes < d_min_bytes:
        breach_code = "LOW_DISK_D_FLOOR"
        reason = (
            f"Disk-Guard paused job: D: media library free space ({d_free_gb:.2f} GB) "
            f"is below safety floor D_MIN_FREE_GB ({d_min_gb:.1f} GB)."
        )

    ok = breach_code is None
    return {
        "ok": ok,
        "status": "ok" if ok else "paused_low_disk",
        "code": breach_code,
        "reason": reason,
        "source_size_bytes": safe_size,
        "source_size_gb": round(safe_size / GIB, 3),
        "c_free_bytes": c_free_bytes,
        "c_free_gb": c_free_gb,
        "c_min_free_gb": round(c_min_gb, 2),
        "c_preflight_multiplier": round(c_mult, 2),
        "c_source_required_bytes": c_source_required_bytes,
        "c_effective_required_bytes": c_effective_required_bytes,
        "c_effective_required_gb": round(c_effective_required_bytes / GIB, 2),
        "d_free_bytes": d_free_bytes,
        "d_free_gb": d_free_gb,
        "d_min_free_gb": round(d_min_gb, 2),
        "c_path": cfg.staging_root.as_posix(),
        "d_path": d_probe.as_posix(),
    }


def compute_fast_head_tail_hash(
    path: Path,
    *,
    chunk_bytes: int = HEAD_TAIL_HASH_CHUNK_BYTES,
) -> str:
    """
    Compute a fast deterministic SHA-256 fingerprint over file size + head chunk + tail chunk.
    Files smaller than or equal to `2 * chunk_bytes` are hashed in full.
    """
    if not path.is_file():
        raise FileNotFoundError(f"Cannot hash missing file: {path}")
    size = int(path.stat().st_size)
    hasher = hashlib.sha256()
    hasher.update(str(size).encode("ascii"))
    hasher.update(b":")

    safe_chunk = max(4096, int(chunk_bytes))
    with open(path, "rb") as fh:
        if size <= safe_chunk * 2:
            while True:
                buf = fh.read(safe_chunk)
                if not buf:
                    break
                hasher.update(buf)
        else:
            head = fh.read(safe_chunk)
            hasher.update(head)
            fh.seek(max(0, size - safe_chunk))
            tail = fh.read(safe_chunk)
            hasher.update(tail)
    return hasher.hexdigest()


def build_part_path(dst: Path) -> Path:
    """Return `<target>.mm.part` inside the destination directory."""
    return dst.parent / f"{dst.name}{MM_PART_SUFFIX}"


def atomic_copy_to_part(
    src: Path,
    dst: Path,
    *,
    allowed_src_roots: Optional[Sequence[Path]] = None,
    allowed_dst_roots: Optional[Sequence[Path]] = None,
    progress_cb: Optional[Callable[[int, int, float], None]] = None,
    cancel_check: Optional[Callable[[], bool]] = None,
    copy_chunk_bytes: int = DEFAULT_COPY_CHUNK_BYTES,
    verify_hash: bool = True,
    after_copy_hook: Optional[Callable[[Path], None]] = None,
) -> dict[str, Any]:
    """
    Stream `src` into `<dst>.mm.part` inside `dst.parent`, fsync, and verify exact byte size
    + fast head/tail SHA-256 hash. Deletes `.mm.part` cleanly on any failure or cancellation
    without touching `src`. Caller is responsible for finalizing via `os.replace(part, dst)`.
    """
    if src.is_symlink():
        raise PermissionError(f"Refusing to copy symbolic link source: {src}")
    if dst.is_symlink():
        raise PermissionError(f"Refusing to overwrite symbolic link destination: {dst}")

    src_path = (
        _assert_path_confined(src, allowed_src_roots, "Source transfer")
        if allowed_src_roots
        else src.resolve()
    )
    dst_path = (
        _assert_path_confined(dst, allowed_dst_roots, "Destination transfer")
        if allowed_dst_roots
        else dst.resolve()
    )

    if not src_path.is_file():
        raise FileNotFoundError(f"Source file does not exist: {src_path}")

    part_path = build_part_path(dst_path)
    if allowed_dst_roots:
        part_path = _assert_path_confined(part_path, allowed_dst_roots, "Destination part")

    src_size = int(src_path.stat().st_size)
    src_hash = compute_fast_head_tail_hash(src_path) if verify_hash else None

    dst_path.parent.mkdir(parents=True, exist_ok=True)
    if part_path.exists() or part_path.is_symlink():
        _make_writable(part_path)
        part_path.unlink()

    chunk_size = max(4096, int(copy_chunk_bytes))
    copied = 0
    ema_mbps = 0.0
    last_emit = time.monotonic()
    last_bytes = 0

    try:
        with open(src_path, "rb") as fsrc, open(part_path, "wb") as fdst:
            while True:
                if cancel_check is not None and cancel_check():
                    raise InterruptedError("Transfer cancelled before completion")
                buf = fsrc.read(chunk_size)
                if not buf:
                    break
                fdst.write(buf)
                copied += len(buf)
                if progress_cb is not None:
                    now = time.monotonic()
                    dt = now - last_emit
                    if dt >= 0.5 or copied >= src_size:
                        inst = ((copied - last_bytes) / max(dt, 0.001)) / (1024.0 * 1024.0)
                        ema_mbps = inst if ema_mbps <= 0.0 else (0.3 * inst + 0.7 * ema_mbps)
                        try:
                            progress_cb(copied, src_size, ema_mbps)
                        except Exception:
                            pass
                        last_emit = now
                        last_bytes = copied
            fdst.flush()
            try:
                os.fsync(fdst.fileno())
            except OSError:
                pass

        if cancel_check is not None and cancel_check():
            raise InterruptedError("Transfer cancelled after copy")

        if after_copy_hook is not None:
            after_copy_hook(part_path)

        # Gate 1: Exact byte size verification
        part_size = int(part_path.stat().st_size)
        if part_size != src_size:
            raise AtomicTransferError(
                f"Atomic handoff size mismatch for {dst_path.name}: "
                f"expected {src_size:,} B, wrote {part_size:,} B.",
                code="PART_SIZE_MISMATCH",
            )

        # Gate 2: Fast head/tail SHA-256 verification
        part_hash: Optional[str] = None
        if verify_hash:
            part_hash = compute_fast_head_tail_hash(part_path)
            if part_hash != src_hash:
                raise AtomicTransferError(
                    f"Atomic handoff hash mismatch for {dst_path.name}: "
                    f"source head/tail digest differs from {part_path.name}.",
                    code="PART_HASH_MISMATCH",
                )

        try:
            shutil.copystat(str(src_path), str(part_path))
        except OSError:
            pass

        return {
            "ok": True,
            "source_path": src_path.as_posix(),
            "destination_path": dst_path.as_posix(),
            "part_path": part_path.as_posix(),
            "size_bytes": part_size,
            "head_tail_sha256": part_hash,
        }
    except BaseException:
        if part_path.exists() or part_path.is_symlink():
            try:
                _make_writable(part_path)
                part_path.unlink()
            except OSError:
                pass
        raise


def atomic_cross_volume_move(
    src: Path,
    dst: Path,
    *,
    allowed_src_roots: Optional[Sequence[Path]] = None,
    allowed_dst_roots: Optional[Sequence[Path]] = None,
    progress_cb: Optional[Callable[[int, int, float], None]] = None,
    cancel_check: Optional[Callable[[], bool]] = None,
    copy_chunk_bytes: int = DEFAULT_COPY_CHUNK_BYTES,
    verify_hash: bool = True,
    remove_source: bool = True,
    after_copy_hook: Optional[Callable[[Path], None]] = None,
) -> dict[str, Any]:
    """
    Section 14.2 centralized C: <-> D: atomic move helper:
      1. Stream/copy `src` to `<dst>.mm.part` inside destination directory.
      2. Verify exact byte size + fast head/tail SHA-256 hash.
      3. Atomically rename `<dst>.mm.part` -> `<dst>` via `os.replace`.
      4. Verify destination exists with matching size, then unlink `src`.
      5. On any I/O error or cancellation, delete `<dst>.mm.part` and preserve `src` untouched.
    """
    copy_info = atomic_copy_to_part(
        src,
        dst,
        allowed_src_roots=allowed_src_roots,
        allowed_dst_roots=allowed_dst_roots,
        progress_cb=progress_cb,
        cancel_check=cancel_check,
        copy_chunk_bytes=copy_chunk_bytes,
        verify_hash=verify_hash,
        after_copy_hook=after_copy_hook,
    )
    src_path = Path(copy_info["source_path"])
    dst_path = Path(copy_info["destination_path"])
    part_path = Path(copy_info["part_path"])
    expected_size = int(copy_info["size_bytes"])

    try:
        os.replace(str(part_path), str(dst_path))
        if not dst_path.is_file() or int(dst_path.stat().st_size) != expected_size:
            raise AtomicTransferError(
                f"Atomic rename verification failed for {dst_path.name}.",
                code="RENAME_VERIFY_FAILED",
            )
    except BaseException:
        if part_path.exists() or part_path.is_symlink():
            try:
                _make_writable(part_path)
                part_path.unlink()
            except OSError:
                pass
        raise

    source_removed = False
    if remove_source and src_path.resolve() != dst_path.resolve():
        _make_writable(src_path)
        src_path.unlink()
        source_removed = True

    return {
        "ok": True,
        "source_path": src_path.as_posix(),
        "destination_path": dst_path.as_posix(),
        "part_path": part_path.as_posix(),
        "size_bytes": expected_size,
        "head_tail_sha256": copy_info["head_tail_sha256"],
        "source_removed": source_removed,
    }


def is_protected_staging_path(path: Path, staging_root: Path) -> bool:
    """
    Return True if `path` is `/staging` itself, `/staging/sabnzbd`, `/staging/rdtclient`,
    or any descendant inside those active downloader mount directories.
    """
    try:
        root_res = staging_root.resolve()
        cand_res = path.resolve()
    except OSError:
        return True
    if cand_res == root_res:
        return True
    for name in PROTECTED_STAGING_SUBDIRS:
        protected_dir = (root_res / name).resolve()
        if cand_res == protected_dir:
            return True
        try:
            cand_res.relative_to(protected_dir)
            return True
        except ValueError:
            continue
    return False


def _get_active_job_context(db_path: Optional[Path] = None) -> tuple[set[str], set[Path]]:
    """Collect active job IDs and resolved staging/backup file paths from `video_jobs`."""
    active_ids: set[str] = set()
    active_paths: set[Path] = set()
    target_db = db_path or get_db_path()
    if not target_db.exists():
        return active_ids, active_paths
    try:
        init_db(target_db)
        with db_session(target_db) as conn:
            rows = conn.execute(
                """
                SELECT id, staging_temp_path, backup_path, backup_orig_path
                FROM video_jobs
                WHERE status IN ('queued', 'running', 'paused_low_disk')
                """
            ).fetchall()
            for r in rows:
                if r["id"] is not None:
                    active_ids.add(str(r["id"]))
                for col in ("staging_temp_path", "backup_path", "backup_orig_path"):
                    raw = r[col]
                    if raw:
                        try:
                            active_paths.add(Path(str(raw)).resolve())
                        except OSError:
                            pass
    except Exception:
        pass
    return active_ids, active_paths


def _is_path_owned_by_active_job(
    candidate: Path,
    *,
    active_job_ids: set[str],
    active_paths: set[Path],
    staging_root: Path,
) -> bool:
    try:
        cand_res = candidate.resolve()
    except OSError:
        return True

    if cand_res in active_paths:
        return True

    # Protect any parent directory containing an active job file, or child of an active dir
    for ap in active_paths:
        try:
            ap.relative_to(cand_res)
            return True
        except ValueError:
            pass
        try:
            cand_res.relative_to(ap)
            return True
        except ValueError:
            pass

    # Protect `/staging/backups/<active_job_id>` and its descendants
    backups_root = (staging_root / "backups").resolve()
    for jid in active_job_ids:
        job_backup_dir = (backups_root / jid).resolve()
        if cand_res == job_backup_dir:
            return True
        try:
            cand_res.relative_to(job_backup_dir)
            return True
        except ValueError:
            pass
        # Protect active remux temp artifacts matching job id in work dirs
        if f"remux_job_{jid}" in cand_res.name or f"job_{jid}." in cand_res.name:
            return True

    return False


def _scan_directory_metrics(
    root: Path,
    *,
    exclude_top_subdirs: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """Walk `root` (skipping symlinks and excluded top-level subdirs) to compute usage and oldest mtime."""
    exists = root.exists() and root.is_dir()
    if not exists:
        return {
            "exists": False,
            "writable": False,
            "size_bytes": 0,
            "size_gb": 0.0,
            "file_count": 0,
            "dir_count": 0,
            "oldest_file_mtime": None,
            "oldest_file_age_hours": None,
        }

    writable = _is_dir_writable(root)
    size_bytes = 0
    file_count = 0
    dir_count = 0
    oldest_mtime: Optional[float] = None
    now_ts = time.time()

    try:
        root_res = root.resolve()
        for dirpath, dirnames, filenames in os.walk(root_res, topdown=True, followlinks=False):
            cur_dir = Path(dirpath)
            if cur_dir == root_res and exclude_top_subdirs:
                dirnames[:] = [
                    d
                    for d in dirnames
                    if d.lower() not in exclude_top_subdirs
                    and not (cur_dir / d).is_symlink()
                ]
            else:
                dirnames[:] = [d for d in dirnames if not (cur_dir / d).is_symlink()]
            dir_count += len(dirnames)
            for fname in filenames:
                fpath = cur_dir / fname
                try:
                    if fpath.is_symlink():
                        continue
                    st = fpath.lstat()
                    if stat.S_ISREG(st.st_mode):
                        size_bytes += int(st.st_size)
                        file_count += 1
                        if oldest_mtime is None or st.st_mtime < oldest_mtime:
                            oldest_mtime = float(st.st_mtime)
                except OSError:
                    pass
    except OSError:
        pass

    oldest_iso: Optional[str] = None
    oldest_age_hours: Optional[float] = None
    if oldest_mtime is not None:
        oldest_iso = datetime.fromtimestamp(oldest_mtime, tz=timezone.utc).isoformat()
        oldest_age_hours = round(max(0.0, (now_ts - oldest_mtime) / 3600.0), 2)

    return {
        "exists": True,
        "writable": writable,
        "size_bytes": size_bytes,
        "size_gb": round(size_bytes / GIB, 3),
        "file_count": file_count,
        "dir_count": dir_count,
        "oldest_file_mtime": oldest_iso,
        "oldest_file_age_hours": oldest_age_hours,
    }


def get_staging_status(
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    disk_usage_fn: Optional[DiskUsageFn] = None,
) -> dict[str, Any]:
    """
    Build `GET /api/staging/status` payload: per-directory disk usage, file counts,
    and oldest file age across `/staging`, `/staging/sabnzbd`, `/staging/rdtclient`,
    `/remux-work`, and `/remux-out`, plus C:/D: disk-guard telemetry.
    """
    cfg = settings or get_settings()
    volumes = collect_volume_telemetry(cfg, disk_usage_fn=disk_usage_fn)

    sab_dir = cfg.staging_root / "sabnzbd"
    rdt_dir = cfg.staging_root / "rdtclient"
    dir_specs = [
        ("staging", "Staging Root (Backups & Work)", cfg.staging_root, False, PROTECTED_STAGING_SUBDIRS),
        ("sabnzbd", "SABnzbd Mount (Protected)", sab_dir, True, frozenset()),
        ("rdtclient", "RDT-Client Mount (Protected)", rdt_dir, True, frozenset()),
        ("remux_work", "Remux Work (C: SSD)", cfg.remux_work_root, False, frozenset()),
        ("remux_out", "Remux Output (C: SSD)", cfg.remux_out_root, False, frozenset()),
    ]

    directories: list[dict[str, Any]] = []
    for key, label, path_obj, protected, excluded in dir_specs:
        metrics = _scan_directory_metrics(path_obj, exclude_top_subdirs=excluded)
        usage = get_disk_usage_for_path(path_obj, disk_usage_fn=disk_usage_fn, walk_up=True)
        directories.append(
            {
                "key": key,
                "label": label,
                "path": path_obj.as_posix(),
                "volume": "C:",
                "protected": protected,
                **metrics,
                "disk_free_gb": usage["free_gb"] if usage else None,
                "disk_used_gb": usage["used_gb"] if usage else None,
                "disk_total_gb": usage["total_gb"] if usage else None,
                "disk_used_pct": usage["used_pct"] if usage else None,
            }
        )

    paused_low_disk_jobs = 0
    active_jobs = 0
    target_db = db_path or get_db_path()
    if target_db.exists():
        try:
            init_db(target_db)
            with db_session(target_db) as conn:
                paused_row = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM video_jobs WHERE status = 'paused_low_disk'"
                ).fetchone()
                active_row = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM video_jobs WHERE status IN ('queued', 'running')"
                ).fetchone()
                paused_low_disk_jobs = int(paused_row["cnt"]) if paused_row else 0
                active_jobs = int(active_row["cnt"]) if active_row else 0
        except Exception:
            pass

    return {
        "checked_at": _utc_now_iso(),
        "always_use_staging": bool(cfg.always_use_staging),
        "volumes": {
            "c": volumes["c"],
            "d": volumes["d"],
        },
        "thresholds": volumes["thresholds"],
        "circuit_breaker_tripped": volumes["circuit_breaker_tripped"],
        "paused_low_disk_jobs": paused_low_disk_jobs,
        "active_jobs": active_jobs,
        "directories": directories,
    }


def _mark_deleted_job_backups_in_db(
    db_path: Optional[Path],
    deleted_paths: set[Path],
    *,
    wipe_missing_non_active: bool = False,
) -> None:
    """Clear `backup_path` / `backup_orig_path` in SQLite for non-active jobs whose backups were removed."""
    target_db = db_path or get_db_path()
    if not target_db.exists():
        return
    now_iso = _utc_now_iso()
    try:
        init_db(target_db)
        with db_write_session(target_db) as conn:
            rows = conn.execute(
                """
                SELECT id, status, backup_path, backup_orig_path
                FROM video_jobs
                WHERE (backup_path IS NOT NULL OR backup_orig_path IS NOT NULL)
                  AND status NOT IN ('queued', 'running', 'paused_low_disk')
                """
            ).fetchall()
            for r in rows:
                raw_bp = r["backup_path"] or r["backup_orig_path"]
                if not raw_bp:
                    continue
                bp = Path(str(raw_bp))
                try:
                    bp_res = bp.resolve()
                except OSError:
                    bp_res = bp
                if bp_res in deleted_paths or (wipe_missing_non_active and not bp.exists()):
                    conn.execute(
                        """
                        UPDATE video_jobs
                        SET backup_path = NULL,
                            backup_orig_path = NULL,
                            backup_deleted_at = COALESCE(backup_deleted_at, ?),
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (now_iso, now_iso, int(r["id"])),
                    )
    except Exception:
        pass


def wipe_staging_backups(
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    include_remux_work: bool = False,
) -> dict[str, Any]:
    """
    Section 14.3 Wipe All Staging Backups:
      - Recursively inspects `/staging` (root artifacts, `/staging/backups`, `/staging/work`,
        nested folders, hidden/temp/`.bak`/`.part` leftovers) and optionally `/remux-work`.
      - Strictly preserves `/staging/sabnzbd`, `/staging/rdtclient`, and any file/dir owned
        by an active job (`queued`, `running`, `paused_low_disk`).
      - Clears read-only flags before unlinking and collects per-path errors transparently.
      - Returns `deleted_files`, `deleted_dirs`, `freed_bytes`, `skipped_active`, `errors`
        alongside backward-compatible keys `purged_count`, `reclaimed_bytes`, `failed`, `backups_usage`.
    """
    cfg = settings or get_settings()
    active_job_ids, active_paths = _get_active_job_context(db_path)

    deleted_files = 0
    deleted_dirs = 0
    freed_bytes = 0
    skipped_active: list[str] = []
    errors: list[dict[str, str]] = []
    deleted_file_paths: set[Path] = set()

    # Keep structural container roots (`/staging`, `/remux-work`) and protected downloader mounts
    staging_root = cfg.staging_root
    remux_work_root = cfg.remux_work_root
    target_roots: list[tuple[Path, bool]] = [(staging_root, True)]
    if include_remux_work:
        target_roots.append((remux_work_root, False))

    for root, is_staging_root in target_roots:
        if not root.exists() or not root.is_dir():
            continue
        root_res = root.resolve()

        # Walk bottom-up so files are unlinked before their enclosing empty directories are removed
        for dirpath, dirnames, filenames in os.walk(root_res, topdown=True, followlinks=False):
            cur_dir = Path(dirpath)
            if is_staging_root and cur_dir == root_res:
                # Strictly exclude `/staging/sabnzbd` and `/staging/rdtclient` from traversal
                dirnames[:] = [
                    d
                    for d in dirnames
                    if d.lower() not in PROTECTED_STAGING_SUBDIRS
                    and not (cur_dir / d).is_symlink()
                ]
            else:
                dirnames[:] = [d for d in dirnames if not (cur_dir / d).is_symlink()]

            # Delete eligible files in this directory
            for fname in filenames:
                fpath = cur_dir / fname
                if fpath.is_symlink():
                    continue
                if is_staging_root and is_protected_staging_path(fpath, root_res):
                    continue
                if _is_path_owned_by_active_job(
                    fpath,
                    active_job_ids=active_job_ids,
                    active_paths=active_paths,
                    staging_root=staging_root,
                ):
                    skipped_active.append(fpath.as_posix())
                    continue
                try:
                    confined = _assert_path_confined(fpath, [root_res], "Staging wipe target")
                    fsize = int(confined.lstat().st_size)
                    _make_writable(confined)
                    _make_writable(confined.parent)
                    confined.unlink()
                    deleted_files += 1
                    freed_bytes += fsize
                    deleted_file_paths.add(confined)
                except Exception as exc:
                    errors.append({"path": fpath.as_posix(), "error": str(exc)})

        # Second pass bottom-up to remove empty leftover directories (never root or protected dirs)
        all_dirs: list[Path] = []
        for dirpath, dirnames, _filenames in os.walk(root_res, topdown=True, followlinks=False):
            cur_dir = Path(dirpath)
            if is_staging_root and cur_dir == root_res:
                dirnames[:] = [
                    d
                    for d in dirnames
                    if d.lower() not in PROTECTED_STAGING_SUBDIRS
                    and not (cur_dir / d).is_symlink()
                ]
            else:
                dirnames[:] = [d for d in dirnames if not (cur_dir / d).is_symlink()]
            for d in dirnames:
                all_dirs.append(cur_dir / d)

        # Sort deepest paths first
        all_dirs.sort(key=lambda p: len(p.parts), reverse=True)
        for dpath in all_dirs:
            if not dpath.exists() or dpath.is_symlink():
                continue
            if is_staging_root and is_protected_staging_path(dpath, root_res):
                continue
            if _is_path_owned_by_active_job(
                dpath,
                active_job_ids=active_job_ids,
                active_paths=active_paths,
                staging_root=staging_root,
            ):
                continue
            try:
                confined_dir = _assert_path_confined(dpath, [root_res], "Staging wipe dir")
                if confined_dir == root_res:
                    continue
                # Only remove if empty (or fully clearable); non-empty dirs hold skipped/errored items
                if not any(confined_dir.iterdir()):
                    _make_writable(confined_dir)
                    _make_writable(confined_dir.parent)
                    shutil.rmtree(confined_dir, onerror=_rmtree_onerror)
                    deleted_dirs += 1
            except Exception as exc:
                errors.append({"path": dpath.as_posix(), "error": str(exc)})

    _mark_deleted_job_backups_in_db(
        db_path, deleted_file_paths, wipe_missing_non_active=True
    )

    # Compute live remaining staging usage (excluding protected downloader mounts)
    staging_metrics = _scan_directory_metrics(
        staging_root, exclude_top_subdirs=PROTECTED_STAGING_SUBDIRS
    )
    backups_usage = {
        "path": (staging_root / "backups").as_posix(),
        "exists": staging_metrics["exists"],
        "total_bytes": staging_metrics["size_bytes"],
        "total_gb": round(staging_metrics["size_bytes"] / GIB, 2),
        "file_count": staging_metrics["file_count"],
        "folder_count": staging_metrics["dir_count"],
    }

    return {
        "ok": len(errors) == 0,
        "deleted_files": deleted_files,
        "deleted_dirs": deleted_dirs,
        "freed_bytes": freed_bytes,
        "skipped_active": skipped_active,
        "errors": errors,
        "include_remux_work": bool(include_remux_work),
        "preserved_dirs": [
            (staging_root / "sabnzbd").as_posix(),
            (staging_root / "rdtclient").as_posix(),
        ],
        # Backward-compatible fields for existing clients/tests
        "purged_count": deleted_files,
        "reclaimed_bytes": freed_bytes,
        "failed": len(errors),
        "backups_usage": backups_usage,
    }


def cleanup_staging_orphans(
    *,
    dry_run: bool = True,
    orphan_hours: Optional[float] = None,
    include_remux_work: bool = True,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
) -> dict[str, Any]:
    """
    Section 14.3 Orphan Sweeper (`POST /api/staging/cleanup?dry_run=true|false`):
      - Previews or purges orphaned files older than `STAGING_ORPHAN_HOURS` (default 24h)
        that are not referenced by any active job (`queued`, `running`, `paused_low_disk`).
      - Strictly preserves `/staging/sabnzbd` and `/staging/rdtclient`.
    """
    cfg = settings or get_settings()
    cutoff_hours = (
        max(0.0, float(orphan_hours))
        if orphan_hours is not None
        else max(0.0, float(cfg.staging_orphan_hours))
    )
    cutoff_sec = cutoff_hours * 3600.0
    now_ts = time.time()

    active_job_ids, active_paths = _get_active_job_context(db_path)
    staging_root = cfg.staging_root
    target_roots: list[tuple[Path, bool]] = [(staging_root, True)]
    if include_remux_work:
        target_roots.append((cfg.remux_work_root, False))

    candidates: list[dict[str, Any]] = []
    candidate_count = 0
    candidate_bytes = 0
    deleted_files = 0
    deleted_dirs = 0
    freed_bytes = 0
    skipped_active: list[str] = []
    errors: list[dict[str, str]] = []
    deleted_file_paths: set[Path] = set()

    for root, is_staging_root in target_roots:
        if not root.exists() or not root.is_dir():
            continue
        root_res = root.resolve()

        for dirpath, dirnames, filenames in os.walk(root_res, topdown=True, followlinks=False):
            cur_dir = Path(dirpath)
            if is_staging_root and cur_dir == root_res:
                dirnames[:] = [
                    d
                    for d in dirnames
                    if d.lower() not in PROTECTED_STAGING_SUBDIRS
                    and not (cur_dir / d).is_symlink()
                ]
            else:
                dirnames[:] = [d for d in dirnames if not (cur_dir / d).is_symlink()]

            for fname in filenames:
                fpath = cur_dir / fname
                if fpath.is_symlink():
                    continue
                if is_staging_root and is_protected_staging_path(fpath, root_res):
                    continue
                if _is_path_owned_by_active_job(
                    fpath,
                    active_job_ids=active_job_ids,
                    active_paths=active_paths,
                    staging_root=staging_root,
                ):
                    skipped_active.append(fpath.as_posix())
                    continue

                try:
                    confined = _assert_path_confined(fpath, [root_res], "Staging orphan")
                    st = confined.lstat()
                    if not stat.S_ISREG(st.st_mode):
                        continue
                    age_sec = max(0.0, now_ts - float(st.st_mtime))
                    if age_sec < cutoff_sec:
                        continue
                    fsize = int(st.st_size)
                    candidate_count += 1
                    candidate_bytes += fsize
                    if len(candidates) < 200:
                        candidates.append(
                            {
                                "path": confined.as_posix(),
                                "size_bytes": fsize,
                                "age_hours": round(age_sec / 3600.0, 2),
                            }
                        )
                    if not dry_run:
                        _make_writable(confined)
                        _make_writable(confined.parent)
                        confined.unlink()
                        deleted_files += 1
                        freed_bytes += fsize
                        deleted_file_paths.add(confined)
                except Exception as exc:
                    errors.append({"path": fpath.as_posix(), "error": str(exc)})

        if not dry_run:
            # Prune empty directories left behind by orphan file deletion
            empty_dirs: list[Path] = []
            for dirpath, dirnames, _filenames in os.walk(root_res, topdown=True, followlinks=False):
                cur_dir = Path(dirpath)
                if is_staging_root and cur_dir == root_res:
                    dirnames[:] = [
                        d
                        for d in dirnames
                        if d.lower() not in PROTECTED_STAGING_SUBDIRS
                        and not (cur_dir / d).is_symlink()
                    ]
                else:
                    dirnames[:] = [d for d in dirnames if not (cur_dir / d).is_symlink()]
                for d in dirnames:
                    empty_dirs.append(cur_dir / d)

            empty_dirs.sort(key=lambda p: len(p.parts), reverse=True)
            for dpath in empty_dirs:
                if not dpath.exists() or dpath.is_symlink():
                    continue
                if is_staging_root and is_protected_staging_path(dpath, root_res):
                    continue
                if _is_path_owned_by_active_job(
                    dpath,
                    active_job_ids=active_job_ids,
                    active_paths=active_paths,
                    staging_root=staging_root,
                ):
                    continue
                try:
                    confined_dir = _assert_path_confined(dpath, [root_res], "Staging orphan dir")
                    if confined_dir != root_res and not any(confined_dir.iterdir()):
                        _make_writable(confined_dir)
                        _make_writable(confined_dir.parent)
                        shutil.rmtree(confined_dir, onerror=_rmtree_onerror)
                        deleted_dirs += 1
                except Exception as exc:
                    errors.append({"path": dpath.as_posix(), "error": str(exc)})

    if not dry_run and deleted_file_paths:
        _mark_deleted_job_backups_in_db(db_path, deleted_file_paths, wipe_missing_non_active=False)

    return {
        "ok": len(errors) == 0,
        "dry_run": bool(dry_run),
        "cutoff_hours": round(cutoff_hours, 2),
        "include_remux_work": bool(include_remux_work),
        "candidate_files": candidate_count if dry_run else deleted_files,
        "reclaimable_bytes": candidate_bytes if dry_run else freed_bytes,
        "deleted_files": deleted_files,
        "deleted_dirs": deleted_dirs,
        "freed_bytes": freed_bytes,
        "skipped_active": skipped_active,
        "errors": errors,
        "candidates": candidates,
        "preserved_dirs": [
            (staging_root / "sabnzbd").as_posix(),
            (staging_root / "rdtclient").as_posix(),
        ],
    }


__all__ = [
    "ACTIVE_JOB_STATUSES",
    "AtomicTransferError",
    "DEFAULT_COPY_CHUNK_BYTES",
    "DiskGuardPausedError",
    "GIB",
    "HEAD_TAIL_HASH_CHUNK_BYTES",
    "MM_PART_SUFFIX",
    "PROTECTED_STAGING_SUBDIRS",
    "atomic_copy_to_part",
    "atomic_cross_volume_move",
    "build_part_path",
    "check_disk_guard_preflight",
    "cleanup_staging_orphans",
    "collect_volume_telemetry",
    "compute_fast_head_tail_hash",
    "get_disk_usage_for_path",
    "get_staging_status",
    "is_protected_staging_path",
    "wipe_staging_backups",
]
