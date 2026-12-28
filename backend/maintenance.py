from __future__ import annotations

import json
import os
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Optional

from .config import RuntimeSettings, get_settings, scrub_secrets
from .db import chunk_ids, db_session, db_write_session, get_db_path, init_db

MaintenanceScope = Literal[
    "video_jobs",
    "pipeline_traces",
    "intake_items",
    "watchdog_history",
    "notification_deliveries",
    "arr_events",
]

VALID_SCOPES: frozenset[str] = frozenset(
    {
        "video_jobs",
        "pipeline_traces",
        "intake_items",
        "watchdog_history",
        "notification_deliveries",
        "arr_events",
    }
)

_ARCHIVE_FILENAME_RE = re.compile(r"^[A-Za-z0-9_.-]+\.json$")
_TERMINAL_VIDEO_JOB_STATUSES = ("completed", "failed", "cancelled", "rolled_back")
_TERMINAL_TRACE_STATUSES = ("ready", "failed", "skipped_loop")


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _utc_filename_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def resolve_archive_dir(db_path: Optional[Path] = None) -> Path:
    """Resolve confined persistent archive log directory adjacent to the SQLite DB."""
    target_db = Path(db_path) if db_path is not None else get_db_path()
    if str(target_db) == ":memory:":
        base = Path("/tmp/media_medic_logs/archives")
    else:
        base = target_db.parent / "logs" / "archives"
    base.mkdir(parents=True, exist_ok=True)
    return base


def _assert_archive_path_confined(archive_dir: Path, filename: str) -> Path:
    cleaned = (filename or "").strip()
    if not cleaned or not _ARCHIVE_FILENAME_RE.match(cleaned) or ".." in cleaned:
        raise ValueError("Invalid archive log filename")
    root = archive_dir.resolve()
    candidate = (root / cleaned).resolve()
    try:
        candidate.relative_to(root)
    except ValueError as exc:
        raise ValueError("Archive log path escapes confined archive directory") from exc
    return candidate


_SECRET_PATTERNS = (
    re.compile(r"\b\d{8,10}:AA[A-Za-z0-9_-]{20,}\b"),
    re.compile(r"https://discord(?:app)?\.com/api/webhooks/\d+/[A-Za-z0-9_-]+"),
    re.compile(r"(?i)\b(bearer\s+)[A-Za-z0-9._~+/=-]{12,}"),
)


def _scrub_value(value: Any, cfg: RuntimeSettings) -> Any:
    if isinstance(value, str):
        cleaned = scrub_secrets(value, cfg)
        for pat in _SECRET_PATTERNS:
            cleaned = pat.sub("[REDACTED]", cleaned)
        return cleaned
    if isinstance(value, list):
        return [_scrub_value(v, cfg) for v in value]
    if isinstance(value, dict):
        return {str(k): _scrub_value(v, cfg) for k, v in value.items()}
    return value


def _write_archive_atomically(
    archive_dir: Path,
    *,
    scope: str,
    records: list[dict[str, Any]],
    skipped_count: int,
    actor: str,
    note: Optional[str],
    cfg: RuntimeSettings,
) -> dict[str, Any]:
    created_at = _utc_now_iso()
    archive_id = f"{_utc_filename_stamp()}_{scope}_{uuid.uuid4().hex[:8]}"
    filename = f"{archive_id}.json"
    dest_path = _assert_archive_path_confined(archive_dir, filename)
    tmp_path = archive_dir / f".{filename}.tmp"

    payload = {
        "archive_id": archive_id,
        "scope": scope,
        "created_at": created_at,
        "actor": scrub_secrets(actor or "ui", cfg)[:64],
        "note": scrub_secrets(note or "", cfg)[:240] if note else None,
        "record_count": len(records),
        "protected_skipped_count": int(skipped_count),
        "records": _scrub_value(records, cfg),
    }

    serialized = json.dumps(payload, indent=2, ensure_ascii=False, default=str) + "\n"
    encoded = serialized.encode("utf-8")

    with open(tmp_path, "wb") as handle:
        handle.write(encoded)
        handle.flush()
        os.fsync(handle.fileno())

    os.replace(tmp_path, dest_path)
    stat = dest_path.stat()
    if stat.st_size <= 0:
        raise IOError("Archive log verification failed: output file is empty")

    return {
        "archive_id": archive_id,
        "filename": filename,
        "path": str(dest_path),
        "size_bytes": int(stat.st_size),
        "created_at": created_at,
        "record_count": len(records),
    }


def _backup_file_exists(row: dict[str, Any]) -> bool:
    if row.get("backup_deleted_at"):
        return False
    for key in ("backup_path", "backup_orig_path"):
        raw = row.get(key)
        if raw:
            try:
                if Path(str(raw)).is_file():
                    return True
            except OSError:
                continue
    return False


def archive_and_clear_list(
    scope: str,
    *,
    include_queued: bool = False,
    actor: str = "ui",
    note: Optional[str] = None,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
) -> dict[str, Any]:
    """
    Archive eligible records to a persistent redacted JSON log file (flushed with fsync)
    BEFORE deleting them from SQLite inside a BEGIN IMMEDIATE transaction.

    Safety invariants:
      - Never deletes actively running video jobs or jobs holding active .orig staging backups.
      - Never deletes active pipeline traces unless explicitly finished.
      - Never deletes or alters actual media files on disk.
    """
    clean_scope = (scope or "").strip().lower()
    if clean_scope not in VALID_SCOPES:
        raise ValueError(f"Unsupported maintenance scope: {scope!r}")

    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    archive_dir = resolve_archive_dir(target_db)

    records_to_archive: list[dict[str, Any]] = []
    delete_ids: list[Any] = []
    skipped_count = 0

    with db_session(target_db) as conn:
        if clean_scope == "video_jobs":
            allowed_statuses = list(_TERMINAL_VIDEO_JOB_STATUSES)
            if include_queued:
                allowed_statuses.append("queued")
            rows = conn.execute(
                "SELECT * FROM video_jobs ORDER BY id ASC"
            ).fetchall()
            for r in rows:
                d = dict(r)
                status_val = str(d.get("status") or "").lower()
                if status_val == "running":
                    skipped_count += 1
                    continue
                if status_val not in allowed_statuses:
                    skipped_count += 1
                    continue
                if _backup_file_exists(d):
                    skipped_count += 1
                    continue
                records_to_archive.append(d)
                delete_ids.append(int(d["id"]))

        elif clean_scope == "pipeline_traces":
            rows = conn.execute(
                "SELECT * FROM pipeline_traces ORDER BY id ASC"
            ).fetchall()
            for r in rows:
                d = dict(r)
                status_val = str(d.get("status") or "").lower()
                if status_val not in _TERMINAL_TRACE_STATUSES and not include_queued:
                    skipped_count += 1
                    continue
                records_to_archive.append(d)
                delete_ids.append(int(d["id"]))

        elif clean_scope == "intake_items":
            rows = conn.execute(
                "SELECT * FROM intake_items ORDER BY created_at ASC"
            ).fetchall()
            for r in rows:
                d = dict(r)
                records_to_archive.append(d)
                delete_ids.append(str(d["intake_id"]))

        elif clean_scope == "watchdog_history":
            run_rows = conn.execute(
                "SELECT * FROM indexer_watchdog_runs ORDER BY id ASC"
            ).fetchall()
            ev_rows = conn.execute(
                "SELECT * FROM indexer_watchdog_events ORDER BY id ASC"
            ).fetchall()
            for r in run_rows:
                records_to_archive.append({"table": "indexer_watchdog_runs", **dict(r)})
                delete_ids.append(("run", int(r["id"])))
            for r in ev_rows:
                records_to_archive.append({"table": "indexer_watchdog_events", **dict(r)})
                delete_ids.append(("event", int(r["id"])))

        elif clean_scope == "notification_deliveries":
            rows = conn.execute(
                "SELECT * FROM notification_deliveries ORDER BY id ASC"
            ).fetchall()
            for r in rows:
                d = dict(r)
                records_to_archive.append(d)
                delete_ids.append(int(d["id"]))

        elif clean_scope == "arr_events":
            rows = conn.execute(
                "SELECT * FROM arr_webhook_events ORDER BY id ASC"
            ).fetchall()
            for r in rows:
                d = dict(r)
                records_to_archive.append(d)
                delete_ids.append(int(d["id"]))

    if not records_to_archive:
        return {
            "ok": True,
            "scope": clean_scope,
            "cleared_count": 0,
            "skipped_count": skipped_count,
            "archive_filename": None,
            "archive_size_bytes": 0,
            "created_at": _utc_now_iso(),
            "message": (
                f"No eligible {clean_scope.replace('_', ' ')} records to clear"
                + (
                    f" ({skipped_count} active/protected item(s) kept)"
                    if skipped_count > 0
                    else ""
                )
            ),
        }

    # Step 1: Write & fsync redacted archive log FIRST
    archive_meta = _write_archive_atomically(
        archive_dir,
        scope=clean_scope,
        records=records_to_archive,
        skipped_count=skipped_count,
        actor=actor,
        note=note,
        cfg=cfg,
    )

    # Step 2: Delete archived rows inside BEGIN IMMEDIATE transaction (chunked <= 400)
    cleared_count = 0
    with db_write_session(target_db) as conn:
        if clean_scope == "video_jobs":
            for batch in chunk_ids(delete_ids):
                placeholders = ",".join("?" for _ in batch)
                cur = conn.execute(
                    f"DELETE FROM video_jobs WHERE id IN ({placeholders})",
                    tuple(batch),
                )
                cleared_count += int(cur.rowcount or 0)
        elif clean_scope == "pipeline_traces":
            for batch in chunk_ids(delete_ids):
                placeholders = ",".join("?" for _ in batch)
                cur = conn.execute(
                    f"DELETE FROM pipeline_traces WHERE id IN ({placeholders})",
                    tuple(batch),
                )
                cleared_count += int(cur.rowcount or 0)
        elif clean_scope == "intake_items":
            for batch in chunk_ids(delete_ids):
                placeholders = ",".join("?" for _ in batch)
                cur = conn.execute(
                    f"DELETE FROM intake_items WHERE intake_id IN ({placeholders})",
                    tuple(batch),
                )
                cleared_count += int(cur.rowcount or 0)
        elif clean_scope == "watchdog_history":
            event_ids = [item_id for kind, item_id in delete_ids if kind == "event"]
            run_ids = [item_id for kind, item_id in delete_ids if kind == "run"]
            for batch in chunk_ids(event_ids):
                placeholders = ",".join("?" for _ in batch)
                cur = conn.execute(
                    f"DELETE FROM indexer_watchdog_events WHERE id IN ({placeholders})",
                    tuple(batch),
                )
                cleared_count += int(cur.rowcount or 0)
            for batch in chunk_ids(run_ids):
                placeholders = ",".join("?" for _ in batch)
                cur = conn.execute(
                    f"DELETE FROM indexer_watchdog_runs WHERE id IN ({placeholders})",
                    tuple(batch),
                )
                cleared_count += int(cur.rowcount or 0)
        elif clean_scope == "notification_deliveries":
            for batch in chunk_ids(delete_ids):
                placeholders = ",".join("?" for _ in batch)
                cur = conn.execute(
                    f"DELETE FROM notification_deliveries WHERE id IN ({placeholders})",
                    tuple(batch),
                )
                cleared_count += int(cur.rowcount or 0)
        elif clean_scope == "arr_events":
            for batch in chunk_ids(delete_ids):
                placeholders = ",".join("?" for _ in batch)
                cur = conn.execute(
                    f"DELETE FROM arr_webhook_events WHERE id IN ({placeholders})",
                    tuple(batch),
                )
                cleared_count += int(cur.rowcount or 0)

    return {
        "ok": True,
        "scope": clean_scope,
        "cleared_count": cleared_count,
        "skipped_count": skipped_count,
        "archive_filename": archive_meta["filename"],
        "archive_size_bytes": archive_meta["size_bytes"],
        "created_at": archive_meta["created_at"],
        "message": (
            f"Archived {len(records_to_archive)} record(s) to {archive_meta['filename']} "
            f"and cleared {cleared_count} item(s)"
            + (f" ({skipped_count} active/protected kept)" if skipped_count > 0 else "")
        ),
    }


def list_archive_logs(
    *,
    scope: Optional[str] = None,
    limit: int = 50,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    archive_dir = resolve_archive_dir(db_path)
    safe_limit = max(1, min(int(limit), 200))
    filter_scope = (scope or "").strip().lower() or None

    files = sorted(
        (p for p in archive_dir.iterdir() if p.is_file() and _ARCHIVE_FILENAME_RE.match(p.name)),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )

    items: list[dict[str, Any]] = []
    for path in files:
        try:
            stat = path.stat()
            with open(path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
            item_scope = str(data.get("scope") or "unknown")
            if filter_scope and filter_scope != "all" and item_scope != filter_scope:
                continue
            items.append(
                {
                    "filename": path.name,
                    "archive_id": str(data.get("archive_id") or path.stem),
                    "scope": item_scope,
                    "created_at": str(data.get("created_at") or ""),
                    "actor": str(data.get("actor") or "ui"),
                    "note": data.get("note"),
                    "record_count": int(data.get("record_count") or 0),
                    "protected_skipped_count": int(data.get("protected_skipped_count") or 0),
                    "size_bytes": int(stat.st_size),
                }
            )
            if len(items) >= safe_limit:
                break
        except (OSError, ValueError, TypeError):
            continue

    return {
        "items": items,
        "total": len(items),
        "archive_dir": str(archive_dir),
    }


def read_archive_log(
    filename: str,
    *,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    archive_dir = resolve_archive_dir(db_path)
    target = _assert_archive_path_confined(archive_dir, filename)
    if not target.is_file():
        raise FileNotFoundError(f"Archive log '{filename}' not found")
    with open(target, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    return {
        "filename": target.name,
        "size_bytes": int(target.stat().st_size),
        "content": data,
    }


def archive_single_pipeline_trace(
    trace_id: int,
    *,
    actor: str = "ui",
    note: Optional[str] = None,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
) -> Optional[dict[str, Any]]:
    """
    Archive a single pipeline trace to a redacted, fsync'd JSON archive log BEFORE
    removing it from SQLite in a BEGIN IMMEDIATE transaction.
    Returns None if the trace does not exist.
    """
    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    archive_dir = resolve_archive_dir(target_db)

    with db_session(target_db) as conn:
        row = conn.execute(
            "SELECT * FROM pipeline_traces WHERE id = ? LIMIT 1",
            (int(trace_id),),
        ).fetchone()
        if row is None:
            return None
        record = dict(row)

    archive_meta = _write_archive_atomically(
        archive_dir,
        scope="pipeline_traces",
        records=[record],
        skipped_count=0,
        actor=actor,
        note=note or f"Dismissed & archived trace #{trace_id} ({record.get('title') or 'Untitled'})",
        cfg=cfg,
    )

    with db_write_session(target_db) as conn:
        cur = conn.execute(
            "DELETE FROM pipeline_traces WHERE id = ?",
            (int(trace_id),),
        )
        cleared_count = int(cur.rowcount or 0)

    return {
        "ok": True,
        "scope": "pipeline_traces",
        "trace_id": int(trace_id),
        "title": str(record.get("title") or "Untitled Release"),
        "cleared_count": cleared_count,
        "skipped_count": 0,
        "archive_filename": archive_meta["filename"],
        "archive_size_bytes": archive_meta["size_bytes"],
        "created_at": archive_meta["created_at"],
        "message": (
            f"Archived trace #{trace_id} to {archive_meta['filename']} and removed from live view"
        ),
    }


__all__ = [
    "MaintenanceScope",
    "VALID_SCOPES",
    "archive_and_clear_list",
    "archive_single_pipeline_trace",
    "list_archive_logs",
    "read_archive_log",
    "resolve_archive_dir",
]
