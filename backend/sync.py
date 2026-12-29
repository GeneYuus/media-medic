from __future__ import annotations

import asyncio
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal, Optional
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlparse
from urllib.request import Request, urlopen

try:
    import httpx  # type: ignore[import-not-found]

    HAS_HTTPX = True
except ImportError:  # pragma: no cover - stdlib-only environment fallback
    httpx = None  # type: ignore[assignment]
    HAS_HTTPX = False

try:
    from .models import Control4AckResponse, JellyfinSyncResponse, SyncStatusResponse

    HAS_MODELS = True
except ImportError:  # pragma: no cover
    Control4AckResponse = None  # type: ignore[assignment]
    JellyfinSyncResponse = None  # type: ignore[assignment]
    SyncStatusResponse = None  # type: ignore[assignment]
    HAS_MODELS = False

from .config import JELLYFIN_MUSIC_LIB_ID as DEFAULT_JELLYFIN_MUSIC_LIB_ID, get_settings
from .db import db_session, db_write_session, init_db
from .scanner import parse_configured_roots
from .writer import is_mount_writable

JellyfinScope = Literal["music", "movies", "tv", "video", "all"]

CONTROL4_SMB_PATH = os.environ.get("CONTROL4_SMB_PATH", r"\\media-server\Music")

JELLYFIN_AUTH_ERROR_MSG = (
    "Jellyfin rejected the API key (HTTP 401) â€” verify JELLYFIN_API_KEY in .env."
)
JELLYFIN_UNAVAILABLE_ERROR_MSG = (
    "Jellyfin is busy or unreachable (HTTP 503) â€” confirm the Jellyfin container is running."
)


class JellyfinSyncError(RuntimeError):
    """Typed Jellyfin refresh error carrying an HTTP status code and plain-spoken diagnostic."""

    def __init__(self, detail: str, *, status_code: int = 502) -> None:
        super().__init__(detail)
        self.detail = detail
        self.status_code = status_code


def _jellyfin_http_error(status_code: int) -> JellyfinSyncError:
    if status_code in {401, 403}:
        return JellyfinSyncError(JELLYFIN_AUTH_ERROR_MSG, status_code=401)
    if status_code == 503:
        return JellyfinSyncError(JELLYFIN_UNAVAILABLE_ERROR_MSG, status_code=503)
    return JellyfinSyncError(
        f"Jellyfin refresh returned HTTP {status_code}.",
        status_code=502,
    )


def _format_jellyfin_poll_http_error(status_code: int) -> tuple[str, str]:
    if status_code in {401, 403}:
        return "Unauthorized", JELLYFIN_AUTH_ERROR_MSG
    if status_code == 503:
        return "Unreachable", JELLYFIN_UNAVAILABLE_ERROR_MSG
    return "Unknown", f"ScheduledTasks returned HTTP {status_code}"


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _validate_jellyfin_url(raw_url: str) -> str:
    cleaned = raw_url.strip().rstrip("/")
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("JELLYFIN_URL must be a valid http:// or https:// base URL")
    return cleaned


def _build_jellyfin_headers(api_key: str) -> dict[str, str]:
    """
    Build Jellyfin 12+ auth headers.
    Uses canonical `Authorization: MediaBrowser Token="..."` alongside `X-Emby-Token`
    for seamless compatibility with Jellyfin 10/11/12+.
    """
    return {
        "Authorization": f'MediaBrowser Token="{api_key}"',
        "X-Emby-Token": api_key,
        "Accept": "application/json",
    }




_JF_ITEM_CACHE: dict[str, tuple[float, dict | None]] = {}
_JF_CACHE_TTL_SEC = 300.0


def lookup_jellyfin_video_item(
    *,
    file_path: str | Path,
    title: str | None = None,
    year: int | None = None,
    tmdb_id: int | None = None,
    tvdb_id: int | None = None,
    jellyfin_url: str | None = None,
    api_key: str | None = None,
    timeout_sec: float = 3.0,
) -> dict | None:
    """Best-effort Jellyfin /Items lookup for foreign-origin metadata fallback."""
    import re
    import time

    cfg = get_settings()
    raw_url = (jellyfin_url or os.environ.get("JELLYFIN_URL") or cfg.jellyfin_url or "").strip()
    token = (api_key or os.environ.get("JELLYFIN_API_KEY") or cfg.jellyfin_api_key or "").strip()
    if not raw_url or not token:
        return None
    try:
        base_url = _validate_jellyfin_url(raw_url)
    except Exception:
        return None

    path_obj = Path(file_path)
    cache_key = f"{path_obj.as_posix().lower()}|{tmdb_id}|{tvdb_id}|{(title or '').lower()}|{year}"
    now = time.monotonic()
    cached = _JF_ITEM_CACHE.get(cache_key)
    if cached and (now - cached[0]) < _JF_CACHE_TTL_SEC:
        return cached[1]

    def _jf_get(params: dict[str, str]) -> list[dict]:
        url = f"{base_url}/Items?{urlencode(params)}"
        req = Request(url, headers=_build_jellyfin_headers(token))
        try:
            with urlopen(req, timeout=timeout_sec) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="replace"))
            items = data.get("Items") if isinstance(data, dict) else None
            return [i for i in items if isinstance(i, dict)] if isinstance(items, list) else []
        except Exception:
            return []

    def _clean_term(raw: str) -> tuple[str, int | None]:
        s = re.sub(r"[._]+", " ", (raw or "")).strip()
        if not s:
            return "", None
        s = re.sub(r"\s*-?\s*S\d{1,2}E\d{1,2}.*$", "", s, flags=re.I).strip()
        found_year: int | None = None
        ym = re.search(r"^(?P<head>.+?)(?:\s*[\(\[]|\s+)(?P<yr>(?:19\d{2}|20[0-3]\d))(?:[\)\]]|\b)", s)
        if ym and ym.group("head").strip():
            s = ym.group("head").strip()
            found_year = int(ym.group("yr"))
        s = re.sub(
            r"\s*(?:\[[^\]]+\]|\((?:2160p|1080p|720p|480p|bluray|web|hdr|dv)[^)]*\)|\b(?:2160p|1080p|720p|480p|rm4k|4k|uhd|bluray|blu-ray|bdremux|bdrip|remux|web-?dl|webrip|hdtv|dvdrip|x264|x265|hevc|avc|h\s*264|h\s*265|10bit|hdr10?|dv|dts(?:-hd)?|truehd|aac|ac3|eac3|criterion|director'?s\s+cut)\b.*)$",
            "",
            s,
            flags=re.I,
        ).strip(" -_")
        return re.sub(r"\s{2,}", " ", s).strip(), found_year

    candidates: list[tuple[str, int | None]] = []
    seen_terms: set[str] = set()

    def _add_candidate(raw: str | None) -> None:
        if not raw:
            return
        cleaned, yr = _clean_term(raw)
        key = cleaned.lower()
        if cleaned and key not in seen_terms:
            seen_terms.add(key)
            candidates.append((cleaned, yr))

    _add_candidate(title)
    _add_candidate(path_obj.stem)
    parent_name = path_obj.parent.name
    if parent_name and parent_name.lower() not in {"movies", "tv", "media", "data"} and not parent_name.lower().startswith("season"):
        _add_candidate(parent_name)
    elif parent_name.lower().startswith("season") and path_obj.parent.parent.name:
        _add_candidate(path_obj.parent.parent.name)

    if not candidates:
        _JF_ITEM_CACHE[cache_key] = (now, None)
        return None

    fields = "ProductionLocations,OriginalTitle,ProviderIds,Path,SeriesId,SeriesName,ProductionYear"
    target_name = path_obj.name.lower()
    matched = None
    eff_year = year

    for term, parsed_yr in candidates:
        if eff_year is None and parsed_yr is not None:
            eff_year = parsed_yr
        items = _jf_get({
            "Recursive": "true",
            "IncludeItemTypes": "Movie,Episode,Series",
            "SearchTerm": term[:120],
            "Fields": fields,
            "Limit": "20",
        })
        if not items:
            continue
        for item in items:
            ip = str(item.get("Path") or "").lower()
            if ip and (ip.endswith("/" + target_name) or ip.endswith("\\" + target_name)):
                matched = item
                break
            prov = item.get("ProviderIds") or {}
            if tmdb_id and str(prov.get("Tmdb") or "") == str(tmdb_id):
                matched = item
                break
            if tvdb_id and str(prov.get("Tvdb") or "") == str(tvdb_id):
                matched = item
                break
        if matched is not None:
            break
        nt = term.lower()
        for item in items:
            nm = str(item.get("Name") or "").lower()
            onm = str(item.get("OriginalTitle") or "").lower()
            if (nm == nt or onm == nt) and (not eff_year or item.get("ProductionYear") == eff_year):
                matched = item
                break
        if matched is not None:
            break

    # Episodes inherit ProductionLocations/OriginalTitle from their parent Series in Jellyfin
    if isinstance(matched, dict) and not matched.get("ProductionLocations") and not matched.get("OriginalTitle"):
        sid = matched.get("SeriesId")
        sname = matched.get("SeriesName")
        parents = (
            _jf_get({"Ids": str(sid), "Fields": fields})
            if sid
            else (
                _jf_get({
                    "Recursive": "true",
                    "IncludeItemTypes": "Series",
                    "SearchTerm": str(sname)[:120],
                    "Fields": fields,
                    "Limit": "5",
                })
                if sname
                else []
            )
        )
        if parents:
            p0 = parents[0]
            matched = dict(matched)
            if p0.get("ProductionLocations"):
                matched["ProductionLocations"] = p0["ProductionLocations"]
            if p0.get("OriginalTitle"):
                matched["OriginalTitle"] = p0["OriginalTitle"]

    _JF_ITEM_CACHE[cache_key] = (now, matched)
    return matched

def _ensure_sync_state_row(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        INSERT OR IGNORE INTO sync_state (
            key, control4_dirty, control4_dirty_count, updated_at
        ) VALUES ('global', 0, 0, ?)
        """,
        (_utc_now(),),
    )


def _read_sync_state_row(conn: sqlite3.Connection) -> dict[str, Any]:
    _ensure_sync_state_row(conn)
    row = conn.execute(
        "SELECT * FROM sync_state WHERE key = 'global'"
    ).fetchone()
    if row is None:
        return {
            "control4_dirty": False,
            "control4_dirty_count": 0,
            "control4_last_dirty_at": None,
            "control4_last_ack_at": None,
            "jellyfin_last_refresh_at": None,
            "jellyfin_scan_state": None,
            "jellyfin_scan_progress_pct": None,
        }
    keys = set(row.keys())
    dirty_count = int(row["control4_dirty_count"] or 0) if "control4_dirty_count" in keys else int(row["control4_dirty"] or 0)
    return {
        "control4_dirty": bool(row["control4_dirty"]) or dirty_count > 0,
        "control4_dirty_count": dirty_count,
        "control4_last_dirty_at": row["control4_last_dirty_at"] if "control4_last_dirty_at" in keys else None,
        "control4_last_ack_at": row["control4_last_ack_at"] if "control4_last_ack_at" in keys else None,
        "jellyfin_last_refresh_at": row["jellyfin_last_refresh_at"] if "jellyfin_last_refresh_at" in keys else None,
        "jellyfin_scan_state": row["jellyfin_scan_state"] if "jellyfin_scan_state" in keys else None,
        "jellyfin_scan_progress_pct": row["jellyfin_scan_progress_pct"] if "jellyfin_scan_progress_pct" in keys else None,
    }


def increment_control4_dirty(
    db_path: Optional[Path] = None,
    *,
    delta: int = 1,
    conn: Optional[sqlite3.Connection] = None,
) -> dict[str, Any]:
    """
    Increment `sync_state.control4_dirty_count` and update `control4_last_dirty_at`
    whenever a music tag write, folder rename/move, or rollback modifies files on disk.
    """
    inc = max(1, int(delta))
    now = _utc_now()

    def _apply(c: sqlite3.Connection) -> dict[str, Any]:
        _ensure_sync_state_row(c)
        c.execute(
            """
            UPDATE sync_state
            SET control4_dirty = 1,
                control4_dirty_count = COALESCE(control4_dirty_count, 0) + ?,
                control4_last_dirty_at = ?,
                updated_at = ?
            WHERE key = 'global'
            """,
            (inc, now, now),
        )
        return _read_sync_state_row(c)

    if conn is not None:
        return _apply(conn)

    init_db(db_path)
    with db_write_session(db_path) as write_conn:
        return _apply(write_conn)


def mark_control4_scanned(
    db_path: Optional[Path] = None,
    *,
    conn: Optional[sqlite3.Connection] = None,
) -> dict[str, Any]:
    """
    Clear the Control4 SMB dirty-state reminder after the user runs
    Composer Pro -> Media -> Scan on {CONTROL4_SMB_PATH}.
    """
    now = _utc_now()

    def _apply(c: sqlite3.Connection) -> dict[str, Any]:
        _ensure_sync_state_row(c)
        c.execute(
            """
            UPDATE sync_state
            SET control4_dirty = 0,
                control4_dirty_count = 0,
                control4_last_ack_at = ?,
                updated_at = ?
            WHERE key = 'global'
            """,
            (now, now),
        )
        state = _read_sync_state_row(c)
        return {
            "ok": True,
            "control4_dirty": False,
            "control4_dirty_count": 0,
            "control4_last_dirty_at": state["control4_last_dirty_at"],
            "control4_last_ack_at": now,
            "control4_smb_path": CONTROL4_SMB_PATH,
            "message": "Control4 SMB dirty-state cleared. Composer Pro Media scan acknowledged.",
        }

    if conn is not None:
        return _apply(conn)

    init_db(db_path)
    with db_write_session(db_path) as write_conn:
        return _apply(write_conn)


def _record_jellyfin_refresh(
    triggered_at: str,
    *,
    db_path: Optional[Path] = None,
    conn: Optional[sqlite3.Connection] = None,
) -> None:
    def _apply(c: sqlite3.Connection) -> None:
        _ensure_sync_state_row(c)
        c.execute(
            """
            UPDATE sync_state
            SET jellyfin_last_refresh_at = ?, updated_at = ?
            WHERE key = 'global'
            """,
            (triggered_at, triggered_at),
        )

    if conn is not None:
        _apply(conn)
        return
    if db_path is not None:
        init_db(db_path)
        with db_write_session(db_path) as write_conn:
            _apply(write_conn)


def _stdlib_http_request(
    method: str,
    url: str,
    *,
    headers: dict[str, str],
    params: Optional[dict[str, str]] = None,
    timeout: float = 10.0,
) -> tuple[int, bytes]:
    full_url = f"{url}?{urlencode(params)}" if params else url
    req = Request(full_url, headers=headers, method=method.upper())
    try:
        with urlopen(req, timeout=timeout) as resp:
            return int(resp.status), resp.read()
    except HTTPError as exc:
        return int(exc.code), exc.read()
    except URLError as exc:
        raise RuntimeError(f"Unable to reach Jellyfin server: {exc.reason}") from exc


def poll_jellyfin_scan_status(
    *,
    jellyfin_url: Optional[str] = None,
    api_key: Optional[str] = None,
    timeout: float = 4.0,
    client: Optional[Any] = None,
) -> dict[str, Any]:
    """
    Poll `GET {JELLYFIN_URL}/ScheduledTasks` (`Scan Media Library` / `RefreshLibrary`)
    to expose live `state` (`Running`/`Idle`) and `progress_pct` without crashing on timeout.
    """
    raw_url = (jellyfin_url if jellyfin_url is not None else os.environ.get("JELLYFIN_URL", "")).strip()
    key = (api_key if api_key is not None else os.environ.get("JELLYFIN_API_KEY", "")).strip()

    if not raw_url or not key:
        return {
            "configured": False,
            "reachable": False,
            "state": "Unconfigured",
            "progress_pct": None,
            "task_name": "Scan Media Library",
            "last_execution_end_utc": None,
            "error": None,
        }

    try:
        base_url = _validate_jellyfin_url(raw_url)
    except ValueError as exc:
        return {
            "configured": False,
            "reachable": False,
            "state": "Invalid",
            "progress_pct": None,
            "task_name": "Scan Media Library",
            "last_execution_end_utc": None,
            "error": str(exc),
        }

    headers = _build_jellyfin_headers(key)
    tasks_payload: Any = None
    try:
        if client is not None or HAS_HTTPX:
            owns_client = client is None
            http = client or httpx.Client(timeout=timeout)
            try:
                resp = http.get(f"{base_url}/ScheduledTasks", headers=headers)
                if resp.status_code != 200:
                    poll_state, poll_err = _format_jellyfin_poll_http_error(resp.status_code)
                    return {
                        "configured": True,
                        "reachable": False,
                        "state": poll_state,
                        "progress_pct": None,
                        "task_name": "Scan Media Library",
                        "last_execution_end_utc": None,
                        "http_status": int(resp.status_code),
                        "error": poll_err,
                    }
                tasks_payload = resp.json()
            finally:
                if owns_client:
                    http.close()
        else:
            status_code, body = _stdlib_http_request(
                "GET", f"{base_url}/ScheduledTasks", headers=headers, timeout=timeout
            )
            if status_code != 200:
                poll_state, poll_err = _format_jellyfin_poll_http_error(status_code)
                return {
                    "configured": True,
                    "reachable": False,
                    "state": poll_state,
                    "progress_pct": None,
                    "task_name": "Scan Media Library",
                    "last_execution_end_utc": None,
                    "http_status": int(status_code),
                    "error": poll_err,
                }
            tasks_payload = json.loads(body.decode("utf-8") or "[]")
    except Exception:
        return {
            "configured": True,
            "reachable": False,
            "state": "Unreachable",
            "progress_pct": None,
            "task_name": "Scan Media Library",
            "last_execution_end_utc": None,
            "http_status": 503,
            "error": JELLYFIN_UNAVAILABLE_ERROR_MSG,
        }

    scan_task: Optional[dict[str, Any]] = None
    if isinstance(tasks_payload, list):
        for item in tasks_payload:
            if not isinstance(item, dict):
                continue
            name = str(item.get("Name") or "")
            task_key = str(item.get("Key") or "")
            if task_key.lower() == "refreshlibrary" or "scan media library" in name.lower():
                scan_task = item
                break

    if scan_task is None:
        return {
            "configured": True,
            "reachable": True,
            "state": "Idle",
            "progress_pct": 0.0,
            "task_name": "Scan Media Library",
            "last_execution_end_utc": None,
            "error": None,
        }

    raw_state = str(scan_task.get("State") or "Idle")
    raw_pct = scan_task.get("CurrentProgressPercentage")
    progress_pct: Optional[float] = None
    if raw_pct is not None:
        try:
            progress_pct = round(float(raw_pct), 2)
        except (TypeError, ValueError):
            progress_pct = None
    elif raw_state.lower() == "idle":
        progress_pct = 0.0

    last_res = scan_task.get("LastExecutionResult")
    last_end = last_res.get("EndTimeUtc") if isinstance(last_res, dict) else None

    return {
        "configured": True,
        "reachable": True,
        "state": raw_state,
        "progress_pct": progress_pct,
        "task_name": str(scan_task.get("Name") or "Scan Media Library"),
        "last_execution_end_utc": str(last_end) if last_end else None,
        "error": None,
    }


async def async_poll_jellyfin_scan_status(
    *,
    jellyfin_url: Optional[str] = None,
    api_key: Optional[str] = None,
    timeout: float = 4.0,
    client: Optional[Any] = None,
) -> dict[str, Any]:
    """Non-blocking wrapper for polling Jellyfin ScheduledTasks without stalling FastAPI workers."""
    return await asyncio.to_thread(
        poll_jellyfin_scan_status,
        jellyfin_url=jellyfin_url,
        api_key=api_key,
        timeout=timeout,
        client=client,
    )


def build_sync_status_payload(
    conn: sqlite3.Connection,
    *,
    poll_jellyfin: bool = True,
    jellyfin_poll_result: Optional[dict[str, Any]] = None,
    client: Optional[Any] = None,
) -> dict[str, Any]:
    raw_url = os.environ.get("JELLYFIN_URL", "").strip()
    api_key = os.environ.get("JELLYFIN_API_KEY", "").strip()
    settings = get_settings()

    configured = False
    url_host: Optional[str] = None
    if raw_url and api_key:
        try:
            validated = _validate_jellyfin_url(raw_url)
            url_host = urlparse(validated).netloc
            configured = True
        except ValueError:
            configured = False

    roots = dict(parse_configured_roots())
    c4_path = roots.get("control4")
    c4_present = bool(c4_path and c4_path.exists() and c4_path.is_dir())
    c4_writable = is_mount_writable(c4_path) if c4_path else False

    # Check both unified music_rollback_batches and legacy execution_batches
    last_batch_id: Optional[int] = None
    last_batch_at: Optional[str] = None
    try:
        mm_row = conn.execute(
            "SELECT id, completed_at, started_at, created_at FROM music_rollback_batches ORDER BY id DESC LIMIT 1"
        ).fetchone()
    except sqlite3.OperationalError:
        mm_row = None
    try:
        legacy_row = conn.execute(
            "SELECT id, completed_at, started_at FROM execution_batches ORDER BY id DESC LIMIT 1"
        ).fetchone()
    except sqlite3.OperationalError:
        legacy_row = None

    if mm_row is not None:
        last_batch_id = int(mm_row["id"])
        last_batch_at = mm_row["completed_at"] or mm_row["started_at"] or mm_row["created_at"]
    elif legacy_row is not None:
        last_batch_id = int(legacy_row["id"])
        last_batch_at = legacy_row["completed_at"] or legacy_row["started_at"]

    state_row = _read_sync_state_row(conn)

    jf_poll: dict[str, Any]
    if jellyfin_poll_result is not None:
        jf_poll = jellyfin_poll_result
    elif poll_jellyfin and configured:
        jf_poll = poll_jellyfin_scan_status(client=client)
    else:
        jf_poll = {
            "configured": configured,
            "reachable": False,
            "state": state_row["jellyfin_scan_state"] or ("Idle" if configured else "Unconfigured"),
            "progress_pct": state_row["jellyfin_scan_progress_pct"],
            "task_name": "Scan Media Library",
            "last_execution_end_utc": None,
            "error": None,
        }

    return {
        "jellyfin_configured": configured,
        "jellyfin_reachable": bool(jf_poll.get("reachable", False)),
        "jellyfin_url_host": url_host,
        "jellyfin_music_lib_id": settings.jellyfin_music_lib_id,
        "jellyfin_scan_state": str(jf_poll.get("state") or "Unknown"),
        "jellyfin_scan_progress_pct": jf_poll.get("progress_pct"),
        "jellyfin_last_refresh_at": state_row["jellyfin_last_refresh_at"],
        "jellyfin_error": jf_poll.get("error"),
        "control4_mount_present": c4_present,
        "control4_mount_writable": c4_writable,
        "control4_smb_path": CONTROL4_SMB_PATH,
        "control4_dirty": bool(state_row["control4_dirty"]),
        "control4_dirty_count": int(state_row["control4_dirty_count"]),
        "control4_last_dirty_at": state_row["control4_last_dirty_at"],
        "control4_last_ack_at": state_row["control4_last_ack_at"],
        "last_batch_id": last_batch_id,
        "last_batch_at": last_batch_at,
    }


def get_sync_status(
    conn: sqlite3.Connection,
    *,
    poll_jellyfin: bool = True,
    jellyfin_poll_result: Optional[dict[str, Any]] = None,
    client: Optional[Any] = None,
) -> Any:
    payload = build_sync_status_payload(
        conn,
        poll_jellyfin=poll_jellyfin,
        jellyfin_poll_result=jellyfin_poll_result,
        client=client,
    )
    if HAS_MODELS and SyncStatusResponse is not None:
        return SyncStatusResponse(**payload)
    return payload


def _match_virtual_folder_for_scope(folders: list[Any], scope: JellyfinScope) -> tuple[Optional[str], Optional[str]]:
    scope_lower = scope.lower()
    expected_types = {
        "music": {"music"},
        "movies": {"movies"},
        "tv": {"tvshows", "tv"},
    }.get(scope_lower, {scope_lower})

    for folder in folders:
        if not isinstance(folder, dict):
            continue
        col_type = str(folder.get("CollectionType") or "").lower()
        name = str(folder.get("Name") or "")
        item_id = folder.get("ItemId")
        if not item_id:
            continue
        if col_type in expected_types or scope_lower in name.lower():
            return str(item_id), name or scope.capitalize()
    return None, None


def trigger_jellyfin_refresh(
    *,
    scope: JellyfinScope = "music",
    jellyfin_url: Optional[str] = None,
    api_key: Optional[str] = None,
    library_id: Optional[str] = None,
    timeout: float = 10.0,
    client: Optional[Any] = None,
    db_path: Optional[Path] = None,
    conn: Optional[sqlite3.Connection] = None,
    check_active_scan: bool = False,
) -> Any:
    """
    Trigger a Jellyfin 12+ targeted library refresh:
      POST {JELLYFIN_URL}/Items/{LIB_ID}/Refresh
        ?Recursive=true&MetadataRefreshMode=FullRefresh&ImageRefreshMode=Default
        &ReplaceAllMetadata=true&ReplaceAllImages=false
    Uses `Authorization: MediaBrowser Token="{JELLYFIN_API_KEY}"` (never exposed client-side).
    """
    if scope not in {"music", "movies", "tv", "video", "all"}:
        raise ValueError("scope must be one of 'music', 'movies', 'tv', 'video', or 'all'")

    raw_url = (jellyfin_url if jellyfin_url is not None else os.environ.get("JELLYFIN_URL", "")).strip()
    key = (api_key if api_key is not None else os.environ.get("JELLYFIN_API_KEY", "")).strip()

    if not raw_url or not key:
        raise ValueError(
            "Jellyfin sync is not configured. Set JELLYFIN_URL and JELLYFIN_API_KEY in your stack .env."
        )

    base_url = _validate_jellyfin_url(raw_url)
    headers = _build_jellyfin_headers(key)
    triggered_at = _utc_now()

    refresh_params = {
        "Recursive": "true",
        "MetadataRefreshMode": "FullRefresh",
        "ImageRefreshMode": "Default",
        "ReplaceAllMetadata": "true",
        "ReplaceAllImages": "false",
    }

    # Resolve target library ID: explicit arg -> explicit env var -> VirtualFolders discovery
    env_lib_id = {
        "music": os.environ.get("JELLYFIN_MUSIC_LIB_ID", "").strip(),
        "movies": os.environ.get("JELLYFIN_MOVIES_LIB_ID", "").strip(),
        "tv": os.environ.get("JELLYFIN_TV_LIB_ID", "").strip(),
    }.get(scope, "")

    target_lib_id: Optional[str] = (library_id or "").strip() or env_lib_id or None
    target_lib_name: str = {
        "music": "Music",
        "movies": "Movies",
        "tv": "TV",
        "video": "Movies & TV",
        "all": "All Libraries",
    }.get(scope, scope.capitalize())

    def _finish(
        ok: bool,
        status_code: int,
        target: str,
        lib_id: Optional[str],
        message: str,
        *,
        already_running: bool = False,
    ) -> Any:
        if ok and not already_running:
            _record_jellyfin_refresh(triggered_at, db_path=db_path, conn=conn)
        result_dict = {
            "ok": ok,
            "status_code": status_code,
            "target": target,
            "scope": scope,
            "library_id": lib_id,
            "already_running": already_running,
            "message": message,
            "triggered_at": triggered_at,
        }
        if HAS_MODELS and JellyfinSyncResponse is not None:
            return JellyfinSyncResponse(**result_dict)
        return result_dict

    if check_active_scan:
        poll = poll_jellyfin_scan_status(
            jellyfin_url=base_url,
            api_key=key,
            timeout=min(timeout, 4.0),
            client=client,
        )
        poll_http = poll.get("http_status")
        if poll_http in {401, 403}:
            raise _jellyfin_http_error(int(poll_http))
        if poll_http == 503 or poll.get("state") == "Unreachable":
            raise _jellyfin_http_error(503)
        if poll.get("reachable") and str(poll.get("state") or "").lower() == "running":
            pct = poll.get("progress_pct")
            running_msg = (
                f"Jellyfin scan already running ({pct:.0f}%)"
                if isinstance(pct, (int, float))
                else "Jellyfin scan already running"
            )
            return _finish(
                ok=True,
                status_code=200,
                target=f"{scope}_library",
                lib_id=target_lib_id,
                message=running_msg,
                already_running=True,
            )

    def _resolve_video_lib_ids(folders: list[Any]) -> list[tuple[str, str]]:
        found: list[tuple[str, str]] = []
        for sub_scope in ("movies", "tv"):
            env_sub = (
                os.environ.get("JELLYFIN_MOVIES_LIB_ID", "").strip()
                if sub_scope == "movies"
                else os.environ.get("JELLYFIN_TV_LIB_ID", "").strip()
            )
            if env_sub:
                found.append((env_sub, "Movies" if sub_scope == "movies" else "TV"))
                continue
            sub_id, sub_name = _match_virtual_folder_for_scope(folders, sub_scope)
            if sub_id:
                found.append((sub_id, sub_name or sub_scope.capitalize()))
        return found

    if client is not None or HAS_HTTPX:
        owns_client = client is None
        http = client or httpx.Client(timeout=timeout)
        try:
            if scope == "video":
                folders: list[Any] = []
                try:
                    vf_resp = http.get(f"{base_url}/Library/VirtualFolders", headers=headers)
                    if vf_resp.status_code in {401, 403, 503}:
                        raise _jellyfin_http_error(vf_resp.status_code)
                    if vf_resp.status_code == 200:
                        raw_folders = vf_resp.json()
                        if isinstance(raw_folders, list):
                            folders = raw_folders
                except JellyfinSyncError:
                    raise
                except Exception:
                    folders = []

                video_targets = _resolve_video_lib_ids(folders)
                refreshed_names: list[str] = []
                last_code = 204
                for vid_id, vid_name in video_targets:
                    encoded_id = quote(vid_id, safe="")
                    refresh_resp = http.post(
                        f"{base_url}/Items/{encoded_id}/Refresh",
                        headers=headers,
                        params=refresh_params,
                    )
                    if refresh_resp.status_code in {401, 403, 503}:
                        raise _jellyfin_http_error(refresh_resp.status_code)
                    if refresh_resp.status_code in {200, 204}:
                        refreshed_names.append(vid_name)
                        last_code = int(refresh_resp.status_code)
                if refreshed_names:
                    return _finish(
                        ok=True,
                        status_code=last_code,
                        target="video_libraries",
                        lib_id=video_targets[0][0],
                        message=f"Refresh triggered ({' & '.join(refreshed_names)})",
                    )

            if scope not in {"video", "all"} and not target_lib_id:
                try:
                    vf_resp = http.get(f"{base_url}/Library/VirtualFolders", headers=headers)
                    if vf_resp.status_code in {401, 403, 503}:
                        raise _jellyfin_http_error(vf_resp.status_code)
                    if vf_resp.status_code == 200:
                        folders = vf_resp.json()
                        if isinstance(folders, list):
                            found_id, found_name = _match_virtual_folder_for_scope(folders, scope)
                            if found_id:
                                target_lib_id = found_id
                                target_lib_name = found_name or target_lib_name
                except JellyfinSyncError:
                    raise
                except Exception:
                    target_lib_id = DEFAULT_JELLYFIN_MUSIC_LIB_ID if scope == "music" else None

            if scope not in {"video", "all"} and target_lib_id:
                encoded_id = quote(target_lib_id, safe="")
                refresh_resp = http.post(
                    f"{base_url}/Items/{encoded_id}/Refresh",
                    headers=headers,
                    params=refresh_params,
                )
                if refresh_resp.status_code in {401, 403, 503}:
                    raise _jellyfin_http_error(refresh_resp.status_code)
                if refresh_resp.status_code in {200, 204}:
                    return _finish(
                        ok=True,
                        status_code=refresh_resp.status_code,
                        target=f"{scope}_library",
                        lib_id=target_lib_id,
                        message=f"Refresh triggered ({target_lib_name})",
                    )

            full_resp = http.post(f"{base_url}/Library/Refresh", headers=headers)
            if full_resp.status_code in {200, 204}:
                return _finish(
                    ok=True,
                    status_code=full_resp.status_code,
                    target="full_library",
                    lib_id=None,
                    message="Refresh triggered",
                )

            raise _jellyfin_http_error(full_resp.status_code)
        except JellyfinSyncError:
            raise
        except RuntimeError:
            raise
        except Exception as exc:
            raise JellyfinSyncError(JELLYFIN_UNAVAILABLE_ERROR_MSG, status_code=503) from exc
        finally:
            if owns_client:
                http.close()

    # Pure-stdlib urllib fallback when httpx is not installed
    try:
        if scope == "video":
            folders = []
            try:
                vf_code, vf_body = _stdlib_http_request(
                    "GET", f"{base_url}/Library/VirtualFolders", headers=headers, timeout=timeout
                )
                if vf_code in {401, 403, 503}:
                    raise _jellyfin_http_error(vf_code)
                if vf_code == 200:
                    raw_folders = json.loads(vf_body.decode("utf-8") or "[]")
                    if isinstance(raw_folders, list):
                        folders = raw_folders
            except JellyfinSyncError:
                raise
            except Exception:
                folders = []

            video_targets = _resolve_video_lib_ids(folders)
            refreshed_names = []
            last_code = 204
            for vid_id, vid_name in video_targets:
                encoded_id = quote(vid_id, safe="")
                code, _ = _stdlib_http_request(
                    "POST",
                    f"{base_url}/Items/{encoded_id}/Refresh",
                    headers=headers,
                    params=refresh_params,
                    timeout=timeout,
                )
                if code in {401, 403, 503}:
                    raise _jellyfin_http_error(code)
                if code in {200, 204}:
                    refreshed_names.append(vid_name)
                    last_code = code
            if refreshed_names:
                return _finish(
                    ok=True,
                    status_code=last_code,
                    target="video_libraries",
                    lib_id=video_targets[0][0],
                    message=f"Refresh triggered ({' & '.join(refreshed_names)})",
                )

        if scope not in {"video", "all"} and not target_lib_id:
            try:
                vf_code, vf_body = _stdlib_http_request(
                    "GET", f"{base_url}/Library/VirtualFolders", headers=headers, timeout=timeout
                )
                if vf_code in {401, 403, 503}:
                    raise _jellyfin_http_error(vf_code)
                if vf_code == 200:
                    folders = json.loads(vf_body.decode("utf-8") or "[]")
                    if isinstance(folders, list):
                        found_id, found_name = _match_virtual_folder_for_scope(folders, scope)
                        if found_id:
                            target_lib_id = found_id
                            target_lib_name = found_name or target_lib_name
            except JellyfinSyncError:
                raise
            except Exception:
                target_lib_id = DEFAULT_JELLYFIN_MUSIC_LIB_ID if scope == "music" else None

        if scope not in {"video", "all"} and target_lib_id:
            encoded_id = quote(target_lib_id, safe="")
            code, _ = _stdlib_http_request(
                "POST",
                f"{base_url}/Items/{encoded_id}/Refresh",
                headers=headers,
                params=refresh_params,
                timeout=timeout,
            )
            if code in {401, 403, 503}:
                raise _jellyfin_http_error(code)
            if code in {200, 204}:
                return _finish(
                    ok=True,
                    status_code=code,
                    target=f"{scope}_library",
                    lib_id=target_lib_id,
                    message=f"Refresh triggered ({target_lib_name})",
                )

        full_code, _ = _stdlib_http_request(
            "POST", f"{base_url}/Library/Refresh", headers=headers, timeout=timeout
        )
        if full_code in {200, 204}:
            return _finish(
                ok=True,
                status_code=full_code,
                target="full_library",
                lib_id=None,
                message="Refresh triggered",
            )
        raise _jellyfin_http_error(full_code)
    except JellyfinSyncError:
        raise
    except RuntimeError as exc:
        raise JellyfinSyncError(JELLYFIN_UNAVAILABLE_ERROR_MSG, status_code=503) from exc


async def async_trigger_jellyfin_refresh(
    *,
    scope: JellyfinScope = "music",
    jellyfin_url: Optional[str] = None,
    api_key: Optional[str] = None,
    library_id: Optional[str] = None,
    timeout: float = 10.0,
    client: Optional[Any] = None,
    db_path: Optional[Path] = None,
    check_active_scan: bool = False,
) -> Any:
    return await asyncio.to_thread(
        trigger_jellyfin_refresh,
        scope=scope,
        jellyfin_url=jellyfin_url,
        api_key=api_key,
        library_id=library_id,
        timeout=timeout,
        client=client,
        db_path=db_path,
        check_active_scan=check_active_scan,
    )


def prune_missing_video_files_safe(db_path: Path | None = None) -> None:
    try:
        from .db import DEFAULT_DB_PATH
        from .video_auditor import prune_missing_video_files
        prune_missing_video_files(db_path=db_path or DEFAULT_DB_PATH, dry_run=False)
    except Exception:
        pass

def trigger_jellyfin_video_refresh(
    *,
    scope: Literal["movies", "tv"] = "movies",
    item_id: Optional[str] = None,
    jellyfin_url: Optional[str] = None,
    api_key: Optional[str] = None,
    timeout: float = 10.0,
    client: Optional[Any] = None,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    """
    Targeted post-swap Jellyfin refresh for remuxed/rolled-back Movies or TV items:
      POST {JELLYFIN_URL}/Items/{item_id}/Refresh
        ?MetadataRefreshMode=Default&ReplaceAllMetadata=false
    Falls back to the Movies/TV virtual folder ID or `/Library/Refresh` when no specific
    Jellyfin item ID is known. Never throws on unconfigured Jellyfin instances.
    """
    raw_url = (jellyfin_url if jellyfin_url is not None else os.environ.get("JELLYFIN_URL", "")).strip()
    key = (api_key if api_key is not None else os.environ.get("JELLYFIN_API_KEY", "")).strip()
    if not raw_url or not key:
        return {
            "ok": False,
            "skipped": True,
            "service": "jellyfin",
            "scope": scope,
            "reason": "Jellyfin not configured",
        }

    try:
        base_url = _validate_jellyfin_url(raw_url)
    except ValueError as exc:
        return {
            "ok": False,
            "skipped": False,
            "service": "jellyfin",
            "scope": scope,
            "error": str(exc),
        }

    headers = _build_jellyfin_headers(key)
    triggered_at = _utc_now()
    refresh_params = {
        "MetadataRefreshMode": "Default",
        "ReplaceAllMetadata": "false",
    }

    env_lib_id = (
        os.environ.get("JELLYFIN_MOVIES_LIB_ID", "").strip()
        if scope == "movies"
        else os.environ.get("JELLYFIN_TV_LIB_ID", "").strip()
    )
    target_id = (item_id or "").strip() or env_lib_id or None

    try:
        if client is not None or HAS_HTTPX:
            owns_client = client is None
            http = client or httpx.Client(timeout=timeout)
            try:
                if not target_id:
                    try:
                        vf_resp = http.get(f"{base_url}/Library/VirtualFolders", headers=headers)
                        if vf_resp.status_code == 200:
                            folders = vf_resp.json()
                            if isinstance(folders, list):
                                found_id, _ = _match_virtual_folder_for_scope(folders, scope)
                                if found_id:
                                    target_id = found_id
                    except Exception:
                        target_id = None

                if target_id:
                    encoded_id = quote(target_id, safe="")
                    resp = http.post(
                        f"{base_url}/Items/{encoded_id}/Refresh",
                        headers=headers,
                        params=refresh_params,
                    )
                    if resp.status_code in {200, 204}:
                        _record_jellyfin_refresh(triggered_at, db_path=db_path)
                        prune_missing_video_files_safe(db_path=db_path)
                        return {
                            "ok": True,
                            "skipped": False,
                            "service": "jellyfin",
                            "scope": scope,
                            "item_id": target_id,
                            "status_code": int(resp.status_code),
                            "triggered_at": triggered_at,
                        }

                full_resp = http.post(f"{base_url}/Library/Refresh", headers=headers)
                if full_resp.status_code in {200, 204}:
                    prune_missing_video_files_safe(db_path=db_path)
                    _record_jellyfin_refresh(triggered_at, db_path=db_path)
                    return {
                        "ok": True,
                        "skipped": False,
                        "service": "jellyfin",
                        "scope": scope,
                        "item_id": None,
                        "status_code": int(full_resp.status_code),
                        "triggered_at": triggered_at,
                    }
                return {
                    "ok": False,
                    "skipped": False,
                    "service": "jellyfin",
                    "scope": scope,
                    "status_code": int(full_resp.status_code),
                    "error": f"Jellyfin returned HTTP {full_resp.status_code}",
                }
            finally:
                if owns_client:
                    http.close()

        if not target_id:
            try:
                vf_code, vf_body = _stdlib_http_request(
                    "GET", f"{base_url}/Library/VirtualFolders", headers=headers, timeout=timeout
                )
                if vf_code == 200:
                    folders = json.loads(vf_body.decode("utf-8") or "[]")
                    if isinstance(folders, list):
                        found_id, _ = _match_virtual_folder_for_scope(folders, scope)
                        if found_id:
                            target_id = found_id
            except Exception:
                target_id = None

        if target_id:
            encoded_id = quote(target_id, safe="")
            code, _ = _stdlib_http_request(
                "POST",
                f"{base_url}/Items/{encoded_id}/Refresh",
                headers=headers,
                params=refresh_params,
                timeout=timeout,
            )
            if code in {200, 204}:
                _record_jellyfin_refresh(triggered_at, db_path=db_path)
                return {
                    "ok": True,
                    "skipped": False,
                    "service": "jellyfin",
                    "scope": scope,
                    "item_id": target_id,
                    "status_code": code,
                    "triggered_at": triggered_at,
                }

        full_code, _ = _stdlib_http_request(
            "POST", f"{base_url}/Library/Refresh", headers=headers, timeout=timeout
        )
        if full_code in {200, 204}:
            _record_jellyfin_refresh(triggered_at, db_path=db_path)
            return {
                "ok": True,
                "skipped": False,
                "service": "jellyfin",
                "scope": scope,
                "item_id": None,
                "status_code": full_code,
                "triggered_at": triggered_at,
            }
        return {
            "ok": False,
            "skipped": False,
            "service": "jellyfin",
            "scope": scope,
            "status_code": full_code,
            "error": f"Jellyfin returned HTTP {full_code}",
        }
    except Exception as exc:
        return {
            "ok": False,
            "skipped": False,
            "service": "jellyfin",
            "scope": scope,
            "error": str(exc),
        }


__all__ = [
    "CONTROL4_SMB_PATH",
    "JELLYFIN_AUTH_ERROR_MSG",
    "JELLYFIN_UNAVAILABLE_ERROR_MSG",
    "JellyfinScope",
    "JellyfinSyncError",
    "async_poll_jellyfin_scan_status",
    "async_trigger_jellyfin_refresh",
    "build_sync_status_payload",
    "get_sync_status",
    "increment_control4_dirty",
    "mark_control4_scanned",
    "poll_jellyfin_scan_status",
    "trigger_jellyfin_refresh",
    "trigger_jellyfin_video_refresh",
]

