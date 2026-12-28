from __future__ import annotations

import asyncio
import html
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Optional
from urllib.parse import urlparse

try:
    from fastapi import APIRouter, Query, Request
    from fastapi.responses import StreamingResponse
except ImportError:  # pragma: no cover - stdlib-only test environment fallback
    class APIRouter:  # type: ignore[no-redef]
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def get(self, *args: Any, **kwargs: Any) -> Callable[[Any], Any]:
            return lambda fn: fn

        def post(self, *args: Any, **kwargs: Any) -> Callable[[Any], Any]:
            return lambda fn: fn

    def Query(default: Any = None, **kwargs: Any) -> Any:  # type: ignore[no-redef]
        return default

    class Request:  # type: ignore[no-redef]
        headers: dict[str, str] = {}

    class StreamingResponse:  # type: ignore[no-redef]
        def __init__(self, content: Any, **kwargs: Any) -> None:
            self.content = content

from .config import (
    RuntimeSettings,
    format_arr_path_maps,
    format_protected_indexer_names,
    get_settings,
    parse_arr_path_maps,
    parse_protected_indexer_names,
    scrub_secrets,
)
from .pipeline_tracer import (
    _format_trace_row,
    normalize_stage,
    register_pipeline_trace_listener,
)
from .notifications import get_notification_hub

router = APIRouter(prefix="/api/webhooks", tags=["webhooks-live"])
RUNTIME_SETTINGS_FILE = "runtime_settings.json"
SSE_REPLAY_BUFFER_SIZE = 200
SSE_KEEPALIVE_SECONDS = 15.0

BOOL_PERSIST_MAP: dict[str, str] = {
    "arr_auto_remux_on_import": "ARR_AUTO_REMUX_ON_IMPORT",
    "keep_lossless_audio_default": "KEEP_LOSSLESS_AUDIO_DEFAULT",
    "always_use_staging": "ALWAYS_USE_STAGING",
    "external_enrichment_default": "EXTERNAL_ENRICHMENT_DEFAULT",
    "relocate_files_default": "RELOCATE_FILES_DEFAULT",
    "prowlarr_watchdog_enabled": "PROWLARR_WATCHDOG_ENABLED",
    "prowlarr_watchdog_protect_usenet": "PROWLARR_WATCHDOG_PROTECT_USENET",
    "prowlarr_watchdog_auto_reenable_probe": "PROWLARR_WATCHDOG_AUTO_REENABLE_PROBE",
    "download_bridge_enabled": "DOWNLOAD_BRIDGE_ENABLED",
    # Pass 12 notification channel toggles & subscriptions
    "telegram_enabled": "NOTIFY_TELEGRAM_ENABLED",
    "ntfy_enabled": "NOTIFY_NTFY_ENABLED",
    "discord_enabled": "NOTIFY_DISCORD_ENABLED",
    "webhook_enabled": "NOTIFY_WEBHOOK_ENABLED",
    "notify_on_download": "NOTIFY_ON_DOWNLOAD",
    "notify_on_direct_play_ready": "NOTIFY_ON_DIRECT_PLAY_READY",
    "notify_on_remux_progress": "NOTIFY_ON_REMUX_PROGRESS",
    "notify_on_remux_complete": "NOTIFY_ON_REMUX_COMPLETE",
    "notify_on_failure": "NOTIFY_ON_FAILURE",
    "notify_on_watchdog_suspend": "NOTIFY_ON_WATCHDOG_SUSPEND",
    "telegram_silent_updates": "TELEGRAM_SILENT_UPDATES",
    "telegram_ping_on_failure": "TELEGRAM_PING_ON_FAILURE",
    "telegram_ping_on_watchdog": "TELEGRAM_PING_ON_WATCHDOG",
    "telegram_ping_on_ready": "TELEGRAM_PING_ON_READY",
    "telegram_include_hashtags": "TELEGRAM_INCLUDE_HASHTAGS",
}
URL_PERSIST_MAP: dict[str, str] = {
    "jellyfin_url": "JELLYFIN_URL",
    "radarr_url": "RADARR_URL",
    "sonarr_url": "SONARR_URL",
    "prowlarr_url": "PROWLARR_URL",
    "sabnzbd_url": "SABNZBD_URL",
    "qbit_url": "QBIT_URL",
    "public_media_medic_url": "PUBLIC_MEDIA_MEDIC_URL",
    "status_webhook_url": "MM_STATUS_WEBHOOK_URL",
    "ntfy_url": "NTFY_URL",
    "discord_webhook_url": "DISCORD_WEBHOOK_URL",
}
STRING_PERSIST_MAP: dict[str, str] = {
    "jellyfin_api_key": "JELLYFIN_API_KEY",
    "jellyfin_music_lib_id": "JELLYFIN_MUSIC_LIB_ID",
    "radarr_api_key": "RADARR_API_KEY",
    "sonarr_api_key": "SONARR_API_KEY",
    "arr_webhook_secret": "ARR_WEBHOOK_SECRET",
    "prowlarr_api_key": "PROWLARR_API_KEY",
    "sabnzbd_api_key": "SABNZBD_API_KEY",
    "qbit_username": "QBIT_USERNAME",
    "qbit_password": "QBIT_PASSWORD",
    "telegram_bot_token": "TELEGRAM_BOT_TOKEN",
    "telegram_chat_id": "TELEGRAM_CHAT_ID",
    "ntfy_topic": "NTFY_TOPIC",
    "ntfy_token": "NTFY_TOKEN",
}
ALLOWED_PERSIST_ENV_KEYS: set[str] = (
    set(BOOL_PERSIST_MAP.values())
    | set(URL_PERSIST_MAP.values())
    | set(STRING_PERSIST_MAP.values())
    | {
        "FOREIGN_DEFAULT_AUDIO",
        "VIDEO_TRANSCODE_HW_ACCEL",
        "QBIT_FLAVOR",
        "ARR_PATH_MAPS",
        "PROWLARR_WATCHDOG_INTERVAL_MINUTES",
        "PROWLARR_WATCHDOG_TIMEOUT_SECONDS",
        "PROWLARR_WATCHDOG_PROTECTED_NAMES",
        "TELEGRAM_EDIT_INTERVAL_SEC",
        "C_MIN_FREE_GB",
        "D_MIN_FREE_GB",
        "C_PREFLIGHT_MULTIPLIER",
        "STAGING_ORPHAN_HOURS",
    }
)
_notifier_lock = threading.Lock()
_notifier_wired = False
_trace_bridge_wired = False

_SENSITIVE_PAYLOAD_KEYS: frozenset[str] = frozenset(
    {
        "telegram_bot_token",
        "telegram_chat_id",
        "ntfy_token",
        "discord_webhook_url",
        "status_webhook_url",
        "mm_status_webhook_url",
        "arr_webhook_secret",
        "api_key",
        "password",
        "secret",
        "token",
        "authorization",
    }
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sanitize_sse_value(value: Any, cfg: RuntimeSettings) -> Any:
    if isinstance(value, str):
        return scrub_secrets(value, cfg)
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in value.items():
            if str(k).strip().lower() in _SENSITIVE_PAYLOAD_KEYS:
                continue
            out[str(k)] = _sanitize_sse_value(v, cfg)
        return out
    if isinstance(value, list):
        return [_sanitize_sse_value(item, cfg) for item in value]
    if isinstance(value, tuple):
        return [_sanitize_sse_value(item, cfg) for item in value]
    return value


class EventHub:
    """
    Unified, thread-safe SSE EventHub with monotonic integer event IDs,
    a 200-event replay ring buffer for `Last-Event-ID` reconnection,
    and automatic secret scrubbing on all broadcast payloads.
    """

    def __init__(self, maxlen: int = SSE_REPLAY_BUFFER_SIZE) -> None:
        self._lock = threading.Lock()
        self._next_id = 0
        self._buffer: deque[tuple[int, str, dict[str, Any]]] = deque(maxlen=max(1, int(maxlen)))
        self._subscribers: set[tuple[asyncio.AbstractEventLoop, asyncio.Queue[tuple[int, str, dict[str, Any]]]]] = set()

    @property
    def latest_event_id(self) -> int:
        with self._lock:
            return self._next_id

    def publish(self, event_name: str, payload: dict[str, Any]) -> int:
        """Assign monotonic ID, scrub secrets, store in ring buffer, and push to active SSE subscribers."""
        cfg = get_settings()
        safe_payload = _sanitize_sse_value(payload, cfg)
        if not isinstance(safe_payload, dict):
            safe_payload = {"value": safe_payload}

        with self._lock:
            self._next_id += 1
            ev_id = self._next_id
            item = (ev_id, str(event_name), safe_payload)
            self._buffer.append(item)
            subs = list(self._subscribers)

        for loop, queue in subs:
            if loop.is_closed():
                continue

            def _deliver(q: asyncio.Queue[tuple[int, str, dict[str, Any]]] = queue, ev: tuple[int, str, dict[str, Any]] = item) -> None:
                try:
                    q.put_nowait(ev)
                except asyncio.QueueFull:
                    try:
                        q.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                    try:
                        q.put_nowait(ev)
                    except asyncio.QueueFull:
                        pass

            try:
                loop.call_soon_threadsafe(_deliver)
            except RuntimeError:
                pass
        return ev_id

    def replay_since(self, last_event_id: int) -> list[tuple[int, str, dict[str, Any]]]:
        """Return buffered events strictly newer than `last_event_id` in chronological order."""
        with self._lock:
            return [entry for entry in self._buffer if entry[0] > int(last_event_id)]

    def subscribe(
        self,
        loop: Optional[asyncio.AbstractEventLoop] = None,
        maxsize: int = 256,
    ) -> tuple[asyncio.AbstractEventLoop, asyncio.Queue[tuple[int, str, dict[str, Any]]]]:
        active_loop = loop or asyncio.get_running_loop()
        queue: asyncio.Queue[tuple[int, str, dict[str, Any]]] = asyncio.Queue(maxsize=max(16, maxsize))
        token = (active_loop, queue)
        with self._lock:
            self._subscribers.add(token)
        return token

    def unsubscribe(
        self,
        token: tuple[asyncio.AbstractEventLoop, asyncio.Queue[tuple[int, str, dict[str, Any]]]],
    ) -> None:
        with self._lock:
            self._subscribers.discard(token)

    def reset(self) -> None:
        with self._lock:
            self._next_id = 0
            self._buffer.clear()
            self._subscribers.clear()


_event_hub_singleton: Optional[EventHub] = None


def get_event_hub() -> EventHub:
    global _event_hub_singleton
    if _event_hub_singleton is None:
        _event_hub_singleton = EventHub(maxlen=SSE_REPLAY_BUFFER_SIZE)
    return _event_hub_singleton


def _resolve_db_path(db_path: Optional[Path] = None) -> Path:
    if db_path is not None:
        return Path(db_path)
    cfg = get_settings()
    cfg_path = getattr(cfg, "db_path", None)
    return Path(cfg_path) if cfg_path else Path(os.getenv("MUSIC_CURATOR_DB_PATH", "/data/music_curator.db"))


def _runtime_settings_path(db_path: Optional[Path] = None) -> Path:
    return _resolve_db_path(db_path).parent / RUNTIME_SETTINGS_FILE


def _normalize_optional_http_url(raw: str, field_name: str) -> str:
    cleaned = raw.strip().rstrip("/")
    if not cleaned:
        return ""
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"{field_name} must be a valid http:// or https:// URL")
    return cleaned


def _normalize_arr_path_maps_value(raw: Any) -> str:
    if isinstance(raw, str):
        pairs = parse_arr_path_maps(raw, merge_defaults=False)
        return format_arr_path_maps(pairs)
    if isinstance(raw, list):
        parts: list[str] = []
        for item in raw:
            if isinstance(item, dict):
                src = str(item.get("source") or "").strip()
                dst = str(item.get("target") or "").strip()
                if src and dst:
                    parts.append(f"{src}={dst}")
            elif isinstance(item, (list, tuple)) and len(item) == 2:
                src = str(item[0] or "").strip()
                dst = str(item[1] or "").strip()
                if src and dst:
                    parts.append(f"{src}={dst}")
        pairs = parse_arr_path_maps(",".join(parts), merge_defaults=False)
        return format_arr_path_maps(pairs)
    raise ValueError("arr_path_maps must be a comma-separated string or list of {source, target} mappings")


def load_persisted_runtime_settings(db_path: Optional[Path] = None) -> dict[str, str]:
    path = _runtime_settings_path(db_path)
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    if not isinstance(raw, dict):
        return {}
    applied: dict[str, str] = {}
    for k, v in raw.items():
        if k in ALLOWED_PERSIST_ENV_KEYS and isinstance(v, str):
            os.environ[k] = v
            applied[k] = v
    return applied


def save_persisted_runtime_settings(db_path: Optional[Path], payload: dict[str, Any]) -> dict[str, str]:
    path = _runtime_settings_path(db_path)
    cur: dict[str, str] = {}
    if path.is_file():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                cur = {str(k): str(v) for k, v in loaded.items() if isinstance(v, str)}
        except Exception:
            cur = {}
    updates: dict[str, str] = {}
    for key, env_key in BOOL_PERSIST_MAP.items():
        if key in payload and isinstance(payload[key], bool):
            updates[env_key] = "true" if payload[key] else "false"
    if payload.get("foreign_default_audio") in {"original", "english"}:
        updates["FOREIGN_DEFAULT_AUDIO"] = str(payload["foreign_default_audio"])
    if payload.get("video_transcode_hw_accel") in {"cpu", "nvenc", "qsv"}:
        updates["VIDEO_TRANSCODE_HW_ACCEL"] = str(payload["video_transcode_hw_accel"])
    if "qbit_flavor" in payload and payload["qbit_flavor"] is not None:
        flavor = str(payload["qbit_flavor"]).strip().lower()
        if flavor not in {"auto", "rdtclient", "qbittorrent"}:
            raise ValueError("qbit_flavor must be one of 'auto', 'rdtclient', or 'qbittorrent'")
        updates["QBIT_FLAVOR"] = flavor
    for key, env_key in URL_PERSIST_MAP.items():
        if key in payload and isinstance(payload[key], str):
            updates[env_key] = _normalize_optional_http_url(payload[key], key)
    for key, env_key in STRING_PERSIST_MAP.items():
        if key in payload and isinstance(payload[key], str):
            updates[env_key] = payload[key].strip()
    if "arr_path_maps" in payload and payload["arr_path_maps"] is not None:
        updates["ARR_PATH_MAPS"] = _normalize_arr_path_maps_value(payload["arr_path_maps"])
    if "arr_path_maps_raw" in payload and isinstance(payload["arr_path_maps_raw"], str):
        updates["ARR_PATH_MAPS"] = _normalize_arr_path_maps_value(payload["arr_path_maps_raw"])
    if "prowlarr_watchdog_interval_minutes" in payload and payload["prowlarr_watchdog_interval_minutes"] is not None:
        raw_interval = payload["prowlarr_watchdog_interval_minutes"]
        if isinstance(raw_interval, bool):
            raise ValueError("prowlarr_watchdog_interval_minutes must be an integer >= 15")
        try:
            interval_val = int(raw_interval)
        except (TypeError, ValueError) as exc:
            raise ValueError("prowlarr_watchdog_interval_minutes must be an integer >= 15") from exc
        if interval_val < 15:
            raise ValueError("prowlarr_watchdog_interval_minutes must be at least 15")
        updates["PROWLARR_WATCHDOG_INTERVAL_MINUTES"] = str(interval_val)
    if "prowlarr_watchdog_timeout_seconds" in payload and payload["prowlarr_watchdog_timeout_seconds"] is not None:
        raw_timeout = payload["prowlarr_watchdog_timeout_seconds"]
        if isinstance(raw_timeout, bool):
            raise ValueError("prowlarr_watchdog_timeout_seconds must be a number between 3.0 and 60.0")
        try:
            timeout_val = float(raw_timeout)
        except (TypeError, ValueError) as exc:
            raise ValueError("prowlarr_watchdog_timeout_seconds must be a number between 3.0 and 60.0") from exc
        if timeout_val < 3.0 or timeout_val > 60.0:
            raise ValueError("prowlarr_watchdog_timeout_seconds must be between 3.0 and 60.0")
        updates["PROWLARR_WATCHDOG_TIMEOUT_SECONDS"] = str(timeout_val)
    if "prowlarr_watchdog_protected_names" in payload and payload["prowlarr_watchdog_protected_names"] is not None:
        raw_names = payload["prowlarr_watchdog_protected_names"]
        if isinstance(raw_names, (str, list, tuple)):
            parsed_names = parse_protected_indexer_names(raw_names, default=())
            updates["PROWLARR_WATCHDOG_PROTECTED_NAMES"] = format_protected_indexer_names(parsed_names)
        else:
            raise ValueError("prowlarr_watchdog_protected_names must be a list of strings or comma-separated string")
    if "telegram_edit_interval_sec" in payload and payload["telegram_edit_interval_sec"] is not None:
        raw_tg_int = payload["telegram_edit_interval_sec"]
        if isinstance(raw_tg_int, bool):
            raise ValueError("telegram_edit_interval_sec must be a number between 1.0 and 60.0")
        try:
            tg_interval_val = float(raw_tg_int)
        except (TypeError, ValueError) as exc:
            raise ValueError("telegram_edit_interval_sec must be a number between 1.0 and 60.0") from exc
        if tg_interval_val < 1.0 or tg_interval_val > 60.0:
            raise ValueError("telegram_edit_interval_sec must be between 1.0 and 60.0")
        updates["TELEGRAM_EDIT_INTERVAL_SEC"] = str(tg_interval_val)

    if updates:
        cur.update(updates)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(cur, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        os.replace(tmp, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    return cur


def apply_runtime_settings_patch(db_path: Optional[Path], payload: dict[str, Any]) -> dict[str, str]:
    """Validate, persist to runtime_settings.json, and apply updates to live os.environ."""
    persisted = save_persisted_runtime_settings(db_path, payload)
    key_to_env = {
        **BOOL_PERSIST_MAP,
        **URL_PERSIST_MAP,
        **STRING_PERSIST_MAP,
        "foreign_default_audio": "FOREIGN_DEFAULT_AUDIO",
        "video_transcode_hw_accel": "VIDEO_TRANSCODE_HW_ACCEL",
        "qbit_flavor": "QBIT_FLAVOR",
        "arr_path_maps": "ARR_PATH_MAPS",
        "arr_path_maps_raw": "ARR_PATH_MAPS",
        "prowlarr_watchdog_interval_minutes": "PROWLARR_WATCHDOG_INTERVAL_MINUTES",
        "prowlarr_watchdog_timeout_seconds": "PROWLARR_WATCHDOG_TIMEOUT_SECONDS",
        "prowlarr_watchdog_protected_names": "PROWLARR_WATCHDOG_PROTECTED_NAMES",
        "telegram_edit_interval_sec": "TELEGRAM_EDIT_INTERVAL_SEC",
    }
    for req_key, env_key in key_to_env.items():
        if req_key in payload and env_key in persisted:
            os.environ[env_key] = persisted[env_key]
    return persisted


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    try:
        return {str(r[1]) for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    except sqlite3.Error:
        return set()


def _fmt_job(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": r.get("id"), "video_file_id": r.get("video_file_id"),
        "title": r.get("video_title") or r.get("title"),
        "file_path": r.get("video_file_path") or r.get("file_path") or r.get("path"),
        "origin_lang": r.get("origin_lang"), "roku_status": r.get("roku_status"),
        "job_type": r.get("job_type"), "status": r.get("status"),
        "progress_pct": round(float(r.get("progress_pct") or 0.0), 1),
        "stage": r.get("stage") or r.get("phase") or r.get("current_stage"),
        "error_message": r.get("error_message") or r.get("error"),
        "created_at": r.get("created_at"), "completed_at": r.get("completed_at") or r.get("finished_at"),
    }


def _fmt_ev(r: dict[str, Any]) -> dict[str, Any]:
    return {k: r.get(k) for k in ("id", "source", "event_type", "title", "file_path", "origin_lang", "action_taken", "video_file_id", "status", "error_message", "received_at", "processed_at")}


def _fmt_watchdog_run(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": r.get("id"),
        "trigger_source": r.get("trigger_source"),
        "started_at": r.get("started_at"),
        "finished_at": r.get("finished_at"),
        "tested_count": int(r.get("tested_count") or 0),
        "healthy_count": int(r.get("healthy_count") or 0),
        "suspended_count": int(r.get("suspended_count") or 0),
        "skipped_count": int(r.get("skipped_count") or 0),
        "synced_to_arrs": bool(r.get("synced_to_arrs")),
        "status": r.get("status"),
        "error_message": r.get("error_message"),
    }


def _fmt_trace(r: dict[str, Any]) -> dict[str, Any]:
    if r.get("id") is not None and r.get("trace_key") is not None:
        return _format_trace_row(r)  # type: ignore[arg-type]
    raw_status = str(r.get("status") or "").strip().lower() or None
    canonical_stage = normalize_stage(
        r.get("canonical_stage") or r.get("current_stage") or r.get("stage"),
        status=raw_status,
    )
    safe_stage = str(r.get("current_stage") or r.get("stage") or canonical_stage).strip() or canonical_stage
    return {
        "id": r.get("id"),
        "trace_key": r.get("trace_key"),
        "title": r.get("title") or "Untitled Release",
        "media_type": r.get("media_type") or "unknown",
        "source_client": r.get("source_client"),
        "file_path": r.get("file_path"),
        "current_stage": safe_stage,
        "stage": safe_stage,
        "canonical_stage": canonical_stage,
        "stage_reason": r.get("stage_reason"),
        "reconciled_at": r.get("reconciled_at"),
        "status": raw_status or "active",
        "progress_pct": round(float(r.get("progress_pct") or 0.0), 1),
        "roku_status": r.get("roku_status"),
        "jellyfin_refreshed": bool(r.get("jellyfin_refreshed")),
        "jellyfin_status_code": r.get("jellyfin_status_code"),
        "created_at": r.get("started_at") or r.get("created_at"),
        "updated_at": r.get("updated_at"),
        "completed_at": r.get("completed_at"),
        "error_message": r.get("error_message"),
        "stages": [],
        "stage_history": [],
    }


def get_live_webhook_snapshot(db_path: Optional[Path] = None, limit: int = 20) -> dict[str, Any]:
    target = _resolve_db_path(db_path)
    cfg = get_settings()
    recent_events: list[dict[str, Any]] = []
    active_jobs: list[dict[str, Any]] = []
    recent_jobs: list[dict[str, Any]] = []
    recent_watchdog_runs: list[dict[str, Any]] = []
    recent_traces: list[dict[str, Any]] = []
    summary = {"queued": 0, "running": 0, "completed": 0, "failed": 0, "total_events": 0}
    if target.is_file():
        conn = sqlite3.connect(str(target), timeout=5.0)
        conn.row_factory = sqlite3.Row
        try:
            lim = max(1, min(limit, 100))
            if _table_columns(conn, "arr_webhook_events"):
                summary["total_events"] = int(conn.execute("SELECT COUNT(*) FROM arr_webhook_events").fetchone()[0])
                recent_events = [_fmt_ev(dict(r)) for r in conn.execute("SELECT * FROM arr_webhook_events ORDER BY id DESC LIMIT ?", (lim,)).fetchall()]
            jcols = _table_columns(conn, "video_jobs")
            vcols = _table_columns(conn, "video_files")
            if jcols:
                for st in ("queued", "running", "completed", "failed"):
                    summary[st] = int(conn.execute("SELECT COUNT(*) FROM video_jobs WHERE status = ?", (st,)).fetchone()[0])
                if vcols and "video_file_id" in jcols:
                    vt = "v.title AS video_title" if "title" in vcols else "NULL AS video_title"
                    vp_c = "file_path" if "file_path" in vcols else ("path" if "path" in vcols else None)
                    vp = f"v.{vp_c} AS video_file_path" if vp_c else "NULL AS video_file_path"
                    vl = "v.origin_lang AS origin_lang" if "origin_lang" in vcols else "NULL AS origin_lang"
                    vr = "v.roku_status AS roku_status" if "roku_status" in vcols else "NULL AS roku_status"
                    sql = f"SELECT j.*, {vt}, {vp}, {vl}, {vr} FROM video_jobs j LEFT JOIN video_files v ON v.id = j.video_file_id"
                else:
                    sql = "SELECT j.* FROM video_jobs j"
                active_jobs = [_fmt_job(dict(r)) for r in conn.execute(f"{sql} WHERE j.status IN ('queued','running') ORDER BY j.id ASC").fetchall()]
                recent_jobs = [_fmt_job(dict(r)) for r in conn.execute(f"{sql} ORDER BY j.id DESC LIMIT ?", (lim,)).fetchall()]
            if _table_columns(conn, "indexer_watchdog_runs"):
                recent_watchdog_runs = [
                    _fmt_watchdog_run(dict(r))
                    for r in conn.execute(
                        "SELECT * FROM indexer_watchdog_runs ORDER BY id DESC LIMIT ?",
                        (lim,),
                    ).fetchall()
                ]
            if _table_columns(conn, "pipeline_traces"):
                recent_traces = [
                    _fmt_trace(dict(r))
                    for r in conn.execute(
                        "SELECT * FROM pipeline_traces ORDER BY updated_at DESC, id DESC LIMIT ?",
                        (lim,),
                    ).fetchall()
                ]
        finally:
            conn.close()

    snapshot = {
        "ok": True,
        "timestamp": _utc_now_iso(),
        "latest_event_id": get_event_hub().latest_event_id,
        "runtime": {
            "arr_auto_remux_on_import": cfg.arr_auto_remux_on_import,
            "keep_lossless_audio_default": cfg.keep_lossless_audio_default,
            "foreign_default_audio": cfg.foreign_default_audio,
            "always_use_staging": cfg.always_use_staging,
            "telegram_configured": bool(cfg.telegram_bot_token and cfg.telegram_chat_id),
            "ntfy_configured": bool(cfg.ntfy_url and cfg.ntfy_topic),
            "discord_configured": bool(cfg.discord_webhook_url),
            "status_webhook_url_configured": bool(cfg.status_webhook_url),
        },
        "summary": summary,
        "active_jobs": active_jobs,
        "recent_jobs": recent_jobs,
        "recent_events": recent_events,
        "recent_watchdog_runs": recent_watchdog_runs,
        "recent_traces": recent_traces,
    }
    return _sanitize_sse_value(snapshot, cfg)


def _progress_bar(pct: float) -> str:
    clamped = max(0.0, min(100.0, float(pct or 0.0)))
    filled = int(round(clamped / 10.0))
    return ("\u2588" * filled) + ("\u2591" * (10 - filled))


def _format_telegram_job(job: dict[str, Any]) -> str:
    st = str(job.get("status") or "queued").lower()
    icons = {"queued": "\u23f3", "running": "\u2699\ufe0f", "completed": "\u2705", "failed": "\u274c", "cancelled": "\u26d4"}
    icon = icons.get(st, "\u2139\ufe0f")
    pct = 100.0 if st == "completed" else float(job.get("progress_pct") or 0.0)
    title = html.escape(str(job.get("title") or job.get("file_path") or f"Video #{job.get('video_file_id')}"))
    stage = str(job.get("stage") or st).strip()
    lang = str(job.get("origin_lang") or "").strip()
    lines = [f"{icon} <b>Media Medic</b> \u2014 Job #{job.get('id')}", f"<b>{title}</b>"]
    lines.append(f"<code>[{_progress_bar(pct)}] {pct:5.1f}%</code>  ({html.escape(stage)})")
    if lang:
        lines.append(f"Origin: <code>{html.escape(lang)}</code>")
    if job.get("error_message"):
        lines.append(f"Error: <code>{html.escape(str(job['error_message'])[:240])}</code>")
    return "\n".join(lines)


def _format_telegram_event(ev: dict[str, Any]) -> str:
    src = html.escape(str(ev.get("source") or "arr").upper())
    title = html.escape(str(ev.get("title") or ev.get("file_path") or "Unknown"))
    action = html.escape(str(ev.get("action_taken") or ev.get("status") or ""))
    lang = str(ev.get("origin_lang") or "").strip()
    lines = [f"\U0001f4e5 <b>Media Medic</b> ({src})", f"<b>{title}</b>", f"Status: <code>{action}</code>"]
    if lang:
        lines.append(f"Origin: <code>{html.escape(lang)}</code>")
    return "\n".join(lines)


def dispatch_generic_webhook(url: str, event_name: str, data: dict[str, Any], timeout: float = 8.0) -> dict[str, Any]:
    clean = (url or "").strip()
    if not clean:
        return {"sent": False, "reason": "MM_STATUS_WEBHOOK_URL_empty"}
    cfg = get_settings()
    safe_data = _sanitize_sse_value(data, cfg)
    summary = f"[Media Medic] {event_name}: {safe_data.get('title') or safe_data.get('file_path') or safe_data.get('id')} -> {safe_data.get('status') or safe_data.get('action_taken')}"
    low = clean.lower()
    if "discord.com/api/webhooks" in low or "discordapp.com/api/webhooks" in low:
        body = json.dumps({"username": "Media Medic", "content": summary}).encode("utf-8")
        headers = {"Content-Type": "application/json", "User-Agent": "media-medic/2.0"}
    elif "ntfy" in low:
        body = summary.encode("utf-8")
        headers = {"Content-Type": "text/plain; charset=utf-8", "Title": "Media Medic", "User-Agent": "media-medic/2.0"}
    else:
        body = json.dumps(
            {
                "schema_version": 2,
                "service": "media-medic",
                "event": event_name,
                "summary": summary,
                "timestamp": _utc_now_iso(),
                "data": safe_data,
            },
            separators=(",", ":"),
        ).encode("utf-8")
        headers = {"Content-Type": "application/json", "User-Agent": "media-medic/2.0"}
    req = urllib.request.Request(clean, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return {"sent": True, "status_code": resp.status}
    except Exception as exc:
        return {"sent": False, "error": scrub_secrets(str(exc), cfg)}


def _sse_frame(
    event_name: str,
    payload: dict[str, Any],
    *,
    event_id: Optional[int] = None,
) -> str:
    """
    Format a standards-compliant SSE frame with `event:` on line 0, `data:` on line 1,
    and optional monotonic `id:` on line 2 (preserving backwards-compatible line indexing).
    """
    cfg = get_settings()
    safe_payload = _sanitize_sse_value(payload, cfg)
    data_json = json.dumps(safe_payload, separators=(",", ":"))
    if event_id is not None:
        return f"event: {event_name}\ndata: {data_json}\nid: {int(event_id)}\n\n"
    return f"event: {event_name}\ndata: {data_json}\n\n"


def _parse_last_event_id(
    header_val: Optional[str] = None,
    query_val: Optional[int] = None,
) -> Optional[int]:
    if query_val is not None:
        return max(0, int(query_val))
    if header_val is not None and str(header_val).strip():
        try:
            return max(0, int(str(header_val).strip()))
        except ValueError:
            return None
    return None


def _trace_sig(tr: dict[str, Any]) -> tuple[Any, ...]:
    return (
        tr.get("status"),
        tr.get("current_stage"),
        tr.get("canonical_stage"),
        tr.get("progress_pct"),
        tr.get("updated_at"),
        tr.get("jellyfin_refreshed"),
        tr.get("downloader_client"),
    )


def _direct_trace_sse_listener(trace: dict[str, Any]) -> None:
    """Fallback trace->EventHub bridge when NotificationHub listeners are not attached."""
    try:
        notif = get_notification_hub()
        if getattr(notif, "_listeners_attached", False) and getattr(notif, "_sse_publisher", None) is not None:
            return
        cfg = get_settings()
        safe_trace = {
            k: (scrub_secrets(v, cfg) if isinstance(v, str) else v)
            for k, v in trace.items()
            if k != "stages_json"
        }
        get_event_hub().publish("trace", safe_trace)
    except Exception:
        pass


def ensure_trace_sse_bridge() -> None:
    global _trace_bridge_wired
    with _notifier_lock:
        if not _trace_bridge_wired:
            register_pipeline_trace_listener(_direct_trace_sse_listener)
            _trace_bridge_wired = True


async def webhook_live_event_generator(
    db_path: Optional[Path] = None,
    poll_interval: float = 1.0,
    once: bool = False,
    last_event_id: Optional[int] = None,
    hub: Optional[EventHub] = None,
    keepalive_interval: float = SSE_KEEPALIVE_SECONDS,
) -> AsyncIterator[str]:
    """
    Unified resumable SSE generator for `/api/pipeline/stream`, `/api/pipeline/live`,
    and `/api/webhooks/live` (including Termius `curl.exe -N` sessions).
    - Honors `Last-Event-ID` via the 200-event `EventHub` replay buffer.
    - Streams live push events (`trace`, `trace_archived`, `watchdog`, `notification`,
      `webhook`, `job`) plus DB-polled updates with monotonic integer `id:` markers.
    - Emits `: keepalive <iso>` comments every 15s during idle periods.
    """
    ensure_trace_sse_bridge()
    active_hub = hub or get_event_hub()

    if once:
        if last_event_id is not None:
            replayed = active_hub.replay_since(last_event_id)
            if replayed:
                for ev_id, ev_name, ev_payload in replayed:
                    yield _sse_frame(ev_name, ev_payload, event_id=ev_id)
                return
        snap = get_live_webhook_snapshot(db_path=db_path, limit=15)
        latest_id = active_hub.latest_event_id
        yield _sse_frame("snapshot", snap, event_id=latest_id if latest_id > 0 else None)
        return

    sub_token = active_hub.subscribe()
    _, sub_queue = sub_token
    last_sent_id = int(last_event_id) if last_event_id is not None else active_hub.latest_event_id

    try:
        snap_seed = get_live_webhook_snapshot(db_path=db_path, limit=15)
        seen_ev = max((int(e["id"]) for e in snap_seed["recent_events"] if e.get("id")), default=0)
        seen_jobs = {
            int(j["id"]): (j.get("status"), j.get("progress_pct"), j.get("stage"), j.get("error_message"))
            for j in snap_seed["recent_jobs"]
            if j.get("id")
        }
        seen_watchdog = {
            int(w["id"]): (w.get("status"), w.get("finished_at"), w.get("suspended_count"), w.get("synced_to_arrs"))
            for w in snap_seed.get("recent_watchdog_runs", [])
            if w.get("id")
        }
        seen_traces = {
            int(t["id"]): _trace_sig(t)
            for t in snap_seed.get("recent_traces", [])
            if t.get("id")
        }

        if last_event_id is not None:
            for ev_id, ev_name, ev_payload in active_hub.replay_since(last_event_id):
                if ev_name == "trace" and isinstance(ev_payload, dict) and ev_payload.get("id"):
                    seen_traces[int(ev_payload["id"])] = _trace_sig(ev_payload)
                if ev_id > last_sent_id:
                    last_sent_id = ev_id
                    yield _sse_frame(ev_name, ev_payload, event_id=ev_id)
        else:
            yield _sse_frame("snapshot", snap_seed, event_id=last_sent_id if last_sent_id > 0 else None)

        last_ka = time.monotonic()
        wait_step = max(0.25, float(poll_interval))

        while True:
            emitted = False
            try:
                ev_id, ev_name, ev_payload = await asyncio.wait_for(sub_queue.get(), timeout=wait_step)
                if ev_name == "trace" and isinstance(ev_payload, dict) and ev_payload.get("id"):
                    seen_traces[int(ev_payload["id"])] = _trace_sig(ev_payload)
                if ev_id > last_sent_id:
                    last_sent_id = ev_id
                    yield _sse_frame(ev_name, ev_payload, event_id=ev_id)
                    emitted = True
                while not sub_queue.empty():
                    ev_id2, ev_name2, ev_payload2 = sub_queue.get_nowait()
                    if ev_name2 == "trace" and isinstance(ev_payload2, dict) and ev_payload2.get("id"):
                        seen_traces[int(ev_payload2["id"])] = _trace_sig(ev_payload2)
                    if ev_id2 > last_sent_id:
                        last_sent_id = ev_id2
                        yield _sse_frame(ev_name2, ev_payload2, event_id=ev_id2)
                        emitted = True
            except asyncio.TimeoutError:
                cur = get_live_webhook_snapshot(db_path=db_path, limit=25)
                for ev in reversed(cur["recent_events"]):
                    eid = int(ev.get("id") or 0)
                    if eid > seen_ev:
                        seen_ev = eid
                        pub_id = active_hub.publish("webhook", ev)
                        if pub_id > last_sent_id:
                            last_sent_id = pub_id
                            yield _sse_frame("webhook", ev, event_id=pub_id)
                            emitted = True
                for job in reversed(cur["recent_jobs"]):
                    jid = int(job.get("id") or 0)
                    if not jid:
                        continue
                    sig = (job.get("status"), job.get("progress_pct"), job.get("stage"), job.get("error_message"))
                    if seen_jobs.get(jid) != sig:
                        seen_jobs[jid] = sig
                        pub_id = active_hub.publish("job", job)
                        if pub_id > last_sent_id:
                            last_sent_id = pub_id
                            yield _sse_frame("job", job, event_id=pub_id)
                            emitted = True
                for w_run in reversed(cur.get("recent_watchdog_runs", [])):
                    wid = int(w_run.get("id") or 0)
                    if not wid:
                        continue
                    w_sig = (w_run.get("status"), w_run.get("finished_at"), w_run.get("suspended_count"), w_run.get("synced_to_arrs"))
                    if seen_watchdog.get(wid) != w_sig:
                        seen_watchdog[wid] = w_sig
                        pub_id = active_hub.publish("watchdog", w_run)
                        if pub_id > last_sent_id:
                            last_sent_id = pub_id
                            yield _sse_frame("watchdog", w_run, event_id=pub_id)
                            emitted = True
                for tr in reversed(cur.get("recent_traces", [])):
                    tid = int(tr.get("id") or 0)
                    if not tid:
                        continue
                    t_sig = _trace_sig(tr)
                    if seen_traces.get(tid) != t_sig:
                        seen_traces[tid] = t_sig
                        pub_id = active_hub.publish("trace", tr)
                        if pub_id > last_sent_id:
                            last_sent_id = pub_id
                            yield _sse_frame("trace", tr, event_id=pub_id)
                            emitted = True

            now = time.monotonic()
            if emitted:
                last_ka = now
            elif now - last_ka >= float(keepalive_interval):
                yield f": keepalive {_utc_now_iso()}\n\n"
                last_ka = now
    finally:
        active_hub.unsubscribe(sub_token)


def start_outbound_notifier(db_path_fn: Callable[[], Path]) -> None:
    """
    Backwards-compatible initializer: connects the unified SSE EventHub to the
    event-driven NotificationHub (replacing the legacy polling thread).
    """
    global _notifier_wired
    with _notifier_lock:
        hub = get_notification_hub()
        hub.set_sse_publisher(get_event_hub().publish)
        _notifier_wired = True
    ensure_trace_sse_bridge()


@router.get("/status")
def api_webhooks_status(limit: int = Query(20, ge=1, le=100)) -> dict[str, Any]:
    return get_live_webhook_snapshot(limit=limit)


@router.get("/live")
async def api_webhooks_live(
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
            poll_interval=poll_interval,
            once=once,
            last_event_id=resolved_last_id,
        ),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )


@router.post("/notify/test")
async def api_webhooks_notify_test(animate: bool = Query(True)) -> dict[str, Any]:
    return await get_notification_hub().send_test_notification(
        channel="all",
        animate=animate,
    )
