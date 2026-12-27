from __future__ import annotations

import asyncio
import copy
import inspect
import logging
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional, Sequence
from urllib.parse import urlparse

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

from .config import (
    RuntimeSettings,
    get_settings,
    sanitize_url_for_display,
)
from .db import db_session, db_write_session, get_db_path, init_db

logger = logging.getLogger("media_medic.prowlarr_watchdog")

WATCHDOG_MAX_CONCURRENCY = 3
DEFAULT_STARTUP_DELAY_SECONDS = 60.0
MAX_REASON_LENGTH = 300

WatchdogEventListener = Callable[[dict[str, Any]], Any]
_event_listeners: list[WatchdogEventListener] = []


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_now_iso() -> str:
    return _utc_now().isoformat()


def register_watchdog_event_listener(listener: WatchdogEventListener) -> None:
    """Register an in-process listener (e.g. Pass 12 notification hub or SSE subscriber)."""
    if listener not in _event_listeners:
        _event_listeners.append(listener)


def unregister_watchdog_event_listener(listener: WatchdogEventListener) -> None:
    try:
        _event_listeners.remove(listener)
    except ValueError:
        pass


async def _emit_watchdog_event(payload: dict[str, Any]) -> None:
    """Broadcast a structured watchdog summary event to registered hooks without failing sweeps."""
    for listener in list(_event_listeners):
        try:
            result = listener(payload)
            if inspect.isawaitable(result):
                await result
        except Exception as exc:  # pragma: no cover - defensive isolation
            logger.debug("Watchdog event listener error (%s): %s", type(exc).__name__, exc)


def _validate_prowlarr_base_url(raw_url: str) -> str:
    cleaned = (raw_url or "").strip().rstrip("/")
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Prowlarr URL must be a valid http:// or https:// endpoint")
    return cleaned


def _prowlarr_headers(api_key: str, *, json_body: bool = False) -> dict[str, str]:
    headers = {
        "X-Api-Key": api_key,
        "Accept": "application/json",
    }
    if json_body:
        headers["Content-Type"] = "application/json"
    return headers


def is_prowlarr_configured(settings: Optional[RuntimeSettings] = None) -> bool:
    cfg = settings or get_settings()
    return bool((cfg.prowlarr_url or "").strip() and (cfg.prowlarr_api_key or "").strip())


def is_indexer_protected(
    indexer: dict[str, Any],
    *,
    protect_usenet: bool = True,
    protected_names: Sequence[str] = ("NZBgeek",),
) -> tuple[bool, Optional[str]]:
    """
    Determine whether an indexer must never be suspended by the watchdog.
    - When `protect_usenet` is True, any indexer with `protocol == "usenet"` is strictly protected.
    - Any indexer whose name matches an entry in `protected_names` (case-insensitive exact or substring)
      is strictly protected.
    """
    protocol = str(indexer.get("protocol") or "").strip().lower()
    name = str(indexer.get("name") or "").strip()
    name_lower = name.lower()

    if protect_usenet and protocol == "usenet":
        return True, "Protected Usenet indexer"

    for pin in protected_names:
        pin_clean = str(pin or "").strip()
        if not pin_clean:
            continue
        pin_lower = pin_clean.lower()
        if name_lower == pin_lower or pin_lower in name_lower:
            return True, f"Pinned protected indexer ({pin_clean})"

    return False, None


def _truncate_reason(text: Optional[str]) -> Optional[str]:
    if text is None:
        return None
    cleaned = " ".join(str(text).split()).strip()
    if not cleaned:
        return None
    if len(cleaned) <= MAX_REASON_LENGTH:
        return cleaned
    return cleaned[: MAX_REASON_LENGTH - 3] + "..."


def _extract_http_error_reason(status_code: int, resp: Any) -> str:
    """Extract a concise, secret-free failure reason from a Prowlarr/Cloudflare HTTP error."""
    detail = ""
    try:
        data = resp.json()
        if isinstance(data, list) and data:
            first = data[0]
            if isinstance(first, dict):
                detail = str(
                    first.get("errorMessage")
                    or first.get("message")
                    or first.get("error")
                    or ""
                ).strip()
            else:
                detail = str(first).strip()
        elif isinstance(data, dict):
            detail = str(
                data.get("message")
                or data.get("errorMessage")
                or data.get("error")
                or data.get("description")
                or ""
            ).strip()
    except Exception:
        raw_text = getattr(resp, "text", "") or ""
        if isinstance(raw_text, str):
            stripped = raw_text.strip()
            # Keep short plain-text/Cloudflare clues without dumping large HTML pages
            if stripped and not stripped.startswith("<"):
                detail = stripped[:200]
            elif "cloudflare" in stripped.lower():
                detail = "Cloudflare error response"

    if status_code == 525 and not detail:
        detail = "Cloudflare SSL handshake failed"
    elif status_code == 502 and not detail:
        detail = "Bad Gateway"
    elif status_code == 403 and not detail:
        detail = "Forbidden / blocked by upstream"

    if detail:
        return _truncate_reason(f"HTTP {status_code}: {detail}") or f"HTTP {status_code}"
    return f"HTTP {status_code}"


def _is_timeout_exception(exc: BaseException) -> bool:
    if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
        return True
    if httpx is not None and isinstance(exc, httpx.TimeoutException):
        return True
    return "timeout" in type(exc).__name__.lower()


async def _async_http_request(
    client: Any,
    method: str,
    url: str,
    *,
    headers: Optional[dict[str, str]] = None,
    json_payload: Any = None,
    timeout_seconds: float = 15.0,
) -> Any:
    """
    Execute an async HTTP call through an `httpx.AsyncClient` or compatible mock client,
    enforcing an `asyncio.wait_for` wall-clock cap in addition to the client timeout.
    """
    method_upper = method.upper()
    req_headers = dict(headers or {})

    async def _invoke() -> Any:
        kwargs: dict[str, Any] = {"headers": req_headers}
        if json_payload is not None:
            kwargs["json"] = json_payload
        if hasattr(client, "request"):
            # Pass timeout when supported by httpx.AsyncClient
            try:
                sig = inspect.signature(client.request)
                if "timeout" in sig.parameters or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                ):
                    kwargs["timeout"] = timeout_seconds
            except (TypeError, ValueError):
                kwargs["timeout"] = timeout_seconds
            res = client.request(method_upper, url, **kwargs)
        else:
            fn = getattr(client, method_upper.lower())
            try:
                sig = inspect.signature(fn)
                if "timeout" in sig.parameters or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                ):
                    kwargs["timeout"] = timeout_seconds
            except (TypeError, ValueError):
                kwargs["timeout"] = timeout_seconds
            res = fn(url, **kwargs)
        if inspect.isawaitable(res):
            return await res
        return res

    return await asyncio.wait_for(_invoke(), timeout=timeout_seconds)


async def _probe_indexer(
    client: Any,
    base_url: str,
    api_key: str,
    indexer: dict[str, Any],
    *,
    timeout_seconds: float,
) -> tuple[str, float, Optional[int], Optional[str]]:
    """
    Test a single indexer via `POST {PROWLARR_URL}/api/v1/indexer/test`.
    Returns `(outcome, latency_ms, http_status, reason)` where outcome is `ok`, `timeout`, or `error`.
    """
    test_payload = copy.deepcopy(indexer)
    test_payload["enable"] = True
    started = time.perf_counter()
    try:
        resp = await _async_http_request(
            client,
            "POST",
            f"{base_url}/api/v1/indexer/test",
            headers=_prowlarr_headers(api_key, json_body=True),
            json_payload=test_payload,
            timeout_seconds=timeout_seconds,
        )
        latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
        status_code = int(getattr(resp, "status_code", 0) or 0)
        if 200 <= status_code < 300:
            return "ok", latency_ms, status_code, None
        reason = _extract_http_error_reason(status_code, resp)
        return "error", latency_ms, status_code, reason
    except Exception as exc:
        latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
        if _is_timeout_exception(exc):
            return (
                "timeout",
                latency_ms,
                None,
                f"Timed out after {timeout_seconds:.1f}s",
            )
        return (
            "error",
            latency_ms,
            None,
            _truncate_reason(f"Connection error: {type(exc).__name__}: {exc}")
            or f"Connection error: {type(exc).__name__}",
        )


async def _set_indexer_enabled(
    client: Any,
    base_url: str,
    api_key: str,
    indexer: dict[str, Any],
    *,
    enabled: bool,
    timeout_seconds: float,
) -> tuple[bool, Optional[int], Optional[str]]:
    idx_id = int(indexer["id"])
    payload = copy.deepcopy(indexer)
    payload["enable"] = bool(enabled)
    try:
        resp = await _async_http_request(
            client,
            "PUT",
            f"{base_url}/api/v1/indexer/{idx_id}",
            headers=_prowlarr_headers(api_key, json_body=True),
            json_payload=payload,
            timeout_seconds=max(5.0, min(timeout_seconds, 30.0)),
        )
        status_code = int(getattr(resp, "status_code", 0) or 0)
        if 200 <= status_code < 300:
            return True, status_code, None
        return False, status_code, _extract_http_error_reason(status_code, resp)
    except Exception as exc:
        return False, None, _truncate_reason(f"PUT failed: {type(exc).__name__}: {exc}")


async def _trigger_application_indexer_sync(
    client: Any,
    base_url: str,
    api_key: str,
    *,
    timeout_seconds: float,
) -> tuple[bool, Optional[str]]:
    try:
        resp = await _async_http_request(
            client,
            "POST",
            f"{base_url}/api/v1/command",
            headers=_prowlarr_headers(api_key, json_body=True),
            json_payload={"name": "ApplicationIndexerSync"},
            timeout_seconds=max(5.0, min(timeout_seconds, 30.0)),
        )
        status_code = int(getattr(resp, "status_code", 0) or 0)
        if 200 <= status_code < 300:
            return True, None
        return False, _extract_http_error_reason(status_code, resp)
    except Exception as exc:
        return False, _truncate_reason(f"ApplicationIndexerSync failed: {type(exc).__name__}: {exc}")


def _get_watchdog_suspended_indexer_ids(db_path: Path) -> set[int]:
    """Return indexer IDs whose most recent mutating watchdog action was 'suspended'."""
    if not db_path.is_file():
        return set()
    with db_session(db_path) as conn:
        rows = conn.execute(
            """
            SELECT e.indexer_id, e.action_taken
            FROM indexer_watchdog_events e
            INNER JOIN (
                SELECT indexer_id, MAX(id) AS max_id
                FROM indexer_watchdog_events
                WHERE action_taken IN ('suspended', 'reenabled')
                GROUP BY indexer_id
            ) latest
              ON latest.indexer_id = e.indexer_id
             AND latest.max_id = e.id
            """
        ).fetchall()
    return {
        int(row["indexer_id"])
        for row in rows
        if str(row["action_taken"]) == "suspended"
    }


def _get_latest_indexer_events_map(db_path: Path) -> dict[int, dict[str, Any]]:
    if not db_path.is_file():
        return {}
    with db_session(db_path) as conn:
        rows = conn.execute(
            """
            SELECT e.*
            FROM indexer_watchdog_events e
            INNER JOIN (
                SELECT indexer_id, MAX(id) AS max_id
                FROM indexer_watchdog_events
                GROUP BY indexer_id
            ) latest
              ON latest.indexer_id = e.indexer_id
             AND latest.max_id = e.id
            """
        ).fetchall()
    return {int(row["indexer_id"]): dict(row) for row in rows}


def _create_run_record(db_path: Path, *, trigger_source: str, started_at: str) -> int:
    with db_write_session(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO indexer_watchdog_runs (
                trigger_source, started_at, status
            ) VALUES (?, ?, 'running')
            """,
            (trigger_source, started_at),
        )
        return int(cur.lastrowid)


def _finalize_run_record(
    db_path: Path,
    run_id: int,
    *,
    finished_at: str,
    tested_count: int,
    healthy_count: int,
    suspended_count: int,
    skipped_count: int,
    synced_to_arrs: bool,
    status: str,
    error_message: Optional[str],
    events: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    persisted_events: list[dict[str, Any]] = []
    with db_write_session(db_path) as conn:
        for ev in events:
            created_at = str(ev.get("created_at") or _utc_now_iso())
            cur = conn.execute(
                """
                INSERT INTO indexer_watchdog_events (
                    run_id, indexer_id, indexer_name, protocol, outcome,
                    latency_ms, http_status, reason, action_taken, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    int(ev["indexer_id"]),
                    str(ev["indexer_name"]),
                    str(ev.get("protocol") or "unknown"),
                    str(ev["outcome"]),
                    ev.get("latency_ms"),
                    ev.get("http_status"),
                    _truncate_reason(ev.get("reason")),
                    str(ev.get("action_taken") or "none"),
                    created_at,
                ),
            )
            ev_copy = dict(ev)
            ev_copy["id"] = int(cur.lastrowid)
            ev_copy["run_id"] = run_id
            ev_copy["created_at"] = created_at
            persisted_events.append(ev_copy)

        conn.execute(
            """
            UPDATE indexer_watchdog_runs
               SET finished_at = ?,
                   tested_count = ?,
                   healthy_count = ?,
                   suspended_count = ?,
                   skipped_count = ?,
                   synced_to_arrs = ?,
                   status = ?,
                   error_message = ?
             WHERE id = ?
            """,
            (
                finished_at,
                int(tested_count),
                int(healthy_count),
                int(suspended_count),
                int(skipped_count),
                1 if synced_to_arrs else 0,
                status,
                _truncate_reason(error_message),
                run_id,
            ),
        )
    return persisted_events


def _format_run_row(row: Any) -> dict[str, Any]:
    raw = dict(row)
    return {
        "id": int(raw["id"]),
        "trigger_source": str(raw["trigger_source"]),
        "started_at": raw["started_at"],
        "finished_at": raw["finished_at"],
        "tested_count": int(raw["tested_count"] or 0),
        "healthy_count": int(raw["healthy_count"] or 0),
        "suspended_count": int(raw["suspended_count"] or 0),
        "skipped_count": int(raw["skipped_count"] or 0),
        "synced_to_arrs": bool(raw["synced_to_arrs"]),
        "status": str(raw["status"]),
        "error_message": raw["error_message"],
    }


def _format_event_row(row: Any) -> dict[str, Any]:
    raw = dict(row)
    return {
        "id": int(raw["id"]),
        "run_id": int(raw["run_id"]),
        "indexer_id": int(raw["indexer_id"]),
        "indexer_name": str(raw["indexer_name"]),
        "protocol": str(raw["protocol"]),
        "outcome": str(raw["outcome"]),
        "latency_ms": float(raw["latency_ms"]) if raw["latency_ms"] is not None else None,
        "http_status": int(raw["http_status"]) if raw["http_status"] is not None else None,
        "reason": raw["reason"],
        "action_taken": str(raw["action_taken"]),
        "created_at": raw["created_at"],
    }


async def run_prowlarr_watchdog_sweep(
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    trigger_source: str = "manual",
    dry_run: bool = False,
    auto_reenable_probe: Optional[bool] = None,
    client: Any = None,
) -> dict[str, Any]:
    """
    Execute a Prowlarr indexer health sweep:
    - Fetches all indexers from Prowlarr (`GET /api/v1/indexer`).
    - Skips already-disabled indexers (unless `auto_reenable_probe` is enabled for a
      previously watchdog-suspended indexer) and protected indexers (Usenet / pinned names).
    - Probes eligible indexers with bounded concurrency (<= 3) under strict `timeout_seconds`.
    - Suspends failing/timed-out trackers immediately (or logs `would_suspend` in `dry_run`).
    - Triggers `ApplicationIndexerSync` once per sweep if any indexer state changed.
    - Persists full run + per-indexer telemetry in SQLite WAL and emits a summary event.
    """
    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    if not is_prowlarr_configured(cfg):
        return {
            "run_id": None,
            "configured": False,
            "status": "unconfigured",
            "trigger_source": trigger_source,
            "dry_run": bool(dry_run),
            "started_at": _utc_now_iso(),
            "finished_at": _utc_now_iso(),
            "tested_count": 0,
            "healthy_count": 0,
            "suspended_count": 0,
            "would_suspend_count": 0,
            "reenabled_count": 0,
            "skipped_count": 0,
            "synced_to_arrs": False,
            "error_message": "Prowlarr URL and API key are not configured",
            "events": [],
        }

    started_at = _utc_now_iso()
    run_id = _create_run_record(target_db, trigger_source=trigger_source, started_at=started_at)

    try:
        base_url = _validate_prowlarr_base_url(cfg.prowlarr_url)
    except ValueError as exc:
        finished_at = _utc_now_iso()
        _finalize_run_record(
            target_db,
            run_id,
            finished_at=finished_at,
            tested_count=0,
            healthy_count=0,
            suspended_count=0,
            skipped_count=0,
            synced_to_arrs=False,
            status="failed",
            error_message=str(exc),
            events=[],
        )
        summary = {
            "run_id": run_id,
            "configured": True,
            "status": "failed",
            "trigger_source": trigger_source,
            "dry_run": bool(dry_run),
            "started_at": started_at,
            "finished_at": finished_at,
            "tested_count": 0,
            "healthy_count": 0,
            "suspended_count": 0,
            "would_suspend_count": 0,
            "reenabled_count": 0,
            "skipped_count": 0,
            "synced_to_arrs": False,
            "error_message": str(exc),
            "events": [],
        }
        await _emit_watchdog_event(summary)
        return summary

    timeout_seconds = max(3.0, min(60.0, float(cfg.prowlarr_watchdog_timeout_seconds)))
    protect_usenet = bool(cfg.prowlarr_watchdog_protect_usenet)
    protected_names = tuple(cfg.prowlarr_watchdog_protected_names)
    should_probe_disabled = (
        bool(cfg.prowlarr_watchdog_auto_reenable_probe)
        if auto_reenable_probe is None
        else bool(auto_reenable_probe)
    )
    previously_suspended_ids = (
        _get_watchdog_suspended_indexer_ids(target_db) if should_probe_disabled else set()
    )

    owns_client = client is None
    if owns_client:
        if httpx is None:  # pragma: no cover
            raise RuntimeError("httpx is required for Prowlarr watchdog requests")
        http_client = httpx.AsyncClient(timeout=timeout_seconds)
    else:
        http_client = client

    try:
        try:
            list_resp = await _async_http_request(
                http_client,
                "GET",
                f"{base_url}/api/v1/indexer",
                headers=_prowlarr_headers(cfg.prowlarr_api_key),
                timeout_seconds=max(5.0, min(timeout_seconds, 30.0)),
            )
            status_code = int(getattr(list_resp, "status_code", 0) or 0)
            if status_code != 200:
                err_msg = _extract_http_error_reason(status_code, list_resp)
                raise RuntimeError(f"Failed to list Prowlarr indexers ({err_msg})")
            raw_indexers = list_resp.json()
            if not isinstance(raw_indexers, list):
                raise RuntimeError("Prowlarr /api/v1/indexer returned unexpected payload")
            indexers = [item for item in raw_indexers if isinstance(item, dict) and item.get("id") is not None]
        except Exception as exc:
            finished_at = _utc_now_iso()
            err_text = _truncate_reason(str(exc) or type(exc).__name__) or "Prowlarr unreachable"
            _finalize_run_record(
                target_db,
                run_id,
                finished_at=finished_at,
                tested_count=0,
                healthy_count=0,
                suspended_count=0,
                skipped_count=0,
                synced_to_arrs=False,
                status="failed",
                error_message=err_text,
                events=[],
            )
            summary = {
                "run_id": run_id,
                "configured": True,
                "status": "failed",
                "trigger_source": trigger_source,
                "dry_run": bool(dry_run),
                "started_at": started_at,
                "finished_at": finished_at,
                "tested_count": 0,
                "healthy_count": 0,
                "suspended_count": 0,
                "would_suspend_count": 0,
                "reenabled_count": 0,
                "skipped_count": 0,
                "synced_to_arrs": False,
                "error_message": err_text,
                "events": [],
            }
            await _emit_watchdog_event(summary)
            return summary

        semaphore = asyncio.Semaphore(WATCHDOG_MAX_CONCURRENCY)

        async def _evaluate_indexer(idx: dict[str, Any]) -> tuple[dict[str, Any], bool]:
            idx_id = int(idx["id"])
            idx_name = str(idx.get("name") or f"Indexer #{idx_id}")
            protocol = str(idx.get("protocol") or "unknown").strip().lower() or "unknown"
            enabled = bool(idx.get("enable"))

            protected, prot_reason = is_indexer_protected(
                idx,
                protect_usenet=protect_usenet,
                protected_names=protected_names,
            )

            # Disabled indexers are skipped unless eligible for auto-reenable recovery probe
            if not enabled:
                if should_probe_disabled and idx_id in previously_suspended_ids and not protected:
                    async with semaphore:
                        outcome, latency_ms, http_status, reason = await _probe_indexer(
                            http_client,
                            base_url,
                            cfg.prowlarr_api_key,
                            idx,
                            timeout_seconds=timeout_seconds,
                        )
                    if outcome == "ok":
                        if dry_run:
                            return (
                                {
                                    "indexer_id": idx_id,
                                    "indexer_name": idx_name,
                                    "protocol": protocol,
                                    "outcome": "ok",
                                    "latency_ms": latency_ms,
                                    "http_status": http_status,
                                    "reason": "Recovery probe succeeded (dry-run; would re-enable)",
                                    "action_taken": "none",
                                    "created_at": _utc_now_iso(),
                                },
                                False,
                            )
                        put_ok, put_status, put_err = await _set_indexer_enabled(
                            http_client,
                            base_url,
                            cfg.prowlarr_api_key,
                            idx,
                            enabled=True,
                            timeout_seconds=timeout_seconds,
                        )
                        if put_ok:
                            return (
                                {
                                    "indexer_id": idx_id,
                                    "indexer_name": idx_name,
                                    "protocol": protocol,
                                    "outcome": "reenabled",
                                    "latency_ms": latency_ms,
                                    "http_status": http_status,
                                    "reason": "Auto-reenabled after passing recovery probe",
                                    "action_taken": "reenabled",
                                    "created_at": _utc_now_iso(),
                                },
                                True,
                            )
                        return (
                            {
                                "indexer_id": idx_id,
                                "indexer_name": idx_name,
                                "protocol": protocol,
                                "outcome": "error",
                                "latency_ms": latency_ms,
                                "http_status": put_status or http_status,
                                "reason": f"Recovery probe succeeded but re-enable failed: {put_err}",
                                "action_taken": "none",
                                "created_at": _utc_now_iso(),
                            },
                            False,
                        )
                    return (
                        {
                            "indexer_id": idx_id,
                            "indexer_name": idx_name,
                            "protocol": protocol,
                            "outcome": outcome,
                            "latency_ms": latency_ms,
                            "http_status": http_status,
                            "reason": f"Recovery probe failed; remains disabled ({reason})",
                            "action_taken": "none",
                            "created_at": _utc_now_iso(),
                        },
                        False,
                    )

                return (
                    {
                        "indexer_id": idx_id,
                        "indexer_name": idx_name,
                        "protocol": protocol,
                        "outcome": "skipped_disabled",
                        "latency_ms": None,
                        "http_status": None,
                        "reason": "Indexer already disabled",
                        "action_taken": "none",
                        "created_at": _utc_now_iso(),
                    },
                    False,
                )

            if protected:
                return (
                    {
                        "indexer_id": idx_id,
                        "indexer_name": idx_name,
                        "protocol": protocol,
                        "outcome": "skipped_protected",
                        "latency_ms": None,
                        "http_status": None,
                        "reason": prot_reason or "Protected indexer",
                        "action_taken": "none",
                        "created_at": _utc_now_iso(),
                    },
                    False,
                )

            async with semaphore:
                outcome, latency_ms, http_status, reason = await _probe_indexer(
                    http_client,
                    base_url,
                    cfg.prowlarr_api_key,
                    idx,
                    timeout_seconds=timeout_seconds,
                )

            if outcome == "ok":
                return (
                    {
                        "indexer_id": idx_id,
                        "indexer_name": idx_name,
                        "protocol": protocol,
                        "outcome": "ok",
                        "latency_ms": latency_ms,
                        "http_status": http_status,
                        "reason": None,
                        "action_taken": "none",
                        "created_at": _utc_now_iso(),
                    },
                    False,
                )

            if dry_run:
                return (
                    {
                        "indexer_id": idx_id,
                        "indexer_name": idx_name,
                        "protocol": protocol,
                        "outcome": outcome,
                        "latency_ms": latency_ms,
                        "http_status": http_status,
                        "reason": reason,
                        "action_taken": "would_suspend",
                        "created_at": _utc_now_iso(),
                    },
                    False,
                )

            put_ok, put_status, put_err = await _set_indexer_enabled(
                http_client,
                base_url,
                cfg.prowlarr_api_key,
                idx,
                enabled=False,
                timeout_seconds=timeout_seconds,
            )
            if put_ok:
                return (
                    {
                        "indexer_id": idx_id,
                        "indexer_name": idx_name,
                        "protocol": protocol,
                        "outcome": outcome,
                        "latency_ms": latency_ms,
                        "http_status": http_status,
                        "reason": reason,
                        "action_taken": "suspended",
                        "created_at": _utc_now_iso(),
                    },
                    True,
                )
            return (
                {
                    "indexer_id": idx_id,
                    "indexer_name": idx_name,
                    "protocol": protocol,
                    "outcome": outcome,
                    "latency_ms": latency_ms,
                    "http_status": http_status or put_status,
                    "reason": f"{reason}; suspend PUT failed ({put_err})",
                    "action_taken": "none",
                    "created_at": _utc_now_iso(),
                },
                False,
            )

        results = await asyncio.gather(*(_evaluate_indexer(idx) for idx in indexers))

        raw_events = [ev for ev, _ in results]
        changed = any(mutated for _, mutated in results)

        tested_count = sum(
            1
            for ev in raw_events
            if ev["outcome"] not in {"skipped_protected", "skipped_disabled"}
        )
        healthy_count = sum(1 for ev in raw_events if ev["outcome"] == "ok")
        suspended_count = sum(1 for ev in raw_events if ev["action_taken"] == "suspended")
        would_suspend_count = sum(1 for ev in raw_events if ev["action_taken"] == "would_suspend")
        reenabled_count = sum(1 for ev in raw_events if ev["action_taken"] == "reenabled")
        skipped_count = sum(
            1
            for ev in raw_events
            if ev["outcome"] in {"skipped_protected", "skipped_disabled"}
        )

        synced_to_arrs = False
        sync_error: Optional[str] = None
        if changed and not dry_run:
            synced_to_arrs, sync_error = await _trigger_application_indexer_sync(
                http_client,
                base_url,
                cfg.prowlarr_api_key,
                timeout_seconds=timeout_seconds,
            )

        finished_at = _utc_now_iso()
        run_status = "dry_run" if dry_run else ("completed_with_warnings" if sync_error else "completed")
        persisted_events = _finalize_run_record(
            target_db,
            run_id,
            finished_at=finished_at,
            tested_count=tested_count,
            healthy_count=healthy_count,
            suspended_count=suspended_count,
            skipped_count=skipped_count,
            synced_to_arrs=synced_to_arrs,
            status=run_status,
            error_message=sync_error,
            events=raw_events,
        )

        summary = {
            "run_id": run_id,
            "configured": True,
            "status": run_status,
            "trigger_source": trigger_source,
            "dry_run": bool(dry_run),
            "started_at": started_at,
            "finished_at": finished_at,
            "tested_count": tested_count,
            "healthy_count": healthy_count,
            "suspended_count": suspended_count,
            "would_suspend_count": would_suspend_count,
            "reenabled_count": reenabled_count,
            "skipped_count": skipped_count,
            "synced_to_arrs": synced_to_arrs,
            "error_message": sync_error,
            "events": persisted_events,
        }
        await _emit_watchdog_event(summary)
        return summary
    finally:
        if owns_client and hasattr(http_client, "aclose"):
            await http_client.aclose()


async def reenable_prowlarr_indexer(
    indexer_id: int,
    *,
    test_first: bool = True,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    client: Any = None,
) -> dict[str, Any]:
    """
    Re-enable a suspended Prowlarr indexer:
    - Fetches the indexer from Prowlarr (`GET /api/v1/indexer/{id}`).
    - When `test_first=True`, tests it against `timeout_seconds` first and aborts if it still fails.
    - Sets `enable = True` via `PUT /api/v1/indexer/{id}`, triggers `ApplicationIndexerSync`,
      and records a `reenabled` event in SQLite.
    """
    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    if not is_prowlarr_configured(cfg):
        return {
            "ok": False,
            "status": "unconfigured",
            "indexer_id": int(indexer_id),
            "indexer_name": None,
            "protocol": None,
            "reenabled": False,
            "synced_to_arrs": False,
            "outcome": None,
            "latency_ms": None,
            "http_status": None,
            "reason": "Prowlarr URL and API key are not configured",
            "run_id": None,
        }

    try:
        base_url = _validate_prowlarr_base_url(cfg.prowlarr_url)
    except ValueError as exc:
        return {
            "ok": False,
            "status": "invalid_config",
            "indexer_id": int(indexer_id),
            "indexer_name": None,
            "protocol": None,
            "reenabled": False,
            "synced_to_arrs": False,
            "outcome": None,
            "latency_ms": None,
            "http_status": None,
            "reason": str(exc),
            "run_id": None,
        }

    timeout_seconds = max(3.0, min(60.0, float(cfg.prowlarr_watchdog_timeout_seconds)))
    owns_client = client is None
    if owns_client:
        if httpx is None:  # pragma: no cover
            raise RuntimeError("httpx is required for Prowlarr watchdog requests")
        http_client = httpx.AsyncClient(timeout=timeout_seconds)
    else:
        http_client = client

    try:
        try:
            get_resp = await _async_http_request(
                http_client,
                "GET",
                f"{base_url}/api/v1/indexer/{int(indexer_id)}",
                headers=_prowlarr_headers(cfg.prowlarr_api_key),
                timeout_seconds=max(5.0, min(timeout_seconds, 30.0)),
            )
            status_code = int(getattr(get_resp, "status_code", 0) or 0)
            if status_code == 404:
                return {
                    "ok": False,
                    "status": "not_found",
                    "indexer_id": int(indexer_id),
                    "indexer_name": None,
                    "protocol": None,
                    "reenabled": False,
                    "synced_to_arrs": False,
                    "outcome": None,
                    "latency_ms": None,
                    "http_status": 404,
                    "reason": f"Indexer {indexer_id} not found in Prowlarr",
                    "run_id": None,
                }
            if status_code != 200:
                return {
                    "ok": False,
                    "status": "error",
                    "indexer_id": int(indexer_id),
                    "indexer_name": None,
                    "protocol": None,
                    "reenabled": False,
                    "synced_to_arrs": False,
                    "outcome": "error",
                    "latency_ms": None,
                    "http_status": status_code,
                    "reason": _extract_http_error_reason(status_code, get_resp),
                    "run_id": None,
                }
            indexer = get_resp.json()
            if not isinstance(indexer, dict):
                raise RuntimeError("Unexpected indexer payload from Prowlarr")
        except Exception as exc:
            return {
                "ok": False,
                "status": "unreachable",
                "indexer_id": int(indexer_id),
                "indexer_name": None,
                "protocol": None,
                "reenabled": False,
                "synced_to_arrs": False,
                "outcome": "error",
                "latency_ms": None,
                "http_status": None,
                "reason": _truncate_reason(f"Failed to fetch indexer: {type(exc).__name__}: {exc}"),
                "run_id": None,
            }

        idx_id = int(indexer.get("id", indexer_id))
        idx_name = str(indexer.get("name") or f"Indexer #{idx_id}")
        protocol = str(indexer.get("protocol") or "unknown").strip().lower() or "unknown"

        started_at = _utc_now_iso()
        run_id = _create_run_record(
            target_db, trigger_source="manual_reenable", started_at=started_at
        )

        latency_ms: Optional[float] = None
        http_status: Optional[int] = None

        if test_first:
            outcome, latency_ms, http_status, reason = await _probe_indexer(
                http_client,
                base_url,
                cfg.prowlarr_api_key,
                indexer,
                timeout_seconds=timeout_seconds,
            )
            if outcome != "ok":
                finished_at = _utc_now_iso()
                _finalize_run_record(
                    target_db,
                    run_id,
                    finished_at=finished_at,
                    tested_count=1,
                    healthy_count=0,
                    suspended_count=0,
                    skipped_count=0,
                    synced_to_arrs=False,
                    status="aborted",
                    error_message=reason,
                    events=[
                        {
                            "indexer_id": idx_id,
                            "indexer_name": idx_name,
                            "protocol": protocol,
                            "outcome": outcome,
                            "latency_ms": latency_ms,
                            "http_status": http_status,
                            "reason": f"Re-enable aborted after pre-check failed: {reason}",
                            "action_taken": "none",
                            "created_at": finished_at,
                        }
                    ],
                )
                return {
                    "ok": False,
                    "status": "test_failed",
                    "indexer_id": idx_id,
                    "indexer_name": idx_name,
                    "protocol": protocol,
                    "reenabled": False,
                    "synced_to_arrs": False,
                    "outcome": outcome,
                    "latency_ms": latency_ms,
                    "http_status": http_status,
                    "reason": reason,
                    "run_id": run_id,
                }

        put_ok, put_status, put_err = await _set_indexer_enabled(
            http_client,
            base_url,
            cfg.prowlarr_api_key,
            indexer,
            enabled=True,
            timeout_seconds=timeout_seconds,
        )
        if not put_ok:
            finished_at = _utc_now_iso()
            _finalize_run_record(
                target_db,
                run_id,
                finished_at=finished_at,
                tested_count=1 if test_first else 0,
                healthy_count=1 if test_first else 0,
                suspended_count=0,
                skipped_count=0,
                synced_to_arrs=False,
                status="failed",
                error_message=put_err,
                events=[
                    {
                        "indexer_id": idx_id,
                        "indexer_name": idx_name,
                        "protocol": protocol,
                        "outcome": "error",
                        "latency_ms": latency_ms,
                        "http_status": put_status,
                        "reason": f"Failed to re-enable indexer: {put_err}",
                        "action_taken": "none",
                        "created_at": finished_at,
                    }
                ],
            )
            return {
                "ok": False,
                "status": "error",
                "indexer_id": idx_id,
                "indexer_name": idx_name,
                "protocol": protocol,
                "reenabled": False,
                "synced_to_arrs": False,
                "outcome": "error",
                "latency_ms": latency_ms,
                "http_status": put_status,
                "reason": put_err,
                "run_id": run_id,
            }

        synced, sync_err = await _trigger_application_indexer_sync(
            http_client,
            base_url,
            cfg.prowlarr_api_key,
            timeout_seconds=timeout_seconds,
        )
        finished_at = _utc_now_iso()
        reason_text = (
            "Re-enabled and synced to Sonarr/Radarr"
            if synced
            else f"Re-enabled, but ApplicationIndexerSync failed: {sync_err}"
        )
        persisted = _finalize_run_record(
            target_db,
            run_id,
            finished_at=finished_at,
            tested_count=1 if test_first else 0,
            healthy_count=1 if test_first else 0,
            suspended_count=0,
            skipped_count=0,
            synced_to_arrs=synced,
            status="completed" if synced else "completed_with_warnings",
            error_message=sync_err,
            events=[
                {
                    "indexer_id": idx_id,
                    "indexer_name": idx_name,
                    "protocol": protocol,
                    "outcome": "reenabled",
                    "latency_ms": latency_ms,
                    "http_status": http_status or put_status,
                    "reason": reason_text,
                    "action_taken": "reenabled",
                    "created_at": finished_at,
                }
            ],
        )

        result = {
            "ok": True,
            "status": "reenabled",
            "indexer_id": idx_id,
            "indexer_name": idx_name,
            "protocol": protocol,
            "reenabled": True,
            "synced_to_arrs": synced,
            "outcome": "reenabled",
            "latency_ms": latency_ms,
            "http_status": http_status or put_status,
            "reason": reason_text,
            "run_id": run_id,
            "events": persisted,
        }
        await _emit_watchdog_event(
            {
                "run_id": run_id,
                "configured": True,
                "status": "completed" if synced else "completed_with_warnings",
                "trigger_source": "manual_reenable",
                "dry_run": False,
                "started_at": started_at,
                "finished_at": finished_at,
                "tested_count": 1 if test_first else 0,
                "healthy_count": 1 if test_first else 0,
                "suspended_count": 0,
                "would_suspend_count": 0,
                "reenabled_count": 1,
                "skipped_count": 0,
                "synced_to_arrs": synced,
                "error_message": sync_err,
                "events": persisted,
            }
        )
        return result
    finally:
        if owns_client and hasattr(http_client, "aclose"):
            await http_client.aclose()


def get_watchdog_config_dict(settings: Optional[RuntimeSettings] = None) -> dict[str, Any]:
    cfg = settings or get_settings()
    return {
        "enabled": bool(cfg.prowlarr_watchdog_enabled),
        "interval_minutes": int(cfg.prowlarr_watchdog_interval_minutes),
        "timeout_seconds": float(cfg.prowlarr_watchdog_timeout_seconds),
        "protect_usenet": bool(cfg.prowlarr_watchdog_protect_usenet),
        "protected_names": list(cfg.prowlarr_watchdog_protected_names),
        "auto_reenable_probe": bool(cfg.prowlarr_watchdog_auto_reenable_probe),
    }


def get_prowlarr_watchdog_history(
    *,
    db_path: Optional[Path] = None,
    limit: int = 20,
    offset: int = 0,
    events_limit: int = 100,
    outcome: Optional[str] = None,
) -> dict[str, Any]:
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    safe_limit = max(1, min(int(limit), 100))
    safe_offset = max(0, int(offset))
    safe_events_limit = max(1, min(int(events_limit), 500))

    with db_session(target_db) as conn:
        total_runs = int(
            conn.execute("SELECT COUNT(*) FROM indexer_watchdog_runs").fetchone()[0]
        )
        run_rows = conn.execute(
            """
            SELECT *
            FROM indexer_watchdog_runs
            ORDER BY id DESC
            LIMIT ? OFFSET ?
            """,
            (safe_limit, safe_offset),
        ).fetchall()

        runs: list[dict[str, Any]] = []
        run_ids = [int(r["id"]) for r in run_rows]
        events_by_run: dict[int, list[dict[str, Any]]] = {rid: [] for rid in run_ids}
        if run_ids:
            placeholders = ",".join("?" for _ in run_ids)
            ev_rows = conn.execute(
                f"""
                SELECT *
                FROM indexer_watchdog_events
                WHERE run_id IN ({placeholders})
                ORDER BY id ASC
                """,
                tuple(run_ids),
            ).fetchall()
            for row in ev_rows:
                formatted = _format_event_row(row)
                events_by_run.setdefault(formatted["run_id"], []).append(formatted)

        for r in run_rows:
            run_dict = _format_run_row(r)
            run_dict["events"] = events_by_run.get(run_dict["id"], [])
            runs.append(run_dict)

        if outcome:
            total_events = int(
                conn.execute(
                    "SELECT COUNT(*) FROM indexer_watchdog_events WHERE outcome = ?",
                    (outcome,),
                ).fetchone()[0]
            )
            recent_event_rows = conn.execute(
                """
                SELECT *
                FROM indexer_watchdog_events
                WHERE outcome = ?
                ORDER BY id DESC
                LIMIT ?
                """,
                (outcome, safe_events_limit),
            ).fetchall()
        else:
            total_events = int(
                conn.execute("SELECT COUNT(*) FROM indexer_watchdog_events").fetchone()[0]
            )
            recent_event_rows = conn.execute(
                """
                SELECT *
                FROM indexer_watchdog_events
                ORDER BY id DESC
                LIMIT ?
                """,
                (safe_events_limit,),
            ).fetchall()

        recent_events = [_format_event_row(r) for r in recent_event_rows]

    return {
        "runs": runs,
        "total_runs": total_runs,
        "limit": safe_limit,
        "offset": safe_offset,
        "events": recent_events,
        "total_events": total_events,
    }


async def get_prowlarr_watchdog_status(
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    client: Any = None,
    scheduler: Optional["ProwlarrWatchdogScheduler"] = None,
) -> dict[str, Any]:
    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    sched = scheduler or get_prowlarr_watchdog_scheduler()
    sched_state = sched.get_state()

    with db_session(target_db) as conn:
        last_run_row = conn.execute(
            "SELECT * FROM indexer_watchdog_runs ORDER BY id DESC LIMIT 1"
        ).fetchone()
    last_run = _format_run_row(last_run_row) if last_run_row is not None else None

    safe_url = sanitize_url_for_display(cfg.prowlarr_url)
    config_dict = get_watchdog_config_dict(cfg)

    if not is_prowlarr_configured(cfg):
        return {
            "status": "unconfigured",
            "configured": False,
            "prowlarr_url": safe_url,
            "config": config_dict,
            "scheduler": sched_state,
            "last_run": last_run,
            "indexers": [],
            "error": None,
        }

    try:
        base_url = _validate_prowlarr_base_url(cfg.prowlarr_url)
    except ValueError as exc:
        return {
            "status": "invalid_config",
            "configured": True,
            "prowlarr_url": safe_url,
            "config": config_dict,
            "scheduler": sched_state,
            "last_run": last_run,
            "indexers": [],
            "error": str(exc),
        }

    latest_by_idx = _get_latest_indexer_events_map(target_db)
    suspended_ids = _get_watchdog_suspended_indexer_ids(target_db)

    owns_client = client is None
    if owns_client:
        if httpx is None:  # pragma: no cover
            raise RuntimeError("httpx is required for Prowlarr watchdog requests")
        http_client = httpx.AsyncClient(timeout=10.0)
    else:
        http_client = client

    try:
        resp = await _async_http_request(
            http_client,
            "GET",
            f"{base_url}/api/v1/indexer",
            headers=_prowlarr_headers(cfg.prowlarr_api_key),
            timeout_seconds=10.0,
        )
        status_code = int(getattr(resp, "status_code", 0) or 0)
        if status_code in {401, 403}:
            return {
                "status": "unauthorized",
                "configured": True,
                "prowlarr_url": safe_url,
                "config": config_dict,
                "scheduler": sched_state,
                "last_run": last_run,
                "indexers": [],
                "error": f"Prowlarr rejected API key (HTTP {status_code})",
            }
        if status_code != 200:
            return {
                "status": "unreachable",
                "configured": True,
                "prowlarr_url": safe_url,
                "config": config_dict,
                "scheduler": sched_state,
                "last_run": last_run,
                "indexers": [],
                "error": _extract_http_error_reason(status_code, resp),
            }

        raw_list = resp.json()
        indexers: list[dict[str, Any]] = []
        if isinstance(raw_list, list):
            for item in raw_list:
                if not isinstance(item, dict) or item.get("id") is None:
                    continue
                idx_id = int(item["id"])
                protected, prot_reason = is_indexer_protected(
                    item,
                    protect_usenet=cfg.prowlarr_watchdog_protect_usenet,
                    protected_names=cfg.prowlarr_watchdog_protected_names,
                )
                last_ev = latest_by_idx.get(idx_id)
                indexers.append(
                    {
                        "id": idx_id,
                        "name": str(item.get("name") or f"Indexer #{idx_id}"),
                        "protocol": str(item.get("protocol") or "unknown").lower(),
                        "enable": bool(item.get("enable")),
                        "protected": protected,
                        "protection_reason": prot_reason,
                        "watchdog_suspended": (not bool(item.get("enable"))) and (idx_id in suspended_ids),
                        "last_outcome": last_ev.get("outcome") if last_ev else None,
                        "last_latency_ms": (
                            float(last_ev["latency_ms"])
                            if last_ev and last_ev.get("latency_ms") is not None
                            else None
                        ),
                        "last_http_status": last_ev.get("http_status") if last_ev else None,
                        "last_action_taken": last_ev.get("action_taken") if last_ev else None,
                        "last_reason": last_ev.get("reason") if last_ev else None,
                        "last_checked_at": last_ev.get("created_at") if last_ev else None,
                    }
                )
        return {
            "status": "connected",
            "configured": True,
            "prowlarr_url": safe_url,
            "config": config_dict,
            "scheduler": sched_state,
            "last_run": last_run,
            "indexers": indexers,
            "error": None,
        }
    except Exception as exc:
        return {
            "status": "unreachable",
            "configured": True,
            "prowlarr_url": safe_url,
            "config": config_dict,
            "scheduler": sched_state,
            "last_run": last_run,
            "indexers": [],
            "error": _truncate_reason(f"Connection failed: {type(exc).__name__}"),
        }
    finally:
        if owns_client and hasattr(http_client, "aclose"):
            await http_client.aclose()


class ProwlarrWatchdogScheduler:
    """
    Cross-platform asyncio scheduler hooked into FastAPI lifespan.
    - Jittered startup delay (~60s by default) to avoid thundering-herd on container boot.
    - Serialized sweep execution via `asyncio.Lock` so manual and scheduled sweeps never overlap.
    - Degrades gracefully when Prowlarr is unconfigured or watchdog is disabled.
    """

    def __init__(self, *, startup_delay_seconds: float = DEFAULT_STARTUP_DELAY_SECONDS) -> None:
        self._startup_delay_seconds = max(0.0, float(startup_delay_seconds))
        self._sweep_lock: Optional[asyncio.Lock] = None
        self._wake_event: Optional[asyncio.Event] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._task: Optional[asyncio.Task[Any]] = None
        self._db_path: Optional[Path] = None
        self._next_run_at: Optional[str] = None
        self._running: bool = False

    def _ensure_primitives(self) -> tuple[asyncio.Lock, asyncio.Event, asyncio.Event]:
        if self._sweep_lock is None:
            self._sweep_lock = asyncio.Lock()
        if self._wake_event is None:
            self._wake_event = asyncio.Event()
        if self._stop_event is None:
            self._stop_event = asyncio.Event()
        return self._sweep_lock, self._wake_event, self._stop_event

    async def start(self, db_path: Optional[Path] = None) -> None:
        if self._task is not None and not self._task.done():
            return
        self._db_path = Path(db_path) if db_path is not None else get_db_path()
        self._sweep_lock = asyncio.Lock()
        self._wake_event = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="mm-prowlarr-watchdog")

    async def stop(self) -> None:
        self._running = False
        self._next_run_at = None
        if self._stop_event is not None:
            self._stop_event.set()
        if self._wake_event is not None:
            self._wake_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            finally:
                self._task = None

    def notify_config_changed(self) -> None:
        if self._wake_event is not None:
            self._wake_event.set()

    def get_state(self) -> dict[str, Any]:
        return {
            "running": bool(self._running and self._task is not None and not self._task.done()),
            "sweep_in_progress": bool(self._sweep_lock is not None and self._sweep_lock.locked()),
            "next_run_at": self._next_run_at,
        }

    async def trigger_sweep(
        self,
        *,
        trigger_source: str = "manual",
        dry_run: bool = False,
        auto_reenable_probe: Optional[bool] = None,
        db_path: Optional[Path] = None,
        settings: Optional[RuntimeSettings] = None,
        client: Any = None,
    ) -> dict[str, Any]:
        lock, _, _ = self._ensure_primitives()
        async with lock:
            return await run_prowlarr_watchdog_sweep(
                db_path=db_path or self._db_path or get_db_path(),
                settings=settings,
                trigger_source=trigger_source,
                dry_run=dry_run,
                auto_reenable_probe=auto_reenable_probe,
                client=client,
            )

    async def _sleep_or_wake(self, seconds: float) -> bool:
        """
        Sleep up to `seconds`. Returns True if woken early by config change or stop,
        False if the full sleep duration elapsed.
        """
        _, wake_event, stop_event = self._ensure_primitives()
        if stop_event.is_set():
            return True
        if seconds <= 0:
            return False
        wake_event.clear()
        wake_task = asyncio.create_task(wake_event.wait())
        stop_task = asyncio.create_task(stop_event.wait())
        try:
            done, pending = await asyncio.wait(
                {wake_task, stop_task},
                timeout=seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            return bool(done)
        except asyncio.CancelledError:
            for task in (wake_task, stop_task):
                if not task.done():
                    task.cancel()
            raise

    async def _loop(self) -> None:
        _, _, stop_event = self._ensure_primitives()
        first_cycle = True
        try:
            while not stop_event.is_set():
                cfg = get_settings()
                active = bool(cfg.prowlarr_watchdog_enabled and is_prowlarr_configured(cfg))
                if not active:
                    self._next_run_at = None
                    # Dormant poll while unconfigured or disabled; wakes immediately on PATCH /config
                    await self._sleep_or_wake(60.0)
                    continue

                if first_cycle:
                    jitter = random.uniform(0.85, 1.15) if self._startup_delay_seconds > 0 else 1.0
                    wait_seconds = self._startup_delay_seconds * jitter
                else:
                    wait_seconds = max(15, int(cfg.prowlarr_watchdog_interval_minutes)) * 60.0

                self._next_run_at = (_utc_now() + timedelta(seconds=wait_seconds)).isoformat()
                woken = await self._sleep_or_wake(wait_seconds)
                if stop_event.is_set():
                    break
                if woken:
                    # Config changed; re-evaluate enabled state & new interval
                    continue

                first_cycle = False
                cfg_now = get_settings()
                if not (cfg_now.prowlarr_watchdog_enabled and is_prowlarr_configured(cfg_now)):
                    self._next_run_at = None
                    continue

                try:
                    await self.trigger_sweep(
                        trigger_source="scheduled",
                        dry_run=False,
                        db_path=self._db_path or get_db_path(),
                        settings=cfg_now,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # pragma: no cover - defensive loop guard
                    logger.warning("Scheduled Prowlarr watchdog sweep failed: %s", exc)
        except asyncio.CancelledError:
            raise
        finally:
            self._running = False
            self._next_run_at = None


_watchdog_scheduler: Optional[ProwlarrWatchdogScheduler] = None


def get_prowlarr_watchdog_scheduler() -> ProwlarrWatchdogScheduler:
    global _watchdog_scheduler
    if _watchdog_scheduler is None:
        _watchdog_scheduler = ProwlarrWatchdogScheduler()
    return _watchdog_scheduler
