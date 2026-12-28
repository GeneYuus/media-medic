from __future__ import annotations

import asyncio
import inspect
import json
import logging
import shlex
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, Sequence
from urllib.parse import urlencode, urlparse

try:
    import httpx
except ImportError:  # pragma: no cover - stdlib-only environment fallback
    httpx = None  # type: ignore[assignment]

from .arr_client import record_webhook_source_health
from .config import RuntimeSettings, get_settings, sanitize_url_for_display
from .db import db_session, db_write_session, get_db_path, init_db
from .pipeline_tracer import infer_media_type_from_category, record_download_stage

logger = logging.getLogger("media_medic.download_bridge")

DEFAULT_HTTP_TIMEOUT_SECONDS = 10.0

QBIT_COMPLETED_STATES: frozenset[str] = frozenset(
    {
        "uploading",
        "stalledup",
        "pausedup",
        "stoppedup",
        "forcedup",
        "completed",
        "finished",
        "seeding",
    }
)
QBIT_FAILED_STATES: frozenset[str] = frozenset({"error", "missingfiles"})
QBIT_ACTIVE_STATES: frozenset[str] = frozenset(
    {
        "downloading",
        "metadl",
        "forceddl",
        "queueddl",
        "stalleddl",
        "checkingdl",
        "allocating",
        "moving",
        "checkingresumedata",
        "checkingup",
        "queuedup",
        "caching",
        "downloadingcloud",
        "waiting",
        "queued",
    }
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _validate_http_base_url(raw_url: str, service_name: str) -> str:
    cleaned = (raw_url or "").strip().rstrip("/")
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"{service_name} URL must be a valid http:// or https:// endpoint")
    return cleaned


def _redact_error_text(text: str, secrets: Sequence[str] = ()) -> str:
    cleaned = " ".join(str(text or "").split()).strip()
    for secret in secrets:
        s = (secret or "").strip()
        if s and len(s) >= 3:
            cleaned = cleaned.replace(s, "***")
    if len(cleaned) > 260:
        return cleaned[:257] + "..."
    return cleaned


def resolve_target_arrs(
    category: Optional[str],
    *,
    explicit_target: Optional[str] = None,
) -> tuple[str, ...]:
    """
    Map download client category to target *Arr app(s):
      - tv / sonarr / series / anime -> ("sonarr",)
      - movies / movie / radarr / film -> ("radarr",)
      - unknown / blank / both -> ("sonarr", "radarr")
    """
    if explicit_target:
        tgt = explicit_target.strip().lower()
        if tgt == "sonarr":
            return ("sonarr",)
        if tgt == "radarr":
            return ("radarr",)
        if tgt == "both":
            return ("sonarr", "radarr")

    cat = (category or "").strip().lower()
    if not cat or cat in {"*", "default", "all", "none", "uncategorized"}:
        return ("sonarr", "radarr")

    is_tv = any(tok in cat for tok in ("tv", "sonarr", "series", "show", "anime"))
    is_movie = any(tok in cat for tok in ("movie", "radarr", "film", "cinema"))
    is_music = any(tok in cat for tok in ("music", "lidarr", "audio", "flac", "mp3", "album", "lossless"))
    if is_tv and not is_movie:
        return ("sonarr",)
    if is_movie and not is_tv:
        return ("radarr",)
    if is_music and not is_tv and not is_movie:
        return ()
    return ("sonarr", "radarr")


def _extract_cookie_header(resp: Any) -> Optional[str]:
    """Extract Cookie header value from httpx.Response or lightweight mock response."""
    cookies_obj = getattr(resp, "cookies", None)
    if cookies_obj is not None:
        try:
            if hasattr(cookies_obj, "items"):
                pairs = [f"{k}={v}" for k, v in cookies_obj.items() if k and v is not None]
                if pairs:
                    return "; ".join(pairs)
        except Exception:
            pass

    headers = getattr(resp, "headers", None)
    if headers is None:
        return None
    raw_set_cookie: Optional[str] = None
    if hasattr(headers, "get_list"):
        sc_list = headers.get_list("set-cookie")
        if sc_list:
            parts = [item.split(";", 1)[0].strip() for item in sc_list if item and "=" in item]
            if parts:
                return "; ".join(parts)
    if hasattr(headers, "items"):
        for k, v in headers.items():
            if str(k).lower() == "set-cookie" and v:
                raw_set_cookie = str(v)
                break
    if raw_set_cookie:
        first_part = raw_set_cookie.split(";", 1)[0].strip()
        if "=" in first_part:
            return first_part
    return None


async def _async_http_call(
    client: Any,
    method: str,
    url: str,
    *,
    headers: Optional[dict[str, str]] = None,
    params: Optional[dict[str, Any]] = None,
    json_payload: Any = None,
    data_payload: Optional[dict[str, Any]] = None,
    timeout_seconds: float = DEFAULT_HTTP_TIMEOUT_SECONDS,
) -> Any:
    """
    Execute an async HTTP call through `httpx.AsyncClient` or a compatible mock transport,
    supporting query params, JSON payloads, and form-encoded payloads cleanly.
    """
    method_upper = method.upper()
    req_headers = dict(headers or {})
    final_url = url
    if params:
        encoded_qs = urlencode({k: str(v) for k, v in params.items() if v is not None})
        if encoded_qs:
            sep = "&" if "?" in final_url else "?"
            final_url = f"{final_url}{sep}{encoded_qs}"

    async def _invoke() -> Any:
        kwargs: dict[str, Any] = {"headers": req_headers}
        if json_payload is not None:
            kwargs["json"] = json_payload
        if data_payload is not None:
            kwargs["data"] = data_payload

        if hasattr(client, "request"):
            try:
                sig = inspect.signature(client.request)
                if "timeout" in sig.parameters or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                ):
                    kwargs["timeout"] = timeout_seconds
            except (TypeError, ValueError):
                kwargs["timeout"] = timeout_seconds
            res = client.request(method_upper, final_url, **kwargs)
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
            res = fn(final_url, **kwargs)

        if inspect.isawaitable(res):
            return await res
        return res

    return await asyncio.wait_for(_invoke(), timeout=timeout_seconds)


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _safe_int(value: Any, default: Optional[int] = None) -> Optional[int]:
    if value is None or value == "":
        return default
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


class SabnzbdConnector:
    """Async SABnzbd queue & history connector."""

    def __init__(self, *, timeout_seconds: float = DEFAULT_HTTP_TIMEOUT_SECONDS) -> None:
        self.timeout_seconds = float(timeout_seconds)

    @staticmethod
    def is_configured(settings: RuntimeSettings) -> bool:
        return bool((settings.sabnzbd_url or "").strip() and (settings.sabnzbd_api_key or "").strip())

    async def fetch_snapshot(
        self,
        settings: RuntimeSettings,
        *,
        client: Any = None,
        history_limit: int = 20,
    ) -> dict[str, Any]:
        display_url = sanitize_url_for_display(settings.sabnzbd_url)
        if not self.is_configured(settings):
            return {
                "client": "sabnzbd",
                "configured": False,
                "reachable": False,
                "status": "unconfigured",
                "url": display_url,
                "active_items": [],
                "completed_items": [],
                "failed_items": [],
                "error": None,
            }

        try:
            base_url = _validate_http_base_url(settings.sabnzbd_url, "SABnzbd")
        except ValueError as exc:
            return {
                "client": "sabnzbd",
                "configured": True,
                "reachable": False,
                "status": "unreachable",
                "url": display_url,
                "active_items": [],
                "completed_items": [],
                "failed_items": [],
                "error": str(exc),
            }

        owns_client = client is None
        if owns_client:
            if httpx is None:  # pragma: no cover
                return {
                    "client": "sabnzbd",
                    "configured": True,
                    "reachable": False,
                    "status": "unreachable",
                    "url": display_url,
                    "active_items": [],
                    "completed_items": [],
                    "failed_items": [],
                    "error": "httpx is not installed",
                }
            http_client = httpx.AsyncClient(timeout=self.timeout_seconds)
        else:
            http_client = client

        try:
            q_resp = await _async_http_call(
                http_client,
                "GET",
                f"{base_url}/api",
                params={
                    "mode": "queue",
                    "output": "json",
                    "apikey": settings.sabnzbd_api_key,
                },
                headers={"Accept": "application/json"},
                timeout_seconds=self.timeout_seconds,
            )
            q_code = int(getattr(q_resp, "status_code", 0) or 0)
            if q_code != 200:
                raise RuntimeError(f"SABnzbd queue returned HTTP {q_code}")
            q_data = q_resp.json()
            if isinstance(q_data, dict) and q_data.get("status") is False:
                raise RuntimeError(str(q_data.get("error") or "SABnzbd rejected queue request"))

            h_resp = await _async_http_call(
                http_client,
                "GET",
                f"{base_url}/api",
                params={
                    "mode": "history",
                    "limit": max(1, min(int(history_limit), 100)),
                    "output": "json",
                    "apikey": settings.sabnzbd_api_key,
                },
                headers={"Accept": "application/json"},
                timeout_seconds=self.timeout_seconds,
            )
            h_code = int(getattr(h_resp, "status_code", 0) or 0)
            if h_code != 200:
                raise RuntimeError(f"SABnzbd history returned HTTP {h_code}")
            h_data = h_resp.json()
            if isinstance(h_data, dict) and h_data.get("status") is False:
                raise RuntimeError(str(h_data.get("error") or "SABnzbd rejected history request"))

            queue_obj = q_data.get("queue") if isinstance(q_data, dict) else {}
            queue_slots = queue_obj.get("slots") if isinstance(queue_obj, dict) else []
            hist_obj = h_data.get("history") if isinstance(h_data, dict) else {}
            hist_slots = hist_obj.get("slots") if isinstance(hist_obj, dict) else []

            active_items: list[dict[str, Any]] = []
            for slot in queue_slots or []:
                if not isinstance(slot, dict):
                    continue
                nzo_id = str(slot.get("nzo_id") or "").strip()
                if not nzo_id:
                    continue
                title = str(slot.get("filename") or slot.get("name") or nzo_id).strip()
                category = str(slot.get("cat") or slot.get("category") or "").strip()
                raw_state = str(slot.get("status") or "Downloading").strip()
                pct = max(0.0, min(100.0, _safe_float(slot.get("percentage"), 0.0)))
                size_mb = _safe_float(slot.get("mb"), 0.0)
                active_items.append(
                    {
                        "client_type": "sabnzbd",
                        "external_id": nzo_id,
                        "title": title,
                        "category": category,
                        "media_type": infer_media_type_from_category(category),
                        "state": raw_state.lower(),
                        "raw_state": raw_state,
                        "progress_pct": round(pct, 2),
                        "size_bytes": int(size_mb * 1024 * 1024) if size_mb > 0 else None,
                        "eta": str(slot.get("timeleft") or "") or None,
                        "is_completed": False,
                        "is_failed": False,
                    }
                )

            completed_items: list[dict[str, Any]] = []
            failed_items: list[dict[str, Any]] = []
            for slot in hist_slots or []:
                if not isinstance(slot, dict):
                    continue
                nzo_id = str(slot.get("nzo_id") or "").strip()
                if not nzo_id:
                    continue
                title = str(slot.get("name") or slot.get("nzb_name") or nzo_id).strip()
                category = str(slot.get("category") or slot.get("cat") or "").strip()
                raw_status = str(slot.get("status") or "").strip()
                status_lower = raw_status.lower()
                size_bytes = _safe_int(slot.get("bytes"))
                entry = {
                    "client_type": "sabnzbd",
                    "external_id": nzo_id,
                    "title": title,
                    "category": category,
                    "media_type": infer_media_type_from_category(category),
                    "state": status_lower or "unknown",
                    "raw_state": raw_status,
                    "progress_pct": 100.0 if status_lower == "completed" else 0.0,
                    "size_bytes": size_bytes,
                    "eta": None,
                    "is_completed": status_lower == "completed",
                    "is_failed": status_lower == "failed",
                    "error_message": str(slot.get("fail_message") or "") or None,
                }
                if status_lower == "completed":
                    completed_items.append(entry)
                elif status_lower == "failed":
                    failed_items.append(entry)
                elif status_lower in {"extracting", "verifying", "repairing", "moving", "running", "fetching"}:
                    entry["progress_pct"] = 99.0
                    active_items.append(entry)

            return {
                "client": "sabnzbd",
                "configured": True,
                "reachable": True,
                "status": "connected",
                "url": display_url,
                "speed": str(queue_obj.get("speed") or "") if isinstance(queue_obj, dict) else "",
                "paused": bool(queue_obj.get("paused")) if isinstance(queue_obj, dict) else False,
                "active_items": active_items,
                "completed_items": completed_items,
                "failed_items": failed_items,
                "error": None,
            }
        except Exception as exc:
            return {
                "client": "sabnzbd",
                "configured": True,
                "reachable": False,
                "status": "unreachable",
                "url": display_url,
                "active_items": [],
                "completed_items": [],
                "failed_items": [],
                "error": _redact_error_text(str(exc), (settings.sabnzbd_api_key,)),
            }
        finally:
            if owns_client and hasattr(http_client, "aclose"):
                await http_client.aclose()


class QbitConnector:
    """
    Async RDT-Client / qBittorrent WebUI v2 connector.
    Handles cookie session login (`/api/v2/auth/login`), automatic re-login on HTTP 403,
    unauthenticated RDT-Client instances, and Premiumize/cloud-caching state normalization.
    """

    def __init__(self, *, timeout_seconds: float = DEFAULT_HTTP_TIMEOUT_SECONDS) -> None:
        self.timeout_seconds = float(timeout_seconds)
        self._cookie_header: Optional[str] = None
        self._authenticated_base_url: Optional[str] = None

    @staticmethod
    def is_configured(settings: RuntimeSettings) -> bool:
        return bool((settings.qbit_url or "").strip())

    def reset_session(self) -> None:
        self._cookie_header = None
        self._authenticated_base_url = None

    async def _login(
        self,
        http_client: Any,
        base_url: str,
        settings: RuntimeSettings,
    ) -> tuple[bool, Optional[str]]:
        resp = await _async_http_call(
            http_client,
            "POST",
            f"{base_url}/api/v2/auth/login",
            data_payload={
                "username": settings.qbit_username or "",
                "password": settings.qbit_password or "",
            },
            headers={"Accept": "text/plain, application/json"},
            timeout_seconds=self.timeout_seconds,
        )
        code = int(getattr(resp, "status_code", 0) or 0)
        body_text = str(getattr(resp, "text", "") or "").strip()
        if code != 200 or body_text.lower().startswith("fails"):
            return False, f"qBittorrent/RDT-Client login failed (HTTP {code})"
        cookie = _extract_cookie_header(resp)
        if cookie:
            self._cookie_header = cookie
        self._authenticated_base_url = base_url
        return True, None

    async def fetch_snapshot(
        self,
        settings: RuntimeSettings,
        *,
        client: Any = None,
    ) -> dict[str, Any]:
        display_url = sanitize_url_for_display(settings.qbit_url)
        client_label = (
            "rdtclient"
            if settings.qbit_flavor == "rdtclient"
            else ("qbittorrent" if settings.qbit_flavor == "qbittorrent" else "qbit")
        )
        if not self.is_configured(settings):
            return {
                "client": client_label,
                "configured": False,
                "reachable": False,
                "status": "unconfigured",
                "url": display_url,
                "flavor": settings.qbit_flavor,
                "active_items": [],
                "completed_items": [],
                "failed_items": [],
                "error": None,
            }

        try:
            base_url = _validate_http_base_url(settings.qbit_url, "qBittorrent / RDT-Client")
        except ValueError as exc:
            return {
                "client": client_label,
                "configured": True,
                "reachable": False,
                "status": "unreachable",
                "url": display_url,
                "flavor": settings.qbit_flavor,
                "active_items": [],
                "completed_items": [],
                "failed_items": [],
                "error": str(exc),
            }

        if self._authenticated_base_url and self._authenticated_base_url != base_url:
            self.reset_session()

        owns_client = client is None
        if owns_client:
            if httpx is None:  # pragma: no cover
                return {
                    "client": client_label,
                    "configured": True,
                    "reachable": False,
                    "status": "unreachable",
                    "url": display_url,
                    "flavor": settings.qbit_flavor,
                    "active_items": [],
                    "completed_items": [],
                    "failed_items": [],
                    "error": "httpx is not installed",
                }
            http_client = httpx.AsyncClient(timeout=self.timeout_seconds)
        else:
            http_client = client

        try:
            has_creds = bool((settings.qbit_username or "").strip() or (settings.qbit_password or "").strip())
            if has_creds and self._authenticated_base_url != base_url:
                ok, err = await self._login(http_client, base_url, settings)
                if not ok:
                    raise RuntimeError(err or "Authentication failed")

            def _info_headers() -> dict[str, str]:
                hdrs = {"Accept": "application/json"}
                if self._cookie_header:
                    hdrs["Cookie"] = self._cookie_header
                return hdrs

            resp = await _async_http_call(
                http_client,
                "GET",
                f"{base_url}/api/v2/torrents/info",
                headers=_info_headers(),
                timeout_seconds=self.timeout_seconds,
            )
            code = int(getattr(resp, "status_code", 0) or 0)

            # Automatic 403 session recovery (expired cookie or required auth)
            if code == 403:
                self.reset_session()
                ok, err = await self._login(http_client, base_url, settings)
                if not ok:
                    raise RuntimeError(err or "Re-authentication failed after HTTP 403")
                resp = await _async_http_call(
                    http_client,
                    "GET",
                    f"{base_url}/api/v2/torrents/info",
                    headers=_info_headers(),
                    timeout_seconds=self.timeout_seconds,
                )
                code = int(getattr(resp, "status_code", 0) or 0)

            if code != 200:
                raise RuntimeError(f"Torrents info returned HTTP {code}")

            raw_torrents = resp.json()
            if not isinstance(raw_torrents, list):
                raise RuntimeError("Unexpected payload from /api/v2/torrents/info")

            active_items: list[dict[str, Any]] = []
            completed_items: list[dict[str, Any]] = []
            failed_items: list[dict[str, Any]] = []

            for tor in raw_torrents:
                if not isinstance(tor, dict):
                    continue
                tor_hash = str(tor.get("hash") or tor.get("infohash_v1") or "").strip().lower()
                if not tor_hash:
                    continue
                title = str(tor.get("name") or tor_hash).strip()
                category = str(tor.get("category") or tor.get("tags") or "").strip()
                raw_state = str(tor.get("state") or "unknown").strip()
                state_lower = raw_state.lower()

                raw_prog = _safe_float(tor.get("progress"), 0.0)
                if raw_prog <= 1.0:
                    progress_pct = round(max(0.0, min(100.0, raw_prog * 100.0)), 2)
                else:
                    progress_pct = round(max(0.0, min(100.0, raw_prog)), 2)

                is_failed = state_lower in QBIT_FAILED_STATES
                is_completed = (not is_failed) and (
                    state_lower in QBIT_COMPLETED_STATES or progress_pct >= 100.0
                )

                size_bytes = _safe_int(tor.get("size") or tor.get("total_size"))
                eta_raw = _safe_int(tor.get("eta"))
                eta_str: Optional[str] = None
                if eta_raw is not None and 0 <= eta_raw < 8_640_000:
                    eta_str = f"{eta_raw}s"

                item = {
                    "client_type": "rdtclient" if settings.qbit_flavor == "rdtclient" else "qbit",
                    "external_id": tor_hash,
                    "title": title,
                    "category": category,
                    "media_type": infer_media_type_from_category(category),
                    "state": state_lower,
                    "raw_state": raw_state,
                    "progress_pct": 100.0 if is_completed else progress_pct,
                    "size_bytes": size_bytes,
                    "eta": eta_str,
                    "is_completed": is_completed,
                    "is_failed": is_failed,
                    "error_message": f"Torrent state: {raw_state}" if is_failed else None,
                }
                if is_failed:
                    failed_items.append(item)
                elif is_completed:
                    completed_items.append(item)
                else:
                    # Active download, metadata fetch, or Premiumize cloud-caching state
                    active_items.append(item)

            return {
                "client": client_label,
                "configured": True,
                "reachable": True,
                "status": "connected",
                "url": display_url,
                "flavor": settings.qbit_flavor,
                "active_items": active_items,
                "completed_items": completed_items,
                "failed_items": failed_items,
                "error": None,
            }
        except Exception as exc:
            return {
                "client": client_label,
                "configured": True,
                "reachable": False,
                "status": "unreachable",
                "url": display_url,
                "flavor": settings.qbit_flavor,
                "active_items": [],
                "completed_items": [],
                "failed_items": [],
                "error": _redact_error_text(
                    str(exc),
                    (settings.qbit_password, settings.qbit_username),
                ),
            }
        finally:
            if owns_client and hasattr(http_client, "aclose"):
                await http_client.aclose()


def _upsert_seen_item(
    db_path: Path,
    *,
    client_type: str,
    external_id: str,
    title: str,
    category: str,
    state: str,
    download_path: Optional[str] = None,
    size_bytes: Optional[int] = None,
    trace_id: Optional[int] = None,
) -> dict[str, Any]:
    now_iso = _utc_now_iso()
    clean_path = str(download_path or "").strip() or None
    clean_size = int(size_bytes) if size_bytes is not None else None
    clean_trace_id = int(trace_id) if trace_id is not None else None
    with db_write_session(db_path) as conn:
        existing = conn.execute(
            """
            SELECT * FROM download_bridge_seen
            WHERE client_type = ? AND external_id = ?
            LIMIT 1
            """,
            (client_type, external_id),
        ).fetchone()
        if existing is None:
            conn.execute(
                """
                INSERT INTO download_bridge_seen (
                    client_type, external_id, title, category, state,
                    download_path, size_bytes, trace_id,
                    arr_refresh_sent_at, first_seen_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
                """,
                (
                    client_type,
                    external_id,
                    title,
                    category,
                    state,
                    clean_path,
                    clean_size,
                    clean_trace_id,
                    now_iso,
                    now_iso,
                ),
            )
            return {
                "client_type": client_type,
                "external_id": external_id,
                "title": title,
                "category": category,
                "state": state,
                "download_path": clean_path,
                "size_bytes": clean_size,
                "trace_id": clean_trace_id,
                "arr_refresh_sent_at": None,
                "first_seen_at": now_iso,
                "updated_at": now_iso,
            }

        conn.execute(
            """
            UPDATE download_bridge_seen
               SET title = COALESCE(NULLIF(?, ''), title),
                   category = COALESCE(NULLIF(?, ''), category),
                   state = ?,
                   download_path = COALESCE(?, download_path),
                   size_bytes = COALESCE(?, size_bytes),
                   trace_id = COALESCE(?, trace_id),
                   updated_at = ?
             WHERE client_type = ? AND external_id = ?
            """,
            (
                title,
                category,
                state,
                clean_path,
                clean_size,
                clean_trace_id,
                now_iso,
                client_type,
                external_id,
            ),
        )
        ex_dict = dict(existing)
        return {
            "client_type": client_type,
            "external_id": external_id,
            "title": title or ex_dict.get("title"),
            "category": category or ex_dict.get("category"),
            "state": state,
            "download_path": clean_path or ex_dict.get("download_path"),
            "size_bytes": clean_size if clean_size is not None else ex_dict.get("size_bytes"),
            "trace_id": clean_trace_id if clean_trace_id is not None else ex_dict.get("trace_id"),
            "arr_refresh_sent_at": ex_dict.get("arr_refresh_sent_at"),
            "first_seen_at": ex_dict.get("first_seen_at"),
            "updated_at": now_iso,
        }


def _mark_seen_dispatched(
    db_path: Path,
    items: Sequence[tuple[str, str]],
    *,
    sent_at: Optional[str] = None,
) -> None:
    if not items:
        return
    ts = sent_at or _utc_now_iso()
    with db_write_session(db_path) as conn:
        for client_type, external_id in items:
            conn.execute(
                """
                UPDATE download_bridge_seen
                   SET arr_refresh_sent_at = COALESCE(arr_refresh_sent_at, ?),
                       state = 'completed',
                       updated_at = ?
                 WHERE client_type = ? AND external_id = ?
                """,
                (ts, ts, client_type, external_id),
            )


async def _dispatch_arr_refresh_command(
    arr_service: str,
    settings: RuntimeSettings,
    *,
    http_client: Any = None,
    timeout_seconds: float = DEFAULT_HTTP_TIMEOUT_SECONDS,
    max_retries: int = 3,
    retry_base_delay: float = 0.5,
) -> dict[str, Any]:
    """
    POST `/api/v3/command` with `{"name": "RefreshMonitoredDownloads"}` to Sonarr or Radarr.
    Applies short exponential backoff on HTTP 5xx, 429, or transient transport errors.
    """
    svc = arr_service.strip().lower()
    if svc == "sonarr":
        raw_url = settings.sonarr_url
        api_key = settings.sonarr_api_key
    elif svc == "radarr":
        raw_url = settings.radarr_url
        api_key = settings.radarr_api_key
    else:
        return {"ok": False, "skipped": True, "service": svc, "reason": "Unknown *Arr target", "attempts": 0}

    if not raw_url or not api_key:
        return {
            "ok": False,
            "skipped": True,
            "service": svc,
            "reason": f"{svc.capitalize()} is not configured",
            "attempts": 0,
        }

    try:
        base_url = _validate_http_base_url(raw_url, svc.capitalize())
    except ValueError as exc:
        return {"ok": False, "skipped": False, "service": svc, "error": str(exc), "attempts": 0}

    owns_client = http_client is None
    if owns_client:
        if httpx is None:  # pragma: no cover
            return {
                "ok": False,
                "skipped": False,
                "service": svc,
                "error": "httpx is not installed",
                "attempts": 0,
            }
        client = httpx.AsyncClient(timeout=timeout_seconds)
    else:
        client = http_client

    attempts_limit = max(1, int(max_retries))
    base_delay = max(0.0, float(retry_base_delay))
    last_result: dict[str, Any] = {
        "ok": False,
        "skipped": False,
        "service": svc,
        "command": "RefreshMonitoredDownloads",
        "attempts": 0,
        "error": f"{svc.capitalize()} refresh failed",
    }

    try:
        for attempt in range(1, attempts_limit + 1):
            try:
                resp = await _async_http_call(
                    client,
                    "POST",
                    f"{base_url}/api/v3/command",
                    headers={
                        "X-Api-Key": api_key,
                        "Accept": "application/json",
                        "Content-Type": "application/json",
                    },
                    json_payload={"name": "RefreshMonitoredDownloads"},
                    timeout_seconds=timeout_seconds,
                )
                code = int(getattr(resp, "status_code", 0) or 0)
                if 200 <= code < 300:
                    command_id = None
                    try:
                        body = resp.json()
                        if isinstance(body, dict):
                            command_id = body.get("id")
                    except Exception:
                        pass
                    return {
                        "ok": True,
                        "skipped": False,
                        "service": svc,
                        "command": "RefreshMonitoredDownloads",
                        "status_code": code,
                        "command_id": command_id,
                        "attempts": attempt,
                    }
                last_result = {
                    "ok": False,
                    "skipped": False,
                    "service": svc,
                    "command": "RefreshMonitoredDownloads",
                    "status_code": code,
                    "attempts": attempt,
                    "error": f"{svc.capitalize()} returned HTTP {code}",
                }
                # Fail fast on non-retryable 4xx client errors (except 429 Too Many Requests)
                if 400 <= code < 500 and code != 429:
                    return last_result
            except Exception as exc:
                last_result = {
                    "ok": False,
                    "skipped": False,
                    "service": svc,
                    "command": "RefreshMonitoredDownloads",
                    "attempts": attempt,
                    "error": _redact_error_text(str(exc), (api_key,)),
                }

            if attempt < attempts_limit and base_delay > 0.0:
                await asyncio.sleep(base_delay * (2 ** (attempt - 1)))

        return last_result
    finally:
        if owns_client and hasattr(client, "aclose"):
            await client.aclose()


def generate_portable_hook_script(
    client: str,
    *,
    settings: Optional[RuntimeSettings] = None,
) -> dict[str, Any]:
    """
    Generate ready-to-use, strictly secret-free, `/hooks:ro`-safe completion hook scripts for
    SABnzbd (stdlib-only Python) or RDT-Client (POSIX shell with curl/wget fallback).
    - Never embeds Sonarr/Radarr API keys or raw webhook secrets.
    - Never writes temp files, logs, or `__pycache__` into `/hooks`.
    - Reads optional `MM_WEBHOOK_SECRET` from container environment at runtime.
    - Emits concise one-line status output and always exits `0` on transient network errors.
    """
    cfg = settings or get_settings()
    client_key = (client or "").strip().lower()
    if client_key not in {"sabnzbd", "rdtclient"}:
        raise ValueError("Unsupported hook script client. Choose 'sabnzbd' or 'rdtclient'.")

    raw_public = sanitize_url_for_display(cfg.public_media_medic_url) or "http://media-medic:3090"
    try:
        public_base = _validate_http_base_url(raw_public, "Media Medic public URL")
    except ValueError:
        public_base = "http://media-medic:3090"
    if any(ch in public_base for ch in ('"', "'", "`", "$", "\n", "\r", ";", "|", "&", "{", "}", " ")):
        public_base = "http://media-medic:3090"
    hooks_url = f"{public_base}/api/hooks/download-complete"
    legacy_url = f"{public_base}/api/pipeline/download-complete"

    secret_configured = bool(cfg.effective_webhook_secret)

    if client_key == "sabnzbd":
        py_hooks_literal = json.dumps(hooks_url)
        py_legacy_literal = json.dumps(legacy_url)
        script = "\n".join(
            [
                "#!/usr/bin/env python3",
                '"""',
                "Media Medic — Read-Only Safe SABnzbd Completion Hook (Pass 15)",
                "Zero third-party deps, zero /hooks writes, zero embedded API keys.",
                "Optional auth: set MM_WEBHOOK_SECRET in SABnzbd's container environment.",
                '"""',
                "import sys",
                "",
                "# Strictly prevent __pycache__ creation when mounted on /hooks:ro",
                "sys.dont_write_bytecode = True",
                "",
                "import json",
                "import os",
                "import time",
                "import urllib.error",
                "import urllib.request",
                "",
                f'MM_ENDPOINT = os.environ.get("MM_DOWNLOAD_COMPLETE_URL", {py_hooks_literal}).strip()',
                f'MM_FALLBACK_ENDPOINT = {py_legacy_literal}',
                'MM_WEBHOOK_SECRET = os.environ.get("MM_WEBHOOK_SECRET", "").strip()',
                "",
                "",
                "def _parse_int(raw: str):",
                "    try:",
                "        val = int(float(str(raw).strip()))",
                "        return val if val >= 0 else None",
                "    except Exception:",
                "        return None",
                "",
                "",
                "def _compute_size_bytes(path_str: str):",
                '    env_bytes = _parse_int(os.environ.get("SAB_BYTES", ""))',
                "    if env_bytes is not None:",
                "        return env_bytes",
                "    if not path_str:",
                "        return None",
                "    try:",
                "        if os.path.isfile(path_str):",
                "            return os.path.getsize(path_str)",
                "        if os.path.isdir(path_str):",
                "            total = 0",
                "            for root, _dirs, files in os.walk(path_str):",
                "                for fname in files:",
                "                    try:",
                "                        total += os.path.getsize(os.path.join(root, fname))",
                "                    except OSError:",
                "                        pass",
                "            return total",
                "    except OSError:",
                "        return None",
                "    return None",
                "",
                "",
                "def _post_json(url: str, body: bytes, headers: dict):",
                '    req = urllib.request.Request(url, data=body, headers=headers, method="POST")',
                "    with urllib.request.urlopen(req, timeout=10) as resp:",
                "        code = int(getattr(resp, 'status', 200) or 200)",
                '        raw = resp.read().decode("utf-8", errors="replace")',
                "        return code, raw",
                "",
                "",
                "def main() -> int:",
                '    raw_status = (os.environ.get("SAB_STATUS") or (sys.argv[7] if len(sys.argv) > 7 else "0")).strip().lower()',
                '    status = "completed" if raw_status in {"", "0", "completed", "ok", "success"} else "failed"',
                "",
                '    path_str = (os.environ.get("SAB_COMPLETE_DIR") or (sys.argv[1] if len(sys.argv) > 1 else "")).strip()',
                '    nzo_id = (os.environ.get("SAB_NZO_ID") or (sys.argv[2] if len(sys.argv) > 2 else "")).strip()',
                '    title = (os.environ.get("SAB_FINAL_NAME") or (sys.argv[3] if len(sys.argv) > 3 else "")).strip()',
                '    category = (os.environ.get("SAB_CAT") or (sys.argv[5] if len(sys.argv) > 5 else "")).strip()',
                "    size_bytes = _compute_size_bytes(path_str)",
                "",
                "    payload_obj = {",
                '        "client": "sabnzbd",',
                '        "category": category,',
                '        "title": title or nzo_id,',
                '        "download_id": nzo_id or title,',
                '        "external_id": nzo_id or title,',
                '        "path": path_str or None,',
                '        "status": status,',
                '        "size_bytes": size_bytes,',
                "    }",
                '    payload = json.dumps(payload_obj, separators=(",", ":")).encode("utf-8")',
                "",
                "    headers = {",
                '        "Content-Type": "application/json",',
                '        "Accept": "application/json",',
                "    }",
                "    if MM_WEBHOOK_SECRET:",
                '        headers["X-Media-Medic-Secret"] = MM_WEBHOOK_SECRET',
                "",
                "    endpoints = [MM_ENDPOINT]",
                "    if MM_FALLBACK_ENDPOINT and MM_FALLBACK_ENDPOINT != MM_ENDPOINT:",
                "        endpoints.append(MM_FALLBACK_ENDPOINT)",
                "",
                "    last_err = ''",
                "    for endpoint in endpoints:",
                "        for attempt in range(1, 3):",
                "            try:",
                "                code, raw = _post_json(endpoint, payload, headers)",
                "                trace_id = ''",
                "                try:",
                "                    parsed = json.loads(raw) if raw.strip() else {}",
                "                    if isinstance(parsed, dict) and parsed.get('trace_id') is not None:",
                "                        trace_id = f\" trace_id={parsed['trace_id']}\"",
                "                except Exception:",
                "                    pass",
                '                print(f"media-medic hook=sabnzbd outcome=ok http={code} status={status}{trace_id}")',
                "                return 0",
                "            except urllib.error.HTTPError as exc:",
                "                last_err = f'HTTP {exc.code}'",
                "                if exc.code == 404:",
                "                    break",
                "                if 400 <= exc.code < 500 and exc.code != 429:",
                '                    print(f"media-medic hook=sabnzbd outcome=rejected http={exc.code} status={status}")',
                "                    return 0",
                "            except Exception as exc:",
                "                last_err = str(exc).replace('\\n', ' ')[:160]",
                "            if attempt < 2:",
                "                time.sleep(0.5)",
                "",
                '    print(f"media-medic hook=sabnzbd outcome=transient_error error={last_err} exit=0")',
                "    return 0",
                "",
                "",
                'if __name__ == "__main__":',
                "    raise SystemExit(main())",
                "",
            ]
        )
        return {
            "client": "sabnzbd",
            "filename": "mm_sabnzbd_complete.py",
            "language": "python",
            "content_type": "text/x-python",
            "target_url": legacy_url,
            "canonical_url": hooks_url,
            "endpoint": hooks_url,
            "read_only_safe": True,
            "secret_env_var": "MM_WEBHOOK_SECRET",
            "secret_header": "X-Media-Medic-Secret",
            "secret_configured": secret_configured,
            "contains_secrets": False,
            "install_instructions": (
                "Save into your read-only /hooks directory, chmod +x mm_sabnzbd_complete.py, "
                "assign it as the Post-Processing Script for your TV/Movies categories, and "
                "set MM_WEBHOOK_SECRET in SABnzbd's container environment when webhook authentication is enabled."
            ),
            "script": script,
        }

    # RDT-Client / qBittorrent POSIX shell script (strictly /hooks:ro safe, zero temp files)
    sh_hooks_endpoint = shlex.quote(hooks_url)
    sh_legacy_endpoint = shlex.quote(legacy_url)
    script = "\n".join(
        [
            "#!/bin/sh",
            "# Media Medic — Read-Only Safe RDT-Client / qBittorrent Completion Hook (Pass 15)",
            "# Zero temp files, zero /hooks writes, POSIX sh + curl/wget only.",
            "# Optional auth: set MM_WEBHOOK_SECRET in RDT-Client's container environment.",
            '# Usage in RDT-Client external command: /hooks/mm_rdtclient_complete.sh "%N" "%L" "%I" "%F" "%Z"',
            "set -eu",
            "",
            f"DEFAULT_MM_ENDPOINT={sh_hooks_endpoint}",
            f"FALLBACK_MM_ENDPOINT={sh_legacy_endpoint}",
            'MM_ENDPOINT="${MM_DOWNLOAD_COMPLETE_URL:-$DEFAULT_MM_ENDPOINT}"',
            'TITLE="${1:-}"',
            'CATEGORY="${2:-}"',
            'DOWNLOAD_ID="${3:-$TITLE}"',
            'DL_PATH="${4:-}"',
            'RAW_SIZE="${5:-}"',
            'RAW_STATUS="${6:-completed}"',
            "",
            'case "$RAW_STATUS" in',
            '  failed|error|Failed|Error) STATUS="failed" ;;',
            '  *) STATUS="completed" ;;',
            "esac",
            "",
            "json_escape() {",
            "  printf '%s' \"$1\" | sed 's/\\\\/\\\\\\\\/g; s/\"/\\\\\"/g' | tr '\\r\\n' '  '",
            "}",
            "",
            'ESC_TITLE="$(json_escape "$TITLE")"',
            'ESC_CATEGORY="$(json_escape "$CATEGORY")"',
            'ESC_ID="$(json_escape "$DOWNLOAD_ID")"',
            'ESC_PATH="$(json_escape "$DL_PATH")"',
            "",
            'SIZE_FIELD="null"',
            'case "$RAW_SIZE" in',
            '  ""|*[!0-9]*) SIZE_FIELD="null" ;;',
            '  *) SIZE_FIELD="$RAW_SIZE" ;;',
            "esac",
            "",
            'PAYLOAD=$(printf \'{"client":"rdtclient","category":"%s","title":"%s","download_id":"%s","external_id":"%s","path":"%s","status":"%s","size_bytes":%s}\' "$ESC_CATEGORY" "$ESC_TITLE" "$ESC_ID" "$ESC_ID" "$ESC_PATH" "$STATUS" "$SIZE_FIELD")',
            "",
            "send_once() {",
            '  TARGET="$1"',
            "  if command -v curl >/dev/null 2>&1; then",
            '    if [ -n "${MM_WEBHOOK_SECRET:-}" ]; then',
            '      curl -fsS -m 10 -X POST "$TARGET" \\',
            '        -H "Content-Type: application/json" \\',
            '        -H "Accept: application/json" \\',
            '        -H "X-Media-Medic-Secret: ${MM_WEBHOOK_SECRET}" \\',
            '        -d "$PAYLOAD" >/dev/null 2>&1',
            "    else",
            '      curl -fsS -m 10 -X POST "$TARGET" \\',
            '        -H "Content-Type: application/json" \\',
            '        -H "Accept: application/json" \\',
            '        -d "$PAYLOAD" >/dev/null 2>&1',
            "    fi",
            "    return $?",
            "  elif command -v wget >/dev/null 2>&1; then",
            '    if [ -n "${MM_WEBHOOK_SECRET:-}" ]; then',
            '      wget -qO- -T 10 --header="Content-Type: application/json" \\',
            '        --header="Accept: application/json" \\',
            '        --header="X-Media-Medic-Secret: ${MM_WEBHOOK_SECRET}" \\',
            '        --post-data="$PAYLOAD" "$TARGET" >/dev/null 2>&1',
            "    else",
            '      wget -qO- -T 10 --header="Content-Type: application/json" \\',
            '        --header="Accept: application/json" \\',
            '        --post-data="$PAYLOAD" "$TARGET" >/dev/null 2>&1',
            "    fi",
            "    return $?",
            "  else",
            "    return 127",
            "  fi",
            "}",
            "",
            'for ENDPOINT in "$MM_ENDPOINT" "$FALLBACK_MM_ENDPOINT"; do',
            '  for ATTEMPT in 1 2; do',
            '    if send_once "$ENDPOINT"; then',
            '      printf \'media-medic hook=rdtclient outcome=ok status=%s title=%s\\n\' "$STATUS" "$ESC_TITLE"',
            "      exit 0",
            "    fi",
            '    if [ "$ATTEMPT" -eq 1 ]; then',
            "      sleep 1",
            "    fi",
            "  done",
            "done",
            "",
            'printf \'media-medic hook=rdtclient outcome=transient_error status=%s exit=0\\n\' "$STATUS"',
            "exit 0",
            "",
        ]
    )
    return {
        "client": "rdtclient",
        "filename": "mm_rdtclient_complete.sh",
        "language": "sh",
        "content_type": "text/x-shellscript",
        "target_url": legacy_url,
        "canonical_url": hooks_url,
        "endpoint": hooks_url,
        "read_only_safe": True,
        "secret_env_var": "MM_WEBHOOK_SECRET",
        "secret_header": "X-Media-Medic-Secret",
        "secret_configured": secret_configured,
        "contains_secrets": False,
        "install_instructions": (
            "Save into your read-only /hooks directory, chmod +x mm_rdtclient_complete.sh, "
            "configure RDT-Client's external command to call it with \"%N\" \"%L\" \"%I\" \"%F\" \"%Z\", and "
            "set MM_WEBHOOK_SECRET in RDT-Client's container environment when webhook authentication is enabled."
        ),
        "script": script,
    }


class DownloadBridgeService:
    """
    Adaptive background bridge polling configured SABnzbd and RDT-Client/qBittorrent APIs
    (5s when active downloads exist, 30s when idle), triggering deduplicated & coalesced
    `RefreshMonitoredDownloads` commands to Sonarr/Radarr and feeding the Unified Pipeline Tracer.
    """

    def __init__(self) -> None:
        self.sab = SabnzbdConnector()
        self.qbit = QbitConnector()
        self._task: Optional[asyncio.Task[None]] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._wake_event: Optional[asyncio.Event] = None
        self._poll_lock: Optional[asyncio.Lock] = None
        self._last_dispatch_monotonic: dict[str, float] = {}
        self._last_poll_at: Optional[str] = None
        self._current_interval_seconds: float = 30.0
        self._active_downloads_count: int = 0
        self._last_snapshot: Optional[dict[str, Any]] = None

    @staticmethod
    def any_client_configured(settings: RuntimeSettings) -> bool:
        return SabnzbdConnector.is_configured(settings) or QbitConnector.is_configured(settings)

    def reset_coalesce_state(self) -> None:
        self._last_dispatch_monotonic.clear()

    def get_state(self) -> dict[str, Any]:
        cfg = get_settings()
        return {
            "running": bool(self._task is not None and not self._task.done()),
            "enabled": bool(cfg.download_bridge_enabled and self.any_client_configured(cfg)),
            "sabnzbd_configured": SabnzbdConnector.is_configured(cfg),
            "qbit_configured": QbitConnector.is_configured(cfg),
            "active_poll_seconds": float(cfg.download_bridge_active_poll_seconds),
            "idle_poll_seconds": float(cfg.download_bridge_idle_poll_seconds),
            "current_poll_interval_seconds": float(self._current_interval_seconds),
            "settle_delay_seconds": float(cfg.download_bridge_settle_delay_seconds),
            "coalesce_window_seconds": float(cfg.download_bridge_coalesce_window_seconds),
            "active_downloads_count": int(self._active_downloads_count),
            "last_poll_at": self._last_poll_at,
        }

    def notify_config_changed(self) -> None:
        self.qbit.reset_session()
        if self._wake_event is not None:
            try:
                self._wake_event.set()
            except RuntimeError:
                pass

    async def start(self, db_path: Optional[Path] = None) -> None:
        if self._task is not None and not self._task.done():
            return
        target_db = Path(db_path) if db_path is not None else get_db_path()
        init_db(target_db)
        self._stop_event = asyncio.Event()
        self._wake_event = asyncio.Event()
        self._poll_lock = asyncio.Lock()
        self._task = asyncio.create_task(
            self._loop(target_db),
            name="mm-download-bridge",
        )

    async def stop(self) -> None:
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
            self._task = None

    async def _loop(self, db_path: Path) -> None:
        assert self._stop_event is not None
        assert self._wake_event is not None
        while not self._stop_event.is_set():
            cfg = get_settings()
            if cfg.download_bridge_enabled and self.any_client_configured(cfg):
                try:
                    result = await self.poll_once(db_path=db_path, settings=cfg)
                    wait_seconds = float(result.get("next_poll_seconds") or cfg.download_bridge_idle_poll_seconds)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # pragma: no cover - defensive loop resilience
                    logger.warning("Download bridge poll error: %s", exc)
                    wait_seconds = float(cfg.download_bridge_idle_poll_seconds)
            else:
                self._current_interval_seconds = float(cfg.download_bridge_idle_poll_seconds)
                wait_seconds = float(cfg.download_bridge_idle_poll_seconds)

            self._wake_event.clear()
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=wait_seconds)
            except asyncio.TimeoutError:
                continue

    async def _dispatch_for_completed_items(
        self,
        items: Sequence[dict[str, Any]],
        *,
        db_path: Path,
        settings: RuntimeSettings,
        arr_client: Any = None,
        settle_delay_seconds: Optional[float] = None,
        coalesce_window_seconds: Optional[float] = None,
        explicit_target_arr: Optional[str] = None,
        max_retries: int = 3,
        retry_base_delay: float = 0.5,
    ) -> dict[str, Any]:
        if not items:
            return {"dispatched_targets": {}, "coalesced_targets": [], "triggered_count": 0}

        delay = (
            float(settings.download_bridge_settle_delay_seconds)
            if settle_delay_seconds is None
            else max(0.0, float(settle_delay_seconds))
        )
        coalesce = (
            float(settings.download_bridge_coalesce_window_seconds)
            if coalesce_window_seconds is None
            else max(0.0, float(coalesce_window_seconds))
        )

        if delay > 0.0:
            await asyncio.sleep(delay)

        grouped: dict[str, list[dict[str, Any]]] = {"sonarr": [], "radarr": []}
        item_targets: dict[tuple[str, str], tuple[str, ...]] = {}
        for item in items:
            targets = resolve_target_arrs(
                item.get("category"),
                explicit_target=explicit_target_arr,
            )
            key = (str(item["client_type"]), str(item["external_id"]))
            item_targets[key] = targets
            for tgt in targets:
                grouped[tgt].append(item)

        dispatched_targets: dict[str, dict[str, Any]] = {}
        coalesced_targets: list[str] = []
        now_mono = time.monotonic()

        for tgt in ("sonarr", "radarr"):
            tgt_items = grouped[tgt]
            if not tgt_items:
                continue
            last_mono = self._last_dispatch_monotonic.get(tgt)
            if coalesce > 0.0 and last_mono is not None and (now_mono - last_mono) < coalesce:
                coalesced_targets.append(tgt)
                dispatched_targets[tgt] = {
                    "ok": True,
                    "coalesced": True,
                    "service": tgt,
                    "command": "RefreshMonitoredDownloads",
                }
                continue

            res = await _dispatch_arr_refresh_command(
                tgt,
                settings,
                http_client=arr_client,
                max_retries=max_retries,
                retry_base_delay=retry_base_delay,
            )
            dispatched_targets[tgt] = res
            if res.get("ok"):
                self._last_dispatch_monotonic[tgt] = time.monotonic()

        sent_at = _utc_now_iso()
        mark_keys: list[tuple[str, str]] = []
        for item in items:
            ctype = str(item["client_type"])
            ext_id = str(item["external_id"])
            targets = item_targets[(ctype, ext_id)]
            target_results = [dispatched_targets[t] for t in targets if t in dispatched_targets]
            any_ok = any(bool(r.get("ok")) for r in target_results)
            all_unconfigured = (not targets) or (bool(target_results) and all(bool(r.get("skipped")) for r in target_results))

            if any_ok or all_unconfigured:
                mark_keys.append((ctype, ext_id))
                ok_names = [t for t in targets if dispatched_targets.get(t, {}).get("ok")]
                if ok_names:
                    detail = f"Dispatched RefreshMonitoredDownloads to {', '.join(ok_names)}"
                    if any(t in coalesced_targets for t in ok_names):
                        detail += " (coalesced)"
                else:
                    detail = "Download completed (no target *Arr app configured)"
                record_download_stage(
                    client_type=ctype,
                    external_id=ext_id,
                    title=str(item.get("title") or ext_id),
                    stage="arr_refresh_triggered",
                    category=str(item.get("category") or ""),
                    download_path=item.get("download_path"),
                    size_bytes=item.get("size_bytes"),
                    progress_pct=100.0,
                    detail=detail,
                    db_path=db_path,
                )

        _mark_seen_dispatched(db_path, mark_keys, sent_at=sent_at)
        return {
            "dispatched_targets": dispatched_targets,
            "coalesced_targets": coalesced_targets,
            "triggered_count": len(mark_keys),
        }

    async def trigger_arr_refresh_now(
        self,
        targets: Sequence[str],
        *,
        settings: Optional[RuntimeSettings] = None,
        arr_client: Any = None,
        max_retries: int = 3,
        retry_base_delay: float = 0.5,
    ) -> dict[str, dict[str, Any]]:
        """Immediately dispatch RefreshMonitoredDownloads to the specified Arr service(s)."""
        cfg = settings or get_settings()
        results: dict[str, dict[str, Any]] = {}
        for tgt in targets:
            svc = str(tgt or "").strip().lower()
            if svc not in {"sonarr", "radarr"}:
                continue
            results[svc] = await _dispatch_arr_refresh_command(
                svc,
                cfg,
                http_client=arr_client,
                max_retries=max_retries,
                retry_base_delay=retry_base_delay,
            )
        return results

    async def poll_once(
        self,
        *,
        db_path: Optional[Path] = None,
        settings: Optional[RuntimeSettings] = None,
        sab_client: Any = None,
        qbit_client: Any = None,
        arr_client: Any = None,
        settle_delay_seconds: Optional[float] = None,
        coalesce_window_seconds: Optional[float] = None,
    ) -> dict[str, Any]:
        """
        Execute one poll cycle across configured SABnzbd and RDT-Client/qBittorrent connectors:
          - Records active downloads in `download_bridge_seen` & `pipeline_traces` (`downloading`).
          - Detects newly completed items (including unseen completed items on first poll) and
            dispatches coalesced `RefreshMonitoredDownloads` commands to Sonarr/Radarr once.
          - Computes adaptive next poll interval (`5s` active, `30s` idle).
        """
        cfg = settings or get_settings()
        target_db = Path(db_path) if db_path is not None else get_db_path()
        init_db(target_db)

        if self._poll_lock is None:
            self._poll_lock = asyncio.Lock()

        async with self._poll_lock:
            sab_snap, qbit_snap = await asyncio.gather(
                self.sab.fetch_snapshot(cfg, client=sab_client),
                self.qbit.fetch_snapshot(cfg, client=qbit_client),
            )

            all_active: list[dict[str, Any]] = [
                *sab_snap["active_items"],
                *qbit_snap["active_items"],
            ]
            all_completed: list[dict[str, Any]] = [
                *sab_snap["completed_items"],
                *qbit_snap["completed_items"],
            ]
            all_failed: list[dict[str, Any]] = [
                *sab_snap["failed_items"],
                *qbit_snap["failed_items"],
            ]

            for item in all_active:
                _upsert_seen_item(
                    target_db,
                    client_type=item["client_type"],
                    external_id=item["external_id"],
                    title=item["title"],
                    category=item["category"],
                    state=item["state"],
                )
                record_download_stage(
                    client_type=item["client_type"],
                    external_id=item["external_id"],
                    title=item["title"],
                    stage="downloading",
                    category=item["category"],
                    progress_pct=float(item.get("progress_pct") or 0.0),
                    detail=f"{item.get('progress_pct', 0.0):.1f}% via {item['client_type']}",
                    db_path=target_db,
                )

            for item in all_failed:
                _upsert_seen_item(
                    target_db,
                    client_type=item["client_type"],
                    external_id=item["external_id"],
                    title=item["title"],
                    category=item["category"],
                    state="failed",
                )
                record_download_stage(
                    client_type=item["client_type"],
                    external_id=item["external_id"],
                    title=item["title"],
                    stage="failed",
                    category=item["category"],
                    progress_pct=0.0,
                    detail=f"Download failed in {item['client_type']}",
                    error_message=item.get("error_message") or "Download failed",
                    db_path=target_db,
                )

            newly_completed: list[dict[str, Any]] = []
            for item in all_completed:
                seen = _upsert_seen_item(
                    target_db,
                    client_type=item["client_type"],
                    external_id=item["external_id"],
                    title=item["title"],
                    category=item["category"],
                    state="completed",
                )
                if seen.get("arr_refresh_sent_at") is None:
                    record_download_stage(
                        client_type=item["client_type"],
                        external_id=item["external_id"],
                        title=item["title"],
                        stage="downloaded",
                        category=item["category"],
                        progress_pct=100.0,
                        detail=f"Completed in {item['client_type']}",
                        db_path=target_db,
                    )
                    newly_completed.append(item)

            dispatch_summary = await self._dispatch_for_completed_items(
                newly_completed,
                db_path=target_db,
                settings=cfg,
                arr_client=arr_client,
                settle_delay_seconds=settle_delay_seconds,
                coalesce_window_seconds=coalesce_window_seconds,
            )

            next_interval = (
                float(cfg.download_bridge_active_poll_seconds)
                if all_active
                else float(cfg.download_bridge_idle_poll_seconds)
            )
            self._current_interval_seconds = next_interval
            self._active_downloads_count = len(all_active)
            self._last_poll_at = _utc_now_iso()

            snapshot = {
                "polled_at": self._last_poll_at,
                "active_count": len(all_active),
                "completed_count": len(all_completed),
                "newly_completed_count": len(newly_completed),
                "next_poll_seconds": next_interval,
                "dispatch": dispatch_summary,
                "connectors": {
                    "sabnzbd": {
                        "configured": sab_snap["configured"],
                        "reachable": sab_snap["reachable"],
                        "status": sab_snap["status"],
                        "url": sab_snap["url"],
                        "active_count": len(sab_snap["active_items"]),
                        "completed_count": len(sab_snap["completed_items"]),
                        "error": sab_snap["error"],
                    },
                    "qbit": {
                        "configured": qbit_snap["configured"],
                        "reachable": qbit_snap["reachable"],
                        "status": qbit_snap["status"],
                        "url": qbit_snap["url"],
                        "flavor": qbit_snap.get("flavor", cfg.qbit_flavor),
                        "active_count": len(qbit_snap["active_items"]),
                        "completed_count": len(qbit_snap["completed_items"]),
                        "error": qbit_snap["error"],
                    },
                },
                "active_downloads": all_active,
                "recent_completed": all_completed[:25],
                "bridge": self.get_state(),
            }
            self._last_snapshot = snapshot
            return snapshot

    async def get_live_downloads_snapshot(
        self,
        *,
        db_path: Optional[Path] = None,
        settings: Optional[RuntimeSettings] = None,
        sab_client: Any = None,
        qbit_client: Any = None,
    ) -> dict[str, Any]:
        """
        Return combined live queue snapshot from SABnzbd + RDT-Client/qBittorrent plus
        connector health without mutating dispatch timers (pure observation view).
        """
        cfg = settings or get_settings()
        target_db = Path(db_path) if db_path is not None else get_db_path()
        init_db(target_db)

        sab_snap, qbit_snap = await asyncio.gather(
            self.sab.fetch_snapshot(cfg, client=sab_client),
            self.qbit.fetch_snapshot(cfg, client=qbit_client),
        )
        all_active = [*sab_snap["active_items"], *qbit_snap["active_items"]]
        all_completed = [*sab_snap["completed_items"], *qbit_snap["completed_items"]]
        all_failed = [*sab_snap["failed_items"], *qbit_snap["failed_items"]]

        return {
            "fetched_at": _utc_now_iso(),
            "active_count": len(all_active),
            "completed_count": len(all_completed),
            "failed_count": len(all_failed),
            "connectors": {
                "sabnzbd": {
                    "configured": sab_snap["configured"],
                    "reachable": sab_snap["reachable"],
                    "status": sab_snap["status"],
                    "url": sab_snap["url"],
                    "active_count": len(sab_snap["active_items"]),
                    "completed_count": len(sab_snap["completed_items"]),
                    "error": sab_snap["error"],
                },
                "qbit": {
                    "configured": qbit_snap["configured"],
                    "reachable": qbit_snap["reachable"],
                    "status": qbit_snap["status"],
                    "url": qbit_snap["url"],
                    "flavor": qbit_snap.get("flavor", cfg.qbit_flavor),
                    "active_count": len(qbit_snap["active_items"]),
                    "completed_count": len(qbit_snap["completed_items"]),
                    "error": qbit_snap["error"],
                },
            },
            "active_downloads": all_active,
            "recent_completed": all_completed[:25],
            "failed_downloads": all_failed[:20],
            "bridge": self.get_state(),
        }

    async def handle_download_complete_webhook(
        self,
        *,
        client_type: str = "manual",
        external_id: Optional[str] = None,
        download_id: Optional[str] = None,
        title: Optional[str] = None,
        category: Optional[str] = None,
        path: Optional[str] = None,
        status: str = "completed",
        size_bytes: Optional[int] = None,
        raw_payload: Optional[dict[str, Any]] = None,
        target_arr: Optional[str] = None,
        settle_delay_seconds: Optional[float] = None,
        coalesce_window_seconds: Optional[float] = None,
        max_retries: int = 3,
        retry_base_delay: float = 0.5,
        db_path: Optional[Path] = None,
        settings: Optional[RuntimeSettings] = None,
        arr_client: Any = None,
    ) -> dict[str, Any]:
        """
        Handle `POST /api/hooks/download-complete` (and legacy alias `/api/pipeline/download-complete`):
        - Normalizes standardized SABnzbd / RDT-Client payloads.
        - Advances matching trace to `downloaded` with `downloader_client` badge and correlation hints
          (`download_id`, `path`, `size_bytes`, scrubbed `raw_payload`).
        - Dispatches targeted `RefreshMonitoredDownloads` to Sonarr/Radarr with short exponential retry.
        """
        cfg = settings or get_settings()
        target_db = Path(db_path) if db_path is not None else get_db_path()
        init_db(target_db)

        raw_client = (client_type or "manual").strip().lower()
        if raw_client in {"sab", "sabnzbd"}:
            ctype = "sabnzbd"
        elif raw_client in {"rdt", "rdt-client", "rdt_client", "rdtclient"}:
            ctype = "rdtclient"
        else:
            ctype = raw_client or "manual"

        effective_dl_id = (download_id or external_id or "").strip()
        clean_path = (path or "").strip() or None
        fallback_title = Path(clean_path).name if clean_path else ""
        clean_title = (title or "").strip() or fallback_title or effective_dl_id or "Manual Download"
        clean_ext_id = effective_dl_id or f"hook-{uuid.uuid4().hex[:12]}"
        clean_cat = (category or "").strip()
        clean_status = (status or "completed").strip().lower()
        clean_size = int(size_bytes) if size_bytes is not None and int(size_bytes) >= 0 else None

        hook_payload_snapshot: dict[str, Any] = (
            dict(raw_payload)
            if isinstance(raw_payload, dict) and raw_payload
            else {
                "client": ctype,
                "category": clean_cat,
                "title": clean_title,
                "download_id": clean_ext_id,
                "path": clean_path,
                "status": clean_status,
                "size_bytes": clean_size,
            }
        )

        try:
            record_webhook_source_health(
                target_db,
                source=ctype,
                event_type=f"download_{clean_status}",
                is_test=(clean_status == "test"),
            )
        except Exception:
            pass

        seen = _upsert_seen_item(
            target_db,
            client_type=ctype,
            external_id=clean_ext_id,
            title=clean_title,
            category=clean_cat,
            state=clean_status,
            download_path=clean_path,
            size_bytes=clean_size,
        )

        if clean_status in {"failed", "error"}:
            trace = record_download_stage(
                client_type=ctype,
                external_id=clean_ext_id,
                title=clean_title,
                stage="failed",
                category=clean_cat,
                download_path=clean_path,
                size_bytes=clean_size,
                raw_hook_payload=hook_payload_snapshot,
                progress_pct=0.0,
                detail=f"Download reported failed by {ctype} webhook",
                error_message="Download client reported failure",
                db_path=target_db,
            )
            _upsert_seen_item(
                target_db,
                client_type=ctype,
                external_id=clean_ext_id,
                title=clean_title,
                category=clean_cat,
                state=clean_status,
                download_path=clean_path,
                size_bytes=clean_size,
                trace_id=trace["id"],
            )
            return {
                "ok": True,
                "client": ctype,
                "downloader_client": ctype,
                "external_id": clean_ext_id,
                "download_id": clean_ext_id,
                "title": clean_title,
                "category": clean_cat,
                "path": clean_path,
                "size_bytes": clean_size,
                "status": clean_status,
                "already_dispatched": False,
                "dispatched_targets": {},
                "trace_id": trace["id"],
            }

        if seen.get("arr_refresh_sent_at") is not None:
            trace = record_download_stage(
                client_type=ctype,
                external_id=clean_ext_id,
                title=clean_title,
                stage="arr_refresh_triggered",
                category=clean_cat,
                download_path=clean_path,
                size_bytes=clean_size,
                raw_hook_payload=hook_payload_snapshot,
                progress_pct=100.0,
                detail="Duplicate download-complete ignored (already dispatched)",
                db_path=target_db,
            )
            return {
                "ok": True,
                "client": ctype,
                "downloader_client": ctype,
                "external_id": clean_ext_id,
                "download_id": clean_ext_id,
                "title": clean_title,
                "category": clean_cat,
                "path": clean_path,
                "size_bytes": clean_size,
                "status": clean_status,
                "already_dispatched": True,
                "dispatched_targets": {},
                "trace_id": trace["id"],
            }

        trace = record_download_stage(
            client_type=ctype,
            external_id=clean_ext_id,
            title=clean_title,
            stage="downloaded",
            category=clean_cat,
            download_path=clean_path,
            size_bytes=clean_size,
            raw_hook_payload=hook_payload_snapshot,
            progress_pct=100.0,
            detail=f"Completed via {ctype} webhook",
            db_path=target_db,
        )
        _upsert_seen_item(
            target_db,
            client_type=ctype,
            external_id=clean_ext_id,
            title=clean_title,
            category=clean_cat,
            state=clean_status,
            download_path=clean_path,
            size_bytes=clean_size,
            trace_id=trace["id"],
        )

        # Default settle delay for instant webhook push is 0s unless explicitly overridden
        effective_delay = 0.0 if settle_delay_seconds is None else max(0.0, float(settle_delay_seconds))
        dispatch = await self._dispatch_for_completed_items(
            [
                {
                    "client_type": ctype,
                    "external_id": clean_ext_id,
                    "title": clean_title,
                    "category": clean_cat,
                    "download_path": clean_path,
                    "size_bytes": clean_size,
                }
            ],
            db_path=target_db,
            settings=cfg,
            arr_client=arr_client,
            settle_delay_seconds=effective_delay,
            coalesce_window_seconds=coalesce_window_seconds,
            explicit_target_arr=target_arr,
            max_retries=max_retries,
            retry_base_delay=retry_base_delay,
        )

        return {
            "ok": True,
            "client": ctype,
            "downloader_client": ctype,
            "external_id": clean_ext_id,
            "download_id": clean_ext_id,
            "title": clean_title,
            "category": clean_cat,
            "path": clean_path,
            "size_bytes": clean_size,
            "status": clean_status,
            "already_dispatched": False,
            "target_arrs": list(resolve_target_arrs(clean_cat, explicit_target=target_arr)),
            "dispatched_targets": dispatch["dispatched_targets"],
            "coalesced_targets": dispatch["coalesced_targets"],
            "trace_id": trace["id"],
            "correlation_hint": {
                "trace_id": trace["id"],
                "download_id": clean_ext_id,
                "path": clean_path,
                "downloader_client": ctype,
            },
        }


_DOWNLOAD_BRIDGE_SINGLETON = DownloadBridgeService()


def get_download_bridge() -> DownloadBridgeService:
    return _DOWNLOAD_BRIDGE_SINGLETON


__all__ = [
    "DownloadBridgeService",
    "QbitConnector",
    "SabnzbdConnector",
    "generate_portable_hook_script",
    "get_download_bridge",
    "resolve_target_arrs",
]
