from __future__ import annotations

import copy
import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlencode, urlparse

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

from .arr_client import map_arr_path
from .config import (
    RuntimeSettings,
    get_settings,
    redact_settings_for_api,
    sanitize_url_for_display,
)
from .db import db_session, db_write_session, get_db_path, init_db
from .system_info import _is_dir_writable

MEDIA_MEDIC_WEBHOOK_NAME = "Media Medic"
CANONICAL_SONARR_SEASON_FORMAT = "Season {season:00}"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _validate_http_base_url(raw_url: str, service_name: str) -> str:
    cleaned = (raw_url or "").strip().rstrip("/")
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(
            f"{service_name} URL must be a valid http:// or https:// endpoint"
        )
    return cleaned


def _jellyfin_headers(api_key: str) -> dict[str, str]:
    """Canonical Jellyfin v12.4+ authorization header."""
    return {
        "Authorization": f'MediaBrowser Token="{api_key}"',
        "Accept": "application/json",
    }


def _arr_headers(api_key: str, *, json_body: bool = False) -> dict[str, str]:
    headers = {
        "X-Api-Key": api_key,
        "Accept": "application/json",
    }
    if json_body:
        headers["Content-Type"] = "application/json"
    return headers


class _HttpResult:
    __slots__ = ("status_code", "text", "headers", "_json_data")

    def __init__(
        self,
        status_code: int,
        text: str,
        headers: Optional[dict[str, str]] = None,
        json_data: Any = None,
    ) -> None:
        self.status_code = int(status_code)
        self.text = text
        self.headers = headers or {}
        self._json_data = json_data

    def json(self) -> Any:
        if self._json_data is not None:
            return self._json_data
        if not self.text.strip():
            return {}
        return json.loads(self.text)


def _http_request(
    method: str,
    url: str,
    *,
    headers: Optional[dict[str, str]] = None,
    params: Optional[dict[str, Any]] = None,
    json_payload: Any = None,
    form_data: Optional[dict[str, Any]] = None,
    timeout: float = 5.0,
    http_client: Any = None,
) -> _HttpResult:
    method_upper = method.upper()
    req_headers = dict(headers or {})

    if http_client is not None:
        if hasattr(http_client, "request"):
            kwargs: dict[str, Any] = {"headers": req_headers}
            if params is not None:
                kwargs["params"] = params
            if json_payload is not None:
                kwargs["json"] = json_payload
            if form_data is not None:
                kwargs["data"] = form_data
            resp = http_client.request(method_upper, url, **kwargs)
        else:
            fn = getattr(http_client, method_upper.lower())
            kwargs = {"headers": req_headers}
            if params is not None:
                kwargs["params"] = params
            if json_payload is not None:
                kwargs["json"] = json_payload
            if form_data is not None:
                kwargs["data"] = form_data
            resp = fn(url, **kwargs)
        text = getattr(resp, "text", None)
        if text is None:
            content = getattr(resp, "content", b"")
            text = content.decode("utf-8", errors="replace") if isinstance(content, (bytes, bytearray)) else str(content or "")
        resp_headers = dict(getattr(resp, "headers", {}) or {})
        parsed_json = None
        try:
            parsed_json = resp.json()
        except Exception:
            parsed_json = None
        return _HttpResult(int(resp.status_code), text, resp_headers, parsed_json)

    if httpx is not None:
        with httpx.Client(timeout=timeout) as client:
            kwargs = {"headers": req_headers}
            if params is not None:
                kwargs["params"] = params
            if json_payload is not None:
                kwargs["json"] = json_payload
            if form_data is not None:
                kwargs["data"] = form_data
            resp = client.request(method_upper, url, **kwargs)
            parsed_json = None
            try:
                parsed_json = resp.json()
            except Exception:
                parsed_json = None
            return _HttpResult(int(resp.status_code), resp.text, dict(resp.headers), parsed_json)

    full_url = f"{url}?{urlencode(params)}" if params else url
    body_bytes: Optional[bytes] = None
    if json_payload is not None:
        body_bytes = json.dumps(json_payload).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")
    elif form_data is not None:
        body_bytes = urlencode(form_data).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/x-www-form-urlencoded")
    req = urllib.request.Request(full_url, data=body_bytes, headers=req_headers, method=method_upper)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return _HttpResult(int(resp.status), raw, dict(resp.headers.items()))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        return _HttpResult(int(exc.code), raw, dict(exc.headers.items()) if exc.headers else {})


def _assert_path_confined(candidate: Path, root: Path, *, label: str) -> Path:
    """
    Strictly confine `candidate` inside `root`, rejecting lexical traversal and symlink escapes.
    """
    root_norm = Path(os.path.normpath(root.as_posix()))
    cand_norm = Path(os.path.normpath(candidate.as_posix()))
    try:
        cand_norm.relative_to(root_norm)
    except ValueError as exc:
        raise ValueError(
            f"Path '{cand_norm.as_posix()}' escapes configured {label} root '{root_norm.as_posix()}'"
        ) from exc

    # Also enforce symlink confinement when the root or target/ancestor exists on disk
    root_resolved = root.resolve() if root.exists() else root_norm
    probe = candidate
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    if probe.exists():
        resolved_probe = probe.resolve()
        try:
            resolved_probe.relative_to(root_resolved)
        except ValueError as exc:
            raise ValueError(
                f"Resolved path '{resolved_probe.as_posix()}' escapes {label} root '{root_resolved.as_posix()}' via symlink"
            ) from exc
    return cand_norm


def _detect_library_type_for_path(
    raw_path: str,
    settings: RuntimeSettings,
) -> tuple[str, Optional[tuple[str, str]]]:
    normalized = raw_path.strip().replace("\\", "/")
    matched_rule: Optional[tuple[str, str]] = None
    mapped = normalized
    for src_prefix, dst_prefix in settings.arr_path_maps:
        if normalized == src_prefix or normalized.startswith(src_prefix + "/"):
            matched_rule = (src_prefix, dst_prefix)
            mapped = (
                dst_prefix
                if normalized == src_prefix
                else dst_prefix + normalized[len(src_prefix) :]
            )
            break

    mapped_lower = mapped.lower()
    tv_root_lower = settings.tv_root.as_posix().rstrip("/").lower()
    movies_root_lower = settings.movies_root.as_posix().rstrip("/").lower()

    if (
        mapped_lower == tv_root_lower
        or mapped_lower.startswith(tv_root_lower + "/")
        or mapped_lower == "/media/tv"
        or mapped_lower.startswith("/media/tv/")
    ):
        return "tv", matched_rule
    if (
        mapped_lower == movies_root_lower
        or mapped_lower.startswith(movies_root_lower + "/")
        or mapped_lower == "/media/movies"
        or mapped_lower.startswith("/media/movies/")
    ):
        return "movie", matched_rule

    # Fallback heuristic from raw prefix
    raw_lower = normalized.lower()
    if "/tv" in raw_lower or "season " in raw_lower:
        return "tv", matched_rule
    return "movie", matched_rule


def _check_writability_within_root(mapped: Path, root: Path) -> tuple[bool, bool, str]:
    """
    Check existence and writability of `mapped` (or nearest existing ancestor inside `root`).
    Returns `(exists, writable, status_code)`.
    """
    if mapped.exists():
        if mapped.is_dir():
            writable = _is_dir_writable(mapped)
            return True, writable, "PATH_MAP_OK" if writable else "PATH_MAP_UNREACHABLE"
        writable = _is_dir_writable(mapped.parent) and os.access(mapped, os.W_OK)
        return True, writable, "PATH_MAP_OK" if writable else "PATH_MAP_UNREACHABLE"

    # For a hypothetical future file path (e.g. /data/TV/Show/Season 01/ep.mkv), check
    # whether the parent or configured root exists and is writable inside the root.
    root_norm = Path(os.path.normpath(root.as_posix()))
    cur = mapped.parent
    while True:
        try:
            cur.relative_to(root_norm)
        except ValueError:
            break
        if cur.exists() and cur.is_dir():
            writable = _is_dir_writable(cur)
            return False, writable, "PATH_MAP_OK" if writable else "PATH_MAP_UNREACHABLE"
        if cur == root_norm or cur == cur.parent:
            break
        cur = cur.parent
    return False, False, "PATH_MAP_UNREACHABLE"


def test_arr_path_mapping(
    raw_path: str,
    *,
    library_type: Optional[str] = None,
    settings: Optional[RuntimeSettings] = None,
) -> dict[str, Any]:
    """
    Test an arbitrary *Arr container path against active ARR_PATH_MAPS.
    Enforces strict path confinement and rejects traversal/symlink escapes with ValueError.
    """
    cfg = settings or get_settings()
    cleaned = (raw_path or "").strip()
    if not cleaned:
        raise ValueError("Path to test cannot be empty")
    if "\x00" in cleaned:
        raise ValueError("Invalid null byte in path")

    normalized_input = cleaned.replace("\\", "/")
    parts = [p for p in normalized_input.split("/") if p]
    if ".." in parts:
        raise ValueError("Path traversal segments ('..') are not permitted")

    detected_type, matched_rule = _detect_library_type_for_path(cleaned, cfg)
    resolved_type = (library_type or detected_type).strip().lower()
    if resolved_type in {"movies", "movie"}:
        resolved_type = "movie"
    elif resolved_type in {"tv", "series"}:
        resolved_type = "tv"
    else:
        raise ValueError("library_type must be 'movie' or 'tv'")

    target_root = cfg.movies_root if resolved_type == "movie" else cfg.tv_root
    mapped = map_arr_path(
        cleaned,
        library_type=resolved_type,
        settings=cfg,
        enforce_confinement=True,
    )
    confined_path = _assert_path_confined(mapped, target_root, label=resolved_type)
    exists, writable, status = _check_writability_within_root(confined_path, target_root)

    return {
        "ok": status == "PATH_MAP_OK",
        "status": status,
        "raw_path": cleaned,
        "library_type": resolved_type,
        "mapped_path": confined_path.as_posix(),
        "root_path": target_root.as_posix(),
        "matched_rule": (
            {"source": matched_rule[0], "target": matched_rule[1]}
            if matched_rule is not None
            else None
        ),
        "confined": True,
        "exists": exists,
        "writable": writable,
        "detail": (
            "Mapped path is confined and writable."
            if status == "PATH_MAP_OK"
            else "Mapped path or target media root is missing or not writable inside Media Medic."
        ),
    }


test_arr_path_mapping.__test__ = False  # type: ignore[attr-defined]


def _match_virtual_folders(folders: list[Any]) -> dict[str, Any]:
    movies_folder: Optional[dict[str, Any]] = None
    tv_folder: Optional[dict[str, Any]] = None
    for item in folders:
        if not isinstance(item, dict):
            continue
        col_type = str(item.get("CollectionType") or "").lower()
        name = str(item.get("Name") or "")
        item_id = item.get("ItemId")
        entry = {
            "name": name,
            "collection_type": col_type or None,
            "item_id": str(item_id) if item_id else None,
            "locations": list(item.get("Locations") or []),
        }
        if movies_folder is None and (col_type == "movies" or "movie" in name.lower()):
            movies_folder = entry
        elif tv_folder is None and (col_type in {"tvshows", "tv"} or name.lower() in {"tv", "tv shows", "shows", "series"}):
            tv_folder = entry
    return {
        "total": len([f for f in folders if isinstance(f, dict)]),
        "movies": movies_folder,
        "tv": tv_folder,
    }


def _audit_jellyfin(
    cfg: RuntimeSettings,
    *,
    http_client: Any = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    safe_url = sanitize_url_for_display(cfg.jellyfin_url)
    if not cfg.jellyfin_url or not cfg.jellyfin_api_key:
        return {
            "service": "jellyfin",
            "configured": False,
            "reachable": False,
            "status": "unconfigured",
            "url": safe_url,
            "version": None,
            "server_name": None,
            "virtual_folders": {"total": 0, "movies": None, "tv": None},
            "warnings": [],
            "error": None,
        }

    try:
        base = _validate_http_base_url(cfg.jellyfin_url, "Jellyfin")
    except ValueError as exc:
        return {
            "service": "jellyfin",
            "configured": True,
            "reachable": False,
            "status": "invalid_config",
            "url": safe_url,
            "version": None,
            "server_name": None,
            "virtual_folders": {"total": 0, "movies": None, "tv": None},
            "warnings": [],
            "error": str(exc),
        }

    headers = _jellyfin_headers(cfg.jellyfin_api_key)
    try:
        info_resp = _http_request(
            "GET",
            f"{base}/System/Info",
            headers=headers,
            timeout=timeout,
            http_client=http_client,
        )
        if info_resp.status_code in {401, 403}:
            return {
                "service": "jellyfin",
                "configured": True,
                "reachable": False,
                "status": "unauthorized",
                "http_status": info_resp.status_code,
                "url": safe_url,
                "version": None,
                "server_name": None,
                "virtual_folders": {"total": 0, "movies": None, "tv": None},
                "warnings": [],
                "error": f"Jellyfin rejected MediaBrowser token (HTTP {info_resp.status_code})",
            }
        if info_resp.status_code != 200:
            return {
                "service": "jellyfin",
                "configured": True,
                "reachable": False,
                "status": "unreachable",
                "http_status": info_resp.status_code,
                "url": safe_url,
                "version": None,
                "server_name": None,
                "virtual_folders": {"total": 0, "movies": None, "tv": None},
                "warnings": [],
                "error": f"Jellyfin /System/Info returned HTTP {info_resp.status_code}",
            }

        info_data = info_resp.json()
        version = info_data.get("Version") if isinstance(info_data, dict) else None
        server_name = info_data.get("ServerName") if isinstance(info_data, dict) else None

        vf_resp = _http_request(
            "GET",
            f"{base}/Library/VirtualFolders",
            headers=headers,
            timeout=timeout,
            http_client=http_client,
        )
        folders: list[Any] = []
        warnings: list[str] = []
        if vf_resp.status_code == 200:
            raw_vf = vf_resp.json()
            if isinstance(raw_vf, list):
                folders = raw_vf
        else:
            warnings.append(
                f"VirtualFolders lookup returned HTTP {vf_resp.status_code}"
            )

        vf_summary = _match_virtual_folders(folders)
        if vf_summary["movies"] is None:
            warnings.append("No Movies virtual folder discovered in Jellyfin")
        if vf_summary["tv"] is None:
            warnings.append("No TV virtual folder discovered in Jellyfin")

        return {
            "service": "jellyfin",
            "configured": True,
            "reachable": True,
            "status": "connected",
            "http_status": 200,
            "url": safe_url,
            "version": version,
            "server_name": server_name,
            "virtual_folders": vf_summary,
            "warnings": warnings,
            "error": None,
        }
    except Exception as exc:
        return {
            "service": "jellyfin",
            "configured": True,
            "reachable": False,
            "status": "unreachable",
            "url": safe_url,
            "version": None,
            "server_name": None,
            "virtual_folders": {"total": 0, "movies": None, "tv": None},
            "warnings": [],
            "error": f"Connection failed: {type(exc).__name__}",
        }


def _get_notification_field(notification: dict[str, Any], field_name: str) -> Any:
    fields = notification.get("fields")
    if not isinstance(fields, list):
        return None
    target = field_name.lower()
    for field in fields:
        if isinstance(field, dict) and str(field.get("name") or "").lower() == target:
            return field.get("value")
    return None


def _set_notification_field(
    notification: dict[str, Any],
    field_name: str,
    value: Any,
) -> None:
    fields = notification.setdefault("fields", [])
    if not isinstance(fields, list):
        fields = []
        notification["fields"] = fields
    target = field_name.lower()
    for field in fields:
        if isinstance(field, dict) and str(field.get("name") or "").lower() == target:
            field["value"] = value
            return
    fields.append({"name": field_name, "value": value})


def _webhook_has_secret_header(notification: dict[str, Any], expected_secret: str) -> bool:
    if not expected_secret:
        return True
    for fname in ("headers", "customHeaders"):
        val = _get_notification_field(notification, fname)
        if isinstance(val, list):
            for entry in val:
                if isinstance(entry, dict):
                    k = str(entry.get("key") or entry.get("name") or "").lower()
                    v = str(entry.get("value") or "")
                    if k == "x-mm-webhook-secret" and v == expected_secret:
                        return True
        elif isinstance(val, dict):
            for k, v in val.items():
                if str(k).lower() == "x-mm-webhook-secret" and str(v) == expected_secret:
                    return True
    # Also tolerate password/apiKey field matching if user wired via header-less basic/key
    pw = str(_get_notification_field(notification, "password") or "")
    return pw == expected_secret


def _expected_webhook_url(cfg: RuntimeSettings, service_key: str) -> str:
    public_base = (cfg.public_media_medic_url or "http://media-medic:3090").strip().rstrip("/")
    return f"{public_base}/api/webhooks/{service_key}"


def _find_media_medic_webhook(
    notifications: list[dict[str, Any]],
    service_key: str,
) -> Optional[dict[str, Any]]:
    suffix = f"/api/webhooks/{service_key}"
    for item in notifications:
        if not isinstance(item, dict):
            continue
        impl = str(item.get("implementation") or "").lower()
        name = str(item.get("name") or "").strip().lower()
        url_val = str(_get_notification_field(item, "url") or "").strip().rstrip("/").lower()
        if impl == "webhook" and (name == MEDIA_MEDIC_WEBHOOK_NAME.lower() or url_val.endswith(suffix)):
            return item
    return None


def _build_media_medic_webhook_payload(
    cfg: RuntimeSettings,
    service_key: str,
    existing: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    target_url = _expected_webhook_url(cfg, service_key)
    if existing is not None:
        payload = copy.deepcopy(existing)
    else:
        payload = {
            "name": MEDIA_MEDIC_WEBHOOK_NAME,
            "implementation": "Webhook",
            "implementationName": "Webhook",
            "configContract": "WebhookSettings",
            "tags": [],
            "fields": [
                {"name": "url", "value": target_url},
                {"name": "method", "value": 1},
            ],
        }
        if service_key == "radarr":
            payload.update(
                {
                    "onGrab": False,
                    "onDownload": True,
                    "onUpgrade": True,
                    "onRename": False,
                    "onMovieAdded": False,
                    "onMovieDelete": False,
                    "onMovieFileDelete": False,
                    "onMovieFileDeleteForUpgrade": False,
                    "onHealthIssue": False,
                    "onHealthRestored": False,
                    "onApplicationUpdate": False,
                }
            )
        else:
            payload.update(
                {
                    "onGrab": False,
                    "onDownload": True,
                    "onUpgrade": True,
                    "onRename": False,
                    "onSeriesAdd": False,
                    "onSeriesDelete": False,
                    "onEpisodeFileDelete": False,
                    "onEpisodeFileDeleteForUpgrade": False,
                    "onHealthIssue": False,
                    "onHealthRestored": False,
                    "onApplicationUpdate": False,
                }
            )

    payload["name"] = MEDIA_MEDIC_WEBHOOK_NAME
    payload["onDownload"] = True
    payload["onUpgrade"] = True
    payload["onRename"] = False
    _set_notification_field(payload, "url", target_url)
    if _get_notification_field(payload, "method") is None:
        _set_notification_field(payload, "method", 1)

    if cfg.arr_webhook_secret:
        existing_headers = _get_notification_field(payload, "headers")
        header_list: list[dict[str, str]] = []
        if isinstance(existing_headers, list):
            for entry in existing_headers:
                if isinstance(entry, dict) and str(entry.get("key") or "").lower() != "x-mm-webhook-secret":
                    header_list.append(
                        {"key": str(entry.get("key") or ""), "value": str(entry.get("value") or "")}
                    )
        header_list.append({"key": "X-MM-Webhook-Secret", "value": cfg.arr_webhook_secret})
        _set_notification_field(payload, "headers", header_list)

    return payload


def _audit_arr_service(
    service_key: str,
    url: str,
    api_key: str,
    cfg: RuntimeSettings,
    *,
    http_client: Any = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    safe_url = sanitize_url_for_display(url)
    library_type = "movie" if service_key == "radarr" else "tv"

    if not url or not api_key:
        return {
            "service": service_key,
            "configured": False,
            "reachable": False,
            "status": "unconfigured",
            "url": safe_url,
            "version": None,
            "webhook": {"configured": False, "compliant": False},
            "gatekeeper": {
                "compliant": True,
                "mediabrowser_count": 0,
                "violations": [],
            },
            "root_folders": [],
            "naming": None,
            "warnings": [],
            "error": None,
        }

    try:
        base = _validate_http_base_url(url, service_key.capitalize())
    except ValueError as exc:
        return {
            "service": service_key,
            "configured": True,
            "reachable": False,
            "status": "invalid_config",
            "url": safe_url,
            "version": None,
            "webhook": {"configured": False, "compliant": False},
            "gatekeeper": {"compliant": True, "mediabrowser_count": 0, "violations": []},
            "root_folders": [],
            "naming": None,
            "warnings": [],
            "error": str(exc),
        }

    headers = _arr_headers(api_key)
    try:
        sys_resp = _http_request(
            "GET",
            f"{base}/api/v3/system/status",
            headers=headers,
            timeout=timeout,
            http_client=http_client,
        )
        if sys_resp.status_code in {401, 403}:
            return {
                "service": service_key,
                "configured": True,
                "reachable": False,
                "status": "unauthorized",
                "http_status": sys_resp.status_code,
                "url": safe_url,
                "version": None,
                "webhook": {"configured": False, "compliant": False},
                "gatekeeper": {"compliant": True, "mediabrowser_count": 0, "violations": []},
                "root_folders": [],
                "naming": None,
                "warnings": [],
                "error": f"{service_key.capitalize()} rejected API key (HTTP {sys_resp.status_code})",
            }
        if sys_resp.status_code != 200:
            return {
                "service": service_key,
                "configured": True,
                "reachable": False,
                "status": "unreachable",
                "http_status": sys_resp.status_code,
                "url": safe_url,
                "version": None,
                "webhook": {"configured": False, "compliant": False},
                "gatekeeper": {"compliant": True, "mediabrowser_count": 0, "violations": []},
                "root_folders": [],
                "naming": None,
                "warnings": [],
                "error": f"GET /api/v3/system/status returned HTTP {sys_resp.status_code}",
            }

        sys_data = sys_resp.json()
        version = sys_data.get("version") if isinstance(sys_data, dict) else None
        warnings: list[str] = []

        # 1. Inspect notifications (Media Medic webhook + Jellyfin MediaBrowser Connect)
        notif_resp = _http_request(
            "GET",
            f"{base}/api/v3/notification",
            headers=headers,
            timeout=timeout,
            http_client=http_client,
        )
        notifications: list[dict[str, Any]] = []
        if notif_resp.status_code == 200 and isinstance(notif_resp.json(), list):
            notifications = [n for n in notif_resp.json() if isinstance(n, dict)]
        else:
            warnings.append(f"Failed to list notifications (HTTP {notif_resp.status_code})")

        expected_url = _expected_webhook_url(cfg, service_key)
        mm_hook = _find_media_medic_webhook(notifications, service_key)
        if mm_hook is None:
            webhook_status = {
                "configured": False,
                "compliant": False,
                "expected_url": expected_url,
                "actual_url": None,
                "on_download": False,
                "on_upgrade": False,
                "on_rename": False,
                "secret_header_configured": False,
                "issues": ["Media Medic webhook is not configured"],
            }
            warnings.append(f"{service_key.capitalize()} is missing the Media Medic webhook")
        else:
            actual_url = sanitize_url_for_display(str(_get_notification_field(mm_hook, "url") or ""))
            on_dl = bool(mm_hook.get("onDownload"))
            on_up = bool(mm_hook.get("onUpgrade"))
            on_ren = bool(mm_hook.get("onRename"))
            secret_ok = _webhook_has_secret_header(mm_hook, cfg.arr_webhook_secret)
            hook_issues: list[str] = []
            if actual_url.rstrip("/") != expected_url.rstrip("/"):
                hook_issues.append(f"Webhook URL '{actual_url}' differs from expected '{expected_url}'")
            if not on_dl:
                hook_issues.append("onDownload must be true")
            if not on_up:
                hook_issues.append("onUpgrade must be true")
            if on_ren:
                hook_issues.append("onRename must be false to avoid post-swap loops")
            if cfg.arr_webhook_secret and not secret_ok:
                hook_issues.append("X-MM-Webhook-Secret header is missing or mismatched")
            webhook_status = {
                "id": mm_hook.get("id"),
                "name": mm_hook.get("name"),
                "configured": True,
                "compliant": len(hook_issues) == 0,
                "expected_url": expected_url,
                "actual_url": actual_url,
                "on_download": on_dl,
                "on_upgrade": on_up,
                "on_rename": on_ren,
                "secret_header_configured": secret_ok,
                "issues": hook_issues,
            }
            if hook_issues:
                warnings.extend(f"{service_key.capitalize()} webhook: {msg}" for msg in hook_issues)

        # Gatekeeper check on all MediaBrowser (Jellyfin/Emby) Connect integrations
        mb_items = [
            n for n in notifications if str(n.get("implementation") or "").lower() == "mediabrowser"
        ]
        violations: list[dict[str, Any]] = []
        mb_summaries: list[dict[str, Any]] = []
        for mb in mb_items:
            mb_id = mb.get("id")
            mb_name = str(mb.get("name") or "Jellyfin")
            mb_dl = bool(mb.get("onDownload"))
            mb_up = bool(mb.get("onUpgrade"))
            mb_ren = bool(mb.get("onRename"))
            has_violation = mb_dl or mb_up
            mb_summaries.append(
                {
                    "id": mb_id,
                    "name": mb_name,
                    "on_download": mb_dl,
                    "on_upgrade": mb_up,
                    "on_rename": mb_ren,
                    "compliant": not has_violation,
                }
            )
            if has_violation:
                violations.append(
                    {
                        "code": "GATEKEEPER_VIOLATION",
                        "service": service_key,
                        "notification_id": mb_id,
                        "name": mb_name,
                        "on_download": mb_dl,
                        "on_upgrade": mb_up,
                        "on_rename": mb_ren,
                        "detail": (
                            f"{service_key.capitalize()} MediaBrowser Connect '{mb_name}' has "
                            f"onDownload={mb_dl}, onUpgrade={mb_up}; both must be false so Jellyfin "
                            "never indexes un-remuxed intermediate downloads."
                        ),
                    }
                )
            if not mb_ren:
                warnings.append(
                    f"{service_key.capitalize()} MediaBrowser Connect '{mb_name}' has onRename=false (recommended: true)"
                )

        gatekeeper_info = {
            "compliant": len(violations) == 0,
            "mediabrowser_count": len(mb_items),
            "connections": mb_summaries,
            "violations": violations,
        }

        # 2. Sonarr naming check
        naming_info: Optional[dict[str, Any]] = None
        if service_key == "sonarr":
            naming_resp = _http_request(
                "GET",
                f"{base}/api/v3/config/naming",
                headers=headers,
                timeout=timeout,
                http_client=http_client,
            )
            if naming_resp.status_code == 200 and isinstance(naming_resp.json(), dict):
                ndata = naming_resp.json()
                season_fmt = str(ndata.get("seasonFolderFormat") or "")
                zero_padded = "{season:00}" in season_fmt.lower()
                naming_info = {
                    "season_folder_format": season_fmt,
                    "zero_padded": zero_padded,
                    "recommended": CANONICAL_SONARR_SEASON_FORMAT,
                }
                if not zero_padded:
                    warnings.append(
                        f"Sonarr seasonFolderFormat is '{season_fmt}' (recommended: '{CANONICAL_SONARR_SEASON_FORMAT}')"
                    )

        # 3. Root folder ARR_PATH_MAPS check
        rf_resp = _http_request(
            "GET",
            f"{base}/api/v3/rootfolder",
            headers=headers,
            timeout=timeout,
            http_client=http_client,
        )
        root_folder_checks: list[dict[str, Any]] = []
        if rf_resp.status_code == 200 and isinstance(rf_resp.json(), list):
            for rf in rf_resp.json():
                if not isinstance(rf, dict) or not rf.get("path"):
                    continue
                rf_path = str(rf["path"])
                try:
                    test_res = test_arr_path_mapping(
                        rf_path,
                        library_type=library_type,
                        settings=cfg,
                    )
                    # For root folders, directory MUST exist and be writable
                    is_ok = bool(test_res["exists"] and test_res["writable"])
                    rf_status = "PATH_MAP_OK" if is_ok else "PATH_MAP_UNREACHABLE"
                    root_folder_checks.append(
                        {
                            "arr_path": rf_path,
                            "mapped_path": test_res["mapped_path"],
                            "exists": test_res["exists"],
                            "writable": test_res["writable"],
                            "status": rf_status,
                            "detail": (
                                "Translated root directory exists and is writable."
                                if is_ok
                                else "Translated root directory does not exist or is not writable inside Media Medic."
                            ),
                        }
                    )
                    if not is_ok:
                        warnings.append(
                            f"{service_key.capitalize()} root '{rf_path}' -> '{test_res['mapped_path']}' is unreachable or read-only"
                        )
                except ValueError as exc:
                    root_folder_checks.append(
                        {
                            "arr_path": rf_path,
                            "mapped_path": None,
                            "exists": False,
                            "writable": False,
                            "status": "PATH_MAP_UNREACHABLE",
                            "detail": str(exc),
                        }
                    )
                    warnings.append(
                        f"{service_key.capitalize()} root '{rf_path}' failed path-map confinement: {exc}"
                    )

        service_status = "connected"
        if violations:
            service_status = "drift_detected"

        return {
            "service": service_key,
            "configured": True,
            "reachable": True,
            "status": service_status,
            "http_status": 200,
            "url": safe_url,
            "version": version,
            "webhook": webhook_status,
            "gatekeeper": gatekeeper_info,
            "root_folders": root_folder_checks,
            "naming": naming_info,
            "warnings": warnings,
            "error": None,
        }
    except Exception as exc:
        return {
            "service": service_key,
            "configured": True,
            "reachable": False,
            "status": "unreachable",
            "url": safe_url,
            "version": None,
            "webhook": {"configured": False, "compliant": False},
            "gatekeeper": {"compliant": True, "mediabrowser_count": 0, "violations": []},
            "root_folders": [],
            "naming": None,
            "warnings": [],
            "error": f"Connection failed: {type(exc).__name__}",
        }


def _audit_prowlarr(
    cfg: RuntimeSettings,
    *,
    http_client: Any = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    safe_url = sanitize_url_for_display(cfg.prowlarr_url)
    if not cfg.prowlarr_url or not cfg.prowlarr_api_key:
        return {
            "service": "prowlarr",
            "configured": False,
            "reachable": False,
            "status": "unconfigured",
            "url": safe_url,
            "version": None,
            "indexers_total": 0,
            "indexers_enabled": 0,
            "indexers_disabled": 0,
            "error": None,
        }
    try:
        base = _validate_http_base_url(cfg.prowlarr_url, "Prowlarr")
    except ValueError as exc:
        return {
            "service": "prowlarr",
            "configured": True,
            "reachable": False,
            "status": "invalid_config",
            "url": safe_url,
            "version": None,
            "indexers_total": 0,
            "indexers_enabled": 0,
            "indexers_disabled": 0,
            "error": str(exc),
        }

    headers = _arr_headers(cfg.prowlarr_api_key)
    try:
        sys_resp = _http_request(
            "GET",
            f"{base}/api/v1/system/status",
            headers=headers,
            timeout=timeout,
            http_client=http_client,
        )
        if sys_resp.status_code in {401, 403}:
            return {
                "service": "prowlarr",
                "configured": True,
                "reachable": False,
                "status": "unauthorized",
                "http_status": sys_resp.status_code,
                "url": safe_url,
                "version": None,
                "indexers_total": 0,
                "indexers_enabled": 0,
                "indexers_disabled": 0,
                "error": f"Prowlarr rejected API key (HTTP {sys_resp.status_code})",
            }
        if sys_resp.status_code != 200:
            return {
                "service": "prowlarr",
                "configured": True,
                "reachable": False,
                "status": "unreachable",
                "http_status": sys_resp.status_code,
                "url": safe_url,
                "version": None,
                "indexers_total": 0,
                "indexers_enabled": 0,
                "indexers_disabled": 0,
                "error": f"GET /api/v1/system/status returned HTTP {sys_resp.status_code}",
            }

        sys_data = sys_resp.json()
        version = sys_data.get("version") if isinstance(sys_data, dict) else None
        idx_resp = _http_request(
            "GET",
            f"{base}/api/v1/indexer",
            headers=headers,
            timeout=timeout,
            http_client=http_client,
        )
        enabled = 0
        disabled = 0
        if idx_resp.status_code == 200 and isinstance(idx_resp.json(), list):
            for idx in idx_resp.json():
                if not isinstance(idx, dict):
                    continue
                if bool(idx.get("enable")):
                    enabled += 1
                else:
                    disabled += 1
        return {
            "service": "prowlarr",
            "configured": True,
            "reachable": True,
            "status": "connected",
            "http_status": 200,
            "url": safe_url,
            "version": version,
            "indexers_total": enabled + disabled,
            "indexers_enabled": enabled,
            "indexers_disabled": disabled,
            "error": None,
        }
    except Exception as exc:
        return {
            "service": "prowlarr",
            "configured": True,
            "reachable": False,
            "status": "unreachable",
            "url": safe_url,
            "version": None,
            "indexers_total": 0,
            "indexers_enabled": 0,
            "indexers_disabled": 0,
            "error": f"Connection failed: {type(exc).__name__}",
        }


def _audit_sabnzbd(
    cfg: RuntimeSettings,
    *,
    http_client: Any = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    safe_url = sanitize_url_for_display(cfg.sabnzbd_url)
    if not cfg.sabnzbd_url or not cfg.sabnzbd_api_key:
        return {
            "service": "sabnzbd",
            "configured": False,
            "reachable": False,
            "status": "unconfigured",
            "url": safe_url,
            "version": None,
            "queue_slots": 0,
            "error": None,
        }
    try:
        base = _validate_http_base_url(cfg.sabnzbd_url, "SABnzbd")
    except ValueError as exc:
        return {
            "service": "sabnzbd",
            "configured": True,
            "reachable": False,
            "status": "invalid_config",
            "url": safe_url,
            "version": None,
            "queue_slots": 0,
            "error": str(exc),
        }

    try:
        ver_resp = _http_request(
            "GET",
            f"{base}/api",
            params={"mode": "version", "output": "json"},
            timeout=timeout,
            http_client=http_client,
        )
        if ver_resp.status_code != 200:
            return {
                "service": "sabnzbd",
                "configured": True,
                "reachable": False,
                "status": "unreachable",
                "http_status": ver_resp.status_code,
                "url": safe_url,
                "version": None,
                "queue_slots": 0,
                "error": f"SABnzbd version endpoint returned HTTP {ver_resp.status_code}",
            }
        ver_data = ver_resp.json()
        version = ver_data.get("version") if isinstance(ver_data, dict) else None

        queue_resp = _http_request(
            "GET",
            f"{base}/api",
            params={"mode": "queue", "output": "json", "apikey": cfg.sabnzbd_api_key},
            timeout=timeout,
            http_client=http_client,
        )
        if queue_resp.status_code in {401, 403}:
            return {
                "service": "sabnzbd",
                "configured": True,
                "reachable": False,
                "status": "unauthorized",
                "http_status": queue_resp.status_code,
                "url": safe_url,
                "version": version,
                "queue_slots": 0,
                "error": f"SABnzbd rejected API key (HTTP {queue_resp.status_code})",
            }
        q_data = queue_resp.json() if queue_resp.status_code == 200 else {}
        if isinstance(q_data, dict) and q_data.get("status") is False:
            return {
                "service": "sabnzbd",
                "configured": True,
                "reachable": False,
                "status": "unauthorized",
                "http_status": 401,
                "url": safe_url,
                "version": version,
                "queue_slots": 0,
                "error": str(q_data.get("error") or "SABnzbd API key rejected"),
            }
        slots = (
            len((q_data.get("queue") or {}).get("slots") or [])
            if isinstance(q_data, dict) and isinstance(q_data.get("queue"), dict)
            else 0
        )
        return {
            "service": "sabnzbd",
            "configured": True,
            "reachable": True,
            "status": "connected",
            "http_status": 200,
            "url": safe_url,
            "version": version,
            "queue_slots": slots,
            "error": None,
        }
    except Exception as exc:
        return {
            "service": "sabnzbd",
            "configured": True,
            "reachable": False,
            "status": "unreachable",
            "url": safe_url,
            "version": None,
            "queue_slots": 0,
            "error": f"Connection failed: {type(exc).__name__}",
        }


def _audit_qbit(
    cfg: RuntimeSettings,
    *,
    http_client: Any = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    safe_url = sanitize_url_for_display(cfg.qbit_url)
    if not cfg.qbit_url:
        return {
            "service": "qbit",
            "configured": False,
            "reachable": False,
            "status": "unconfigured",
            "flavor": cfg.qbit_flavor,
            "url": safe_url,
            "version": None,
            "error": None,
        }
    try:
        base = _validate_http_base_url(cfg.qbit_url, "qBittorrent/RDT-Client")
    except ValueError as exc:
        return {
            "service": "qbit",
            "configured": True,
            "reachable": False,
            "status": "invalid_config",
            "flavor": cfg.qbit_flavor,
            "url": safe_url,
            "version": None,
            "error": str(exc),
        }

    owns_client = http_client is None and httpx is not None
    client = httpx.Client(timeout=timeout) if owns_client else http_client
    try:
        login_resp = _http_request(
            "POST",
            f"{base}/api/v2/auth/login",
            form_data={
                "username": cfg.qbit_username,
                "password": cfg.qbit_password,
            },
            timeout=timeout,
            http_client=client,
        )
        if login_resp.status_code in {401, 403} or login_resp.text.strip().lower().startswith("fails"):
            return {
                "service": "qbit",
                "configured": True,
                "reachable": False,
                "status": "unauthorized",
                "http_status": login_resp.status_code,
                "flavor": cfg.qbit_flavor,
                "url": safe_url,
                "version": None,
                "error": "qBittorrent/RDT-Client authentication failed",
            }

        cookie_headers: dict[str, str] = {}
        set_cookie = login_resp.headers.get("set-cookie") or login_resp.headers.get("Set-Cookie")
        if set_cookie and client is None:
            cookie_headers["Cookie"] = set_cookie.split(";", 1)[0]

        ver_resp = _http_request(
            "GET",
            f"{base}/api/v2/app/version",
            headers=cookie_headers,
            timeout=timeout,
            http_client=client,
        )
        if ver_resp.status_code in {401, 403}:
            return {
                "service": "qbit",
                "configured": True,
                "reachable": False,
                "status": "unauthorized",
                "http_status": ver_resp.status_code,
                "flavor": cfg.qbit_flavor,
                "url": safe_url,
                "version": None,
                "error": f"Version endpoint returned HTTP {ver_resp.status_code}",
            }
        if ver_resp.status_code != 200:
            return {
                "service": "qbit",
                "configured": True,
                "reachable": False,
                "status": "unreachable",
                "http_status": ver_resp.status_code,
                "flavor": cfg.qbit_flavor,
                "url": safe_url,
                "version": None,
                "error": f"Version endpoint returned HTTP {ver_resp.status_code}",
            }
        version_str = ver_resp.text.strip().strip('"')
        return {
            "service": "qbit",
            "configured": True,
            "reachable": True,
            "status": "connected",
            "http_status": 200,
            "flavor": cfg.qbit_flavor,
            "url": safe_url,
            "version": version_str or None,
            "error": None,
        }
    except Exception as exc:
        return {
            "service": "qbit",
            "configured": True,
            "reachable": False,
            "status": "unreachable",
            "flavor": cfg.qbit_flavor,
            "url": safe_url,
            "version": None,
            "error": f"Connection failed: {type(exc).__name__}",
        }
    finally:
        if owns_client and client is not None:
            client.close()


def audit_stack_health(
    settings: Optional[RuntimeSettings] = None,
    db_path: Optional[Path] = None,
    *,
    http_client: Any = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    """
    Run read-only connectivity, path-map reachability, and Jellyfin Gatekeeper
    compliance checks across all configured stack services.
    Never exposes raw API keys, passwords, or tokens.
    """
    cfg = settings or get_settings()
    _ = db_path  # Reserved for future state enrichment; read-only audit does not mutate DB

    services = {
        "jellyfin": _audit_jellyfin(cfg, http_client=http_client, timeout=timeout),
        "sonarr": _audit_arr_service(
            "sonarr", cfg.sonarr_url, cfg.sonarr_api_key, cfg, http_client=http_client, timeout=timeout
        ),
        "radarr": _audit_arr_service(
            "radarr", cfg.radarr_url, cfg.radarr_api_key, cfg, http_client=http_client, timeout=timeout
        ),
        "prowlarr": _audit_prowlarr(cfg, http_client=http_client, timeout=timeout),
        "sabnzbd": _audit_sabnzbd(cfg, http_client=http_client, timeout=timeout),
        "qbit": _audit_qbit(cfg, http_client=http_client, timeout=timeout),
    }

    gatekeeper_violations: list[dict[str, Any]] = []
    warnings: list[str] = []
    configured_count = 0
    unreachable_count = 0

    for key, svc in services.items():
        if svc.get("configured"):
            configured_count += 1
            if not svc.get("reachable"):
                unreachable_count += 1
        for w in svc.get("warnings") or []:
            warnings.append(str(w))
        gk = svc.get("gatekeeper")
        if isinstance(gk, dict):
            gatekeeper_violations.extend(gk.get("violations") or [])

    gatekeeper_compliant = len(gatekeeper_violations) == 0
    if configured_count == 0:
        overall = "unconfigured"
    elif unreachable_count > 0:
        overall = "degraded"
    elif not gatekeeper_compliant:
        overall = "drift_detected"
    else:
        overall = "healthy"

    return {
        "ok": overall in {"healthy", "unconfigured"},
        "checked_at": _utc_now_iso(),
        "overall_status": overall,
        "gatekeeper_compliant": gatekeeper_compliant,
        "gatekeeper_violations": gatekeeper_violations,
        "warnings": warnings,
        "settings": redact_settings_for_api(cfg),
        "services": services,
    }


def _record_provision_event(
    *,
    db_path: Path,
    dry_run: bool,
    actor: str,
    summary: dict[str, Any],
    status: str,
    error_message: Optional[str] = None,
) -> int:
    init_db(db_path)
    now_iso = _utc_now_iso()
    with db_write_session(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO stack_provision_events (
                created_at, dry_run, actor, summary_json, status, error_message
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                now_iso,
                1 if dry_run else 0,
                (actor or "api").strip()[:64],
                json.dumps(summary),
                status,
                error_message,
            ),
        )
        return int(cur.lastrowid)


def provision_stack(
    settings: Optional[RuntimeSettings] = None,
    db_path: Optional[Path] = None,
    *,
    dry_run: bool = True,
    enforce_gatekeeper: bool = True,
    enforce_webhooks: bool = True,
    normalize_sonarr_seasons: bool = False,
    actor: str = "api",
    http_client: Any = None,
    timeout: float = 8.0,
) -> dict[str, Any]:
    """
    Compute and optionally apply idempotent provisioning updates across Sonarr & Radarr:
      1. Ensure a 'Media Medic' Webhook exists with onDownload=True, onUpgrade=True, onRename=False.
      2. Enforce Jellyfin Gatekeeper on MediaBrowser Connect integrations (onDownload=False, onUpgrade=False, onRename=True).
      3. Optionally normalize Sonarr seasonFolderFormat to 'Season {season:00}'.

    When dry_run=True, performs ZERO POST/PUT requests and returns the exact planned diff.
    Records every run to SQLite `stack_provision_events` without logging secrets.
    """
    cfg = settings or get_settings()
    target_db = db_path or get_db_path()

    actions: list[dict[str, Any]] = []
    service_reports: dict[str, dict[str, Any]] = {}
    errors: list[str] = []

    targets = (
        ("sonarr", cfg.sonarr_url, cfg.sonarr_api_key),
        ("radarr", cfg.radarr_url, cfg.radarr_api_key),
    )

    for service_key, raw_url, api_key in targets:
        if not raw_url or not api_key:
            service_reports[service_key] = {
                "configured": False,
                "status": "unconfigured",
                "actions": [],
            }
            continue

        try:
            base = _validate_http_base_url(raw_url, service_key.capitalize())
        except ValueError as exc:
            err = str(exc)
            errors.append(err)
            service_reports[service_key] = {
                "configured": True,
                "status": "error",
                "error": err,
                "actions": [],
            }
            continue

        headers = _arr_headers(api_key, json_body=True)
        svc_actions: list[dict[str, Any]] = []

        try:
            notif_resp = _http_request(
                "GET",
                f"{base}/api/v3/notification",
                headers=_arr_headers(api_key),
                timeout=timeout,
                http_client=http_client,
            )
            if notif_resp.status_code != 200 or not isinstance(notif_resp.json(), list):
                err = f"{service_key.capitalize()} GET /api/v3/notification failed (HTTP {notif_resp.status_code})"
                errors.append(err)
                service_reports[service_key] = {
                    "configured": True,
                    "status": "error",
                    "error": err,
                    "actions": [],
                }
                continue
            notifications: list[dict[str, Any]] = [
                n for n in notif_resp.json() if isinstance(n, dict)
            ]
        except Exception as exc:
            err = f"{service_key.capitalize()} unreachable: {type(exc).__name__}"
            errors.append(err)
            service_reports[service_key] = {
                "configured": True,
                "status": "unreachable",
                "error": err,
                "actions": [],
            }
            continue

        # --- 1. Media Medic Webhook ---
        if enforce_webhooks:
            expected_url = _expected_webhook_url(cfg, service_key)
            existing_hook = _find_media_medic_webhook(notifications, service_key)
            if existing_hook is None:
                payload = _build_media_medic_webhook_payload(cfg, service_key, None)
                action_item: dict[str, Any] = {
                    "service": service_key,
                    "action": "create_webhook",
                    "target": MEDIA_MEDIC_WEBHOOK_NAME,
                    "changes": {
                        "url": expected_url,
                        "onDownload": True,
                        "onUpgrade": True,
                        "onRename": False,
                        "secret_header": bool(cfg.arr_webhook_secret),
                    },
                    "applied": False,
                    "status": "planned",
                }
                if not dry_run:
                    post_resp = _http_request(
                        "POST",
                        f"{base}/api/v3/notification",
                        headers=headers,
                        json_payload=payload,
                        timeout=timeout,
                        http_client=http_client,
                    )
                    if post_resp.status_code in {200, 201}:
                        action_item["applied"] = True
                        action_item["status"] = "applied"
                        resp_json = post_resp.json()
                        if isinstance(resp_json, dict) and resp_json.get("id") is not None:
                            action_item["resource_id"] = resp_json["id"]
                    else:
                        action_item["status"] = "error"
                        action_item["error"] = f"POST /api/v3/notification returned HTTP {post_resp.status_code}"
                        errors.append(action_item["error"])
                svc_actions.append(action_item)
                actions.append(action_item)
            else:
                cur_url = str(_get_notification_field(existing_hook, "url") or "").strip().rstrip("/")
                cur_dl = bool(existing_hook.get("onDownload"))
                cur_up = bool(existing_hook.get("onUpgrade"))
                cur_ren = bool(existing_hook.get("onRename"))
                secret_ok = _webhook_has_secret_header(existing_hook, cfg.arr_webhook_secret)
                diff: dict[str, Any] = {}
                if cur_url != expected_url.rstrip("/"):
                    diff["url"] = {"from": sanitize_url_for_display(cur_url), "to": expected_url}
                if not cur_dl:
                    diff["onDownload"] = {"from": cur_dl, "to": True}
                if not cur_up:
                    diff["onUpgrade"] = {"from": cur_up, "to": True}
                if cur_ren:
                    diff["onRename"] = {"from": cur_ren, "to": False}
                if cfg.arr_webhook_secret and not secret_ok:
                    diff["secret_header"] = {"from": False, "to": True}

                if diff:
                    hook_id = existing_hook.get("id")
                    payload = _build_media_medic_webhook_payload(cfg, service_key, existing_hook)
                    action_item = {
                        "service": service_key,
                        "action": "update_webhook",
                        "resource_id": hook_id,
                        "target": str(existing_hook.get("name") or MEDIA_MEDIC_WEBHOOK_NAME),
                        "changes": diff,
                        "applied": False,
                        "status": "planned",
                    }
                    if not dry_run:
                        put_url = (
                            f"{base}/api/v3/notification/{hook_id}"
                            if hook_id is not None
                            else f"{base}/api/v3/notification"
                        )
                        put_resp = _http_request(
                            "PUT",
                            put_url,
                            headers=headers,
                            json_payload=payload,
                            timeout=timeout,
                            http_client=http_client,
                        )
                        if put_resp.status_code in {200, 202, 204}:
                            action_item["applied"] = True
                            action_item["status"] = "applied"
                        else:
                            action_item["status"] = "error"
                            action_item["error"] = f"PUT {put_url} returned HTTP {put_resp.status_code}"
                            errors.append(action_item["error"])
                    svc_actions.append(action_item)
                    actions.append(action_item)

        # --- 2. Jellyfin Gatekeeper (MediaBrowser Connect) ---
        if enforce_gatekeeper:
            mb_items = [
                n for n in notifications if str(n.get("implementation") or "").lower() == "mediabrowser"
            ]
            for mb in mb_items:
                mb_id = mb.get("id")
                mb_name = str(mb.get("name") or "Jellyfin")
                cur_dl = bool(mb.get("onDownload"))
                cur_up = bool(mb.get("onUpgrade"))
                cur_ren = bool(mb.get("onRename"))
                diff = {}
                if cur_dl:
                    diff["onDownload"] = {"from": True, "to": False}
                if cur_up:
                    diff["onUpgrade"] = {"from": True, "to": False}
                if not cur_ren:
                    diff["onRename"] = {"from": False, "to": True}
                if diff:
                    updated_mb = copy.deepcopy(mb)
                    updated_mb["onDownload"] = False
                    updated_mb["onUpgrade"] = False
                    updated_mb["onRename"] = True
                    action_item = {
                        "service": service_key,
                        "action": "enforce_jellyfin_gatekeeper",
                        "resource_id": mb_id,
                        "target": mb_name,
                        "changes": diff,
                        "applied": False,
                        "status": "planned",
                    }
                    if not dry_run:
                        put_url = (
                            f"{base}/api/v3/notification/{mb_id}"
                            if mb_id is not None
                            else f"{base}/api/v3/notification"
                        )
                        put_resp = _http_request(
                            "PUT",
                            put_url,
                            headers=headers,
                            json_payload=updated_mb,
                            timeout=timeout,
                            http_client=http_client,
                        )
                        if put_resp.status_code in {200, 202, 204}:
                            action_item["applied"] = True
                            action_item["status"] = "applied"
                        else:
                            action_item["status"] = "error"
                            action_item["error"] = f"PUT {put_url} returned HTTP {put_resp.status_code}"
                            errors.append(action_item["error"])
                    svc_actions.append(action_item)
                    actions.append(action_item)

        # --- 3. Optional Sonarr Season Folder Normalization ---
        if service_key == "sonarr" and normalize_sonarr_seasons:
            try:
                naming_resp = _http_request(
                    "GET",
                    f"{base}/api/v3/config/naming",
                    headers=_arr_headers(api_key),
                    timeout=timeout,
                    http_client=http_client,
                )
                if naming_resp.status_code == 200 and isinstance(naming_resp.json(), dict):
                    naming_data = naming_resp.json()
                    cur_fmt = str(naming_data.get("seasonFolderFormat") or "")
                    if cur_fmt != CANONICAL_SONARR_SEASON_FORMAT:
                        updated_naming = copy.deepcopy(naming_data)
                        updated_naming["seasonFolderFormat"] = CANONICAL_SONARR_SEASON_FORMAT
                        naming_id = naming_data.get("id")
                        action_item = {
                            "service": "sonarr",
                            "action": "normalize_sonarr_season_format",
                            "resource_id": naming_id,
                            "target": "config/naming",
                            "changes": {
                                "seasonFolderFormat": {
                                    "from": cur_fmt,
                                    "to": CANONICAL_SONARR_SEASON_FORMAT,
                                }
                            },
                            "applied": False,
                            "status": "planned",
                        }
                        if not dry_run:
                            put_url = (
                                f"{base}/api/v3/config/naming/{naming_id}"
                                if naming_id is not None
                                else f"{base}/api/v3/config/naming"
                            )
                            put_resp = _http_request(
                                "PUT",
                                put_url,
                                headers=headers,
                                json_payload=updated_naming,
                                timeout=timeout,
                                http_client=http_client,
                            )
                            if put_resp.status_code in {200, 202, 204}:
                                action_item["applied"] = True
                                action_item["status"] = "applied"
                            else:
                                action_item["status"] = "error"
                                action_item["error"] = f"PUT {put_url} returned HTTP {put_resp.status_code}"
                                errors.append(action_item["error"])
                        svc_actions.append(action_item)
                        actions.append(action_item)
            except Exception as exc:
                err = f"Sonarr naming check failed: {type(exc).__name__}"
                errors.append(err)

        service_reports[service_key] = {
            "configured": True,
            "status": "ok" if not any(a.get("status") == "error" for a in svc_actions) else "error",
            "actions": svc_actions,
        }

    applied_count = sum(1 for a in actions if a.get("applied"))
    planned_count = len(actions)
    if errors and applied_count > 0:
        final_status = "partial_error"
    elif errors:
        final_status = "error"
    elif dry_run:
        final_status = "dry_run"
    elif applied_count == 0:
        final_status = "no_changes"
    else:
        final_status = "applied"

    summary_payload = {
        "dry_run": dry_run,
        "enforce_gatekeeper": enforce_gatekeeper,
        "enforce_webhooks": enforce_webhooks,
        "normalize_sonarr_seasons": normalize_sonarr_seasons,
        "planned_count": planned_count,
        "applied_count": applied_count,
        "actions": actions,
        "services": service_reports,
    }
    event_id = _record_provision_event(
        db_path=target_db,
        dry_run=dry_run,
        actor=actor,
        summary=summary_payload,
        status=final_status,
        error_message="; ".join(errors) if errors else None,
    )

    return {
        "ok": len(errors) == 0,
        "event_id": event_id,
        "created_at": _utc_now_iso(),
        "dry_run": dry_run,
        "status": final_status,
        "planned_count": planned_count,
        "applied_count": applied_count,
        "actions": actions,
        "services": service_reports,
        "errors": errors,
    }


def list_stack_provision_history(
    db_path: Optional[Path] = None,
    *,
    limit: int = 50,
) -> dict[str, Any]:
    target_db = db_path or get_db_path()
    init_db(target_db)
    lim = max(1, min(int(limit), 200))
    with db_session(target_db) as conn:
        total = int(
            conn.execute("SELECT COUNT(*) FROM stack_provision_events").fetchone()[0]
        )
        rows = conn.execute(
            """
            SELECT id, created_at, dry_run, actor, summary_json, status, error_message
            FROM stack_provision_events
            ORDER BY id DESC
            LIMIT ?
            """,
            (lim,),
        ).fetchall()

    items: list[dict[str, Any]] = []
    for row in rows:
        try:
            summary = json.loads(row["summary_json"] or "{}")
        except Exception:
            summary = {}
        items.append(
            {
                "id": int(row["id"]),
                "created_at": row["created_at"],
                "dry_run": bool(row["dry_run"]),
                "actor": row["actor"],
                "status": row["status"],
                "error_message": row["error_message"],
                "summary": summary,
            }
        )
    return {"items": items, "total": total}
