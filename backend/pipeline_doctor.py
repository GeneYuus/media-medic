from __future__ import annotations

import copy
import hmac
import shutil
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional, Sequence
from urllib.parse import parse_qs, urlparse

from .config import (
    RuntimeSettings,
    get_settings,
    mask_secret,
    sanitize_url_for_display,
    scrub_secrets,
)
from .db import db_session, get_db_path, init_db
from .stack_provisioner import (
    MEDIA_MEDIC_WEBHOOK_NAME,
    _arr_headers,
    _expected_webhook_url,
    _get_notification_field,
    _http_request,
    _jellyfin_headers,
    _set_notification_field,
    _validate_http_base_url,
)
from .staging_fs import (
    GIB,
    PROTECTED_STAGING_SUBDIRS,
    _scan_directory_metrics,
    scan_remux_work_orphans,
)
from .system_info import _is_dir_writable

CANONICAL_SECRET_HEADER = "X-Media-Medic-Secret"
LEGACY_SECRET_HEADER = "X-MM-Webhook-Secret"

REQUIRED_TRIGGERS_BY_SERVICE: dict[str, tuple[str, ...]] = {
    "radarr": ("onDownload", "onUpgrade"),
    "sonarr": ("onDownload", "onUpgrade", "onImportComplete"),
}

FORBIDDEN_TRIGGERS_BY_SERVICE: dict[str, tuple[str, ...]] = {
    "radarr": ("onRename",),
    "sonarr": ("onRename",),
}

ORPHANED_STAGING_WARN_BYTES = GIB  # 1 GiB threshold per Pass 17 Section 17.4


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _strip_url_query(raw_url: str) -> str:
    cleaned = (raw_url or "").strip()
    if not cleaned:
        return ""
    parsed = urlparse(cleaned)
    if not parsed.scheme or not parsed.netloc:
        return cleaned.rstrip("/")
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}".rstrip("/")


def _is_post_method(method_value: Any) -> bool:
    if method_value is None:
        return False
    if isinstance(method_value, int):
        return method_value == 1
    text = str(method_value).strip().lower()
    return text in {"1", "post"}


def _is_media_medic_webhook(notification: dict[str, Any], service_key: str) -> bool:
    """
    Identify whether an Arr notification entry belongs to Media Medic.
    Strictly scoped to `implementation == "Webhook"` so non-Media-Medic connections
    like `Jellyfin` (`MediaBrowser`), Discord, Telegram, etc. are NEVER matched.
    """
    if not isinstance(notification, dict):
        return False
    impl = str(notification.get("implementation") or "").strip().lower()
    if impl != "webhook":
        return False
    name = str(notification.get("name") or "").strip().lower()
    raw_url = str(_get_notification_field(notification, "url") or "").strip()
    url_no_query = _strip_url_query(raw_url).lower()
    suffix = f"/api/webhooks/{service_key.lower()}"
    return (
        name == MEDIA_MEDIC_WEBHOOK_NAME.lower()
        or "media-medic" in url_no_query
        or url_no_query.endswith(suffix)
    )


def _webhook_matches_secret(notification: dict[str, Any], expected_secret: str) -> bool:
    expected = (expected_secret or "").strip()
    if not expected:
        return True

    headers_val = _get_notification_field(notification, "headers")
    if isinstance(headers_val, list):
        for entry in headers_val:
            if not isinstance(entry, dict):
                continue
            key = str(entry.get("key") or entry.get("name") or "").strip().lower()
            val = str(entry.get("value") or "").strip()
            if key in {"x-media-medic-secret", "x-mm-webhook-secret"} and val:
                if hmac.compare_digest(val, expected):
                    return True
    elif isinstance(headers_val, dict):
        for k, v in headers_val.items():
            key = str(k).strip().lower()
            val = str(v or "").strip()
            if key in {"x-media-medic-secret", "x-mm-webhook-secret"} and val:
                if hmac.compare_digest(val, expected):
                    return True

    raw_url = str(_get_notification_field(notification, "url") or "").strip()
    if raw_url:
        parsed = urlparse(raw_url)
        query_vals = parse_qs(parsed.query).get("secret") or []
        for qv in query_vals:
            if qv and hmac.compare_digest(qv.strip(), expected):
                return True

    return False


def _webhook_has_canonical_secret_header(notification: dict[str, Any], expected_secret: str) -> bool:
    expected = (expected_secret or "").strip()
    if not expected:
        return True
    headers_val = _get_notification_field(notification, "headers")
    if isinstance(headers_val, list):
        for entry in headers_val:
            if not isinstance(entry, dict):
                continue
            key = str(entry.get("key") or entry.get("name") or "").strip().lower()
            val = str(entry.get("value") or "").strip()
            if key == "x-media-medic-secret" and val and hmac.compare_digest(val, expected):
                return True
    return False


def _select_primary_media_medic_webhook(
    mm_hooks: list[dict[str, Any]],
) -> tuple[Optional[dict[str, Any]], list[dict[str, Any]]]:
    if not mm_hooks:
        return None, []

    def _sort_key(item: dict[str, Any]) -> tuple[int, int]:
        is_exact_name = 0 if str(item.get("name") or "").strip().lower() == MEDIA_MEDIC_WEBHOOK_NAME.lower() else 1
        raw_id = item.get("id")
        try:
            numeric_id = int(raw_id) if raw_id is not None else 10**9
        except (TypeError, ValueError):
            numeric_id = 10**9
        return (is_exact_name, numeric_id)

    ordered = sorted(mm_hooks, key=_sort_key)
    return ordered[0], ordered[1:]


def _fetch_webhook_schema_template(
    base_url: str,
    api_key: str,
    *,
    http_client: Any = None,
    timeout: float = 8.0,
) -> Optional[dict[str, Any]]:
    try:
        resp = _http_request(
            "GET",
            f"{base_url}/api/v3/notification/schema",
            headers=_arr_headers(api_key),
            timeout=timeout,
            http_client=http_client,
        )
        if resp.status_code != 200:
            return None
        data = resp.json()
        if not isinstance(data, list):
            return None
        for entry in data:
            if isinstance(entry, dict) and str(entry.get("implementation") or "").strip().lower() == "webhook":
                template = copy.deepcopy(entry)
                template.pop("id", None)
                return template
    except Exception:
        return None
    return None


def _build_doctor_webhook_payload(
    cfg: RuntimeSettings,
    service_key: str,
    *,
    existing: Optional[dict[str, Any]] = None,
    schema_template: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    target_url = _expected_webhook_url(cfg, service_key)
    if existing is not None:
        payload = copy.deepcopy(existing)
    elif schema_template is not None:
        payload = copy.deepcopy(schema_template)
        payload.pop("id", None)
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
                    "onImportComplete": True,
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
    if not payload.get("implementation"):
        payload["implementation"] = "Webhook"
    if not payload.get("implementationName"):
        payload["implementationName"] = "Webhook"
    if not payload.get("configContract"):
        payload["configContract"] = "WebhookSettings"
    if "tags" not in payload or not isinstance(payload.get("tags"), list):
        payload["tags"] = []

    for trigger_name in REQUIRED_TRIGGERS_BY_SERVICE[service_key]:
        payload[trigger_name] = True
    for forbidden_trigger in FORBIDDEN_TRIGGERS_BY_SERVICE[service_key]:
        payload[forbidden_trigger] = False

    _set_notification_field(payload, "url", target_url)
    _set_notification_field(payload, "method", 1)

    effective_secret = cfg.effective_webhook_secret
    if effective_secret:
        existing_headers = _get_notification_field(payload, "headers")
        header_list: list[dict[str, str]] = []
        if isinstance(existing_headers, list):
            for entry in existing_headers:
                if not isinstance(entry, dict):
                    continue
                k = str(entry.get("key") or entry.get("name") or "").strip()
                if k.lower() in {"x-media-medic-secret", "x-mm-webhook-secret"}:
                    continue
                if k:
                    header_list.append({"key": k, "value": str(entry.get("value") or "")})
        header_list.append({"key": CANONICAL_SECRET_HEADER, "value": effective_secret})
        _set_notification_field(payload, "headers", header_list)

    return payload


def _make_check(
    *,
    check_id: str,
    category: str,
    service: str,
    status: str,
    summary: str,
    remediation: Optional[str] = None,
    details: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    return {
        "id": check_id,
        "category": category,
        "service": service,
        "status": status,
        "summary": summary,
        "remediation": remediation if status != "pass" else None,
        "details": details or {},
    }


def _is_jellyfin_mediabrowser_connect(notification: dict[str, Any]) -> bool:
    if not isinstance(notification, dict):
        return False
    impl = str(notification.get("implementation") or "").strip().lower()
    return impl == "mediabrowser"


def _audit_jellyfin_gatekeeper(
    service_key: str,
    notifications: Sequence[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """
    Audit Arr -> Jellyfin (`MediaBrowser`) Connect entries for Gatekeeper compliance:
      - `onDownload` MUST be False
      - `onUpgrade` MUST be False
      - `onRename` is recommended True
    """
    label = service_key.capitalize()
    mb_entries = [n for n in notifications if _is_jellyfin_mediabrowser_connect(n)]
    if not mb_entries:
        details = {
            "service": service_key,
            "present": False,
            "compliant": True,
            "entries": [],
        }
        check = _make_check(
            check_id=f"jellyfin_gatekeeper_{service_key}",
            category="jellyfin_gatekeeper",
            service=service_key,
            status="pass",
            summary=f"{label} has no direct Jellyfin Connect entry (Media Medic handles Jellyfin refresh).",
            details=details,
        )
        return check, {"status": "pass", **details}

    violations: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    entries_summary: list[dict[str, Any]] = []

    for entry in mb_entries:
        on_dl = bool(entry.get("onDownload"))
        on_upg = bool(entry.get("onUpgrade"))
        on_ren = bool(entry.get("onRename"))
        rec = {
            "id": entry.get("id"),
            "name": str(entry.get("name") or "Jellyfin"),
            "onDownload": on_dl,
            "onUpgrade": on_upg,
            "onRename": on_ren,
        }
        entries_summary.append(rec)
        if on_dl or on_upg:
            violations.append(rec)
        elif not on_ren:
            warnings.append(rec)

    if violations:
        status = "fail"
        bad_names = ", ".join(v["name"] for v in violations)
        summary = (
            f"{label} Jellyfin Connect ({bad_names}) has onDownload/onUpgrade enabled, "
            "bypassing Media Medic's remux gatekeeper."
        )
        remediation = (
            "Run POST /api/doctor/sync-arr-webhooks?fix_jellyfin_gatekeeper=true "
            "(or Stack Provisioner) to set onDownload=False, onUpgrade=False, onRename=True."
        )
    elif warnings:
        status = "warn"
        warn_names = ", ".join(w["name"] for w in warnings)
        summary = f"{label} Jellyfin Connect ({warn_names}) has onRename=False."
        remediation = (
            "Run POST /api/doctor/sync-arr-webhooks?fix_jellyfin_gatekeeper=true "
            "to enable onRename=True while keeping onDownload=False and onUpgrade=False."
        )
    else:
        status = "pass"
        summary = (
            f"{label} Jellyfin Gatekeeper is compliant "
            "(onDownload=False, onUpgrade=False, onRename=True)."
        )
        remediation = None

    details = {
        "service": service_key,
        "present": True,
        "compliant": status == "pass",
        "entries": entries_summary,
        "violation_count": len(violations),
        "warning_count": len(warnings),
    }
    check = _make_check(
        check_id=f"jellyfin_gatekeeper_{service_key}",
        category="jellyfin_gatekeeper",
        service=service_key,
        status=status,
        summary=summary,
        remediation=remediation,
        details=details,
    )
    return check, {"status": status, **details}


def _fetch_arr_remote_path_mappings(
    base_url: str,
    api_key: str,
    *,
    http_client: Any = None,
    timeout: float = 5.0,
) -> list[dict[str, Any]]:
    """Best-effort query of Sonarr/Radarr `/api/v3/remotepathmapping` (returns [] on 404/error)."""
    try:
        resp = _http_request(
            "GET",
            f"{base_url}/api/v3/remotepathmapping",
            headers=_arr_headers(api_key),
            timeout=timeout,
            http_client=http_client,
        )
        if resp.status_code != 200:
            return []
        data = resp.json()
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
    except Exception:
        return []
    return []


def _check_arr_and_webhooks(
    service_key: str,
    raw_url: str,
    api_key: str,
    cfg: RuntimeSettings,
    *,
    http_client: Any = None,
    timeout: float = 5.0,
) -> tuple[
    dict[str, Any],
    dict[str, Any],
    dict[str, Any],
    dict[str, Any],
    Optional[dict[str, Any]],
    Optional[dict[str, Any]],
    list[dict[str, Any]],
]:
    label = service_key.capitalize()
    env_prefix = service_key.upper()
    safe_url = sanitize_url_for_display(raw_url)
    expected_url = _expected_webhook_url(cfg, service_key)

    if not raw_url or not api_key:
        conn_check = _make_check(
            check_id=f"arr_connectivity_{service_key}",
            category="arr_connectivity",
            service=service_key,
            status="fail",
            summary=f"{label} URL or API key is not configured.",
            remediation=f"Set {env_prefix}_URL and {env_prefix}_API_KEY in .env.",
            details={"configured": False, "reachable": False, "url": safe_url},
        )
        hook_check = _make_check(
            check_id=f"webhook_parity_{service_key}",
            category="webhook_parity",
            service=service_key,
            status="fail",
            summary=f"Cannot audit {label} webhooks until {label} connectivity is configured.",
            remediation=f"Configure {env_prefix}_URL and {env_prefix}_API_KEY, then run POST /api/doctor/sync-arr-webhooks.",
            details={"configured": False, "expected_url": expected_url, "matching_count": 0},
        )
        return (
            conn_check,
            hook_check,
            {"configured": False, "reachable": False, "status": "fail", "url": safe_url, "version": None},
            {"status": "fail", "expected_url": expected_url, "matching_count": 0, "duplicate_count": 0},
            None,
            None,
            [],
        )

    try:
        base = _validate_http_base_url(raw_url, label)
    except ValueError as exc:
        err_msg = scrub_secrets(str(exc), settings=cfg, extra_secrets=(api_key,))
        conn_check = _make_check(
            check_id=f"arr_connectivity_{service_key}",
            category="arr_connectivity",
            service=service_key,
            status="fail",
            summary=err_msg,
            remediation=f"Set {env_prefix}_URL to a valid http:// or https:// base URL.",
            details={"configured": True, "reachable": False, "url": safe_url},
        )
        hook_check = _make_check(
            check_id=f"webhook_parity_{service_key}",
            category="webhook_parity",
            service=service_key,
            status="fail",
            summary=f"Cannot audit {label} webhooks due to invalid {label} URL.",
            remediation=f"Fix {env_prefix}_URL and re-run GET /api/doctor.",
            details={"configured": True, "expected_url": expected_url, "matching_count": 0},
        )
        return (
            conn_check,
            hook_check,
            {"configured": True, "reachable": False, "status": "fail", "url": safe_url, "error": err_msg},
            {"status": "fail", "expected_url": expected_url, "matching_count": 0, "duplicate_count": 0},
            None,
            None,
            [],
        )

    headers = _arr_headers(api_key)
    try:
        sys_resp = _http_request(
            "GET",
            f"{base}/api/v3/system/status",
            headers=headers,
            timeout=timeout,
            http_client=http_client,
        )
    except Exception as exc:
        err_msg = scrub_secrets(f"{label} unreachable: {exc}", settings=cfg, extra_secrets=(api_key,))
        conn_check = _make_check(
            check_id=f"arr_connectivity_{service_key}",
            category="arr_connectivity",
            service=service_key,
            status="fail",
            summary=f"{label} is unreachable at {safe_url}.",
            remediation=f"Verify the {label} container is running and reachable from media-medic at {safe_url}.",
            details={"configured": True, "reachable": False, "url": safe_url, "error": err_msg},
        )
        hook_check = _make_check(
            check_id=f"webhook_parity_{service_key}",
            category="webhook_parity",
            service=service_key,
            status="fail",
            summary=f"Skipped {label} webhook parity audit because {label} is unreachable.",
            remediation=f"Restore connectivity to {label} and re-run GET /api/doctor.",
            details={"expected_url": expected_url, "matching_count": 0},
        )
        return (
            conn_check,
            hook_check,
            {"configured": True, "reachable": False, "status": "fail", "url": safe_url, "error": err_msg},
            {"status": "fail", "expected_url": expected_url, "matching_count": 0, "duplicate_count": 0},
            None,
            None,
            [],
        )

    if sys_resp.status_code in {401, 403}:
        conn_check = _make_check(
            check_id=f"arr_connectivity_{service_key}",
            category="arr_connectivity",
            service=service_key,
            status="fail",
            summary=f"{label} rejected API key (HTTP {sys_resp.status_code}).",
            remediation=f"Update {env_prefix}_API_KEY to match {label} Settings -> General -> Security -> API Key.",
            details={"configured": True, "reachable": False, "http_status": sys_resp.status_code, "url": safe_url},
        )
        hook_check = _make_check(
            check_id=f"webhook_parity_{service_key}",
            category="webhook_parity",
            service=service_key,
            status="fail",
            summary=f"Cannot audit {label} webhooks because API key authentication failed.",
            remediation=f"Fix {env_prefix}_API_KEY and re-run GET /api/doctor.",
            details={"expected_url": expected_url, "matching_count": 0},
        )
        return (
            conn_check,
            hook_check,
            {
                "configured": True,
                "reachable": False,
                "status": "fail",
                "http_status": sys_resp.status_code,
                "url": safe_url,
            },
            {"status": "fail", "expected_url": expected_url, "matching_count": 0, "duplicate_count": 0},
            None,
            None,
            [],
        )

    if sys_resp.status_code != 200:
        conn_check = _make_check(
            check_id=f"arr_connectivity_{service_key}",
            category="arr_connectivity",
            service=service_key,
            status="fail",
            summary=f"{label} status endpoint returned HTTP {sys_resp.status_code}.",
            remediation=f"Inspect {label} logs and confirm {safe_url}/api/v3/system/status returns HTTP 200.",
            details={"configured": True, "reachable": False, "http_status": sys_resp.status_code, "url": safe_url},
        )
        hook_check = _make_check(
            check_id=f"webhook_parity_{service_key}",
            category="webhook_parity",
            service=service_key,
            status="fail",
            summary=f"Skipped {label} webhook parity audit due to HTTP {sys_resp.status_code} from {label}.",
            remediation=f"Restore {label} health and re-run GET /api/doctor.",
            details={"expected_url": expected_url, "matching_count": 0},
        )
        return (
            conn_check,
            hook_check,
            {
                "configured": True,
                "reachable": False,
                "status": "fail",
                "http_status": sys_resp.status_code,
                "url": safe_url,
            },
            {"status": "fail", "expected_url": expected_url, "matching_count": 0, "duplicate_count": 0},
            None,
            None,
            [],
        )

    sys_data = sys_resp.json()
    version = sys_data.get("version") if isinstance(sys_data, dict) else None
    conn_check = _make_check(
        check_id=f"arr_connectivity_{service_key}",
        category="arr_connectivity",
        service=service_key,
        status="pass",
        summary=f"{label} is reachable and API key is valid" + (f" (v{version})." if version else "."),
        details={"configured": True, "reachable": True, "url": safe_url, "version": version},
    )
    service_summary = {
        "configured": True,
        "reachable": True,
        "status": "pass",
        "url": safe_url,
        "version": version,
    }

    remote_mappings = _fetch_arr_remote_path_mappings(
        base, api_key, http_client=http_client, timeout=timeout
    )

    # Audit notifications for webhook parity + Jellyfin Gatekeeper
    try:
        notif_resp = _http_request(
            "GET",
            f"{base}/api/v3/notification",
            headers=headers,
            timeout=timeout,
            http_client=http_client,
        )
    except Exception as exc:
        err_msg = scrub_secrets(f"Failed to query {label} notifications: {exc}", settings=cfg, extra_secrets=(api_key,))
        hook_check = _make_check(
            check_id=f"webhook_parity_{service_key}",
            category="webhook_parity",
            service=service_key,
            status="fail",
            summary=f"Could not fetch {label} notifications.",
            remediation=f"Verify {label} /api/v3/notification is accessible, then re-run GET /api/doctor.",
            details={"expected_url": expected_url, "error": err_msg},
        )
        return (
            conn_check,
            hook_check,
            service_summary,
            {"status": "fail", "expected_url": expected_url, "error": err_msg},
            None,
            None,
            remote_mappings,
        )

    if notif_resp.status_code != 200 or not isinstance(notif_resp.json(), list):
        hook_check = _make_check(
            check_id=f"webhook_parity_{service_key}",
            category="webhook_parity",
            service=service_key,
            status="fail",
            summary=f"{label} GET /api/v3/notification returned HTTP {notif_resp.status_code}.",
            remediation=f"Check {label} API permissions and re-run GET /api/doctor.",
            details={"expected_url": expected_url, "http_status": notif_resp.status_code},
        )
        return (
            conn_check,
            hook_check,
            service_summary,
            {"status": "fail", "expected_url": expected_url, "http_status": notif_resp.status_code},
            None,
            None,
            remote_mappings,
        )

    notifications = [n for n in notif_resp.json() if isinstance(n, dict)]
    gk_check, gk_summary = _audit_jellyfin_gatekeeper(service_key, notifications)
    mm_hooks = [n for n in notifications if _is_media_medic_webhook(n, service_key)]
    primary, duplicates = _select_primary_media_medic_webhook(mm_hooks)

    fail_reasons: list[str] = []
    warn_reasons: list[str] = []

    if primary is None:
        fail_reasons.append(f"Missing Media Medic webhook pointing to {expected_url}")
        hook_details: dict[str, Any] = {
            "expected_url": expected_url,
            "actual_url": None,
            "matching_count": 0,
            "duplicate_count": 0,
            "duplicate_ids": [],
            "required_triggers": list(REQUIRED_TRIGGERS_BY_SERVICE[service_key]),
            "missing_triggers": list(REQUIRED_TRIGGERS_BY_SERVICE[service_key]),
            "method_is_post": False,
            "secret_ok": not bool(cfg.effective_webhook_secret),
            "issues": fail_reasons,
        }
        hook_check = _make_check(
            check_id=f"webhook_parity_{service_key}",
            category="webhook_parity",
            service=service_key,
            status="fail",
            summary=f"{label} is missing the Media Medic webhook.",
            remediation="Run POST /api/doctor/sync-arr-webhooks to create the Media Medic webhook automatically.",
            details=hook_details,
        )
        return (
            conn_check,
            hook_check,
            service_summary,
            {"status": "fail", **hook_details},
            gk_check,
            gk_summary,
            remote_mappings,
        )

    raw_hook_url = str(_get_notification_field(primary, "url") or "").strip()
    actual_url_clean = sanitize_url_for_display(_strip_url_query(raw_hook_url))
    method_val = _get_notification_field(primary, "method")
    method_is_post = _is_post_method(method_val)
    required_triggers = REQUIRED_TRIGGERS_BY_SERVICE[service_key]
    forbidden_triggers = FORBIDDEN_TRIGGERS_BY_SERVICE[service_key]
    trigger_states = {t: bool(primary.get(t)) for t in (*required_triggers, *forbidden_triggers)}
    missing_triggers = [t for t in required_triggers if not bool(primary.get(t))]
    forbidden_enabled = [t for t in forbidden_triggers if bool(primary.get(t))]
    secret_ok = _webhook_matches_secret(primary, cfg.effective_webhook_secret)

    if duplicates:
        fail_reasons.append(
            f"Found {len(duplicates)} duplicate Media Medic webhook(s) (ids: {[d.get('id') for d in duplicates]})"
        )
    if actual_url_clean.rstrip("/").lower() != expected_url.rstrip("/").lower():
        fail_reasons.append(f"Webhook URL '{actual_url_clean}' does not match expected '{expected_url}'")
    if not method_is_post:
        fail_reasons.append(f"Webhook HTTP method must be POST (1), found {method_val!r}")
    if missing_triggers:
        fail_reasons.append(f"Missing required triggers: {', '.join(missing_triggers)}")
    if forbidden_enabled:
        fail_reasons.append(
            f"Forbidden trigger(s) enabled (must be False): {', '.join(forbidden_enabled)}"
        )
    if cfg.effective_webhook_secret and not secret_ok:
        fail_reasons.append("Webhook is missing or has a mismatched MM_WEBHOOK_SECRET header/query secret")

    if str(primary.get("name") or "").strip() != MEDIA_MEDIC_WEBHOOK_NAME:
        warn_reasons.append(
            f"Webhook is named '{primary.get('name')}' instead of canonical '{MEDIA_MEDIC_WEBHOOK_NAME}'"
        )

    hook_status = "fail" if fail_reasons else ("warn" if warn_reasons else "pass")
    if hook_status == "pass":
        summary = f"{label} has a single compliant Media Medic webhook."
        remediation = None
    elif duplicates:
        summary = f"{label} has {len(mm_hooks)} Media Medic webhooks ({len(duplicates)} duplicate)."
        remediation = "Run POST /api/doctor/sync-arr-webhooks to remove duplicates and normalize triggers."
    elif fail_reasons:
        summary = f"{label} Media Medic webhook has configuration drift: {'; '.join(fail_reasons)}."
        remediation = "Run POST /api/doctor/sync-arr-webhooks to repair webhook URL, triggers, and secret header."
    else:
        summary = f"{label} Media Medic webhook works but has minor naming drift: {'; '.join(warn_reasons)}."
        remediation = "Run POST /api/doctor/sync-arr-webhooks to normalize webhook naming."

    hook_details = {
        "id": primary.get("id"),
        "name": primary.get("name"),
        "expected_url": expected_url,
        "actual_url": actual_url_clean,
        "matching_count": len(mm_hooks),
        "duplicate_count": len(duplicates),
        "duplicate_ids": [d.get("id") for d in duplicates],
        "method_is_post": method_is_post,
        "triggers": trigger_states,
        "missing_triggers": missing_triggers,
        "forbidden_triggers_enabled": forbidden_enabled,
        "secret_ok": secret_ok,
        "issues": fail_reasons + warn_reasons,
    }
    hook_check = _make_check(
        check_id=f"webhook_parity_{service_key}",
        category="webhook_parity",
        service=service_key,
        status=hook_status,
        summary=summary,
        remediation=remediation,
        details=hook_details,
    )
    return (
        conn_check,
        hook_check,
        service_summary,
        {"status": hook_status, **hook_details},
        gk_check,
        gk_summary,
        remote_mappings,
    )


def _check_jellyfin(
    cfg: RuntimeSettings,
    *,
    http_client: Any = None,
    timeout: float = 5.0,
) -> tuple[dict[str, Any], dict[str, Any]]:
    safe_url = sanitize_url_for_display(cfg.jellyfin_url)
    if not cfg.jellyfin_url or not cfg.jellyfin_api_key:
        check = _make_check(
            check_id="jellyfin",
            category="jellyfin",
            service="jellyfin",
            status="fail",
            summary="Jellyfin URL or API key is not configured.",
            remediation="Set JELLYFIN_URL (e.g. http://jellyfin:8096) and JELLYFIN_API_KEY in .env.",
            details={"configured": False, "reachable": False, "url": safe_url},
        )
        return check, {"configured": False, "reachable": False, "status": "fail", "url": safe_url}

    try:
        base = _validate_http_base_url(cfg.jellyfin_url, "Jellyfin")
    except ValueError as exc:
        err_msg = scrub_secrets(str(exc), settings=cfg, extra_secrets=(cfg.jellyfin_api_key,))
        check = _make_check(
            check_id="jellyfin",
            category="jellyfin",
            service="jellyfin",
            status="fail",
            summary=err_msg,
            remediation="Set JELLYFIN_URL to a valid http:// or https:// base URL.",
            details={"configured": True, "reachable": False, "url": safe_url},
        )
        return check, {"configured": True, "reachable": False, "status": "fail", "url": safe_url, "error": err_msg}

    try:
        resp = _http_request(
            "GET",
            f"{base}/System/Info",
            headers=_jellyfin_headers(cfg.jellyfin_api_key),
            timeout=timeout,
            http_client=http_client,
        )
    except Exception as exc:
        err_msg = scrub_secrets(f"Jellyfin unreachable: {exc}", settings=cfg, extra_secrets=(cfg.jellyfin_api_key,))
        check = _make_check(
            check_id="jellyfin",
            category="jellyfin",
            service="jellyfin",
            status="fail",
            summary=f"Jellyfin is unreachable at {safe_url}.",
            remediation=f"Confirm Jellyfin is running and reachable from media-medic at {safe_url}.",
            details={"configured": True, "reachable": False, "url": safe_url, "error": err_msg},
        )
        return check, {"configured": True, "reachable": False, "status": "fail", "url": safe_url, "error": err_msg}

    if resp.status_code in {401, 403}:
        check = _make_check(
            check_id="jellyfin",
            category="jellyfin",
            service="jellyfin",
            status="fail",
            summary=f"Jellyfin rejected API key (HTTP {resp.status_code}).",
            remediation="Verify JELLYFIN_API_KEY in Jellyfin Dashboard -> API Keys.",
            details={"configured": True, "reachable": False, "http_status": resp.status_code, "url": safe_url},
        )
        return check, {
            "configured": True,
            "reachable": False,
            "status": "fail",
            "http_status": resp.status_code,
            "url": safe_url,
        }

    if resp.status_code != 200:
        check = _make_check(
            check_id="jellyfin",
            category="jellyfin",
            service="jellyfin",
            status="fail",
            summary=f"Jellyfin /System/Info returned HTTP {resp.status_code}.",
            remediation="Check Jellyfin server logs and verify JELLYFIN_URL points to the Jellyfin API.",
            details={"configured": True, "reachable": False, "http_status": resp.status_code, "url": safe_url},
        )
        return check, {
            "configured": True,
            "reachable": False,
            "status": "fail",
            "http_status": resp.status_code,
            "url": safe_url,
        }

    info = resp.json() if isinstance(resp.json(), dict) else {}
    version = info.get("Version")
    server_name = info.get("ServerName")
    check = _make_check(
        check_id="jellyfin",
        category="jellyfin",
        service="jellyfin",
        status="pass",
        summary=f"Jellyfin is reachable and API key is valid" + (f" (v{version})." if version else "."),
        details={
            "configured": True,
            "reachable": True,
            "url": safe_url,
            "version": version,
            "server_name": server_name,
        },
    )
    return check, {
        "configured": True,
        "reachable": True,
        "status": "pass",
        "url": safe_url,
        "version": version,
        "server_name": server_name,
    }


def _check_downloader_heartbeats(
    cfg: RuntimeSettings,
    db_path: Path,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    init_db(db_path)
    health_rows: dict[str, dict[str, Any]] = {}
    seen_rows: dict[str, str] = {}

    with db_session(db_path) as conn:
        try:
            for row in conn.execute(
                """
                SELECT source, last_test_at, last_event_at, last_event_type, test_count, updated_at
                FROM webhook_source_health
                WHERE source IN ('sabnzbd', 'rdtclient', 'qbit', 'qbittorrent')
                """
            ).fetchall():
                health_rows[str(row["source"]).lower()] = dict(row)
        except sqlite3.OperationalError:
            pass

        try:
            for row in conn.execute(
                """
                SELECT LOWER(client_type) AS client_key, MAX(updated_at) AS last_seen
                FROM download_bridge_seen
                WHERE LOWER(client_type) IN ('sabnzbd', 'rdtclient', 'qbit', 'qbittorrent')
                GROUP BY LOWER(client_type)
                """
            ).fetchall():
                if row["last_seen"]:
                    seen_rows[str(row["client_key"])] = str(row["last_seen"])
        except sqlite3.OperationalError:
            pass

    auth_configured = bool(cfg.effective_webhook_secret)
    auth_source = cfg.webhook_secret_source
    checks: list[dict[str, Any]] = []
    heartbeats: dict[str, dict[str, Any]] = {}

    client_specs = (
        ("sabnzbd", ("sabnzbd",)),
        ("rdtclient", ("rdtclient", "qbit", "qbittorrent")),
    )
    for client_key, aliases in client_specs:
        last_seen_at: Optional[str] = None
        last_event_type: Optional[str] = None
        source_table: Optional[str] = None

        for alias in aliases:
            hr = health_rows.get(alias)
            if hr:
                ts = hr.get("last_event_at") or hr.get("last_test_at") or hr.get("updated_at")
                if ts and (last_seen_at is None or str(ts) > last_seen_at):
                    last_seen_at = str(ts)
                    last_event_type = hr.get("last_event_type")
                    source_table = "webhook_source_health"

        if last_seen_at is None:
            for alias in aliases:
                ts = seen_rows.get(alias)
                if ts and (last_seen_at is None or ts > last_seen_at):
                    last_seen_at = ts
                    last_event_type = "download_bridge_seen"
                    source_table = "download_bridge_seen"

        status = "pass" if last_seen_at else "warn"
        details = {
            "client": client_key,
            "last_seen_at": last_seen_at,
            "last_event_type": last_event_type,
            "source": source_table,
            "auth_configured": auth_configured,
            "auth_source": auth_source,
            "hook_script_url": f"/api/pipeline/hook-scripts/{client_key}",
        }
        heartbeats[client_key] = {"status": status, **details}

        if status == "pass":
            summary = f"{client_key} completion hook last seen at {last_seen_at}."
            remediation = None
        else:
            summary = f"No completion hook heartbeat recorded yet for {client_key}."
            remediation = (
                f"Download and install the hook script from GET /api/pipeline/hook-scripts/{client_key} "
                f"in {client_key}, then complete a test download or post a hook ping."
            )

        checks.append(
            _make_check(
                check_id=f"heartbeat_{client_key}",
                category="downloader_heartbeat",
                service=client_key,
                status=status,
                summary=summary,
                remediation=remediation,
                details=details,
            )
        )

    return checks, heartbeats


def _default_mount_targets(cfg: RuntimeSettings) -> list[tuple[str, Path]]:
    return [
        ("staging", cfg.staging_root),
        ("remux_work", cfg.remux_work_root),
        ("remux_out", cfg.remux_out_root),
        ("movies", cfg.movies_root),
        ("tv", cfg.tv_root),
        ("music", cfg.music_root),
        ("jellyfin_music", cfg.jellyfin_music_root),
    ]


def _check_mounts(
    cfg: RuntimeSettings,
    *,
    mount_paths: Optional[Sequence[tuple[str, Path]]] = None,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    targets = list(mount_paths) if mount_paths is not None else _default_mount_targets(cfg)
    checks: list[dict[str, Any]] = []
    mounts_map: dict[str, dict[str, Any]] = {}

    for mount_key, raw_path in targets:
        path_obj = Path(raw_path)
        exists = path_obj.exists()
        is_dir = path_obj.is_dir() if exists else False
        writable = _is_dir_writable(path_obj) if is_dir else False

        if exists and is_dir and writable:
            status = "pass"
            summary = f"Mount '{path_obj.as_posix()}' exists and is writable."
            remediation = None
        elif not exists:
            status = "fail"
            summary = f"Mount '{path_obj.as_posix()}' does not exist."
            remediation = f"Ensure '{path_obj.as_posix()}' is volume-mounted (rw) into the media-medic container."
        elif not is_dir:
            status = "fail"
            summary = f"Mount '{path_obj.as_posix()}' is not a directory."
            remediation = f"Verify the host bind-mount for '{path_obj.as_posix()}' points to a directory."
        else:
            status = "fail"
            summary = f"Mount '{path_obj.as_posix()}' exists but is not writable."
            remediation = f"Update Docker volume permissions so '{path_obj.as_posix()}' is mounted read-write (rw)."

        entry = {
            "name": mount_key,
            "path": path_obj.as_posix(),
            "exists": exists,
            "is_dir": is_dir,
            "writable": writable,
            "status": status,
        }
        mounts_map[mount_key] = entry
        checks.append(
            _make_check(
                check_id=f"mount_{mount_key}",
                category="mounts",
                service=mount_key,
                status=status,
                summary=summary,
                remediation=remediation,
                details=entry,
            )
        )

    return checks, mounts_map


def _check_webhook_secret(cfg: RuntimeSettings) -> tuple[dict[str, Any], dict[str, Any]]:
    effective = cfg.effective_webhook_secret
    source = cfg.webhook_secret_source
    hint = mask_secret(effective)
    if effective:
        details = {
            "configured": True,
            "source": source,
            "hint": hint,
            "accepted_headers": [CANONICAL_SECRET_HEADER, LEGACY_SECRET_HEADER],
            "query_param": "secret",
        }
        check = _make_check(
            check_id="webhook_secret",
            category="auth",
            service="webhook_auth",
            status="pass",
            summary=f"Shared webhook secret authentication is enabled via {source}.",
            details=details,
        )
        return check, {"status": "pass", **details}

    details = {
        "configured": False,
        "source": None,
        "hint": None,
        "accepted_headers": [CANONICAL_SECRET_HEADER, LEGACY_SECRET_HEADER],
        "query_param": "secret",
    }
    check = _make_check(
        check_id="webhook_secret",
        category="auth",
        service="webhook_auth",
        status="warn",
        summary="MM_WEBHOOK_SECRET is unset; /api/webhooks/* and /api/hooks/* are open on the local network.",
        remediation=(
            "Set MM_WEBHOOK_SECRET in media-medic and downloader containers, then run "
            "POST /api/doctor/sync-arr-webhooks to attach X-Media-Medic-Secret to Sonarr and Radarr."
        ),
        details=details,
    )
    return check, {"status": "warn", **details}


def _check_optional_companion_service(
    *,
    service_key: str,
    label: str,
    raw_url: str,
    api_key: str,
    status_path: str,
    header_name: str,
    env_url_var: str,
    env_key_var: str,
    cfg: RuntimeSettings,
    http_client: Any = None,
    timeout: float = 5.0,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Reachability + auth audit for optional stack services (Prowlarr Step 2, Bazarr Step 9)."""
    safe_url = sanitize_url_for_display(raw_url)
    if not raw_url and not api_key:
        details = {"configured": False, "optional": True, "reachable": False, "url": ""}
        check = _make_check(
            check_id=service_key,
            category=service_key,
            service=service_key,
            status="pass",
            summary=f"{label} is not configured (optional).",
            details=details,
        )
        return check, {"status": "pass", **details}

    if not raw_url or not api_key:
        details = {"configured": False, "optional": True, "reachable": False, "url": safe_url}
        check = _make_check(
            check_id=service_key,
            category=service_key,
            service=service_key,
            status="warn",
            summary=f"{label} is partially configured (missing {env_url_var if not raw_url else env_key_var}).",
            remediation=f"Set both {env_url_var} and {env_key_var} in .env, or leave both empty.",
            details=details,
        )
        return check, {"status": "warn", **details}

    try:
        base = _validate_http_base_url(raw_url, label)
    except ValueError as exc:
        err_msg = scrub_secrets(str(exc), settings=cfg, extra_secrets=(api_key,))
        check = _make_check(
            check_id=service_key,
            category=service_key,
            service=service_key,
            status="fail",
            summary=err_msg,
            remediation=f"Set {env_url_var} to a valid http:// or https:// base URL.",
            details={"configured": True, "reachable": False, "url": safe_url},
        )
        return check, {"configured": True, "reachable": False, "status": "fail", "url": safe_url, "error": err_msg}

    try:
        resp = _http_request(
            "GET",
            f"{base}{status_path}",
            headers={header_name: api_key, "Accept": "application/json"},
            timeout=timeout,
            http_client=http_client,
        )
    except Exception as exc:
        err_msg = scrub_secrets(f"{label} unreachable: {exc}", settings=cfg, extra_secrets=(api_key,))
        check = _make_check(
            check_id=service_key,
            category=service_key,
            service=service_key,
            status="fail",
            summary=f"{label} is unreachable at {safe_url}.",
            remediation=f"Verify the {label} container is running and reachable at {safe_url}.",
            details={"configured": True, "reachable": False, "url": safe_url, "error": err_msg},
        )
        return check, {"configured": True, "reachable": False, "status": "fail", "url": safe_url, "error": err_msg}

    if resp.status_code in {401, 403}:
        check = _make_check(
            check_id=service_key,
            category=service_key,
            service=service_key,
            status="fail",
            summary=f"{label} rejected API key (HTTP {resp.status_code}).",
            remediation=f"Update {env_key_var} to match {label}'s API key.",
            details={"configured": True, "reachable": False, "http_status": resp.status_code, "url": safe_url},
        )
        return check, {
            "configured": True,
            "reachable": False,
            "status": "fail",
            "http_status": resp.status_code,
            "url": safe_url,
        }

    if resp.status_code != 200:
        check = _make_check(
            check_id=service_key,
            category=service_key,
            service=service_key,
            status="fail",
            summary=f"{label} status endpoint returned HTTP {resp.status_code}.",
            remediation=f"Inspect {label} logs and confirm {safe_url}{status_path} returns HTTP 200.",
            details={"configured": True, "reachable": False, "http_status": resp.status_code, "url": safe_url},
        )
        return check, {
            "configured": True,
            "reachable": False,
            "status": "fail",
            "http_status": resp.status_code,
            "url": safe_url,
        }

    body = resp.json() if isinstance(resp.json(), dict) else {}
    version = body.get("version") or (
        (body.get("data") or {}).get("bazarr_version")
        if isinstance(body.get("data"), dict)
        else None
    )
    check = _make_check(
        check_id=service_key,
        category=service_key,
        service=service_key,
        status="pass",
        summary=f"{label} is reachable and API key is valid" + (f" (v{version})." if version else "."),
        details={"configured": True, "reachable": True, "url": safe_url, "version": version},
    )
    return check, {
        "configured": True,
        "reachable": True,
        "status": "pass",
        "url": safe_url,
        "version": version,
    }


def _is_legacy_d_downloads_path(raw_path: Optional[str]) -> bool:
    """Detect legacy D: HDD /data/Downloads or legacy HDD /data/Downloads path drift."""
    text = (raw_path or "").strip()
    if not text:
        return False
    norm = text.replace("\\", "/").lower()
    if norm == "/data/downloads" or norm.startswith("/data/downloads/"):
        return True
    if ":/jellymedia/downloads" in norm or norm.startswith("/jellymedia/downloads"):
        return True
    return False


def _check_staging_topology(
    cfg: RuntimeSettings,
    db_path: Path,
    *,
    sonarr_remote_mappings: Sequence[dict[str, Any]] = (),
    radarr_remote_mappings: Sequence[dict[str, Any]] = (),
    disk_usage_fn: Optional[Callable[[Any], Any]] = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """
    Pass 17 Section 17.4 `staging_topology` check group:
      1. `ALWAYS_USE_STAGING == true`
      2. `/staging`, `/remux-work`, `/remux-out` exist, are writable, and C: free GB >= `C_MIN_FREE_GB`
      3. Warn if orphaned `/staging` + `/remux-work` space exceeds 1 GiB (with one-click Wipe action)
      4. Warn if recent SABnzbd/RdtClient hook payloads report `/data/Downloads` instead of `/staging/*`
      5. Warn if Sonarr/Radarr remote path mappings still reference `legacy HDD /data/Downloads` or `/data/Downloads`
    """
    checks: list[dict[str, Any]] = []
    usage_fn = disk_usage_fn or shutil.disk_usage

    # 1. ALWAYS_USE_STAGING == true
    always_use_ok = bool(cfg.always_use_staging)
    always_check = _make_check(
        check_id="staging_topology_always_use",
        category="staging_topology",
        service="staging",
        status="pass" if always_use_ok else "fail",
        summary=(
            "ALWAYS_USE_STAGING is enabled (all remux & download staging stays on hot C: SSD)."
            if always_use_ok
            else "ALWAYS_USE_STAGING is disabled; remux jobs may write temporary files onto D: HDD."
        ),
        remediation="Set ALWAYS_USE_STAGING=true in .env so all transient work runs on the C: SSD.",
        details={"always_use_staging": always_use_ok},
    )
    checks.append(always_check)

    # 2. /staging, /remux-work, /remux-out writability + C: free GB vs C_MIN_FREE_GB
    hot_mounts = [
        ("staging", cfg.staging_root),
        ("remux_work", cfg.remux_work_root),
        ("remux_out", cfg.remux_out_root),
    ]
    mount_states: dict[str, dict[str, Any]] = {}
    unwritable_names: list[str] = []
    c_free_gb: Optional[float] = None
    c_total_gb: Optional[float] = None

    for key, root in hot_mounts:
        p = Path(root)
        exists = p.exists()
        is_dir = p.is_dir() if exists else False
        writable = _is_dir_writable(p) if is_dir else False
        mount_states[key] = {
            "path": p.as_posix(),
            "exists": exists,
            "is_dir": is_dir,
            "writable": writable,
        }
        if not (exists and is_dir and writable):
            unwritable_names.append(p.as_posix())
        elif c_free_gb is None:
            try:
                du = usage_fn(p)
                c_free_gb = round(float(du.free) / float(GIB), 2)
                c_total_gb = round(float(du.total) / float(GIB), 2)
            except OSError:
                pass

    below_floor = c_free_gb is not None and c_free_gb < float(cfg.c_min_free_gb)
    if unwritable_names:
        mounts_status = "fail"
        mounts_summary = f"Hot C: staging mount(s) missing or unwritable: {', '.join(unwritable_names)}."
        mounts_rem = (
            "Mount /staging (C:/Temp/media-medic), /remux-work (C:/Jellyserve/RemuxWork), "
            "and /remux-out (C:/Jellyserve/RemuxOut) read-write into media-medic."
        )
    elif below_floor:
        mounts_status = "warn"
        mounts_summary = (
            f"Hot C: staging free space is {c_free_gb:.2f} GB, below C_MIN_FREE_GB ({cfg.c_min_free_gb:.1f} GB)."
        )
        mounts_rem = "Wipe staging backups and orphaned /remux-work folders to reclaim C: SSD headroom."
    else:
        mounts_status = "pass"
        free_txt = f" ({c_free_gb:.2f} GB free >= {cfg.c_min_free_gb:.1f} GB floor)" if c_free_gb is not None else ""
        mounts_summary = f"Hot C: staging mounts (/staging, /remux-work, /remux-out) are writable{free_txt}."
        mounts_rem = None

    mounts_details = {
        "mounts": mount_states,
        "c_free_gb": c_free_gb,
        "c_total_gb": c_total_gb,
        "c_min_free_gb": float(cfg.c_min_free_gb),
        "below_floor": below_floor,
    }
    checks.append(
        _make_check(
            check_id="staging_topology_mounts_space",
            category="staging_topology",
            service="staging",
            status=mounts_status,
            summary=mounts_summary,
            remediation=mounts_rem,
            details=mounts_details,
        )
    )

    # 3. Orphaned /staging + /remux-work bytes > 1 GiB
    orphan_scan = scan_remux_work_orphans(
        db_path=db_path,
        settings=cfg,
        auto_sweep=False,
        record_as_startup=False,
    )
    stray_staging_metrics = _scan_directory_metrics(
        cfg.staging_root, exclude_top_subdirs=PROTECTED_STAGING_SUBDIRS
    )
    remux_orphan_bytes = int(orphan_scan.get("orphan_bytes", 0))
    stray_staging_bytes = int(stray_staging_metrics.get("size_bytes", 0))
    total_orphaned_bytes = remux_orphan_bytes + stray_staging_bytes
    total_orphaned_gb = round(total_orphaned_bytes / float(GIB), 2)
    orphan_over_threshold = total_orphaned_bytes > ORPHANED_STAGING_WARN_BYTES

    orphan_details = {
        "orphaned_bytes": total_orphaned_bytes,
        "orphaned_gb": total_orphaned_gb,
        "remux_work_orphan_bytes": remux_orphan_bytes,
        "remux_work_orphan_count": int(orphan_scan.get("orphan_count", 0)),
        "stray_staging_bytes": stray_staging_bytes,
        "threshold_bytes": ORPHANED_STAGING_WARN_BYTES,
        "threshold_gb": 1.0,
        "action": "wipe_staging_and_remux_work" if orphan_over_threshold else None,
        "endpoint": "DELETE /api/video/backups/purge?include_remux_work=true",
    }
    checks.append(
        _make_check(
            check_id="staging_topology_orphaned_space",
            category="staging_topology",
            service="staging",
            status="warn" if orphan_over_threshold else "pass",
            summary=(
                f"Orphaned staging and /remux-work leftovers total {total_orphaned_gb:.2f} GB (> 1.0 GB threshold)."
                if orphan_over_threshold
                else f"Orphaned staging and /remux-work leftovers are clean ({total_orphaned_gb:.2f} GB)."
            ),
            remediation=(
                "Click 'Wipe Staging & Orphaned RemuxWork' or call "
                "DELETE /api/video/backups/purge?include_remux_work=true."
            ),
            details=orphan_details,
        )
    )

    # 4. Recent SABnzbd / RdtClient hook payloads reporting /data/Downloads instead of /staging/*
    init_db(db_path)
    drifted_downloads: list[dict[str, Any]] = []
    inspected_download_count = 0
    seen_drift_paths: set[str] = set()

    with db_session(db_path) as conn:
        try:
            trace_rows = conn.execute(
                """
                SELECT id, title, source_client, download_path, updated_at
                FROM pipeline_traces
                WHERE download_path IS NOT NULL AND TRIM(download_path) != ''
                ORDER BY id DESC
                LIMIT 50
                """
            ).fetchall()
            for r in trace_rows:
                inspected_download_count += 1
                dp = str(r["download_path"] or "").strip()
                if _is_legacy_d_downloads_path(dp) and dp not in seen_drift_paths:
                    seen_drift_paths.add(dp)
                    drifted_downloads.append(
                        {
                            "source": "pipeline_traces",
                            "client": r["source_client"],
                            "title": r["title"],
                            "path": dp,
                            "updated_at": r["updated_at"],
                        }
                    )
        except sqlite3.OperationalError:
            pass

        try:
            bridge_rows = conn.execute(
                """
                SELECT client_type, title, download_path, updated_at
                FROM download_bridge_seen
                WHERE download_path IS NOT NULL AND TRIM(download_path) != ''
                ORDER BY updated_at DESC
                LIMIT 50
                """
            ).fetchall()
            for r in bridge_rows:
                inspected_download_count += 1
                dp = str(r["download_path"] or "").strip()
                if _is_legacy_d_downloads_path(dp) and dp not in seen_drift_paths:
                    seen_drift_paths.add(dp)
                    drifted_downloads.append(
                        {
                            "source": "download_bridge_seen",
                            "client": r["client_type"],
                            "title": r["title"],
                            "path": dp,
                            "updated_at": r["updated_at"],
                        }
                    )
        except sqlite3.OperationalError:
            pass

    drift_detected = len(drifted_downloads) > 0
    checks.append(
        _make_check(
            check_id="staging_topology_downloader_paths",
            category="staging_topology",
            service="downloaders",
            status="warn" if drift_detected else "pass",
            summary=(
                f"Detected {len(drifted_downloads)} recent download completion path(s) on legacy "
                "/data/Downloads instead of canonical C: /staging/*."
                if drift_detected
                else "Recent downloader completion paths conform to canonical /staging/* topology."
            ),
            remediation=(
                "Configure SABnzbd folders to /staging/sabnzbd/incomplete and /staging/sabnzbd/complete, "
                "and RdtClient to /staging/rdtclient so active downloads stay on the C: SSD."
            ),
            details={
                "inspected_count": inspected_download_count,
                "drifted_count": len(drifted_downloads),
                "drifted_paths": drifted_downloads[:10],
                "expected_prefixes": [
                    cfg.sabnzbd_complete_dir.as_posix(),
                    cfg.sabnzbd_incomplete_dir.as_posix(),
                    cfg.rdtclient_staging_dir.as_posix(),
                ],
            },
        )
    )

    # 5. Sonarr / Radarr remote path mappings referencing stale legacy HDD /data/Downloads or /data/Downloads
    stale_mappings: list[dict[str, Any]] = []
    for arr_name, mappings in (
        ("sonarr", sonarr_remote_mappings),
        ("radarr", radarr_remote_mappings),
    ):
        for m in mappings:
            remote_p = str(m.get("remotePath") or "").strip()
            local_p = str(m.get("localPath") or "").strip()
            if _is_legacy_d_downloads_path(remote_p) or _is_legacy_d_downloads_path(local_p):
                stale_mappings.append(
                    {
                        "service": arr_name,
                        "id": m.get("id"),
                        "host": m.get("host"),
                        "remotePath": remote_p,
                        "localPath": local_p,
                    }
                )

    stale_map_found = len(stale_mappings) > 0
    checks.append(
        _make_check(
            check_id="staging_topology_arr_remote_path_mappings",
            category="staging_topology",
            service="arr_mappings",
            status="warn" if stale_map_found else "pass",
            summary=(
                f"Found {len(stale_mappings)} stale Arr Remote Path Mapping(s) pointing to "
                "legacy HDD /data/Downloads or /data/Downloads."
                if stale_map_found
                else "No stale legacy HDD /data/Downloads remote path mappings detected in Sonarr/Radarr."
            ),
            remediation=(
                "Update Sonarr/Radarr Settings -> Download Clients -> Remote Path Mappings to "
                "use /staging/rdtclient and /staging/sabnzbd/complete instead of /data/Downloads."
            ),
            details={
                "checked_sonarr_mappings": len(sonarr_remote_mappings),
                "checked_radarr_mappings": len(radarr_remote_mappings),
                "stale_count": len(stale_mappings),
                "stale_mappings": stale_mappings,
            },
        )
    )

    topo_status = "pass"
    if any(c["status"] == "fail" for c in checks):
        topo_status = "fail"
    elif any(c["status"] == "warn" for c in checks):
        topo_status = "warn"

    summary_obj = {
        "status": topo_status,
        "always_use_staging": always_use_ok,
        "c_free_gb": c_free_gb,
        "c_min_free_gb": float(cfg.c_min_free_gb),
        "orphaned_bytes": total_orphaned_bytes,
        "orphaned_gb": total_orphaned_gb,
        "orphan_warning": orphan_over_threshold,
        "downloader_path_drift_count": len(drifted_downloads),
        "stale_remote_path_mapping_count": len(stale_mappings),
        "mounts": mount_states,
    }
    return checks, summary_obj


def run_pipeline_doctor(
    *,
    settings: Optional[RuntimeSettings] = None,
    db_path: Optional[Path] = None,
    http_client: Any = None,
    timeout: float = 5.0,
    mount_paths: Optional[Sequence[tuple[str, Path]]] = None,
    disk_usage_fn: Optional[Callable[[Any], Any]] = None,
) -> dict[str, Any]:
    """
    Execute the Pipeline Doctor audit aligned with the 10-step service detection order:
      - Step 2: Prowlarr (optional)
      - Steps 3-4: Downloader heartbeats (SABnzbd, RdtClient)
      - Steps 5-6: Sonarr & Radarr connectivity, Media Medic webhook parity (`onRename=False`),
                   and Jellyfin Gatekeeper (`onDownload=False`, `onUpgrade=False`)
      - Step 7: Canonical `C:` SSD `staging_topology` group (ALWAYS_USE_STAGING, mounts/space,
                >1 GiB orphan alert, `/data/Downloads` hook drift, stale Arr Remote Path Mappings)
      - Step 8: Jellyfin reachability + API key validation
      - Step 9: Bazarr reachability (optional)
      - Mount writability & optional MM_WEBHOOK_SECRET auth posture
    """
    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()

    prowlarr_check, prowlarr_svc = _check_optional_companion_service(
        service_key="prowlarr",
        label="Prowlarr",
        raw_url=cfg.prowlarr_url,
        api_key=cfg.prowlarr_api_key,
        status_path="/api/v1/system/status",
        header_name="X-Api-Key",
        env_url_var="PROWLARR_URL",
        env_key_var="PROWLARR_API_KEY",
        cfg=cfg,
        http_client=http_client,
        timeout=timeout,
    )
    hb_checks, heartbeats = _check_downloader_heartbeats(cfg, target_db)
    (
        sonarr_conn,
        sonarr_hook,
        sonarr_svc,
        sonarr_wh,
        sonarr_gk_check,
        sonarr_gk_summary,
        sonarr_remote_mappings,
    ) = _check_arr_and_webhooks(
        "sonarr", cfg.sonarr_url, cfg.sonarr_api_key, cfg, http_client=http_client, timeout=timeout
    )
    (
        radarr_conn,
        radarr_hook,
        radarr_svc,
        radarr_wh,
        radarr_gk_check,
        radarr_gk_summary,
        radarr_remote_mappings,
    ) = _check_arr_and_webhooks(
        "radarr", cfg.radarr_url, cfg.radarr_api_key, cfg, http_client=http_client, timeout=timeout
    )
    staging_topo_checks, staging_topo_summary = _check_staging_topology(
        cfg,
        target_db,
        sonarr_remote_mappings=sonarr_remote_mappings,
        radarr_remote_mappings=radarr_remote_mappings,
        disk_usage_fn=disk_usage_fn,
    )
    jf_check, jf_svc = _check_jellyfin(cfg, http_client=http_client, timeout=timeout)
    bazarr_check, bazarr_svc = _check_optional_companion_service(
        service_key="bazarr",
        label="Bazarr",
        raw_url=cfg.bazarr_url,
        api_key=cfg.bazarr_api_key,
        status_path="/api/system/status",
        header_name="X-API-KEY",
        env_url_var="BAZARR_URL",
        env_key_var="BAZARR_API_KEY",
        cfg=cfg,
        http_client=http_client,
        timeout=timeout,
    )
    mount_checks, mounts_map = _check_mounts(cfg, mount_paths=mount_paths)
    secret_check, auth_summary = _check_webhook_secret(cfg)

    gk_checks = [c for c in (sonarr_gk_check, radarr_gk_check) if c is not None]

    checks = [
        prowlarr_check,
        *hb_checks,
        sonarr_conn,
        radarr_conn,
        sonarr_hook,
        radarr_hook,
        *gk_checks,
        *staging_topo_checks,
        jf_check,
        bazarr_check,
        *mount_checks,
        secret_check,
    ]

    counts = {"pass": 0, "warn": 0, "fail": 0}
    for chk in checks:
        st = chk["status"]
        if st in counts:
            counts[st] += 1

    if counts["fail"] > 0:
        overall_status = "fail"
    elif counts["warn"] > 0:
        overall_status = "warn"
    else:
        overall_status = "pass"

    return {
        "ok": counts["fail"] == 0,
        "status": overall_status,
        "checked_at": _utc_now_iso(),
        "summary": {
            "pass": counts["pass"],
            "warn": counts["warn"],
            "fail": counts["fail"],
            "total": len(checks),
        },
        "checks": checks,
        "services": {
            "prowlarr": prowlarr_svc,
            "sonarr": sonarr_svc,
            "radarr": radarr_svc,
            "jellyfin": jf_svc,
            "bazarr": bazarr_svc,
        },
        "webhooks": {
            "sonarr": sonarr_wh,
            "radarr": radarr_wh,
        },
        "jellyfin_gatekeeper": {
            "sonarr": sonarr_gk_summary,
            "radarr": radarr_gk_summary,
        },
        "staging_topology": staging_topo_summary,
        "heartbeats": heartbeats,
        "mounts": mounts_map,
        "auth": auth_summary,
    }


def _sync_single_arr_webhooks(
    service_key: str,
    raw_url: str,
    api_key: str,
    cfg: RuntimeSettings,
    *,
    dry_run: bool,
    fix_jellyfin_gatekeeper: bool = False,
    http_client: Any = None,
    timeout: float = 8.0,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[str]]:
    label = service_key.capitalize()
    expected_url = _expected_webhook_url(cfg, service_key)
    changes: list[dict[str, Any]] = []
    errors: list[str] = []

    if not raw_url or not api_key:
        return (
            {
                "service": service_key,
                "configured": False,
                "status": "unconfigured",
                "action": "skipped",
                "expected_url": expected_url,
                "deleted_duplicates": [],
                "preserved_connections": [],
                "test_ping": {"attempted": False, "skipped": True, "reason": "unconfigured"},
            },
            changes,
            errors,
        )

    try:
        base = _validate_http_base_url(raw_url, label)
    except ValueError as exc:
        err = scrub_secrets(str(exc), settings=cfg, extra_secrets=(api_key,))
        errors.append(err)
        return (
            {
                "service": service_key,
                "configured": True,
                "status": "error",
                "action": "error",
                "error": err,
                "expected_url": expected_url,
                "deleted_duplicates": [],
                "preserved_connections": [],
                "test_ping": {"attempted": False, "skipped": True, "reason": "invalid_url"},
            },
            changes,
            errors,
        )

    get_headers = _arr_headers(api_key)
    json_headers = _arr_headers(api_key, json_body=True)

    try:
        notif_resp = _http_request(
            "GET",
            f"{base}/api/v3/notification",
            headers=get_headers,
            timeout=timeout,
            http_client=http_client,
        )
    except Exception as exc:
        err = scrub_secrets(f"{label} unreachable: {exc}", settings=cfg, extra_secrets=(api_key,))
        errors.append(err)
        return (
            {
                "service": service_key,
                "configured": True,
                "status": "unreachable",
                "action": "error",
                "error": err,
                "expected_url": expected_url,
                "deleted_duplicates": [],
                "preserved_connections": [],
                "test_ping": {"attempted": False, "skipped": True, "reason": "unreachable"},
            },
            changes,
            errors,
        )

    if notif_resp.status_code != 200 or not isinstance(notif_resp.json(), list):
        err = f"{label} GET /api/v3/notification failed (HTTP {notif_resp.status_code})"
        errors.append(err)
        return (
            {
                "service": service_key,
                "configured": True,
                "status": "error",
                "action": "error",
                "error": err,
                "expected_url": expected_url,
                "deleted_duplicates": [],
                "preserved_connections": [],
                "test_ping": {"attempted": False, "skipped": True, "reason": "list_failed"},
            },
            changes,
            errors,
        )

    notifications = [n for n in notif_resp.json() if isinstance(n, dict)]
    mm_hooks = [n for n in notifications if _is_media_medic_webhook(n, service_key)]
    preserved = [n for n in notifications if not _is_media_medic_webhook(n, service_key)]
    preserved_summary = [
        {
            "id": n.get("id"),
            "name": n.get("name"),
            "implementation": n.get("implementation"),
        }
        for n in preserved
    ]

    primary, duplicates = _select_primary_media_medic_webhook(mm_hooks)
    effective_secret = cfg.effective_webhook_secret
    required_triggers = REQUIRED_TRIGGERS_BY_SERVICE[service_key]
    forbidden_triggers = FORBIDDEN_TRIGGERS_BY_SERVICE[service_key]

    action_name = "unchanged"
    primary_diff: dict[str, Any] = {}
    synced_payload: Optional[dict[str, Any]] = None
    primary_id: Any = primary.get("id") if primary else None

    if primary is None:
        schema_template = _fetch_webhook_schema_template(
            base, api_key, http_client=http_client, timeout=timeout
        )
        payload = _build_doctor_webhook_payload(
            cfg,
            service_key,
            existing=None,
            schema_template=schema_template,
        )
        synced_payload = payload
        action_name = "create"
        primary_diff = {
            "name": {"from": None, "to": MEDIA_MEDIC_WEBHOOK_NAME},
            "url": {"from": None, "to": expected_url},
            "method": {"from": None, "to": 1},
            **{t: {"from": None, "to": True} for t in required_triggers},
            **{t: {"from": None, "to": False} for t in forbidden_triggers},
            "secret_header_configured": {"from": False, "to": bool(effective_secret)},
            "seeded_from_schema": schema_template is not None,
        }
        change_rec: dict[str, Any] = {
            "service": service_key,
            "action": "create_webhook",
            "target": MEDIA_MEDIC_WEBHOOK_NAME,
            "diff": primary_diff,
            "applied": False,
            "status": "planned",
        }
        if not dry_run:
            post_resp = _http_request(
                "POST",
                f"{base}/api/v3/notification",
                headers=json_headers,
                json_payload=payload,
                timeout=timeout,
                http_client=http_client,
            )
            if post_resp.status_code in {200, 201}:
                change_rec["applied"] = True
                change_rec["status"] = "applied"
                created = post_resp.json()
                if isinstance(created, dict):
                    if created.get("id") is not None:
                        primary_id = created["id"]
                        change_rec["resource_id"] = primary_id
                    synced_payload = created
            else:
                err = f"{label} POST /api/v3/notification failed (HTTP {post_resp.status_code})"
                change_rec["status"] = "error"
                change_rec["error"] = err
                errors.append(err)
        changes.append(change_rec)
    else:
        cur_name = str(primary.get("name") or "").strip()
        cur_url_raw = str(_get_notification_field(primary, "url") or "").strip()
        cur_url_clean = sanitize_url_for_display(_strip_url_query(cur_url_raw))
        cur_method = _get_notification_field(primary, "method")

        if cur_name != MEDIA_MEDIC_WEBHOOK_NAME:
            primary_diff["name"] = {"from": cur_name, "to": MEDIA_MEDIC_WEBHOOK_NAME}
        if cur_url_clean.rstrip("/").lower() != expected_url.rstrip("/").lower():
            primary_diff["url"] = {"from": cur_url_clean, "to": expected_url}
        if not _is_post_method(cur_method):
            primary_diff["method"] = {"from": cur_method, "to": 1}
        for trigger in required_triggers:
            cur_val = bool(primary.get(trigger))
            if not cur_val:
                primary_diff[trigger] = {"from": cur_val, "to": True}
        for trigger in forbidden_triggers:
            cur_val = bool(primary.get(trigger))
            if cur_val:
                primary_diff[trigger] = {"from": cur_val, "to": False}
        if effective_secret and not _webhook_has_canonical_secret_header(primary, effective_secret):
            primary_diff["secret_header_configured"] = {"from": False, "to": True}

        if primary_diff:
            action_name = "update"
            payload = _build_doctor_webhook_payload(cfg, service_key, existing=primary)
            synced_payload = payload
            change_rec = {
                "service": service_key,
                "action": "update_webhook",
                "resource_id": primary_id,
                "target": cur_name or MEDIA_MEDIC_WEBHOOK_NAME,
                "diff": primary_diff,
                "applied": False,
                "status": "planned",
            }
            if not dry_run:
                put_url = (
                    f"{base}/api/v3/notification/{primary_id}"
                    if primary_id is not None
                    else f"{base}/api/v3/notification"
                )
                put_resp = _http_request(
                    "PUT",
                    put_url,
                    headers=json_headers,
                    json_payload=payload,
                    timeout=timeout,
                    http_client=http_client,
                )
                if put_resp.status_code in {200, 202, 204}:
                    change_rec["applied"] = True
                    change_rec["status"] = "applied"
                    updated_json = put_resp.json()
                    if isinstance(updated_json, dict) and updated_json:
                        synced_payload = updated_json
                else:
                    err = f"{label} PUT {put_url} failed (HTTP {put_resp.status_code})"
                    change_rec["status"] = "error"
                    change_rec["error"] = err
                    errors.append(err)
            changes.append(change_rec)
        else:
            synced_payload = copy.deepcopy(primary)

    # Delete duplicate *media-medic* webhooks ONLY (never Jellyfin or other notifications)
    deleted_duplicates: list[dict[str, Any]] = []
    for dup in duplicates:
        dup_id = dup.get("id")
        dup_name = str(dup.get("name") or "Media Medic Duplicate")
        dup_url = sanitize_url_for_display(_strip_url_query(str(_get_notification_field(dup, "url") or "")))
        dup_rec: dict[str, Any] = {
            "service": service_key,
            "action": "delete_duplicate_webhook",
            "resource_id": dup_id,
            "target": dup_name,
            "url": dup_url,
            "applied": False,
            "status": "planned",
        }
        if not dry_run:
            if dup_id is None:
                err = f"{label} duplicate webhook '{dup_name}' has no numeric id to delete"
                dup_rec["status"] = "error"
                dup_rec["error"] = err
                errors.append(err)
            else:
                del_resp = _http_request(
                    "DELETE",
                    f"{base}/api/v3/notification/{dup_id}",
                    headers=get_headers,
                    timeout=timeout,
                    http_client=http_client,
                )
                if del_resp.status_code in {200, 202, 204}:
                    dup_rec["applied"] = True
                    dup_rec["status"] = "applied"
                else:
                    err = f"{label} DELETE /api/v3/notification/{dup_id} failed (HTTP {del_resp.status_code})"
                    dup_rec["status"] = "error"
                    dup_rec["error"] = err
                    errors.append(err)
        deleted_duplicates.append(dup_rec)
        changes.append(dup_rec)

    # Optional opt-in Jellyfin Gatekeeper repair (ONLY when fix_jellyfin_gatekeeper=True)
    gatekeeper_fixes: list[dict[str, Any]] = []
    if fix_jellyfin_gatekeeper:
        for entry in preserved:
            if not _is_jellyfin_mediabrowser_connect(entry):
                continue
            gk_diff: dict[str, Any] = {}
            if bool(entry.get("onDownload")):
                gk_diff["onDownload"] = {"from": True, "to": False}
            if bool(entry.get("onUpgrade")):
                gk_diff["onUpgrade"] = {"from": True, "to": False}
            if not bool(entry.get("onRename")):
                gk_diff["onRename"] = {"from": False, "to": True}
            if not gk_diff:
                continue
            gk_id = entry.get("id")
            gk_name = str(entry.get("name") or "Jellyfin")
            gk_rec: dict[str, Any] = {
                "service": service_key,
                "action": "fix_jellyfin_gatekeeper",
                "resource_id": gk_id,
                "target": gk_name,
                "diff": gk_diff,
                "applied": False,
                "status": "planned",
            }
            if not dry_run:
                gk_payload = copy.deepcopy(entry)
                gk_payload["onDownload"] = False
                gk_payload["onUpgrade"] = False
                gk_payload["onRename"] = True
                put_url = (
                    f"{base}/api/v3/notification/{gk_id}"
                    if gk_id is not None
                    else f"{base}/api/v3/notification"
                )
                put_resp = _http_request(
                    "PUT",
                    put_url,
                    headers=json_headers,
                    json_payload=gk_payload,
                    timeout=timeout,
                    http_client=http_client,
                )
                if put_resp.status_code in {200, 202, 204}:
                    gk_rec["applied"] = True
                    gk_rec["status"] = "applied"
                else:
                    err = f"{label} PUT {put_url} (Jellyfin Gatekeeper) failed (HTTP {put_resp.status_code})"
                    gk_rec["status"] = "error"
                    gk_rec["error"] = err
                    errors.append(err)
            gatekeeper_fixes.append(gk_rec)
            changes.append(gk_rec)

    # Verification test ping
    if dry_run:
        test_ping: dict[str, Any] = {"attempted": False, "skipped": True, "reason": "dry_run"}
    elif errors or synced_payload is None:
        test_ping = {"attempted": False, "skipped": True, "reason": "prior_sync_error"}
    else:
        try:
            test_resp = _http_request(
                "POST",
                f"{base}/api/v3/notification/test",
                headers=json_headers,
                json_payload=synced_payload,
                timeout=timeout,
                http_client=http_client,
            )
            ping_ok = test_resp.status_code in {200, 201, 202, 204}
            test_ping = {
                "attempted": True,
                "ok": ping_ok,
                "status_code": test_resp.status_code,
            }
            if not ping_ok:
                err = f"{label} webhook test ping failed (HTTP {test_resp.status_code})"
                test_ping["error"] = err
                errors.append(err)
        except Exception as exc:
            err = scrub_secrets(
                f"{label} webhook test ping error: {exc}",
                settings=cfg,
                extra_secrets=(api_key, effective_secret),
            )
            test_ping = {"attempted": True, "ok": False, "error": err}
            errors.append(err)

    report = {
        "service": service_key,
        "configured": True,
        "status": "error" if errors else ("planned" if dry_run else "synced"),
        "action": action_name,
        "resource_id": primary_id,
        "expected_url": expected_url,
        "diff": primary_diff,
        "deleted_duplicates": deleted_duplicates,
        "gatekeeper_fixes": gatekeeper_fixes,
        "preserved_connections": preserved_summary,
        "test_ping": test_ping,
    }
    return report, changes, errors


def sync_arr_webhooks(
    *,
    dry_run: bool = False,
    fix_jellyfin_gatekeeper: bool = False,
    settings: Optional[RuntimeSettings] = None,
    db_path: Optional[Path] = None,
    http_client: Any = None,
    timeout: float = 8.0,
) -> dict[str, Any]:
    """
    Idempotently synchronize `Media Medic` webhooks on both Sonarr and Radarr:
      - Updates existing `Media Medic` webhook or creates it from `/api/v3/notification/schema`
        with `onDownload=True`, `onUpgrade=True`, `onRename=False` (and `onImportComplete=True` on Sonarr)
      - Removes any duplicate `*media-medic*` webhooks while leaving `Jellyfin` & others untouched
        unless `fix_jellyfin_gatekeeper=True` is explicitly passed
      - Fires a verification test ping on both apps (skipped when `dry_run=True`)
      - Returns a structured JSON diff of all planned or applied changes
    """
    cfg = settings or get_settings()
    _ = db_path  # reserved for future audit log persistence if needed

    services: dict[str, dict[str, Any]] = {}
    all_changes: list[dict[str, Any]] = []
    all_errors: list[str] = []

    for service_key, raw_url, api_key in (
        ("sonarr", cfg.sonarr_url, cfg.sonarr_api_key),
        ("radarr", cfg.radarr_url, cfg.radarr_api_key),
    ):
        report, svc_changes, svc_errors = _sync_single_arr_webhooks(
            service_key,
            raw_url,
            api_key,
            cfg,
            dry_run=dry_run,
            fix_jellyfin_gatekeeper=fix_jellyfin_gatekeeper,
            http_client=http_client,
            timeout=timeout,
        )
        services[service_key] = report
        all_changes.extend(svc_changes)
        all_errors.extend(svc_errors)

    return {
        "ok": len(all_errors) == 0,
        "dry_run": bool(dry_run),
        "fix_jellyfin_gatekeeper": bool(fix_jellyfin_gatekeeper),
        "changed": len(all_changes) > 0,
        "synced_at": _utc_now_iso(),
        "secret_configured": bool(cfg.effective_webhook_secret),
        "services": services,
        "changes": all_changes,
        "errors": all_errors,
    }


__all__ = [
    "CANONICAL_SECRET_HEADER",
    "FORBIDDEN_TRIGGERS_BY_SERVICE",
    "LEGACY_SECRET_HEADER",
    "ORPHANED_STAGING_WARN_BYTES",
    "REQUIRED_TRIGGERS_BY_SERVICE",
    "run_pipeline_doctor",
    "sync_arr_webhooks",
]
