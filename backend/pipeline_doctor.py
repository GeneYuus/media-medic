from __future__ import annotations

import copy
import hmac
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, Sequence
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
from .system_info import _is_dir_writable

CANONICAL_SECRET_HEADER = "X-Media-Medic-Secret"
LEGACY_SECRET_HEADER = "X-MM-Webhook-Secret"

REQUIRED_TRIGGERS_BY_SERVICE: dict[str, tuple[str, ...]] = {
    "radarr": ("onDownload", "onUpgrade", "onRename"),
    "sonarr": ("onDownload", "onUpgrade", "onRename", "onImportComplete"),
}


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
                    "onRename": True,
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
                    "onRename": True,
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


def _check_arr_and_webhooks(
    service_key: str,
    raw_url: str,
    api_key: str,
    cfg: RuntimeSettings,
    *,
    http_client: Any = None,
    timeout: float = 5.0,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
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

    # Audit notifications for webhook parity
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
        return conn_check, hook_check, service_summary, {"status": "fail", "expected_url": expected_url, "error": err_msg}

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
        )

    notifications = [n for n in notif_resp.json() if isinstance(n, dict)]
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
        return conn_check, hook_check, service_summary, {"status": "fail", **hook_details}

    raw_hook_url = str(_get_notification_field(primary, "url") or "").strip()
    actual_url_clean = sanitize_url_for_display(_strip_url_query(raw_hook_url))
    method_val = _get_notification_field(primary, "method")
    method_is_post = _is_post_method(method_val)
    required_triggers = REQUIRED_TRIGGERS_BY_SERVICE[service_key]
    trigger_states = {t: bool(primary.get(t)) for t in required_triggers}
    missing_triggers = [t for t, enabled in trigger_states.items() if not enabled]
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
    return conn_check, hook_check, service_summary, {"status": hook_status, **hook_details}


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


def run_pipeline_doctor(
    *,
    settings: Optional[RuntimeSettings] = None,
    db_path: Optional[Path] = None,
    http_client: Any = None,
    timeout: float = 5.0,
    mount_paths: Optional[Sequence[tuple[str, Path]]] = None,
) -> dict[str, Any]:
    """
    Execute the Pass 13 Pipeline Doctor audit covering:
      1. Sonarr & Radarr connectivity + API key validation
      2. Sonarr & Radarr webhook parity + zero-duplicate enforcement
      3. Jellyfin reachability + API key validation
      4. Downloader hook heartbeats (sabnzbd, rdtclient) + auth posture
      5. Mount existence & real writability across staging, remux, and media roots
      6. Optional MM_WEBHOOK_SECRET hardening posture
    """
    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()

    sonarr_conn, sonarr_hook, sonarr_svc, sonarr_wh = _check_arr_and_webhooks(
        "sonarr", cfg.sonarr_url, cfg.sonarr_api_key, cfg, http_client=http_client, timeout=timeout
    )
    radarr_conn, radarr_hook, radarr_svc, radarr_wh = _check_arr_and_webhooks(
        "radarr", cfg.radarr_url, cfg.radarr_api_key, cfg, http_client=http_client, timeout=timeout
    )
    jf_check, jf_svc = _check_jellyfin(cfg, http_client=http_client, timeout=timeout)
    hb_checks, heartbeats = _check_downloader_heartbeats(cfg, target_db)
    mount_checks, mounts_map = _check_mounts(cfg, mount_paths=mount_paths)
    secret_check, auth_summary = _check_webhook_secret(cfg)

    checks = [
        sonarr_conn,
        radarr_conn,
        sonarr_hook,
        radarr_hook,
        jf_check,
        *hb_checks,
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
            "sonarr": sonarr_svc,
            "radarr": radarr_svc,
            "jellyfin": jf_svc,
        },
        "webhooks": {
            "sonarr": sonarr_wh,
            "radarr": radarr_wh,
        },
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
        "preserved_connections": preserved_summary,
        "test_ping": test_ping,
    }
    return report, changes, errors


def sync_arr_webhooks(
    *,
    dry_run: bool = False,
    settings: Optional[RuntimeSettings] = None,
    db_path: Optional[Path] = None,
    http_client: Any = None,
    timeout: float = 8.0,
) -> dict[str, Any]:
    """
    Idempotently synchronize `Media Medic` webhooks on both Sonarr and Radarr:
      - Updates existing `Media Medic` webhook or creates it from `/api/v3/notification/schema`
      - Removes any duplicate `*media-medic*` webhooks while leaving `Jellyfin` & others untouched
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
            http_client=http_client,
            timeout=timeout,
        )
        services[service_key] = report
        all_changes.extend(svc_changes)
        all_errors.extend(svc_errors)

    return {
        "ok": len(all_errors) == 0,
        "dry_run": bool(dry_run),
        "changed": len(all_changes) > 0,
        "synced_at": _utc_now_iso(),
        "secret_configured": bool(cfg.effective_webhook_secret),
        "services": services,
        "changes": all_changes,
        "errors": all_errors,
    }


__all__ = [
    "CANONICAL_SECRET_HEADER",
    "LEGACY_SECRET_HEADER",
    "REQUIRED_TRIGGERS_BY_SERVICE",
    "run_pipeline_doctor",
    "sync_arr_webhooks",
]
