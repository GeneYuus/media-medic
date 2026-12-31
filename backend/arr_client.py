from __future__ import annotations

import time
import hashlib
import hmac
import json
import os
import re
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence
from urllib.parse import urlparse

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

from .config import RuntimeSettings, get_settings
from .sync import trigger_jellyfin_video_refresh
from .db import db_session, db_write_session, get_db_path, init_db
from .foreign_detector import classify_video_origin, normalize_language_code
from .pipeline_tracer import (
    correlate_arr_import_started,
    record_arr_import_outcome,
    record_arr_loop_skipped,
    record_seerr_stage,
)
from .video_auditor import (
    ProbeFn,
    _load_streams_for_file,
    evaluate_video_and_build_plan,
    inspect_and_upsert_video_file,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _validate_http_url(raw_url: str, service_name: str) -> str:
    cleaned = raw_url.strip().rstrip("/")
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"{service_name} URL must be a valid http:// or https:// endpoint")
    return cleaned


def verify_webhook_secret(
    headers: Mapping[str, str],
    *,
    query_params: Optional[Mapping[str, str]] = None,
    settings: Optional[RuntimeSettings] = None,
) -> bool:
    """
    Verify optional shared webhook secret using constant-time comparison.
    Resolves `MM_WEBHOOK_SECRET` first, falling back to legacy `ARR_WEBHOOK_SECRET`.
    When both are unset/blank, local Docker network webhooks are permitted.
    Accepts `X-Media-Medic-Secret`, legacy `X-MM-Webhook-Secret`, `X-Webhook-Secret`,
    `X-Api-Key`, `Authorization: Bearer ...`, or `?secret=` query parameter.
    """
    cfg = settings or get_settings()
    expected = cfg.effective_webhook_secret
    if not expected:
        return True

    lowered = {str(k).lower(): str(v).strip() for k, v in headers.items()}
    candidate = (
        lowered.get("x-media-medic-secret")
        or lowered.get("x-mm-webhook-secret")
        or lowered.get("x-webhook-secret")
        or lowered.get("x-api-key")
        or ""
    )
    if not candidate:
        auth = lowered.get("authorization", "")
        if auth.lower().startswith("bearer "):
            candidate = auth[7:].strip()
    if not candidate and query_params is not None:
        raw_query_secret = query_params.get("secret")
        if raw_query_secret is not None:
            candidate = str(raw_query_secret).strip()

    if not candidate or not hmac.compare_digest(candidate, expected):
        raise PermissionError("Invalid or missing webhook secret")
    return True


def map_arr_path(
    raw_path: str,
    *,
    library_type: str,
    settings: Optional[RuntimeSettings] = None,
    enforce_confinement: bool = True,
) -> Path:
    """
    Translate a Radarr/Sonarr container path into Media Medic's local library path via
    ARR_PATH_MAPS, then normalize and enforce strict confinement inside the target root.
    """
    cfg = settings or get_settings()
    if not raw_path or not raw_path.strip():
        raise ValueError("Incoming Arr file path is empty")

    normalized = raw_path.strip().replace("\\", "/")
    if "\x00" in normalized:
        raise ValueError("Invalid null byte in file path")

    target_root = cfg.movies_root if library_type == "movie" else cfg.tv_root
    canonical_default_root = "/media/movies" if library_type == "movie" else "/media/tv"

    # Step 1: Apply configured ARR_PATH_MAPS (longest prefix first)
    mapped = normalized
    for src_prefix, dst_prefix in cfg.arr_path_maps:
        if normalized == src_prefix:
            mapped = dst_prefix
            break
        if normalized.startswith(src_prefix + "/"):
            mapped = dst_prefix + normalized[len(src_prefix) :]
            break

    # Step 2: If mapped lands under canonical /media/movies or /media/tv while runtime
    # movies_root/tv_root is overridden (e.g. temp dir in tests), remap to target_root.
    target_root_posix = target_root.as_posix().rstrip("/")
    if mapped == canonical_default_root:
        mapped = target_root_posix
    elif mapped.startswith(canonical_default_root + "/"):
        mapped = target_root_posix + mapped[len(canonical_default_root) :]

    # Normalize lexical path segments to eliminate `..` traversal
    resolved = Path(os.path.normpath(mapped))
    root_norm = Path(os.path.normpath(target_root.as_posix()))

    if enforce_confinement:
        try:
            resolved.relative_to(root_norm)
        except ValueError as exc:
            raise ValueError(
                f"Mapped path '{resolved.as_posix()}' escapes configured {library_type} root '{root_norm.as_posix()}'"
            ) from exc

    return resolved


def _extract_language_name(obj: Any) -> Optional[str]:
    if isinstance(obj, dict):
        name = obj.get("name") or obj.get("isoCode") or obj.get("code")
        return str(name).strip() if name else None
    if isinstance(obj, str) and obj.strip():
        return obj.strip()
    return None


def _http_get_arr_json(
    url: str,
    api_key: str,
    *,
    timeout: float = 10.0,
    http_client: Any = None,
) -> Any:
    headers = {
        "X-Api-Key": api_key,
        "Accept": "application/json",
    }
    if http_client is not None:
        resp = http_client.get(url, headers=headers)
        if int(resp.status_code) >= 400:
            raise RuntimeError(f"HTTP {resp.status_code} from {url}")
        return resp.json()

    if httpx is not None:
        with httpx.Client(timeout=timeout) as client:
            resp = client.get(url, headers=headers)
            if resp.status_code >= 400:
                raise RuntimeError(f"HTTP {resp.status_code} from {url}")
            return resp.json()

    req = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            return json.loads(body.decode("utf-8")) if body else []
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"HTTP {exc.code} from {url}") from exc


def _http_post_arr_json(
    url: str,
    api_key: str,
    payload: dict[str, Any],
    *,
    timeout: float = 10.0,
    http_client: Any = None,
) -> Any:
    headers = {
        "X-Api-Key": api_key,
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    if http_client is not None:
        resp = http_client.post(url, headers=headers, json=payload)
        if int(resp.status_code) >= 400:
            raise RuntimeError(f"HTTP {resp.status_code} from {url}")
        try:
            return resp.json()
        except Exception:
            return {}

    if httpx is not None:
        with httpx.Client(timeout=timeout) as client:
            resp = client.post(url, headers=headers, json=payload)
            if resp.status_code >= 400:
                raise RuntimeError(f"HTTP {resp.status_code} from {url}")
            try:
                return resp.json()
            except Exception:
                return {}

    encoded = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=encoded, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            return json.loads(body.decode("utf-8")) if body else {}
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"HTTP {exc.code} from {url}") from exc


def trigger_radarr_rescan(
    radarr_movie_id: Optional[int],
    *,
    settings: Optional[RuntimeSettings] = None,
    http_client: Any = None,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """
    Post `RescanMovie` to Radarr v3 command API after a video swap or rollback so Radarr
    updates MediaInfo cleanly without re-triggering import loops.
    """
    if not radarr_movie_id:
        return {"ok": False, "skipped": True, "service": "radarr", "reason": "No radarr_movie_id linked"}
    cfg = settings or get_settings()
    if not cfg.radarr_url or not cfg.radarr_api_key:
        return {"ok": False, "skipped": True, "service": "radarr", "reason": "Radarr not configured"}
    try:
        base = _validate_http_url(cfg.radarr_url, "Radarr")
        cmd_payload = {"name": "RescanMovie", "movieId": int(radarr_movie_id)}
        resp = _http_post_arr_json(
            f"{base}/api/v3/command",
            cfg.radarr_api_key,
            cmd_payload,
            timeout=timeout,
            http_client=http_client,
        )
        return {
            "ok": True,
            "skipped": False,
            "service": "radarr",
            "command": "RescanMovie",
            "movie_id": int(radarr_movie_id),
            "command_id": resp.get("id") if isinstance(resp, dict) else None,
        }
    except Exception as exc:
        return {
            "ok": False,
            "skipped": False,
            "service": "radarr",
            "command": "RescanMovie",
            "movie_id": int(radarr_movie_id),
            "error": str(exc),
        }


def trigger_sonarr_rescan(
    sonarr_series_id: Optional[int],
    *,
    settings: Optional[RuntimeSettings] = None,
    http_client: Any = None,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """
    Post `RescanSeries` to Sonarr v3 command API after a video swap or rollback so Sonarr
    updates MediaInfo cleanly without re-triggering import loops.
    """
    if not sonarr_series_id:
        return {"ok": False, "skipped": True, "service": "sonarr", "reason": "No sonarr_series_id linked"}
    cfg = settings or get_settings()
    if not cfg.sonarr_url or not cfg.sonarr_api_key:
        return {"ok": False, "skipped": True, "service": "sonarr", "reason": "Sonarr not configured"}
    try:
        base = _validate_http_url(cfg.sonarr_url, "Sonarr")
        cmd_payload = {"name": "RescanSeries", "seriesId": int(sonarr_series_id)}
        resp = _http_post_arr_json(
            f"{base}/api/v3/command",
            cfg.sonarr_api_key,
            cmd_payload,
            timeout=timeout,
            http_client=http_client,
        )
        return {
            "ok": True,
            "skipped": False,
            "service": "sonarr",
            "command": "RescanSeries",
            "series_id": int(sonarr_series_id),
            "command_id": resp.get("id") if isinstance(resp, dict) else None,
        }
    except Exception as exc:
        return {
            "ok": False,
            "skipped": False,
            "service": "sonarr",
            "command": "RescanSeries",
            "series_id": int(sonarr_series_id),
            "error": str(exc),
        }


def _check_post_swap_loop_guard(
    db_path: Path,
    mapped_path: Path,
) -> Optional[dict[str, Any]]:
    """
    Detect whether an incoming webhook for `mapped_path` corresponds to a file Media Medic
    just swapped/rolled back (unchanged `last_swapped_mtime_ns`). Returns matching row info
    if the event should be suppressed to prevent an infinite rescan/import loop.
    """
    candidates = [mapped_path.as_posix()]
    if mapped_path.exists():
        try:
            resolved_posix = mapped_path.resolve().as_posix()
            if resolved_posix not in candidates:
                candidates.append(resolved_posix)
        except OSError:
            pass
    try:
        current_mtime_ns = int(mapped_path.stat().st_mtime_ns) if mapped_path.is_file() else None
    except OSError:
        current_mtime_ns = None

    with db_session(db_path) as conn:
        for cand in candidates:
            row = conn.execute(
                """
                SELECT id, title, file_path, origin_lang, origin_confidence,
                       is_foreign_film, roku_status, last_swapped_mtime_ns, last_swapped_at
                FROM video_files
                WHERE file_path = ? OR path = ?
                LIMIT 1
                """,
                (cand, cand),
            ).fetchone()
            if row is not None:
                swapped_mtime = row["last_swapped_mtime_ns"]
                if swapped_mtime is not None and current_mtime_ns is not None:
                    # Match within 2 seconds (covers NTFS/WSL2 timestamp quantization)
                    if abs(int(current_mtime_ns) - int(swapped_mtime)) <= 2_000_000_000:
                        return dict(row)
                break
    return None


def _record_webhook_event(
    *,
    db_path: Path,
    source: str,
    event_type: str,
    title: Optional[str],
    file_path: Optional[str],
    origin_lang: Optional[str],
    action_taken: str,
    payload: dict[str, Any],
    video_file_id: Optional[int] = None,
    status: str = "processed",
    error_message: Optional[str] = None,
) -> int:
    now_iso = _utc_now_iso()
    with db_write_session(db_path) as conn:
        cur = conn.execute(
            """
            INSERT INTO arr_webhook_events (
                source, event_type, title, file_path, origin_lang,
                action_taken, payload_json, video_file_id, status,
                error_message, received_at, processed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                source,
                event_type,
                title,
                file_path,
                origin_lang,
                action_taken,
                json.dumps(payload),
                video_file_id,
                status,
                error_message,
                now_iso,
                now_iso,
            ),
        )
        return int(cur.lastrowid)


def _maybe_enqueue_auto_remux(
    *,
    db_path: Path,
    video_id: int,
    plan: dict[str, Any],
    settings: RuntimeSettings,
) -> Optional[int]:
    """
    Strictly enforce Pass 4 Section 1.1 auto-remux safety guard:
      - ARR_AUTO_REMUX_ON_IMPORT == True
      - roku_status == "REMUX_AUDIO_ONLY" (NEVER auto-transcodes video!)
      - origin_confidence >= 0.95 (NEVER touches low-confidence files!)
    """
    origin = plan.get("origin") or {}
    confidence = float(origin.get("origin_confidence") or 0.0)
    roku_status = str(plan.get("roku_status") or "")
    review_required = bool(origin.get("review_required"))

    if (
        not settings.arr_auto_remux_on_import
        or roku_status != "REMUX_AUDIO_ONLY"
        or confidence < 0.95
        or review_required
    ):
        return None

    now_iso = _utc_now_iso()
    with db_write_session(db_path) as conn:
        existing_job = conn.execute(
            """
            SELECT id FROM video_jobs
            WHERE video_file_id = ? AND status IN ('queued', 'running')
            ORDER BY id DESC LIMIT 1
            """,
            (video_id,),
        ).fetchone()
        if existing_job is not None:
            return int(existing_job["id"])

        cur = conn.execute(
            """
            INSERT INTO video_jobs (
                video_file_id, job_type, status, plan_json, ffmpeg_cmd_json,
                progress_pct, created_at
            ) VALUES (?, 'remux_audio', 'queued', ?, '[]', 0.0, ?)
            """,
            (video_id, json.dumps(plan), now_iso),
        )
        return int(cur.lastrowid)


def _parse_iso_utc(raw: Optional[str]) -> Optional[datetime]:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def compute_webhook_dedupe_key(
    *,
    source: str,
    event_type: str,
    media_id: Any = None,
    file_or_download_id: Any = None,
) -> str:
    """
    Compute a deterministic webhook idempotency key from
    (source, eventType, mediaId_or_episodeId, filePath_or_downloadId).
    """
    src_norm = str(source or "").strip().lower()
    ev_norm = str(event_type or "").strip().lower()
    if isinstance(media_id, (list, tuple, set)):
        media_norm = ",".join(sorted(str(x).strip().lower() for x in media_id if x is not None and str(x).strip()))
    else:
        media_norm = str(media_id if media_id is not None else "").strip().lower()
    file_norm = str(file_or_download_id if file_or_download_id is not None else "").strip().replace("\\", "/").lower()
    canonical_tuple = f"{src_norm}|{ev_norm}|{media_norm}|{file_norm}"
    digest = hashlib.sha256(canonical_tuple.encode("utf-8")).hexdigest()[:32]
    return f"{src_norm}:{ev_norm}:{digest}"


def check_and_record_webhook_dedupe(
    db_path: Path,
    *,
    source: str,
    event_type: str,
    dedupe_key: str,
    window_seconds: int = 120,
    now_dt: Optional[datetime] = None,
) -> Optional[dict[str, Any]]:
    """
    Atomically check whether `dedupe_key` was already processed inside `window_seconds`.
    - If duplicate inside window: increments `hit_count`, updates `last_seen_at`, and
      returns the `duplicate_ignored` response dict.
    - Otherwise: records/refreshes the key and returns `None` so processing proceeds.
    """
    window = max(0, int(window_seconds))
    if window <= 0:
        return None

    now = now_dt or datetime.now(timezone.utc)
    now_iso = now.isoformat()
    cutoff_dt = now - timedelta(seconds=window)

    with db_write_session(db_path) as conn:
        row = conn.execute(
            """
            SELECT dedupe_key, first_seen_at, last_seen_at, hit_count
            FROM webhook_dedupe_log
            WHERE dedupe_key = ?
            LIMIT 1
            """,
            (dedupe_key,),
        ).fetchone()

        if row is not None:
            first_seen_dt = _parse_iso_utc(row["first_seen_at"])
            if first_seen_dt is not None and first_seen_dt >= cutoff_dt:
                next_hits = int(row["hit_count"] or 1) + 1
                conn.execute(
                    """
                    UPDATE webhook_dedupe_log
                       SET last_seen_at = ?, hit_count = ?
                     WHERE dedupe_key = ?
                    """,
                    (now_iso, next_hits, dedupe_key),
                )
                return {
                    "ok": True,
                    "status": "duplicate_ignored",
                    "duplicate": True,
                    "dedupe_key": dedupe_key,
                    "source": source,
                    "event_type": event_type,
                    "hit_count": next_hits,
                    "window_seconds": window,
                }

        conn.execute(
            """
            INSERT INTO webhook_dedupe_log (
                dedupe_key, source, event_type, first_seen_at, last_seen_at, hit_count
            ) VALUES (?, ?, ?, ?, ?, 1)
            ON CONFLICT(dedupe_key) DO UPDATE SET
                source = excluded.source,
                event_type = excluded.event_type,
                first_seen_at = excluded.first_seen_at,
                last_seen_at = excluded.last_seen_at,
                hit_count = 1
            """,
            (dedupe_key, source, event_type, now_iso, now_iso),
        )
    return None


def record_webhook_source_health(
    db_path: Path,
    *,
    source: str,
    event_type: str,
    is_test: bool = False,
) -> dict[str, Any]:
    """Record per-source `last_test_at` or `last_event_at` health timestamps cleanly."""
    src_clean = str(source or "unknown").strip().lower()
    now_iso = _utc_now_iso()
    with db_write_session(db_path) as conn:
        existing = conn.execute(
            "SELECT * FROM webhook_source_health WHERE source = ? LIMIT 1",
            (src_clean,),
        ).fetchone()
        if existing is None:
            conn.execute(
                """
                INSERT INTO webhook_source_health (
                    source, last_test_at, last_event_at, last_event_type, test_count, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    src_clean,
                    now_iso if is_test else None,
                    None if is_test else now_iso,
                    event_type,
                    1 if is_test else 0,
                    now_iso,
                ),
            )
        else:
            if is_test:
                conn.execute(
                    """
                    UPDATE webhook_source_health
                       SET last_test_at = ?,
                           last_event_type = ?,
                           test_count = COALESCE(test_count, 0) + 1,
                           updated_at = ?
                     WHERE source = ?
                    """,
                    (now_iso, event_type, now_iso, src_clean),
                )
            else:
                conn.execute(
                    """
                    UPDATE webhook_source_health
                       SET last_event_at = ?,
                           last_event_type = ?,
                           updated_at = ?
                     WHERE source = ?
                    """,
                    (now_iso, event_type, now_iso, src_clean),
                )
        row = conn.execute(
            "SELECT * FROM webhook_source_health WHERE source = ? LIMIT 1",
            (src_clean,),
        ).fetchone()
    assert row is not None
    return dict(row)


def get_webhook_source_health(db_path: Optional[Path] = None) -> dict[str, dict[str, Any]]:
    target_db = db_path or get_db_path()
    init_db(target_db)
    with db_session(target_db) as conn:
        rows = conn.execute(
            "SELECT source, last_test_at, last_event_at, last_event_type, test_count, updated_at FROM webhook_source_health ORDER BY source ASC"
        ).fetchall()
    return {str(r["source"]): dict(r) for r in rows}


def _maybe_refresh_jellyfin_direct_play(
    *,
    scope: str,
    db_path: Path,
) -> Optional[dict[str, Any]]:
    """Refresh Jellyfin immediately ONLY when an import is already DIRECT_PLAY_READY."""
    try:
        return trigger_jellyfin_video_refresh(scope=scope, db_path=db_path)
    except Exception:
        return None


def handle_radarr_webhook(
    payload: dict[str, Any],
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    probe_fn: Optional[ProbeFn] = None,
    probe_payload: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Handle Radarr Test, Download (Import/Upgrade), and Rename webhooks."""
    cfg = settings or get_settings()
    target_db = db_path or get_db_path()
    init_db(target_db)

    event_type = str(payload.get("eventType") or "").strip() or "Unknown"
    event_lower = event_type.lower()
    movie = payload.get("movie") if isinstance(payload.get("movie"), dict) else {}
    movie_file = payload.get("movieFile") if isinstance(payload.get("movieFile"), dict) else {}

    title = str(movie.get("title") or "").strip() or None
    year = movie.get("year")
    orig_lang_raw = _extract_language_name(movie.get("originalLanguage"))
    orig_lang_iso = normalize_language_code(orig_lang_raw) if orig_lang_raw else None

    if event_lower == "test":
        health = record_webhook_source_health(
            target_db,
            source="radarr",
            event_type="Test",
            is_test=True,
        )
        event_id = _record_webhook_event(
            db_path=target_db,
            source="radarr",
            event_type="Test",
            title=title or "Radarr Connection Test",
            file_path=None,
            origin_lang=orig_lang_iso,
            action_taken="test_ok",
            payload=payload,
        )
        return {
            "ok": True,
            "source": "radarr",
            "event_type": "Test",
            "event_id": event_id,
            "action_taken": "test_ok",
            "last_test_at": health["last_test_at"],
            "message": "Radarr webhook test received cleanly.",
        }

    media_key = movie.get("id") or movie.get("tmdbId") or title or ""
    raw_file_path_hint = str(movie_file.get("path") or "").strip()
    if not raw_file_path_hint and movie.get("folderPath") and movie_file.get("relativePath"):
        raw_file_path_hint = f"{str(movie['folderPath']).rstrip('/')}/{str(movie_file['relativePath']).lstrip('/')}"
    download_id_hint = str(payload.get("downloadId") or "").strip()
    dedupe_key = compute_webhook_dedupe_key(
        source="radarr",
        event_type=event_type,
        media_id=media_key,
        file_or_download_id=raw_file_path_hint or download_id_hint,
    )

    if event_lower == "rename":
        dup = check_and_record_webhook_dedupe(
            target_db,
            source="radarr",
            event_type=event_type,
            dedupe_key=dedupe_key,
            window_seconds=cfg.webhook_dedupe_seconds,
        )
        if dup is not None:
            return dup
        record_webhook_source_health(target_db, source="radarr", event_type=event_type, is_test=False)
        event_id = _record_webhook_event(
            db_path=target_db,
            source="radarr",
            event_type=event_type,
            title=title,
            file_path=str(movie_file.get("path") or "") or None,
            origin_lang=orig_lang_iso,
            action_taken="ignored_rename_loop_guard",
            payload=payload,
        )
        return {
            "ok": True,
            "source": "radarr",
            "event_type": event_type,
            "event_id": event_id,
            "dedupe_key": dedupe_key,
            "auto_remux_job_id": None,
            "loop_suppressed": True,
            "action_taken": "ignored_rename_loop_guard",
            "message": "Radarr Rename event ignored to prevent post-swap webhook loops.",
        }

    if event_lower != "download":
        dup = check_and_record_webhook_dedupe(
            target_db,
            source="radarr",
            event_type=event_type,
            dedupe_key=dedupe_key,
            window_seconds=cfg.webhook_dedupe_seconds,
        )
        if dup is not None:
            return dup
        record_webhook_source_health(target_db, source="radarr", event_type=event_type, is_test=False)
        event_id = _record_webhook_event(
            db_path=target_db,
            source="radarr",
            event_type=event_type,
            title=title,
            file_path=None,
            origin_lang=orig_lang_iso,
            action_taken="ignored_event",
            payload=payload,
        )
        return {
            "ok": True,
            "source": "radarr",
            "event_type": event_type,
            "event_id": event_id,
            "dedupe_key": dedupe_key,
            "action_taken": "ignored_event",
            "message": f"Radarr event '{event_type}' logged (no action required).",
        }

    raw_file_path = raw_file_path_hint
    if not raw_file_path:
        event_id = _record_webhook_event(
            db_path=target_db,
            source="radarr",
            event_type=event_type,
            title=title,
            file_path=None,
            origin_lang=orig_lang_iso,
            action_taken="missing_file_path",
            payload=payload,
            status="error",
            error_message="Radarr payload missing movieFile.path",
        )
        raise ValueError("Radarr Download/Rename payload must include movieFile.path")

    mapped_path = map_arr_path(raw_file_path, library_type="movie", settings=cfg)
    download_id = download_id_hint or None

    swapped_row = _check_post_swap_loop_guard(target_db, mapped_path)
    if swapped_row is not None:
        event_id = _record_webhook_event(
            db_path=target_db,
            source="radarr",
            event_type=event_type,
            title=swapped_row.get("title") or title,
            file_path=swapped_row.get("file_path") or mapped_path.as_posix(),
            origin_lang=swapped_row.get("origin_lang") or orig_lang_iso,
            action_taken="ignored_post_swap_mtime",
            payload=payload,
            video_file_id=int(swapped_row["id"]),
        )
        loop_trace_id: Optional[int] = None
        try:
            loop_trace = record_arr_loop_skipped(
                arr_source="radarr",
                title=str(swapped_row.get("title") or title or mapped_path.stem),
                file_path=str(swapped_row.get("file_path") or mapped_path.as_posix()),
                media_type="movie",
                arr_event_id=event_id,
                video_file_id=int(swapped_row["id"]),
                roku_status=swapped_row.get("roku_status"),
                db_path=target_db,
            )
            loop_trace_id = int(loop_trace["id"])
        except Exception:
            pass
        return {
            "ok": True,
            "source": "radarr",
            "event_type": event_type,
            "event_id": event_id,
            "trace_id": loop_trace_id,
            "video_file_id": int(swapped_row["id"]),
            "file_path": swapped_row.get("file_path") or mapped_path.as_posix(),
            "origin_lang": swapped_row.get("origin_lang"),
            "origin_confidence": float(swapped_row.get("origin_confidence") or 0.0),
            "is_foreign_film": bool(swapped_row.get("is_foreign_film")),
            "roku_status": swapped_row.get("roku_status"),
            "auto_remux_job_id": None,
            "loop_suppressed": True,
            "action_taken": "ignored_post_swap_mtime",
        }

    dup = check_and_record_webhook_dedupe(
        target_db,
        source="radarr",
        event_type=event_type,
        dedupe_key=dedupe_key,
        window_seconds=cfg.webhook_dedupe_seconds,
    )
    if dup is not None:
        return dup
    record_webhook_source_health(target_db, source="radarr", event_type=event_type, is_test=False)

    trace_id: Optional[int] = None
    try:
        trace_rec = correlate_arr_import_started(
            arr_source="radarr",
            title=title or mapped_path.stem,
            file_path=mapped_path.as_posix(),
            media_type="movie",
            download_id=download_id,
            db_path=target_db,
        )
        trace_id = int(trace_rec["id"])
    except Exception:
        trace_id = None

    arr_meta = {
        "radarr_movie_id": movie.get("id"),
        "tmdb_id": movie.get("tmdbId"),
        "title": title,
        "year": year,
        "arr_original_language": orig_lang_raw,
        "arr_original_title": movie.get("originalTitle"),
        "arr_source": "radarr",
    }

    inspected = inspect_and_upsert_video_file(
        mapped_path,
        library_type="movie",
        library_root=cfg.movies_root,
        db_path=target_db,
        settings=cfg,
        arr_metadata=arr_meta,
        probe_fn=probe_fn,
        probe_payload=probe_payload,
        force_reprobe=True,
    )
    video = inspected["video"]
    plan = inspected["plan"]

    auto_job_id = _maybe_enqueue_auto_remux(
        db_path=target_db,
        video_id=int(video["id"]),
        plan=plan,
        settings=cfg,
    )
    jf_refresh_res: Optional[dict[str, Any]] = None
    if auto_job_id is None and video.get("roku_status") == "DIRECT_PLAY_READY":
        jf_refresh_res = _maybe_refresh_jellyfin_direct_play(scope="movies", db_path=target_db)
    action_taken = (
        f"probed_and_enqueued_job:{auto_job_id}"
        if auto_job_id is not None
        else f"probed:{video['roku_status']}"
    )

    event_id = _record_webhook_event(
        db_path=target_db,
        source="radarr",
        event_type=event_type,
        title=video["title"],
        file_path=video["file_path"],
        origin_lang=video["origin_lang"],
        action_taken=action_taken,
        payload=payload,
        video_file_id=int(video["id"]),
    )

    if trace_id is not None:
        try:
            record_arr_import_outcome(
                trace_id,
                arr_event_id=event_id,
                video_file_id=int(video["id"]),
                title=video["title"],
                file_path=video["file_path"],
                roku_status=video.get("roku_status"),
                remux_job_id=auto_job_id,
                jellyfin_refresh_result=jf_refresh_res,
                db_path=target_db,
            )
        except Exception:
            pass

    return {
        "ok": True,
        "source": "radarr",
        "event_type": event_type,
        "event_id": event_id,
        "dedupe_key": dedupe_key,
        "trace_id": trace_id,
        "video_file_id": int(video["id"]),
        "file_path": video["file_path"],
        "origin_lang": video["origin_lang"],
        "origin_confidence": video["origin_confidence"],
        "is_foreign_film": video["is_foreign_film"],
        "roku_status": video["roku_status"],
        "auto_remux_job_id": auto_job_id,
        "action_taken": action_taken,
        "video": video,
        "plan": plan,
    }


def handle_sonarr_webhook(
    payload: dict[str, Any],
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    probe_fn: Optional[ProbeFn] = None,
    probe_payload: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Handle Sonarr Test, Download (Import/Upgrade), and Rename webhooks."""
    cfg = settings or get_settings()
    target_db = db_path or get_db_path()
    init_db(target_db)

    event_type = str(payload.get("eventType") or "").strip() or "Unknown"
    event_lower = event_type.lower()
    series = payload.get("series") if isinstance(payload.get("series"), dict) else {}
    episodes = payload.get("episodes") if isinstance(payload.get("episodes"), list) else []
    episode_file = payload.get("episodeFile") if isinstance(payload.get("episodeFile"), dict) else {}
    renamed_files = (
        payload.get("renamedEpisodeFiles")
        if isinstance(payload.get("renamedEpisodeFiles"), list)
        else []
    )

    series_title = str(series.get("title") or "").strip() or None
    orig_lang_raw = _extract_language_name(series.get("originalLanguage"))
    orig_lang_iso = normalize_language_code(orig_lang_raw) if orig_lang_raw else None

    if event_lower == "test":
        health = record_webhook_source_health(
            target_db,
            source="sonarr",
            event_type="Test",
            is_test=True,
        )
        event_id = _record_webhook_event(
            db_path=target_db,
            source="sonarr",
            event_type="Test",
            title=series_title or "Sonarr Connection Test",
            file_path=None,
            origin_lang=orig_lang_iso,
            action_taken="test_ok",
            payload=payload,
        )
        return {
            "ok": True,
            "source": "sonarr",
            "event_type": "Test",
            "event_id": event_id,
            "action_taken": "test_ok",
            "last_test_at": health["last_test_at"],
            "message": "Sonarr webhook test received cleanly.",
        }

    episode_ids = [
        ep.get("id") or f"s{ep.get('seasonNumber')}e{ep.get('episodeNumber')}"
        for ep in episodes
        if isinstance(ep, dict)
    ]
    media_key: Any = episode_ids if episode_ids else (series.get("id") or series.get("tvdbId") or series_title or "")
    file_hint = str(episode_file.get("path") or "").strip()
    if not file_hint and series.get("path") and episode_file.get("relativePath"):
        file_hint = f"{str(series['path']).rstrip('/')}/{str(episode_file['relativePath']).lstrip('/')}"
    download_id_hint = str(payload.get("downloadId") or "").strip()
    dedupe_key = compute_webhook_dedupe_key(
        source="sonarr",
        event_type=event_type,
        media_id=media_key,
        file_or_download_id=file_hint or download_id_hint,
    )

    if event_lower == "rename":
        dup = check_and_record_webhook_dedupe(
            target_db,
            source="sonarr",
            event_type=event_type,
            dedupe_key=dedupe_key,
            window_seconds=cfg.webhook_dedupe_seconds,
        )
        if dup is not None:
            return dup
        record_webhook_source_health(target_db, source="sonarr", event_type=event_type, is_test=False)
        event_id = _record_webhook_event(
            db_path=target_db,
            source="sonarr",
            event_type=event_type,
            title=series_title,
            file_path=str(episode_file.get("path") or "") or None,
            origin_lang=orig_lang_iso,
            action_taken="ignored_rename_loop_guard",
            payload=payload,
        )
        return {
            "ok": True,
            "source": "sonarr",
            "event_type": event_type,
            "event_id": event_id,
            "dedupe_key": dedupe_key,
            "auto_remux_job_id": None,
            "loop_suppressed": True,
            "action_taken": "ignored_rename_loop_guard",
            "message": "Sonarr Rename event ignored to prevent post-swap webhook loops.",
        }

    if event_lower != "download":
        dup = check_and_record_webhook_dedupe(
            target_db,
            source="sonarr",
            event_type=event_type,
            dedupe_key=dedupe_key,
            window_seconds=cfg.webhook_dedupe_seconds,
        )
        if dup is not None:
            return dup
        record_webhook_source_health(target_db, source="sonarr", event_type=event_type, is_test=False)
        event_id = _record_webhook_event(
            db_path=target_db,
            source="sonarr",
            event_type=event_type,
            title=series_title,
            file_path=None,
            origin_lang=orig_lang_iso,
            action_taken="ignored_event",
            payload=payload,
        )
        return {
            "ok": True,
            "source": "sonarr",
            "event_type": event_type,
            "event_id": event_id,
            "dedupe_key": dedupe_key,
            "action_taken": "ignored_event",
            "message": f"Sonarr event '{event_type}' logged (no action required).",
        }

    # Build episode display title if episode details are present
    ep_suffix = ""
    if episodes and isinstance(episodes[0], dict):
        ep0 = episodes[0]
        s_num = ep0.get("seasonNumber")
        e_num = ep0.get("episodeNumber")
        e_title = ep0.get("title")
        if s_num is not None and e_num is not None:
            ep_suffix = f" - S{int(s_num):02d}E{int(e_num):02d}"
            if e_title:
                ep_suffix += f" - {e_title}"

    file_entries: list[dict[str, Any]] = []
    if episode_file.get("path") or (series.get("path") and episode_file.get("relativePath")):
        file_entries.append(episode_file)
    for rf in renamed_files:
        if isinstance(rf, dict) and (rf.get("path") or rf.get("relativePath")):
            file_entries.append(rf)

    if not file_entries:
        _record_webhook_event(
            db_path=target_db,
            source="sonarr",
            event_type=event_type,
            title=series_title,
            file_path=None,
            origin_lang=orig_lang_iso,
            action_taken="missing_file_path",
            payload=payload,
            status="error",
            error_message="Sonarr payload missing episodeFile.path",
        )
        raise ValueError("Sonarr Download/Rename payload must include episodeFile.path")

    results: list[dict[str, Any]] = []
    last_event_id: Optional[int] = None
    download_id = download_id_hint or None
    direct_play_trace_updates: list[dict[str, Any]] = []
    dedupe_checked = False

    should_refresh_tv = False
    for ef in file_entries:
        raw_path = str(ef.get("path") or "").strip()
        if not raw_path and series.get("path") and ef.get("relativePath"):
            raw_path = f"{str(series['path']).rstrip('/')}/{str(ef['relativePath']).lstrip('/')}"
        mapped_path = map_arr_path(raw_path, library_type="tv", settings=cfg)

        swapped_row = _check_post_swap_loop_guard(target_db, mapped_path)
        if swapped_row is not None:
            last_event_id = _record_webhook_event(
                db_path=target_db,
                source="sonarr",
                event_type=event_type,
                title=swapped_row.get("title") or series_title,
                file_path=swapped_row.get("file_path") or mapped_path.as_posix(),
                origin_lang=swapped_row.get("origin_lang") or orig_lang_iso,
                action_taken="ignored_post_swap_mtime",
                payload=payload,
                video_file_id=int(swapped_row["id"]),
            )
            loop_trace_id: Optional[int] = None
            try:
                lt = record_arr_loop_skipped(
                    arr_source="sonarr",
                    title=str(swapped_row.get("title") or series_title or mapped_path.stem),
                    file_path=str(swapped_row.get("file_path") or mapped_path.as_posix()),
                    media_type="tv",
                    arr_event_id=last_event_id,
                    video_file_id=int(swapped_row["id"]),
                    roku_status=swapped_row.get("roku_status"),
                    db_path=target_db,
                )
                loop_trace_id = int(lt["id"])
            except Exception:
                pass
            results.append(
                {
                    "trace_id": loop_trace_id,
                    "video_file_id": int(swapped_row["id"]),
                    "file_path": swapped_row.get("file_path") or mapped_path.as_posix(),
                    "origin_lang": swapped_row.get("origin_lang"),
                    "origin_confidence": float(swapped_row.get("origin_confidence") or 0.0),
                    "is_foreign_film": bool(swapped_row.get("is_foreign_film")),
                    "roku_status": swapped_row.get("roku_status"),
                    "auto_remux_job_id": None,
                    "loop_suppressed": True,
                    "action_taken": "ignored_post_swap_mtime",
                }
            )
            continue

        if not dedupe_checked:
            dedupe_checked = True
            dup = check_and_record_webhook_dedupe(
                target_db,
                source="sonarr",
                event_type=event_type,
                dedupe_key=dedupe_key,
                window_seconds=cfg.webhook_dedupe_seconds,
            )
            if dup is not None:
                return dup
            record_webhook_source_health(target_db, source="sonarr", event_type=event_type, is_test=False)

        display_title = f"{series_title}{ep_suffix}" if series_title else mapped_path.stem
        trace_id: Optional[int] = None
        try:
            trace_rec = correlate_arr_import_started(
                arr_source="sonarr",
                title=display_title,
                file_path=mapped_path.as_posix(),
                media_type="tv",
                download_id=download_id,
                db_path=target_db,
            )
            trace_id = int(trace_rec["id"])
        except Exception:
            trace_id = None

        arr_meta = {
            "sonarr_series_id": series.get("id"),
            "sonarr_episode_file_id": ef.get("id"),
            "tvdb_id": series.get("tvdbId"),
            "title": display_title,
            "year": series.get("year"),
            "arr_original_language": orig_lang_raw,
            "arr_original_title": series.get("originalTitle") or series_title,
            "arr_source": "sonarr",
        }

        inspected = inspect_and_upsert_video_file(
            mapped_path,
            library_type="tv",
            library_root=cfg.tv_root,
            db_path=target_db,
            settings=cfg,
            arr_metadata=arr_meta,
            probe_fn=probe_fn,
            probe_payload=probe_payload,
            force_reprobe=True,
        )
        video = inspected["video"]
        plan = inspected["plan"]
        auto_job_id = _maybe_enqueue_auto_remux(
            db_path=target_db,
            video_id=int(video["id"]),
            plan=plan,
            settings=cfg,
        )
        is_direct_play_fast_path = auto_job_id is None and video.get("roku_status") == "DIRECT_PLAY_READY"
        if is_direct_play_fast_path:
            should_refresh_tv = True
        action_taken = (
            f"probed_and_enqueued_job:{auto_job_id}"
            if auto_job_id is not None
            else f"probed:{video['roku_status']}"
        )
        last_event_id = _record_webhook_event(
            db_path=target_db,
            source="sonarr",
            event_type=event_type,
            title=video["title"],
            file_path=video["file_path"],
            origin_lang=video["origin_lang"],
            action_taken=action_taken,
            payload=payload,
            video_file_id=int(video["id"]),
        )
        if trace_id is not None:
            if is_direct_play_fast_path:
                direct_play_trace_updates.append(
                    {
                        "trace_id": trace_id,
                        "arr_event_id": last_event_id,
                        "video_file_id": int(video["id"]),
                        "title": video["title"],
                        "file_path": video["file_path"],
                        "roku_status": video.get("roku_status"),
                    }
                )
            else:
                try:
                    record_arr_import_outcome(
                        trace_id,
                        arr_event_id=last_event_id,
                        video_file_id=int(video["id"]),
                        title=video["title"],
                        file_path=video["file_path"],
                        roku_status=video.get("roku_status"),
                        remux_job_id=auto_job_id,
                        jellyfin_refresh_result=None,
                        db_path=target_db,
                    )
                except Exception:
                    pass
        results.append(
            {
                "trace_id": trace_id,
                "video_file_id": int(video["id"]),
                "file_path": video["file_path"],
                "origin_lang": video["origin_lang"],
                "origin_confidence": video["origin_confidence"],
                "is_foreign_film": video["is_foreign_film"],
                "roku_status": video["roku_status"],
                "auto_remux_job_id": auto_job_id,
                "action_taken": action_taken,
                "video": video,
                "plan": plan,
            }
        )

    primary = results[0]
    if should_refresh_tv:
        jf_refresh_res = _maybe_refresh_jellyfin_direct_play(scope="tv", db_path=target_db)
        for dp_item in direct_play_trace_updates:
            try:
                record_arr_import_outcome(
                    dp_item["trace_id"],
                    arr_event_id=dp_item["arr_event_id"],
                    video_file_id=dp_item["video_file_id"],
                    title=dp_item["title"],
                    file_path=dp_item["file_path"],
                    roku_status=dp_item["roku_status"],
                    remux_job_id=None,
                    jellyfin_refresh_result=jf_refresh_res,
                    db_path=target_db,
                )
            except Exception:
                pass

    return {
        "ok": True,
        "source": "sonarr",
        "event_type": event_type,
        "event_id": last_event_id,
        "dedupe_key": dedupe_key,
        "processed_count": len(results),
        **primary,
        "items": results,
    }


def _parse_seerr_profile_ids(env_name: str, default: set[int]) -> set[int]:
    raw = os.environ.get(env_name, "").strip()
    if not raw:
        return default
    ids = {int(x.strip()) for x in raw.split(",") if x.strip().isdigit()}
    return ids or default


def _arr_http_json(
    url: str,
    api_key: str,
    method: str = "GET",
    body: Optional[dict[str, Any]] = None,
) -> Any:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={
            "X-Api-Key": api_key,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
        return json.loads(raw) if raw.strip() else {}


def maybe_trigger_seerr_profile_search(
    payload: dict[str, Any],
    *,
    settings: Optional[RuntimeSettings] = None,
) -> dict[str, Any]:
    """
    Preserve automatic Sonarr/Radarr search trigger on approved Seerr requests whose
    assigned quality profile is in MEDIA_MEDIC_SEERR_AUTO_{MOVIE,TV}_PROFILES.
    Retries briefly to handle Seerr webhook-vs-Arr-add race conditions.
    """
    cfg = settings or get_settings()
    event = str(
        payload.get("notification_type")
        or payload.get("eventType")
        or payload.get("event")
        or ""
    ).strip().upper()
    if event not in {"MEDIA_APPROVED", "MEDIA_AUTO_APPROVED"}:
        res = {"triggered": False, "reason": f"ignored_event:{event or 'unknown'}"}
        logger.info("seerr_profile_search %s", res)
        return res

    media = payload.get("media") if isinstance(payload.get("media"), dict) else {}
    mtype = str(media.get("media_type") or payload.get("media_type") or "").strip().lower()

    def _to_int_id(val: Any) -> Optional[int]:
        if val is None or isinstance(val, bool):
            return None
        s = str(val).strip()
        if not s or "{{" in s or not s.isdigit():
            return None
        n = int(s)
        return n if n > 0 else None

    tmdb_id = _to_int_id(media.get("tmdbId") or media.get("tmdb_id") or payload.get("tmdbId"))
    tvdb_id = _to_int_id(media.get("tvdbId") or media.get("tvdb_id") or payload.get("tvdbId"))

    r_url = (cfg.radarr_url or "").rstrip("/")
    r_key = (cfg.radarr_api_key or "").strip()
    s_url = (cfg.sonarr_url or "").rstrip("/")
    s_key = (cfg.sonarr_api_key or "").strip()

    max_attempts = 5
    backoff_sec = 1.0

    for attempt in range(1, max_attempts + 1):
        try:
            if mtype == "movie" and tmdb_id and r_key and r_url:
                auto_ids = _parse_seerr_profile_ids("MEDIA_MEDIC_SEERR_AUTO_MOVIE_PROFILES", {4, 6})
                rows = _arr_http_json(f"{r_url}/api/v3/movie?tmdbId={tmdb_id}", r_key)
                mv = rows[0] if isinstance(rows, list) and rows else None
                if not mv:
                    if attempt < max_attempts:
                        time.sleep(backoff_sec * attempt)
                        continue
                    res = {"triggered": False, "reason": "movie_not_in_radarr", "tmdb_id": tmdb_id}
                    logger.info("seerr_profile_search %s", res)
                    return res
                pid = int(mv.get("qualityProfileId") or 0)
                if pid not in auto_ids:
                    res = {"triggered": False, "reason": f"manual_profile:{pid}", "movie_id": mv.get("id")}
                    logger.info("seerr_profile_search %s", res)
                    return res
                if mv.get("hasFile"):
                    res = {"triggered": False, "reason": "already_has_file", "movie_id": mv.get("id"), "profile_id": pid}
                    logger.info("seerr_profile_search %s", res)
                    return res
                q = _arr_http_json(f"{r_url}/api/v3/queue?pageSize=500", r_key)
                if any(int(r.get("movieId") or 0) == int(mv["id"]) for r in (q.get("records") or [])):
                    res = {"triggered": False, "reason": "already_in_queue", "movie_id": mv.get("id"), "profile_id": pid}
                    logger.info("seerr_profile_search %s", res)
                    return res
                cmd = _arr_http_json(
                    f"{r_url}/api/v3/command",
                    r_key,
                    "POST",
                    {"name": "MoviesSearch", "movieIds": [int(mv["id"])]},
                )
                res = {
                    "triggered": True,
                    "target": "radarr",
                    "movie_id": mv["id"],
                    "profile_id": pid,
                    "command_id": cmd.get("id") if isinstance(cmd, dict) else None,
                    "attempt": attempt,
                }
                logger.info("seerr_profile_search %s", res)
                return res

            if mtype in {"tv", "series"} and tvdb_id and s_key and s_url:
                auto_ids = _parse_seerr_profile_ids("MEDIA_MEDIC_SEERR_AUTO_TV_PROFILES", {4, 6})
                rows = _arr_http_json(f"{s_url}/api/v3/series?tvdbId={tvdb_id}", s_key)
                sr = rows[0] if isinstance(rows, list) and rows else None
                if not sr:
                    if attempt < max_attempts:
                        time.sleep(backoff_sec * attempt)
                        continue
                    res = {"triggered": False, "reason": "series_not_in_sonarr", "tvdb_id": tvdb_id}
                    logger.info("seerr_profile_search %s", res)
                    return res
                pid = int(sr.get("qualityProfileId") or 0)
                if pid not in auto_ids:
                    res = {"triggered": False, "reason": f"manual_profile:{pid}", "series_id": sr.get("id")}
                    logger.info("seerr_profile_search %s", res)
                    return res
                st = sr.get("statistics") or {}
                if int(st.get("episodeFileCount") or 0) > 0 and float(st.get("percentOfEpisodes") or 0) >= 100:
                    res = {"triggered": False, "reason": "series_complete", "series_id": sr.get("id"), "profile_id": pid}
                    logger.info("seerr_profile_search %s", res)
                    return res
                q = _arr_http_json(f"{s_url}/api/v3/queue?pageSize=500", s_key)
                if any(int(r.get("seriesId") or 0) == int(sr["id"]) for r in (q.get("records") or [])):
                    res = {"triggered": False, "reason": "already_in_queue", "series_id": sr.get("id"), "profile_id": pid}
                    logger.info("seerr_profile_search %s", res)
                    return res
                cmd = _arr_http_json(
                    f"{s_url}/api/v3/command",
                    s_key,
                    "POST",
                    {"name": "SeriesSearch", "seriesId": int(sr["id"])},
                )
                res = {
                    "triggered": True,
                    "target": "sonarr",
                    "series_id": sr["id"],
                    "profile_id": pid,
                    "command_id": cmd.get("id") if isinstance(cmd, dict) else None,
                    "attempt": attempt,
                }
                logger.info("seerr_profile_search %s", res)
                return res

            res = {"triggered": False, "reason": "missing_ids_or_config", "media_type": mtype, "tmdb_id": tmdb_id, "tvdb_id": tvdb_id}
            logger.info("seerr_profile_search %s", res)
            return res
        except Exception as exc:
            if attempt < max_attempts:
                time.sleep(backoff_sec * attempt)
                continue
            res = {"triggered": False, "reason": f"error:{type(exc).__name__}", "detail": str(exc)}
            logger.warning("seerr_profile_search %s", res)
            return res

    return {"triggered": False, "reason": "exhausted"}

def handle_seerr_webhook(
    payload: dict[str, Any],
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
) -> dict[str, Any]:
    """
    Unified Seerr / Overseerr / Jellyseerr webhook handler:
      - Normalizes `Test` pings cleanly into `webhook_source_health.last_test_at`
        with zero `pipeline_traces` rows.
      - Enforces deterministic idempotency deduplication within `WEBHOOK_DEDUPE_SECONDS`.
      - Advances canonical pipeline traces via `record_seerr_stage` (list-shaped stages_json).
      - Preserves automatic Radarr/Sonarr profile search triggering on approved requests.
    """
    cfg = settings or get_settings()
    target_db = db_path or get_db_path()
    init_db(target_db)

    event = str(
        payload.get("notification_type")
        or payload.get("eventType")
        or payload.get("event")
        or payload.get("type")
        or "test"
    ).strip()
    ev_lower = event.lower()
    if "test" in ev_lower:
        health = record_webhook_source_health(
            target_db,
            source="seerr",
            event_type=event,
            is_test=True,
        )
        return {
            "ok": True,
            "source": "seerr",
            "event": event,
            "event_type": event,
            "action_taken": "test_ok",
            "ignored": "test_notification",
            "last_test_at": health["last_test_at"],
        }

    media = payload.get("media") if isinstance(payload.get("media"), dict) else {}
    req_info = payload.get("request") if isinstance(payload.get("request"), dict) else {}
    subject = str(
        payload.get("subject")
        or media.get("tmdbId")
        or media.get("tvdbId")
        or payload.get("message")
        or "Seerr Event"
    ).strip()
    media_type = str(media.get("media_type") or payload.get("media_type") or "movie").lower()
    if media_type not in ("movie", "tv"):
        media_type = "tv" if "series" in ev_lower or "tv" in ev_lower else "movie"
    arr_source = "sonarr" if media_type == "tv" else "radarr"
    ext_id = (
        media.get("tvdbId")
        if media_type == "tv" and media.get("tvdbId")
        else (media.get("tmdbId") or media.get("tmdb_id") or media.get("tvdb_id"))
    )
    req_id = req_info.get("request_id") or req_info.get("id") or ""

    def _norm(s: str) -> str:
        s = re.sub(r"[._-]+", " ", s.lower())
        s = re.sub(r"\(\d{4}\)", "", s)
        return re.sub(r"[^a-z0-9]+", " ", s).strip()

    norm_subject = _norm(subject)
    dedupe_key = compute_webhook_dedupe_key(
        source="seerr",
        event_type=event,
        media_id=ext_id or norm_subject,
        file_or_download_id=req_id or f"{media_type}:{norm_subject}",
    )
    dup = check_and_record_webhook_dedupe(
        target_db,
        source="seerr",
        event_type=event,
        dedupe_key=dedupe_key,
        window_seconds=cfg.webhook_dedupe_seconds,
    )
    if dup is not None:
        return dup

    record_webhook_source_health(target_db, source="seerr", event_type=event, is_test=False)

    stage = "seerr_requested"
    pct = 5.0
    stage_reason: Optional[str] = None
    if "fail" in ev_lower or "declin" in ev_lower:
        stage = "failed"
        pct = 0.0
        stage_reason = f"Seerr event: {event}"
    elif "avail" in ev_lower:
        stage = "ready"
        pct = 100.0
    elif "approv" in ev_lower:
        stage = "seerr_approved"
        pct = 10.0

    trace_key = f"seerr:{media_type}:{ext_id or norm_subject or 'unknown'}"
    trace = record_seerr_stage(
        trace_key=trace_key,
        title=subject,
        media_type=media_type,
        arr_source=arr_source,
        stage=stage,
        event_name=event,
        progress_pct=pct,
        stage_reason=stage_reason,
        db_path=target_db,
    )

    try:
        from .webhook_tracker import get_event_hub
        get_event_hub().publish(
            "seerr_event",
            {
                "trace_key": trace["trace_key"],
                "trace_id": trace["id"],
                "title": trace["title"],
                "media_type": trace["media_type"],
                "arr_source": arr_source,
                "event": event,
                "stage": trace["current_stage"],
                "canonical_stage": trace["canonical_stage"],
            },
        )
    except Exception:
        pass

        profile_search = None
        try:
            record_seerr_request_in_snapshot(payload)
        except Exception as _snap_exc:
            logger.warning('seerr_snapshot_record_error %s', _snap_exc)
        # seerr_delete_guard
        _ev_del = str(payload.get('notification_type') or payload.get('eventType') or payload.get('event') or '').strip().upper()
        if any(k in _ev_del for k in ('DECLINED', 'DELETED', 'REMOVED')):
            _m = payload.get('media') if isinstance(payload.get('media'), dict) else {}
            _mt = str(_m.get('media_type') or payload.get('media_type') or '').strip().lower()
            _tmdb = _m.get('tmdbId') or payload.get('tmdbId')
            _tvdb = _m.get('tvdbId') or payload.get('tvdbId')
            try:
                _del_res = check_or_delete_arr_for_seerr_removal(
                    _mt,
                    tmdb_id=int(_tmdb) if str(_tmdb or '').isdigit() else None,
                    tvdb_id=int(_tvdb) if str(_tvdb or '').isdigit() else None,
                    confirm=False,
                    settings=cfg,
                )
                logger.info('seerr_delete_guard %s', _del_res)
            except Exception as _exc:
                logger.warning('seerr_delete_guard_error %s', _exc)
        profile_search = maybe_trigger_seerr_profile_search(payload, settings=cfg)
    return {
        "ok": True,
        "status": "ok",
        "source": "seerr",
        "trace_id": trace["id"],
        "trace_key": trace["trace_key"],
        "dedupe_key": dedupe_key,
        "event": event,
        "event_type": event,
        "subject": subject,
        "media_type": media_type,
        "arr_source": arr_source,
        "stage": trace["current_stage"],
        "canonical_stage": trace["canonical_stage"],
        "tmdb_id": media.get("tmdbId"),
        "tvdb_id": media.get("tvdbId"),
        "requested_by": req_info.get("requestedBy_username") or payload.get("requestedBy"),
        "profile_search": locals().get("profile_search"),
    }


def _apply_arr_metadata_to_db(
    *,
    db_path: Path,
    mapped_path: Path,
    library_type: str,
    library_root: Path,
    arr_meta: dict[str, Any],
    settings: RuntimeSettings,
    probe_fn: Optional[ProbeFn] = None,
) -> str:
    """
    Merge Radarr/Sonarr metadata into SQLite video_files.
    - If row already exists: updates Arr fields and re-evaluates origin + Roku status from stored streams.
    - If file exists on disk and not yet in DB: probes & inserts via inspect_and_upsert_video_file.
    - Otherwise: creates/updates metadata-linked row (ready for next scan) with authoritative origin.
    """
    path_str = mapped_path.resolve().as_posix() if mapped_path.exists() else mapped_path.as_posix()
    now_iso = _utc_now_iso()

    with db_session(db_path) as conn:
        existing = conn.execute(
            "SELECT id, last_probed_at FROM video_files WHERE file_path = ? OR path = ? LIMIT 1",
            (path_str, path_str),
        ).fetchone()

    if existing is None and mapped_path.is_file():
        inspect_and_upsert_video_file(
            mapped_path,
            library_type=library_type,
            library_root=library_root,
            db_path=db_path,
            settings=settings,
            arr_metadata=arr_meta,
            probe_fn=probe_fn,
            force_reprobe=False,
        )
        return "probed_and_linked"

    with db_write_session(db_path) as conn:
        row = conn.execute(
            "SELECT * FROM video_files WHERE file_path = ? OR path = ? LIMIT 1",
            (path_str, path_str),
        ).fetchone()

        if row is not None:
            video_id = int(row["id"])
            streams = _load_streams_for_file(conn, video_id)
            audio_streams = [s for s in streams if s.get("codec_type") == "audio"]
            user_override = (
                str(row["origin_lang"])
                if row["origin_source"] == "user_override" and row["origin_lang"]
                else None
            )
            origin = classify_video_origin(
                file_path=mapped_path,
                audio_streams=audio_streams,
                arr_original_language=arr_meta.get("arr_original_language"),
                arr_source=arr_meta.get("arr_source"),
                user_override_lang=user_override,
            )
            plan = evaluate_video_and_build_plan(
                file_path=mapped_path,
                size_bytes=int(row["size_bytes"] or row["file_size"] or 0),
                overall_bitrate=row["overall_bitrate"],
                streams=streams,
                origin=origin,
                settings=settings,
                foreign_default_audio=row["user_default_audio"],
            )
            conn.execute(
                """
                UPDATE video_files
                SET title = COALESCE(?, title),
                    year = COALESCE(?, year),
                    radarr_movie_id = COALESCE(?, radarr_movie_id),
                    sonarr_series_id = COALESCE(?, sonarr_series_id),
                    sonarr_episode_file_id = COALESCE(?, sonarr_episode_file_id),
                    tmdb_id = COALESCE(?, tmdb_id),
                    tvdb_id = COALESCE(?, tvdb_id),
                    arr_original_language = COALESCE(?, arr_original_language),
                    arr_original_title = COALESCE(?, arr_original_title),
                    arr_synced_at = ?,
                    origin_lang = ?,
                    origin_confidence = ?,
                    origin_source = ?,
                    is_foreign_film = ?,
                    review_required = ?,
                    origin_reasons_json = ?,
                    roku_status = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    arr_meta.get("title"),
                    arr_meta.get("year"),
                    arr_meta.get("radarr_movie_id"),
                    arr_meta.get("sonarr_series_id"),
                    arr_meta.get("sonarr_episode_file_id"),
                    arr_meta.get("tmdb_id"),
                    arr_meta.get("tvdb_id"),
                    arr_meta.get("arr_original_language"),
                    arr_meta.get("arr_original_title"),
                    now_iso,
                    origin.origin_lang,
                    origin.origin_confidence,
                    origin.origin_source,
                    1 if origin.is_foreign_film else 0,
                    1 if origin.review_required else 0,
                    json.dumps(list(origin.reasons)),
                    plan["roku_status"],
                    now_iso,
                    video_id,
                ),
            )
            conn.execute("DELETE FROM video_audit_findings WHERE video_file_id = ?", (video_id,))
            for f in plan["findings"]:
                conn.execute(
                    """
                    INSERT INTO video_audit_findings (
                        video_file_id, finding_type, code, severity, summary,
                        recommended_action, details_json, status, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, '{}', 'open', ?)
                    """,
                    (
                        video_id,
                        f["code"],
                        f["code"],
                        f["severity"],
                        f["summary"],
                        f.get("recommended_action") or "",
                        now_iso,
                    ),
                )
            return "updated_existing"

        # File not yet scanned / mounted on disk: persist authoritative Arr metadata entry
        origin = classify_video_origin(
            file_path=mapped_path,
            audio_streams=[],
            arr_original_language=arr_meta.get("arr_original_language"),
            arr_source=arr_meta.get("arr_source"),
        )
        try:
            rel_path = mapped_path.relative_to(library_root).as_posix()
        except ValueError:
            rel_path = mapped_path.name

        conn.execute(
            """
            INSERT INTO video_files (
                library_type, path, file_path, rel_path, title, year,
                file_size, size_bytes, mtime_ns, container, roku_status,
                origin_lang, origin_confidence, origin_source,
                is_foreign_film, review_required, origin_reasons_json,
                radarr_movie_id, sonarr_series_id, sonarr_episode_file_id,
                tmdb_id, tvdb_id, arr_original_language, arr_original_title,
                arr_synced_at, updated_at
            ) VALUES (
                ?, ?, ?, ?, ?, ?,
                0, 0, 0, ?, ?,
                ?, ?, ?,
                ?, ?, ?,
                ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?
            )
            """,
            (
                library_type,
                path_str,
                path_str,
                rel_path,
                arr_meta.get("title") or mapped_path.stem,
                arr_meta.get("year"),
                mapped_path.suffix.lstrip(".").lower() or "mkv",
                "REVIEW_REQUIRED" if origin.review_required else "DIRECT_PLAY_READY",
                origin.origin_lang,
                origin.origin_confidence,
                origin.origin_source,
                1 if origin.is_foreign_film else 0,
                1 if origin.review_required else 0,
                json.dumps(list(origin.reasons)),
                arr_meta.get("radarr_movie_id"),
                arr_meta.get("sonarr_series_id"),
                arr_meta.get("sonarr_episode_file_id"),
                arr_meta.get("tmdb_id"),
                arr_meta.get("tvdb_id"),
                arr_meta.get("arr_original_language"),
                arr_meta.get("arr_original_title"),
                now_iso,
                now_iso,
            ),
        )
        return "indexed_metadata_only"


def sync_arr_libraries(
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    http_client: Any = None,
    probe_fn: Optional[ProbeFn] = None,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """
    Full-Library Local API Sync (`POST /api/arr/sync`):
      - Radarr: GET {RADARR_URL}/api/v3/movie
      - Sonarr: GET {SONARR_URL}/api/v3/series + GET {SONARR_URL}/api/v3/episodefile?seriesId={id}
    """
    cfg = settings or get_settings()
    target_db = db_path or get_db_path()
    init_db(target_db)

    now_iso = _utc_now_iso()
    radarr_summary: dict[str, Any] = {
        "configured": bool(cfg.radarr_url and cfg.radarr_api_key),
        "reachable": False,
        "synced_movies": 0,
        "skipped": 0,
        "error": None,
    }
    sonarr_summary: dict[str, Any] = {
        "configured": bool(cfg.sonarr_url and cfg.sonarr_api_key),
        "reachable": False,
        "synced_series": 0,
        "synced_episodes": 0,
        "skipped": 0,
        "error": None,
    }

    # --- Radarr Sync ---
    if radarr_summary["configured"]:
        try:
            base = _validate_http_url(cfg.radarr_url, "Radarr")
            movies = _http_get_arr_json(
                f"{base}/api/v3/movie",
                cfg.radarr_api_key,
                timeout=timeout,
                http_client=http_client,
            )
            radarr_summary["reachable"] = True
            if isinstance(movies, list):
                for m in movies:
                    if not isinstance(m, dict):
                        continue
                    mf = m.get("movieFile")
                    if not isinstance(mf, dict) or not mf.get("path"):
                        radarr_summary["skipped"] += 1
                        continue
                    try:
                        mapped = map_arr_path(str(mf["path"]), library_type="movie", settings=cfg)
                    except ValueError:
                        radarr_summary["skipped"] += 1
                        continue
                    orig_lang = _extract_language_name(m.get("originalLanguage"))
                    _apply_arr_metadata_to_db(
                        db_path=target_db,
                        mapped_path=mapped,
                        library_type="movie",
                        library_root=cfg.movies_root,
                        arr_meta={
                            "radarr_movie_id": m.get("id"),
                            "tmdb_id": m.get("tmdbId"),
                            "title": m.get("title"),
                            "year": m.get("year"),
                            "arr_original_language": orig_lang,
                            "arr_original_title": m.get("originalTitle"),
                            "arr_source": "radarr",
                        },
                        settings=cfg,
                        probe_fn=probe_fn,
                    )
                    radarr_summary["synced_movies"] += 1
        except Exception as exc:
            radarr_summary["error"] = str(exc)

    # --- Sonarr Sync ---
    if sonarr_summary["configured"]:
        try:
            base = _validate_http_url(cfg.sonarr_url, "Sonarr")
            series_list = _http_get_arr_json(
                f"{base}/api/v3/series",
                cfg.sonarr_api_key,
                timeout=timeout,
                http_client=http_client,
            )
            sonarr_summary["reachable"] = True
            if isinstance(series_list, list):
                for s in series_list:
                    if not isinstance(s, dict) or s.get("id") is None:
                        continue
                    sid = int(s["id"])
                    orig_lang = _extract_language_name(s.get("originalLanguage"))
                    ep_files = _http_get_arr_json(
                        f"{base}/api/v3/episodefile?seriesId={sid}",
                        cfg.sonarr_api_key,
                        timeout=timeout,
                        http_client=http_client,
                    )
                    sonarr_summary["synced_series"] += 1
                    if not isinstance(ep_files, list):
                        continue
                    for ef in ep_files:
                        if not isinstance(ef, dict) or not ef.get("path"):
                            sonarr_summary["skipped"] += 1
                            continue
                        try:
                            mapped = map_arr_path(str(ef["path"]), library_type="tv", settings=cfg)
                        except ValueError:
                            sonarr_summary["skipped"] += 1
                            continue
                        ep_title = f"{s.get('title') or 'Series'} - {mapped.stem}"
                        _apply_arr_metadata_to_db(
                            db_path=target_db,
                            mapped_path=mapped,
                            library_type="tv",
                            library_root=cfg.tv_root,
                            arr_meta={
                                "sonarr_series_id": sid,
                                "sonarr_episode_file_id": ef.get("id"),
                                "tvdb_id": s.get("tvdbId"),
                                "title": ep_title,
                                "year": s.get("year"),
                                "arr_original_language": orig_lang,
                                "arr_original_title": s.get("originalTitle") or s.get("title"),
                                "arr_source": "sonarr",
                            },
                            settings=cfg,
                            probe_fn=probe_fn,
                        )
                        sonarr_summary["synced_episodes"] += 1
        except Exception as exc:
            sonarr_summary["error"] = str(exc)

    # Update sync_state reachability & timestamps
    with db_write_session(target_db) as conn:
        conn.execute(
            """
            UPDATE sync_state
            SET radarr_reachable = ?,
                radarr_last_sync_at = CASE WHEN ? = 1 THEN ? ELSE radarr_last_sync_at END,
                sonarr_reachable = ?,
                sonarr_last_sync_at = CASE WHEN ? = 1 THEN ? ELSE sonarr_last_sync_at END,
                updated_at = ?
            WHERE key = 'global'
            """,
            (
                1 if radarr_summary["reachable"] else 0,
                1 if radarr_summary["reachable"] else 0,
                now_iso,
                1 if sonarr_summary["reachable"] else 0,
                1 if sonarr_summary["reachable"] else 0,
                now_iso,
                now_iso,
            ),
        )

    return {
        "status": "completed",
        "synced_at": now_iso,
        "radarr": radarr_summary,
        "sonarr": sonarr_summary,
    }


def list_arr_events(
    *,
    source: Optional[str] = None,
    limit: int = 50,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    """Return recent Radarr/Sonarr webhook intake events ordered newest-first."""
    target_db = db_path or get_db_path()
    init_db(target_db)

    clauses: list[str] = []
    params: list[Any] = []
    if source and source.lower() in {"radarr", "sonarr"}:
        clauses.append("source = ?")
        params.append(source.lower())

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    with db_session(target_db) as conn:
        total = int(
            conn.execute(f"SELECT COUNT(*) FROM arr_webhook_events {where_sql}", params).fetchone()[0]
        )
        rows = conn.execute(
            f"""
            SELECT id, source, event_type, title, file_path, origin_lang,
                   action_taken, video_file_id, status, error_message,
                   received_at, processed_at
            FROM arr_webhook_events
            {where_sql}
            ORDER BY id DESC
            LIMIT ?
            """,
            [*params, limit],
        ).fetchall()

    items = [
        {
            "id": int(r["id"]),
            "source": str(r["source"]),
            "event_type": str(r["event_type"]),
            "title": r["title"],
            "file_path": r["file_path"],
            "origin_lang": r["origin_lang"],
            "action_taken": r["action_taken"],
            "video_file_id": r["video_file_id"],
            "status": str(r["status"]),
            "error_message": r["error_message"],
            "received_at": str(r["received_at"]),
            "processed_at": r["processed_at"],
        }
        for r in rows
    ]
    return {"items": items, "total": total}


import json as _json
import sqlite3 as _sqlite3
from datetime import datetime as _dt, timezone as _tz

def _seerr_delete_db_path() -> str:
    try:
        from backend.main import get_db_path
        return str(get_db_path())
    except Exception:
        return "/data/media_medic.db"

def _ensure_seerr_delete_table(con: _sqlite3.Connection) -> None:
    con.execute("""
        CREATE TABLE IF NOT EXISTS seerr_pending_deletes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            media_type TEXT NOT NULL,
            tmdb_id INTEGER,
            tvdb_id INTEGER,
            arr_source TEXT NOT NULL,
            arr_id INTEGER NOT NULL,
            title TEXT,
            reason TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            created_at TEXT NOT NULL,
            resolved_at TEXT
        )
    """)
    con.commit()

def list_pending_seerr_deletes(db_path: Optional[str] = None) -> list[dict[str, Any]]:
    path = db_path or _seerr_delete_db_path()
    con = _sqlite3.connect(path)
    con.row_factory = _sqlite3.Row
    try:
        _ensure_seerr_delete_table(con)
        rows = con.execute(
            "SELECT * FROM seerr_pending_deletes WHERE status='pending' ORDER BY id DESC"
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        con.close()

def check_or_delete_arr_for_seerr_removal(
    media_type: str,
    *,
    tmdb_id: Optional[int] = None,
    tvdb_id: Optional[int] = None,
    confirm: bool = False,
    delete_files: bool = False,
    pending_id: Optional[int] = None,
    settings: Optional[RuntimeSettings] = None,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    cfg = settings or get_settings()
    mtype = (media_type or "").strip().lower()
    path = db_path or _seerr_delete_db_path()
    now = _dt.now(_tz.utc).isoformat()

    def _record_pending(arr_source: str, arr_id: int, title: str, reason: str) -> int:
        con = _sqlite3.connect(path)
        try:
            _ensure_seerr_delete_table(con)
            existing = con.execute(
                """SELECT id FROM seerr_pending_deletes
                   WHERE status='pending' AND arr_source=? AND arr_id=?""",
                (arr_source, arr_id),
            ).fetchone()
            if existing:
                return int(existing[0])
            cur = con.execute(
                """INSERT INTO seerr_pending_deletes
                   (media_type, tmdb_id, tvdb_id, arr_source, arr_id, title, reason, status, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?)""",
                (mtype, tmdb_id, tvdb_id, arr_source, arr_id, title, reason, now),
            )
            con.commit()
            return int(cur.lastrowid)
        finally:
            con.close()

    def _mark_resolved(arr_source: str, arr_id: int, status: str) -> None:
        con = _sqlite3.connect(path)
        try:
            _ensure_seerr_delete_table(con)
            if pending_id is not None:
                con.execute(
                    "UPDATE seerr_pending_deletes SET status=?, resolved_at=? WHERE id=?",
                    (status, now, pending_id),
                )
            else:
                con.execute(
                    """UPDATE seerr_pending_deletes SET status=?, resolved_at=?
                       WHERE status='pending' AND arr_source=? AND arr_id=?""",
                    (status, now, arr_source, arr_id),
                )
            con.commit()
        finally:
            con.close()

    if mtype == "movie" and tmdb_id:
        r_url = (cfg.radarr_url or "").rstrip("/")
        r_key = (cfg.radarr_api_key or "").strip()
        if not r_url or not r_key:
            return {"deleted": False, "reason": "radarr_not_configured"}
        rows = _arr_http_json(f"{r_url}/api/v3/movie?tmdbId={int(tmdb_id)}", r_key)
        mv = rows[0] if isinstance(rows, list) and rows else None
        if not mv:
            return {"deleted": False, "reason": "not_in_radarr", "tmdb_id": int(tmdb_id)}
        arr_id = int(mv["id"])
        title = str(mv.get("title") or f"tmdb:{tmdb_id}")
        has_file = (
            bool(mv.get("hasFile"))
            or int(mv.get("movieFileId") or 0) > 0
            or int(mv.get("sizeOnDisk") or 0) > 0
        )
        is_avail = bool(mv.get("isAvailable"))
        if has_file and not confirm:
            pid = _record_pending("radarr", arr_id, title, "movie_available_or_has_file")
            return {
                "deleted": False,
                "confirmation_required": True,
                "pending_id": pid,
                "arr_source": "radarr",
                "arr_id": arr_id,
                "title": title,
                "has_file": has_file,
                "is_available": is_avail,
            }
        del_flag = "true" if (delete_files or (confirm and has_file)) else "false"
        _arr_http_json(
            f"{r_url}/api/v3/movie/{arr_id}?deleteFiles={del_flag}&addImportExclusion=false",
            r_key,
            "DELETE",
        )
        _mark_resolved("radarr", arr_id, "confirmed_deleted" if confirm else "deleted")
        return {"deleted": True, "arr_source": "radarr", "arr_id": arr_id, "title": title, "delete_files": del_flag == "true"}

    if mtype in {"tv", "series"} and tvdb_id:
        s_url = (cfg.sonarr_url or "").rstrip("/")
        s_key = (cfg.sonarr_api_key or "").strip()
        if not s_url or not s_key:
            return {"deleted": False, "reason": "sonarr_not_configured"}
        rows = _arr_http_json(f"{s_url}/api/v3/series?tvdbId={int(tvdb_id)}", s_key)
        sr = rows[0] if isinstance(rows, list) and rows else None
        if not sr:
            return {"deleted": False, "reason": "not_in_sonarr", "tvdb_id": int(tvdb_id)}
        arr_id = int(sr["id"])
        title = str(sr.get("title") or f"tvdb:{tvdb_id}")
        st_s = sr.get("statistics") or {}
        ep_files = int(st_s.get("episodeFileCount") or 0)
        sz_disk = int(st_s.get("sizeOnDisk") or 0)
        if (ep_files > 0 or sz_disk > 0) and not confirm:
            pid = _record_pending("sonarr", arr_id, title, f"series_has_files:{ep_files}")
            return {
                "deleted": False,
                "confirmation_required": True,
                "pending_id": pid,
                "arr_source": "sonarr",
                "arr_id": arr_id,
                "title": title,
                "episode_file_count": ep_files,
            }
        del_flag = "true" if (delete_files or (confirm and ep_files > 0)) else "false"
        _arr_http_json(
            f"{s_url}/api/v3/series/{arr_id}?deleteFiles={del_flag}",
            s_key,
            "DELETE",
        )
        _mark_resolved("sonarr", arr_id, "confirmed_deleted" if confirm else "deleted")
        return {"deleted": True, "arr_source": "sonarr", "arr_id": arr_id, "title": title, "delete_files": del_flag == "true"}

    return {"deleted": False, "reason": "missing_ids_or_media_type"}

def confirm_pending_seerr_delete(
    pending_id: int,
    *,
    action: str = "confirm",
    delete_files: bool = True,
    settings: Optional[RuntimeSettings] = None,
    db_path: Optional[str] = None,
) -> dict[str, Any]:
    path = db_path or _seerr_delete_db_path()
    now = _dt.now(_tz.utc).isoformat()
    con = _sqlite3.connect(path)
    con.row_factory = _sqlite3.Row
    try:
        _ensure_seerr_delete_table(con)
        row = con.execute("SELECT * FROM seerr_pending_deletes WHERE id=?", (pending_id,)).fetchone()
        if not row:
            return {"ok": False, "reason": "not_found", "pending_id": pending_id}
        rec = dict(row)
        if action == "cancel":
            con.execute(
                "UPDATE seerr_pending_deletes SET status='cancelled', resolved_at=? WHERE id=?",
                (now, pending_id),
            )
            con.commit()
            return {"ok": True, "pending_id": pending_id, "status": "cancelled"}
    finally:
        con.close()

    res = check_or_delete_arr_for_seerr_removal(
        rec["media_type"],
        tmdb_id=rec["tmdb_id"],
        tvdb_id=rec["tvdb_id"],
        confirm=True,
        delete_files=delete_files,
        pending_id=pending_id,
        settings=settings,
        db_path=path,
    )
    return {"ok": bool(res.get("deleted")), "pending_id": pending_id, "result": res}


import os as _os
import threading as _threading
import urllib.request as _urllib_request

import logging as _logging
logger = _logging.getLogger('media_medic.seerr_sync')
_SEERR_POLLER_LOCK = _threading.Lock()
_SEERR_POLLER_STARTED = False

def _ensure_seerr_sync_tables(con: _sqlite3.Connection) -> None:
    con.execute("""
        CREATE TABLE IF NOT EXISTS seerr_request_snapshot (
            req_key TEXT PRIMARY KEY,
            media_type TEXT,
            tmdb_id INTEGER,
            tvdb_id INTEGER,
            updated_at TEXT
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS seerr_sync_config (
            k TEXT PRIMARY KEY,
            v TEXT
        )
    """)
    con.commit()

def set_seerr_sync_config(api_key: str, seerr_url: str = "http://seerr:5055", db_path: Optional[str] = None) -> None:
    path = db_path or _seerr_delete_db_path()
    con = _sqlite3.connect(path)
    try:
        _ensure_seerr_sync_tables(con)
        con.execute("INSERT OR REPLACE INTO seerr_sync_config (k, v) VALUES ('api_key', ?)", (api_key.strip(),))
        con.execute("INSERT OR REPLACE INTO seerr_sync_config (k, v) VALUES ('seerr_url', ?)", (seerr_url.rstrip('/'),))
        con.commit()
    finally:
        con.close()

def _get_seerr_sync_config(con: _sqlite3.Connection) -> tuple[str, str]:
    rows = dict(con.execute("SELECT k, v FROM seerr_sync_config").fetchall())
    url = (_os.environ.get("SEERR_URL") or rows.get("seerr_url") or "http://seerr:5055").rstrip("/")
    key = (_os.environ.get("SEERR_API_KEY") or rows.get("api_key") or "").strip()
    return url, key

def record_seerr_request_in_snapshot(payload: dict[str, Any], db_path: Optional[str] = None) -> None:
    ev = str(payload.get("notification_type") or payload.get("eventType") or payload.get("event") or "").strip().upper()
    if ev not in {"MEDIA_PENDING", "MEDIA_APPROVED", "MEDIA_AUTO_APPROVED"}:
        return
    media = payload.get("media") if isinstance(payload.get("media"), dict) else {}
    req_obj = payload.get("request") if isinstance(payload.get("request"), dict) else {}
    mtype = str(media.get("media_type") or payload.get("media_type") or "").strip().lower()
    raw_tmdb = str(media.get("tmdbId") or payload.get("tmdbId") or "").strip()
    raw_tvdb = str(media.get("tvdbId") or payload.get("tvdbId") or "").strip()
    raw_rid = str(req_obj.get("request_id") or payload.get("request_id") or "").strip()
    tmdb_id = int(raw_tmdb) if raw_tmdb.isdigit() else None
    tvdb_id = int(raw_tvdb) if raw_tvdb.isdigit() else None
    if not mtype or not (tmdb_id or tvdb_id) or not raw_rid.isdigit():
        return
    req_key = f"{mtype}:{tmdb_id or tvdb_id}:{int(raw_rid)}"
    path = db_path or _seerr_delete_db_path()
    now = _dt.now(_tz.utc).isoformat()
    con = _sqlite3.connect(path)
    try:
        _ensure_seerr_sync_tables(con)
        con.execute(
            "INSERT OR REPLACE INTO seerr_request_snapshot VALUES (?,?,?,?,?)",
            (req_key, mtype, tmdb_id, tvdb_id, now),
        )
        con.execute("INSERT OR REPLACE INTO seerr_sync_config (k, v) VALUES ('seeded', '1')")
        con.commit()
    finally:
        con.close()

def sync_seerr_request_deletions(db_path: Optional[str] = None) -> dict[str, Any]:
    path = db_path or _seerr_delete_db_path()
    con = _sqlite3.connect(path)
    try:
        _ensure_seerr_sync_tables(con)
        seerr_url, api_key = _get_seerr_sync_config(con)
        if not api_key:
            return {"ok": False, "reason": "seerr_api_key_not_configured"}

        req = _urllib_request.Request(
            f"{seerr_url}/api/v1/request?take=500&skip=0",
            headers={"X-Api-Key": api_key},
        )
        with _urllib_request.urlopen(req, timeout=15) as resp:
            data = _json.loads(resp.read().decode("utf-8"))

        current: dict[str, dict[str, Any]] = {}
        active_media: set[tuple[str, Any]] = set()
        for r in data.get("results") or []:
            media = r.get("media") or {}
            mtype = str(media.get("mediaType") or r.get("type") or "").strip().lower()
            tmdb = media.get("tmdbId")
            tvdb = media.get("tvdbId")
            mid = tmdb or tvdb
            if not mtype or not mid:
                continue
            key = f"{mtype}:{mid}:{r.get('id')}"
            current[key] = {"media_type": mtype, "tmdb_id": tmdb, "tvdb_id": tvdb, "request_id": r.get("id")}
            active_media.add((mtype, mid))

        prev = {
            row[0]: {"media_type": row[1], "tmdb_id": row[2], "tvdb_id": row[3]}
            for row in con.execute("SELECT req_key, media_type, tmdb_id, tvdb_id FROM seerr_request_snapshot")
        }
        seeded_row = con.execute("SELECT v FROM seerr_sync_config WHERE k='seeded'").fetchone()
        already_seeded = bool(seeded_row and seeded_row[0] == "1") or bool(prev)
        now = _dt.now(_tz.utc).isoformat()

        results = []
        if already_seeded:
            cfg = get_settings()
            removed = [v for k, v in prev.items() if k not in current]
            for item in removed:
                mid = item["tmdb_id"] or item["tvdb_id"]
                if (item["media_type"], mid) in active_media:
                    results.append({"item": item, "result": {"deleted": False, "reason": "other_request_still_active"}})
                    continue
                res = check_or_delete_arr_for_seerr_removal(
                    item["media_type"],
                    tmdb_id=item["tmdb_id"],
                    tvdb_id=item["tvdb_id"],
                    confirm=False,
                    settings=cfg,
                    db_path=path,
                )
                logger.info("seerr_delete_poller_removed %s -> %s", item, res)
                results.append({"item": item, "result": res})

        con.execute("DELETE FROM seerr_request_snapshot")
        for k, v in current.items():
            con.execute(
                "INSERT OR REPLACE INTO seerr_request_snapshot VALUES (?,?,?,?,?)",
                (k, v["media_type"], v["tmdb_id"], v["tvdb_id"], now),
            )
        con.execute("INSERT OR REPLACE INTO seerr_sync_config (k, v) VALUES ('seeded', '1')")
        con.commit()
        return {"ok": True, "tracked": len(current), "removed_actions": results}
    finally:
        con.close()

def start_seerr_delete_poller(interval_sec: int = 15) -> None:
    global _SEERR_POLLER_STARTED
    with _SEERR_POLLER_LOCK:
        if _SEERR_POLLER_STARTED:
            return
        _SEERR_POLLER_STARTED = True

    def _loop() -> None:
        time.sleep(5)
        while True:
            try:
                sync_seerr_request_deletions()
            except Exception as exc:
                logger.warning("seerr_delete_poller_error %s", exc)
            time.sleep(interval_sec)

    t = _threading.Thread(target=_loop, name="seerr-delete-poller", daemon=True)
    t.start()
    logger.info("seerr_delete_poller_started interval_sec=%s", interval_sec)
