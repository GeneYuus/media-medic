from __future__ import annotations

import asyncio
from enum import Enum
import inspect
import json
import logging
import re
import sqlite3
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional, Sequence

from .config import RuntimeSettings, get_settings, scrub_secrets
from .db import db_session, db_write_session, get_db_path, init_db

logger = logging.getLogger("media_medic.pipeline_tracer")


class CanonicalPipelineStage(str, Enum):
    """Authoritative 11-stage canonical pipeline enum shared across backend, SSE, and UI."""

    REQUESTED = "requested"
    GRABBED = "grabbed"
    DOWNLOADING = "downloading"
    DOWNLOADED = "downloaded"
    IMPORTING = "importing"
    IMPORTED = "imported"
    REMUXING = "remuxing"
    INDEXED = "indexed"
    COMPLETE = "complete"
    STALLED = "stalled"
    FAILED = "failed"


CANONICAL_PIPELINE_STAGES: tuple[str, ...] = tuple(s.value for s in CanonicalPipelineStage)
CANONICAL_STAGES: tuple[str, ...] = CANONICAL_PIPELINE_STAGES
CANONICAL_PROGRESS_STAGES: tuple[str, ...] = (
    CanonicalPipelineStage.REQUESTED.value,
    CanonicalPipelineStage.GRABBED.value,
    CanonicalPipelineStage.DOWNLOADING.value,
    CanonicalPipelineStage.DOWNLOADED.value,
    CanonicalPipelineStage.IMPORTING.value,
    CanonicalPipelineStage.IMPORTED.value,
    CanonicalPipelineStage.REMUXING.value,
    CanonicalPipelineStage.INDEXED.value,
    CanonicalPipelineStage.COMPLETE.value,
)
CANONICAL_STAGE_ORDER: dict[str, int] = {
    stage: idx for idx, stage in enumerate(CANONICAL_PROGRESS_STAGES)
}
CANONICAL_TERMINAL_STAGES: frozenset[str] = frozenset(
    {CanonicalPipelineStage.COMPLETE.value, CanonicalPipelineStage.FAILED.value}
)

_LEGACY_TO_CANONICAL_STAGE: dict[str, str] = {
    # Canonical 1:1
    "requested": CanonicalPipelineStage.REQUESTED.value,
    "grabbed": CanonicalPipelineStage.GRABBED.value,
    "downloading": CanonicalPipelineStage.DOWNLOADING.value,
    "downloaded": CanonicalPipelineStage.DOWNLOADED.value,
    "importing": CanonicalPipelineStage.IMPORTING.value,
    "imported": CanonicalPipelineStage.IMPORTED.value,
    "remuxing": CanonicalPipelineStage.REMUXING.value,
    "indexed": CanonicalPipelineStage.INDEXED.value,
    "complete": CanonicalPipelineStage.COMPLETE.value,
    "stalled": CanonicalPipelineStage.STALLED.value,
    "failed": CanonicalPipelineStage.FAILED.value,
    # Legacy granular & Seerr aliases
    "request": CanonicalPipelineStage.REQUESTED.value,
    "seerr_requested": CanonicalPipelineStage.REQUESTED.value,
    "seerr_approved": CanonicalPipelineStage.REQUESTED.value,
    "media_pending": CanonicalPipelineStage.REQUESTED.value,
    "media_requested": CanonicalPipelineStage.REQUESTED.value,
    "media_approved": CanonicalPipelineStage.REQUESTED.value,
    "media_auto_approved": CanonicalPipelineStage.REQUESTED.value,
    "approved": CanonicalPipelineStage.REQUESTED.value,
    "pending": CanonicalPipelineStage.REQUESTED.value,
    "new": CanonicalPipelineStage.REQUESTED.value,
    "grab": CanonicalPipelineStage.GRABBED.value,
    "queued": CanonicalPipelineStage.GRABBED.value,
    "active": CanonicalPipelineStage.DOWNLOADING.value,
    "download": CanonicalPipelineStage.DOWNLOADING.value,
    "download_queued": CanonicalPipelineStage.DOWNLOADING.value,
    "download_active": CanonicalPipelineStage.DOWNLOADING.value,
    "download_complete": CanonicalPipelineStage.DOWNLOADED.value,
    "download_completed": CanonicalPipelineStage.DOWNLOADED.value,
    "arr_refresh_triggered": CanonicalPipelineStage.IMPORTING.value,
    "arr_importing": CanonicalPipelineStage.IMPORTING.value,
    "probing": CanonicalPipelineStage.IMPORTED.value,
    "probe": CanonicalPipelineStage.IMPORTED.value,
    "remux_queued": CanonicalPipelineStage.REMUXING.value,
    "remux_running": CanonicalPipelineStage.REMUXING.value,
    "swapping": CanonicalPipelineStage.REMUXING.value,
    "jellyfin_refreshing": CanonicalPipelineStage.INDEXED.value,
    "jellyfin_refreshed": CanonicalPipelineStage.INDEXED.value,
    "media_available": CanonicalPipelineStage.COMPLETE.value,
    "ready": CanonicalPipelineStage.COMPLETE.value,
    "completed": CanonicalPipelineStage.COMPLETE.value,
    "available": CanonicalPipelineStage.COMPLETE.value,
    "skipped_loop": CanonicalPipelineStage.COMPLETE.value,
    "stuck": CanonicalPipelineStage.STALLED.value,
    "stale": CanonicalPipelineStage.STALLED.value,
    "timeout": CanonicalPipelineStage.STALLED.value,
    "timed_out": CanonicalPipelineStage.STALLED.value,
    "error": CanonicalPipelineStage.FAILED.value,
    "declined": CanonicalPipelineStage.FAILED.value,
    "media_declined": CanonicalPipelineStage.FAILED.value,
    "media_failed": CanonicalPipelineStage.FAILED.value,
    "download_failed": CanonicalPipelineStage.FAILED.value,
    "cancelled": CanonicalPipelineStage.FAILED.value,
    "canceled": CanonicalPipelineStage.FAILED.value,
}


def normalize_stage(value: Any, *, status: Optional[str] = None) -> str:
    """
    Normalize any canonical, legacy granular, null, or unrecognized stage string
    into one of the 11 authoritative `CanonicalPipelineStage` values.
    """
    raw_val = value.value if isinstance(value, Enum) else value
    cleaned = str(raw_val or "").strip().lower().replace("-", "_").replace(" ", "_")
    if cleaned in _LEGACY_TO_CANONICAL_STAGE:
        return _LEGACY_TO_CANONICAL_STAGE[cleaned]

    st = str(status or "").strip().lower()
    if st in {"ready", "complete", "completed", "skipped_loop"}:
        return CanonicalPipelineStage.COMPLETE.value
    if st in {"failed", "error"}:
        return CanonicalPipelineStage.FAILED.value
    if st in {"stalled", "stuck"}:
        return CanonicalPipelineStage.STALLED.value
    return CanonicalPipelineStage.REQUESTED.value


def can_transition_stage(
    current_stage: Any,
    target_stage: Any,
    *,
    allow_same: bool = True,
) -> bool:
    """
    Enforce valid forward transitions in the canonical pipeline state machine while
    always permitting explicit transitions to `stalled` or `failed` (from non-complete
    stages) and allowing recovery from `stalled` back onto forward progress stages.
    """
    cur = normalize_stage(current_stage)
    tgt = normalize_stage(target_stage)
    if cur == tgt:
        return allow_same
    if tgt == CanonicalPipelineStage.FAILED.value:
        return cur != CanonicalPipelineStage.COMPLETE.value
    if tgt == CanonicalPipelineStage.STALLED.value:
        return cur not in CANONICAL_TERMINAL_STAGES
    if cur == CanonicalPipelineStage.STALLED.value:
        return tgt in CANONICAL_STAGE_ORDER
    if cur in CANONICAL_TERMINAL_STAGES:
        return False
    cur_idx = CANONICAL_STAGE_ORDER.get(cur, -1)
    tgt_idx = CANONICAL_STAGE_ORDER.get(tgt, -1)
    return tgt_idx > cur_idx


PIPELINE_STAGES: tuple[str, ...] = (
    "requested",
    "seerr_requested",
    "grabbed",
    "seerr_approved",
    "downloading",
    "downloaded",
    "arr_refresh_triggered",
    "importing",
    "imported",
    "probing",
    "remux_queued",
    "remuxing",
    "swapping",
    "jellyfin_refreshing",
    "indexed",
    "ready",
    "complete",
)
TERMINAL_STAGES: frozenset[str] = frozenset({"ready", "complete", "failed", "skipped_loop"})
ALL_PIPELINE_STAGES: frozenset[str] = (
    frozenset(PIPELINE_STAGES)
    | TERMINAL_STAGES
    | frozenset(CANONICAL_PIPELINE_STAGES)
)
STAGE_ORDER: dict[str, int] = {stage: idx for idx, stage in enumerate(PIPELINE_STAGES)}

TraceEventListener = Callable[[dict[str, Any]], Any]
_trace_listeners: list[TraceEventListener] = []

_EPISODE_RE = re.compile(r"\bS(\d{1,2})E(\d{1,3})\b|\b(\d{1,2})x(\d{2,3})\b", re.I)
_YEAR_RE = re.compile(r"\b(19\d{2}|20\d{2})\b")
_VIDEO_EXT_RE = re.compile(r"\.(mkv|mp4|m4v|avi|ts|mov|wmv|nzb|torrent)$", re.I)
_TOKEN_SPLIT_RE = re.compile(r"[^a-z0-9]+")

_RELEASE_NOISE_TOKENS: frozenset[str] = frozenset(
    {
        "2160p",
        "1080p",
        "720p",
        "480p",
        "4k",
        "uhd",
        "hdr",
        "hdr10",
        "hdr10plus",
        "dv",
        "dovi",
        "sdr",
        "remux",
        "bluray",
        "blu",
        "ray",
        "bdrip",
        "brrip",
        "web",
        "dl",
        "webdl",
        "webrip",
        "hdtv",
        "dvdrip",
        "x264",
        "x265",
        "h264",
        "h265",
        "hevc",
        "avc",
        "av1",
        "vc1",
        "mpeg2",
        "dts",
        "dtshd",
        "hd",
        "ma",
        "truehd",
        "atmos",
        "ddp",
        "ddp5",
        "dd5",
        "dd",
        "ac3",
        "eac3",
        "aac",
        "aac2",
        "flac",
        "lpcm",
        "pcm",
        "opus",
        "mp3",
        "5",
        "1",
        "2",
        "0",
        "7",
        "10bit",
        "8bit",
        "repack",
        "proper",
        "internal",
        "hybrid",
        "amzn",
        "nf",
        "dsnp",
        "atvp",
        "hmax",
        "max",
        "hulu",
        "pcok",
        "dual",
        "audio",
        "multi",
        "subs",
        "subbed",
        "dubbed",
        "extended",
        "unrated",
        "directors",
        "cut",
        "theatrical",
        "imax",
        "complete",
    }
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_now_iso() -> str:
    return _utc_now().isoformat()


def _parse_iso(raw: Optional[str]) -> Optional[datetime]:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def register_pipeline_trace_listener(listener: TraceEventListener) -> None:
    """Register an in-process trace update listener (for Pass 12 notifications / SSE)."""
    if listener not in _trace_listeners:
        _trace_listeners.append(listener)


def unregister_pipeline_trace_listener(listener: TraceEventListener) -> None:
    try:
        _trace_listeners.remove(listener)
    except ValueError:
        pass


def _emit_trace_event(trace_payload: dict[str, Any]) -> None:
    """Broadcast a pipeline trace update to in-process listeners without ever failing mutations."""
    if not _trace_listeners:
        return
    for listener in list(_trace_listeners):
        try:
            result = listener(dict(trace_payload))
            if inspect.isawaitable(result):
                try:
                    loop = asyncio.get_running_loop()
                    loop.create_task(result)
                except RuntimeError:
                    # No running event loop (synchronous caller); close unawaited coroutine cleanly
                    if hasattr(result, "close"):
                        result.close()
        except Exception as exc:  # pragma: no cover - defensive isolation
            logger.debug("Pipeline trace listener error (%s): %s", type(exc).__name__, exc)


def infer_media_type_from_category(category: Optional[str]) -> str:
    cat = (category or "").strip().lower()
    if not cat:
        return "unknown"
    if any(tok in cat for tok in ("tv", "sonarr", "series", "show", "anime")):
        return "tv"
    if any(tok in cat for tok in ("movie", "radarr", "film", "cinema")):
        return "movie"
    if any(tok in cat for tok in ("music", "lidarr", "audio", "flac", "mp3", "album", "lossless")):
        return "music"
    return "unknown"


def _scrub_json_obj(value: Any, cfg: Optional[RuntimeSettings] = None) -> Any:
    active_cfg = cfg or get_settings()
    if isinstance(value, str):
        return scrub_secrets(value, active_cfg)
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in value.items():
            kl = str(k).strip().lower()
            if kl in {
                "api_key",
                "apikey",
                "password",
                "secret",
                "token",
                "authorization",
                "x-api-key",
                "x-media-medic-secret",
                "mm_webhook_secret",
                "arr_webhook_secret",
            }:
                out[str(k)] = "[REDACTED]"
                continue
            out[str(k)] = _scrub_json_obj(v, active_cfg)
        return out
    if isinstance(value, list):
        return [_scrub_json_obj(item, active_cfg) for item in value]
    return value


def _serialize_raw_payload(payload: Optional[dict[str, Any]]) -> Optional[str]:
    if not payload or not isinstance(payload, dict):
        return None
    try:
        scrubbed = _scrub_json_obj(payload)
        return json.dumps(scrubbed, separators=(",", ":"), default=str)
    except Exception:
        return None


def _parse_json_dict(raw: Optional[str]) -> Optional[dict[str, Any]]:
    if not raw:
        return None
    try:
        parsed = json.loads(raw) if isinstance(raw, str) else raw
        if isinstance(parsed, dict):
            return _scrub_json_obj(parsed)
    except Exception:
        pass
    return None


def _normalize_path_hint(path_val: Optional[str]) -> str:
    cleaned = str(path_val or "").strip().replace("\\", "/").rstrip("/")
    return cleaned.lower()


def normalize_release_signature(title: Optional[str]) -> dict[str, Any]:
    """
    Extract normalized core title tokens, optional episode token (`sXXeYY`), and optional
    release year from either a noisy scene release name or a clean Sonarr/Radarr title.
    """
    raw = str(title or "").strip()
    if not raw:
        return {"core_tokens": set(), "episode_token": None, "year": None, "normalized": ""}

    cleaned = _VIDEO_EXT_RE.sub("", raw)
    episode_token: Optional[str] = None
    ep_match = _EPISODE_RE.search(cleaned)
    if ep_match:
        if ep_match.group(1) and ep_match.group(2):
            episode_token = f"s{int(ep_match.group(1)):02d}e{int(ep_match.group(2)):02d}"
        elif ep_match.group(3) and ep_match.group(4):
            episode_token = f"s{int(ep_match.group(3)):02d}e{int(ep_match.group(4)):02d}"

    year: Optional[str] = None
    years = _YEAR_RE.findall(cleaned)
    if years:
        year = years[0]

    # Cut off trailing scene metadata starting at resolution/source/episode/year marker
    # while keeping tokens before the marker for high-precision title matching.
    parts = [p for p in _TOKEN_SPLIT_RE.split(cleaned.lower()) if p]
    core_list: list[str] = []
    for tok in parts:
        if episode_token and tok == episode_token:
            break
        if year and tok == year and core_list:
            break
        if tok in _RELEASE_NOISE_TOKENS:
            if core_list:
                break
            continue
        if re.fullmatch(r"s\d{1,2}e\d{1,3}", tok) or re.fullmatch(r"\d{1,2}x\d{2,3}", tok):
            if core_list:
                break
            continue
        core_list.append(tok)

    # Fallback if everything was filtered
    if not core_list:
        core_list = [
            tok
            for tok in parts
            if tok not in _RELEASE_NOISE_TOKENS
            and tok != year
            and tok != episode_token
        ]

    core_tokens = set(core_list)
    return {
        "core_tokens": core_tokens,
        "episode_token": episode_token,
        "year": year,
        "normalized": " ".join(core_list),
    }


def _score_title_match(
    incoming_sig: dict[str, Any],
    candidate_sig: dict[str, Any],
) -> float:
    inc_ep = incoming_sig.get("episode_token")
    cand_ep = candidate_sig.get("episode_token")
    if inc_ep and cand_ep and inc_ep != cand_ep:
        return 0.0

    inc_year = incoming_sig.get("year")
    cand_year = candidate_sig.get("year")
    if inc_year and cand_year and inc_year != cand_year:
        return 0.0

    inc_tokens: set[str] = set(incoming_sig.get("core_tokens") or ())
    cand_tokens: set[str] = set(candidate_sig.get("core_tokens") or ())
    if not inc_tokens or not cand_tokens:
        return 0.0

    intersection = inc_tokens & cand_tokens
    if not intersection:
        return 0.0

    min_len = min(len(inc_tokens), len(cand_tokens))
    union_len = len(inc_tokens | cand_tokens)
    containment = len(intersection) / max(1, min_len)
    jaccard = len(intersection) / max(1, union_len)

    # Require strong overlap so unrelated single-word collisions ("The ...") never false-match
    if min_len == 1:
        only_tok = next(iter(intersection))
        if len(only_tok) < 3 or jaccard < 0.5:
            return 0.0

    score = (0.65 * containment) + (0.35 * jaccard)
    if inc_ep and cand_ep and inc_ep == cand_ep:
        score = min(1.0, score + 0.15)
    if inc_year and cand_year and inc_year == cand_year:
        score = min(1.0, score + 0.05)
    return score


def _stage_to_status(stage: Any) -> str:
    cleaned = str(stage or "").strip().lower()
    if cleaned == "skipped_loop":
        return "skipped_loop"
    canonical = normalize_stage(cleaned)
    if canonical == CanonicalPipelineStage.COMPLETE.value:
        return "ready"
    if canonical == CanonicalPipelineStage.FAILED.value:
        return "failed"
    if canonical == CanonicalPipelineStage.STALLED.value:
        return "stalled"
    return "active"


def _sanitize_stored_stage(value: Any, *, status: Optional[str] = None) -> str:
    cleaned = str(value or "").strip().lower()
    if cleaned in ALL_PIPELINE_STAGES:
        return cleaned
    return normalize_stage(cleaned, status=status)


def _append_or_update_stage(
    stages: list[dict[str, Any]],
    stage: str,
    *,
    now_iso: str,
    detail: Optional[str] = None,
) -> list[dict[str, Any]]:
    updated = [dict(s) for s in stages if isinstance(s, dict)]
    now_dt = _parse_iso(now_iso) or _utc_now()
    safe_stage = _sanitize_stored_stage(stage)
    canonical = normalize_stage(safe_stage)

    if updated and updated[-1].get("stage") == safe_stage:
        if detail:
            updated[-1]["detail"] = detail
        updated[-1]["canonical_stage"] = canonical
        updated[-1]["updated_at"] = now_iso
        updated[-1].setdefault("at", updated[-1].get("started_at") or now_iso)
        if safe_stage in TERMINAL_STAGES:
            updated[-1]["completed_at"] = now_iso
            prev_dt = _parse_iso(updated[-1].get("started_at"))
            if prev_dt is not None:
                updated[-1]["duration_sec"] = max(
                    0.0, round((now_dt - prev_dt).total_seconds(), 3)
                )
        return updated

    if updated and not updated[-1].get("completed_at"):
        updated[-1]["completed_at"] = now_iso
        prev_dt = _parse_iso(updated[-1].get("started_at"))
        if prev_dt is not None:
            updated[-1]["duration_sec"] = max(
                0.0, round((now_dt - prev_dt).total_seconds(), 3)
            )

    entry: dict[str, Any] = {
        "stage": safe_stage,
        "canonical_stage": canonical,
        "at": now_iso,
        "started_at": now_iso,
        "completed_at": now_iso if safe_stage in TERMINAL_STAGES else None,
        "duration_sec": 0.0 if safe_stage in TERMINAL_STAGES else None,
        "detail": detail,
    }
    updated.append(entry)
    return updated


def _normalize_stage_entry(item: dict[str, Any], *, fallback_stage: Optional[str] = None) -> dict[str, Any]:
    raw_stage = item.get("stage") or fallback_stage
    safe_stage = _sanitize_stored_stage(raw_stage)
    canonical = normalize_stage(item.get("canonical_stage") or safe_stage)
    at = item.get("at") or item.get("started_at") or item.get("updated_at") or ""
    started = item.get("started_at") or at or None
    out = dict(item)
    out["stage"] = safe_stage
    out["canonical_stage"] = canonical
    out["at"] = str(at)
    if started is not None:
        out["started_at"] = started
    return out


def _parse_stages_json(raw: Optional[str]) -> list[dict[str, Any]]:
    if not raw:
        return []
    try:
        data = json.loads(raw) if isinstance(raw, str) else raw
    except (json.JSONDecodeError, TypeError):
        return []

    items: list[dict[str, Any]] = []
    if isinstance(data, list):
        for entry in data:
            if isinstance(entry, dict):
                items.append(_normalize_stage_entry(entry))
        return items

    # Gracefully recover legacy dict-shaped stages_json (e.g. from older Seerr patches)
    if isinstance(data, dict):
        history = data.get("history")
        if isinstance(history, list):
            for entry in history:
                if isinstance(entry, dict):
                    items.append(_normalize_stage_entry(entry))
        for key, val in data.items():
            if key == "history":
                continue
            if isinstance(val, dict):
                merged = dict(val)
                if not merged.get("detail") and merged.get("event"):
                    merged["detail"] = f"{key}: {merged['event']}"
                items.append(_normalize_stage_entry(merged, fallback_stage=merged.get("stage") or key))
        return items

    return []


def _format_trace_row(row: sqlite3.Row) -> dict[str, Any]:
    raw = dict(row)
    stages = _parse_stages_json(raw.get("stages_json"))
    raw_status = str(raw.get("status") or "").strip().lower() or None
    raw_stage = raw.get("current_stage")
    safe_stage = _sanitize_stored_stage(raw_stage, status=raw_status)
    canonical_stage = normalize_stage(raw.get("canonical_stage") or safe_stage, status=raw_status)
    safe_status = raw_status if raw_status in {"active", "ready", "failed", "stalled", "skipped_loop"} else _stage_to_status(safe_stage)

    started_dt = _parse_iso(raw.get("started_at"))
    end_dt = _parse_iso(raw.get("completed_at")) or _parse_iso(raw.get("updated_at"))
    total_duration_sec: Optional[float] = None
    if started_dt is not None and end_dt is not None:
        total_duration_sec = max(0.0, round((end_dt - started_dt).total_seconds(), 3))

    raw_hook_payload = _parse_json_dict(raw.get("raw_hook_payload_json"))
    download_size_raw = raw.get("download_size_bytes")

    return {
        "id": int(raw["id"]),
        "trace_key": str(raw["trace_key"]),
        "title": str(raw.get("title") or "Untitled Release"),
        "media_type": str(raw.get("media_type") or "unknown"),
        "source_client": raw.get("source_client"),
        "downloader_client": raw.get("source_client"),
        "external_download_id": raw.get("external_download_id"),
        "download_id": raw.get("external_download_id"),
        "download_path": raw.get("download_path"),
        "download_size_bytes": int(download_size_raw) if download_size_raw is not None else None,
        "raw_hook_payload": raw_hook_payload,
        "arr_source": raw.get("arr_source"),
        "arr_event_id": int(raw["arr_event_id"]) if raw.get("arr_event_id") is not None else None,
        "video_file_id": int(raw["video_file_id"]) if raw.get("video_file_id") is not None else None,
        "remux_job_id": int(raw["remux_job_id"]) if raw.get("remux_job_id") is not None else None,
        "file_path": raw.get("file_path"),
        "current_stage": safe_stage,
        "stage": safe_stage,
        "canonical_stage": canonical_stage,
        "stage_reason": raw.get("stage_reason"),
        "reconciled_at": raw.get("reconciled_at"),
        "status": safe_status,
        "progress_pct": round(float(raw.get("progress_pct") or 0.0), 2),
        "roku_status": raw.get("roku_status"),
        "jellyfin_refreshed": bool(raw.get("jellyfin_refreshed")),
        "jellyfin_status_code": (
            int(raw["jellyfin_status_code"])
            if raw.get("jellyfin_status_code") is not None
            else None
        ),
        "started_at": raw.get("started_at"),
        "created_at": raw.get("started_at"),
        "updated_at": raw.get("updated_at"),
        "completed_at": raw.get("completed_at"),
        "total_duration_sec": total_duration_sec,
        "error_message": raw.get("error_message"),
        "is_synthetic": bool(raw.get("is_synthetic", 0)),
        "stages": stages,
        "stage_history": stages,
        "stages_json": json.dumps(stages),
    }


def _update_trace_row(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    stage: Optional[str] = None,
    detail: Optional[str] = None,
    title: Optional[str] = None,
    media_type: Optional[str] = None,
    source_client: Optional[str] = None,
    external_download_id: Optional[str] = None,
    arr_source: Optional[str] = None,
    arr_event_id: Optional[int] = None,
    video_file_id: Optional[int] = None,
    remux_job_id: Optional[int] = None,
    file_path: Optional[str] = None,
    download_path: Optional[str] = None,
    download_size_bytes: Optional[int] = None,
    raw_hook_payload: Optional[dict[str, Any]] = None,
    progress_pct: Optional[float] = None,
    roku_status: Optional[str] = None,
    jellyfin_refreshed: Optional[bool] = None,
    jellyfin_status_code: Optional[int] = None,
    error_message: Optional[str] = None,
    stage_reason: Optional[str] = None,
    clear_stage_reason: bool = False,
    reconciled_at: Optional[str] = None,
    clear_error: bool = False,
    enforce_transition: bool = False,
) -> dict[str, Any]:
    now_iso = _utc_now_iso()
    trace_id = int(row["id"])
    row_dict = dict(row)
    cur_stage = _sanitize_stored_stage(row_dict.get("current_stage"), status=row_dict.get("status"))
    requested_stage = _sanitize_stored_stage(stage) if stage is not None else cur_stage

    if stage is not None and enforce_transition and not can_transition_stage(cur_stage, requested_stage):
        next_stage = cur_stage
    else:
        next_stage = requested_stage

    stages = _parse_stages_json(row_dict.get("stages_json"))
    if stage is not None and (not enforce_transition or can_transition_stage(cur_stage, requested_stage)):
        stages = _append_or_update_stage(stages, next_stage, now_iso=now_iso, detail=detail)
    elif detail and stages:
        stages[-1]["detail"] = detail

    next_status = _stage_to_status(next_stage)
    next_canonical = normalize_stage(next_stage, status=next_status)
    completed_at = row_dict.get("completed_at")
    if next_stage in TERMINAL_STAGES:
        completed_at = completed_at or now_iso
    else:
        completed_at = None

    next_media_type = str(row_dict.get("media_type") or "unknown")
    if media_type and media_type != "unknown":
        next_media_type = media_type

    next_title = str(row_dict.get("title") or "Untitled Release")
    if title and title.strip():
        next_title = title.strip()

    next_progress = (
        round(max(0.0, min(100.0, float(progress_pct))), 2)
        if progress_pct is not None
        else float(row_dict.get("progress_pct") or 0.0)
    )
    if next_canonical == CanonicalPipelineStage.COMPLETE.value and next_stage != "skipped_loop":
        next_progress = 100.0

    next_jf_refreshed = (
        (1 if jellyfin_refreshed else 0)
        if jellyfin_refreshed is not None
        else int(row_dict.get("jellyfin_refreshed") or 0)
    )
    next_jf_code = (
        int(jellyfin_status_code)
        if jellyfin_status_code is not None
        else row_dict.get("jellyfin_status_code")
    )
    next_err = None if clear_error else (error_message if error_message is not None else row_dict.get("error_message"))
    next_reason = (
        None
        if clear_stage_reason
        else (stage_reason if stage_reason is not None else row_dict.get("stage_reason"))
    )
    next_reconciled = (
        reconciled_at if reconciled_at is not None else row_dict.get("reconciled_at")
    )

    serialized_hook_payload = _serialize_raw_payload(raw_hook_payload)
    conn.execute(
        """
        UPDATE pipeline_traces
           SET title = ?,
               media_type = ?,
               source_client = COALESCE(?, source_client),
               external_download_id = COALESCE(?, external_download_id),
               arr_source = COALESCE(?, arr_source),
               arr_event_id = COALESCE(?, arr_event_id),
               video_file_id = COALESCE(?, video_file_id),
               remux_job_id = COALESCE(?, remux_job_id),
               file_path = COALESCE(?, file_path),
               download_path = COALESCE(?, download_path),
               download_size_bytes = COALESCE(?, download_size_bytes),
               raw_hook_payload_json = COALESCE(?, raw_hook_payload_json),
               current_stage = ?,
               canonical_stage = ?,
               stage_reason = ?,
               reconciled_at = ?,
               status = ?,
               progress_pct = ?,
               roku_status = COALESCE(?, roku_status),
               jellyfin_refreshed = ?,
               jellyfin_status_code = ?,
               updated_at = ?,
               completed_at = ?,
               error_message = ?,
               stages_json = ?
         WHERE id = ?
        """,
        (
            next_title,
            next_media_type,
            source_client,
            external_download_id,
            arr_source,
            arr_event_id,
            video_file_id,
            remux_job_id,
            file_path,
            download_path,
            int(download_size_bytes) if download_size_bytes is not None else None,
            serialized_hook_payload,
            next_stage,
            next_canonical,
            next_reason,
            next_reconciled,
            next_status,
            next_progress,
            roku_status,
            next_jf_refreshed,
            next_jf_code,
            now_iso,
            completed_at,
            next_err,
            json.dumps(stages),
            trace_id,
        ),
    )
    refreshed_row = conn.execute(
        "SELECT * FROM pipeline_traces WHERE id = ?",
        (trace_id,),
    ).fetchone()
    assert refreshed_row is not None
    return _format_trace_row(refreshed_row)


def _insert_trace_row(
    conn: sqlite3.Connection,
    *,
    trace_key: str,
    title: str,
    stage: str,
    media_type: str = "unknown",
    source_client: Optional[str] = None,
    external_download_id: Optional[str] = None,
    arr_source: Optional[str] = None,
    arr_event_id: Optional[int] = None,
    video_file_id: Optional[int] = None,
    remux_job_id: Optional[int] = None,
    file_path: Optional[str] = None,
    download_path: Optional[str] = None,
    download_size_bytes: Optional[int] = None,
    raw_hook_payload: Optional[dict[str, Any]] = None,
    progress_pct: float = 0.0,
    roku_status: Optional[str] = None,
    jellyfin_refreshed: bool = False,
    jellyfin_status_code: Optional[int] = None,
    error_message: Optional[str] = None,
    stage_reason: Optional[str] = None,
    reconciled_at: Optional[str] = None,
    detail: Optional[str] = None,
) -> dict[str, Any]:
    now_iso = _utc_now_iso()
    valid_stage = _sanitize_stored_stage(stage)
    status = _stage_to_status(valid_stage)
    canonical_stage = normalize_stage(valid_stage, status=status)
    completed_at = now_iso if valid_stage in TERMINAL_STAGES else None
    stages = _append_or_update_stage([], valid_stage, now_iso=now_iso, detail=detail)
    pct = (
        100.0
        if canonical_stage == CanonicalPipelineStage.COMPLETE.value and valid_stage != "skipped_loop"
        else round(max(0.0, min(100.0, float(progress_pct))), 2)
    )
    serialized_hook_payload = _serialize_raw_payload(raw_hook_payload)

    cur = conn.execute(
        """
        INSERT INTO pipeline_traces (
            trace_key, title, media_type, source_client, external_download_id,
            arr_source, arr_event_id, video_file_id, remux_job_id, file_path,
            download_path, download_size_bytes, raw_hook_payload_json,
            current_stage, canonical_stage, stage_reason, reconciled_at,
            status, progress_pct, roku_status,
            jellyfin_refreshed, jellyfin_status_code,
            started_at, updated_at, completed_at, error_message, stages_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            trace_key,
            title.strip() or "Untitled Release",
            media_type or "unknown",
            source_client,
            external_download_id,
            arr_source,
            arr_event_id,
            video_file_id,
            remux_job_id,
            file_path,
            download_path,
            int(download_size_bytes) if download_size_bytes is not None else None,
            serialized_hook_payload,
            valid_stage,
            canonical_stage,
            stage_reason,
            reconciled_at,
            status,
            pct,
            roku_status,
            1 if jellyfin_refreshed else 0,
            jellyfin_status_code,
            now_iso,
            now_iso,
            completed_at,
            error_message,
            json.dumps(stages),
        ),
    )
    row = conn.execute(
        "SELECT * FROM pipeline_traces WHERE id = ?",
        (int(cur.lastrowid),),
    ).fetchone()
    assert row is not None
    return _format_trace_row(row)


def _normalize_downloader_client(client_type: Optional[str]) -> str:
    raw = (client_type or "manual").strip().lower()
    if raw in {"sab", "sabnzbd"}:
        return "sabnzbd"
    if raw in {"rdt", "rdt-client", "rdt_client", "rdtclient"}:
        return "rdtclient"
    return raw or "manual"


def record_download_stage(
    *,
    client_type: str,
    external_id: str,
    title: str,
    stage: str = "downloading",
    category: Optional[str] = None,
    progress_pct: float = 0.0,
    detail: Optional[str] = None,
    error_message: Optional[str] = None,
    download_path: Optional[str] = None,
    size_bytes: Optional[int] = None,
    raw_hook_payload: Optional[dict[str, Any]] = None,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    """
    Create or advance a pipeline trace from a download client observation
    (`downloading` -> `downloaded` -> `arr_refresh_triggered` or `failed`).
    Never regresses a trace that has already progressed past download stages.
    """
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    client_clean = _normalize_downloader_client(client_type)
    ext_clean = str(external_id or "").strip() or uuid.uuid4().hex[:12]
    trace_key = f"dl:{client_clean}:{ext_clean}"
    media_type = infer_media_type_from_category(category)
    clean_dl_path = str(download_path or "").strip() or None

    with db_write_session(target_db) as conn:
        existing = conn.execute(
            "SELECT * FROM pipeline_traces WHERE trace_key = ? LIMIT 1",
            (trace_key,),
        ).fetchone()
        if existing is None and ext_clean:
            existing = conn.execute(
                """
                SELECT * FROM pipeline_traces
                WHERE LOWER(COALESCE(external_download_id, '')) = ?
                  AND status IN ('active', 'stalled')
                ORDER BY id DESC
                LIMIT 1
                """,
                (ext_clean.lower(),),
            ).fetchone()
        if existing is None and (clean_dl_path or title):
            # Correlate with an existing open Seerr/grabbed trace if title or path strongly matches
            matched_open = _find_matching_open_download_trace(
                conn,
                title=title or "",
                file_path=clean_dl_path,
                media_type=media_type,
                download_id=ext_clean,
                only_pre_download=True,
            )
            if matched_open is not None:
                existing = matched_open

        if existing is None:
            trace = _insert_trace_row(
                conn,
                trace_key=trace_key,
                title=title or ext_clean,
                stage=stage,
                media_type=media_type,
                source_client=client_clean,
                external_download_id=ext_clean,
                download_path=clean_dl_path,
                download_size_bytes=size_bytes,
                raw_hook_payload=raw_hook_payload,
                progress_pct=progress_pct,
                error_message=error_message,
                detail=detail,
            )
        else:
            cur_stage = str(existing["current_stage"])
            # Prevent a late download poll from regressing a trace already in Arr/Remux/Ready
            if cur_stage in TERMINAL_STAGES or (
                cur_stage in STAGE_ORDER
                and stage in STAGE_ORDER
                and STAGE_ORDER[cur_stage] > STAGE_ORDER[stage]
            ):
                # Still persist correlation hints (download_path / raw_hook_payload / size_bytes) if missing
                if clean_dl_path or size_bytes is not None or raw_hook_payload is not None:
                    trace = _update_trace_row(
                        conn,
                        existing,
                        stage=None,
                        source_client=client_clean,
                        external_download_id=ext_clean,
                        download_path=clean_dl_path,
                        download_size_bytes=size_bytes,
                        raw_hook_payload=raw_hook_payload,
                    )
                else:
                    trace = _format_trace_row(existing)
            else:
                trace = _update_trace_row(
                    conn,
                    existing,
                    stage=stage,
                    detail=detail,
                    title=title or None,
                    media_type=media_type,
                    source_client=client_clean,
                    external_download_id=ext_clean,
                    download_path=clean_dl_path,
                    download_size_bytes=size_bytes,
                    raw_hook_payload=raw_hook_payload,
                    progress_pct=progress_pct,
                    error_message=error_message,
                )

    _emit_trace_event(trace)
    return trace


def _paths_correlate(incoming_path: Optional[str], stored_download_path: Optional[str]) -> bool:
    inc = _normalize_path_hint(incoming_path)
    stored = _normalize_path_hint(stored_download_path)
    if not inc or not stored:
        return False
    if inc == stored or inc.startswith(stored + "/") or stored.startswith(inc + "/"):
        return True
    inc_p = Path(inc)
    stored_p = Path(stored)
    if inc_p.name and stored_p.name and inc_p.name == stored_p.name:
        return True
    if inc_p.stem and stored_p.stem and len(inc_p.stem) >= 4 and inc_p.stem == stored_p.stem:
        return True
    generic_dirs = {"movies", "tv", "music", "media", "data", "downloads", "complete", "staging", "sabnzbd", "rdtclient"}
    if (
        inc_p.parent.name
        and inc_p.parent.name not in generic_dirs
        and (inc_p.parent.name == stored_p.name or inc_p.parent.name == stored_p.parent.name)
    ):
        return True
    return False


def _find_matching_open_download_trace(
    conn: sqlite3.Connection,
    *,
    title: str,
    file_path: Optional[str],
    media_type: str,
    download_id: Optional[str] = None,
    window_hours: int = 24,
    only_pre_download: bool = False,
) -> Optional[sqlite3.Row]:
    # 1. Exact downloadId match (Sonarr/Radarr often pass nzo_id or torrent hash in payload.downloadId)
    if download_id and str(download_id).strip():
        dl_clean = str(download_id).strip().lower()
        row = conn.execute(
            """
            SELECT * FROM pipeline_traces
            WHERE LOWER(COALESCE(external_download_id, '')) = ?
              AND status IN ('active', 'stalled')
            ORDER BY id DESC
            LIMIT 1
            """,
            (dl_clean,),
        ).fetchone()
        if row is not None:
            return row

    cutoff_iso = (_utc_now() - timedelta(hours=window_hours)).isoformat()
    if only_pre_download:
        stage_filter = "('requested', 'seerr_requested', 'grabbed', 'seerr_approved')"
    else:
        stage_filter = (
            "('requested', 'seerr_requested', 'grabbed', 'seerr_approved', "
            "'downloading', 'downloaded', 'arr_refresh_triggered', 'importing', 'stalled')"
        )
    candidates = conn.execute(
        f"""
        SELECT * FROM pipeline_traces
        WHERE status IN ('active', 'stalled')
          AND current_stage IN {stage_filter}
          AND updated_at >= ?
        ORDER BY updated_at DESC, id DESC
        LIMIT 100
        """,
        (cutoff_iso,),
    ).fetchall()
    if not candidates:
        return None

    # 2. Direct path correlation hint match against stored download_path
    if file_path:
        for cand in candidates:
            cand_media = str(cand["media_type"] or "unknown")
            if media_type != "unknown" and cand_media != "unknown" and cand_media != media_type:
                continue
            cand_dl_path = cand["download_path"] if "download_path" in cand.keys() else None
            if cand_dl_path and _paths_correlate(file_path, str(cand_dl_path)):
                return cand

    # 3. Release signature match across title, file_path, and stored download_path hints
    signatures: list[dict[str, Any]] = []
    if title:
        signatures.append(normalize_release_signature(title))
    if file_path:
        stem = Path(file_path).stem
        if stem:
            signatures.append(normalize_release_signature(stem))
        parent_name = Path(file_path).parent.name
        if parent_name and parent_name.lower() not in {"movies", "tv", "season 01", "season 1"}:
            signatures.append(normalize_release_signature(f"{parent_name} {stem}"))

    best_row: Optional[sqlite3.Row] = None
    best_score = 0.0
    for cand in candidates:
        cand_media = str(cand["media_type"] or "unknown")
        if media_type != "unknown" and cand_media != "unknown" and cand_media != media_type:
            continue
        cand_sigs = [normalize_release_signature(cand["title"])]
        cand_dl_path = cand["download_path"] if "download_path" in cand.keys() else None
        if cand_dl_path:
            dl_p = Path(str(cand_dl_path).replace("\\", "/"))
            if dl_p.stem:
                cand_sigs.append(normalize_release_signature(dl_p.stem))
            if dl_p.parent.name and dl_p.parent.name.lower() not in {"movies", "tv", "downloads", "complete", "staging", "sabnzbd", "rdtclient"}:
                cand_sigs.append(normalize_release_signature(dl_p.parent.name))
        cand_best = 0.0
        for inc_sig in signatures:
            for cand_sig in cand_sigs:
                s = _score_title_match(inc_sig, cand_sig)
                if s > cand_best:
                    cand_best = s
        if cand_best >= 0.65 and cand_best > best_score:
            best_score = cand_best
            best_row = cand

    return best_row


def correlate_arr_import_started(
    *,
    arr_source: str,
    title: str,
    file_path: str,
    media_type: str,
    download_id: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    """
    Correlate an incoming Sonarr/Radarr import webhook with an open download trace (or
    open a new trace starting at `imported`), then transition immediately into `probing`.
    """
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    source_clean = (arr_source or "arr").strip().lower()
    media_clean = "movie" if media_type in {"movie", "movies"} else ("tv" if media_type in {"tv", "series"} else "unknown")

    with db_write_session(target_db) as conn:
        matched = _find_matching_open_download_trace(
            conn,
            title=title,
            file_path=file_path,
            media_type=media_clean,
            download_id=download_id,
        )
        if matched is not None:
            trace = _update_trace_row(
                conn,
                matched,
                stage="imported",
                detail=f"Imported by {source_clean}",
                title=title or None,
                media_type=media_clean,
                arr_source=source_clean,
                file_path=file_path,
            )
            row_after = conn.execute(
                "SELECT * FROM pipeline_traces WHERE id = ?",
                (int(trace["id"]),),
            ).fetchone()
            assert row_after is not None
            trace = _update_trace_row(
                conn,
                row_after,
                stage="probing",
                detail="Probing streams and Roku compatibility",
            )
        else:
            trace_key = f"arr:{source_clean}:{uuid.uuid4().hex[:16]}"
            trace = _insert_trace_row(
                conn,
                trace_key=trace_key,
                title=title or Path(file_path).stem,
                stage="imported",
                media_type=media_clean,
                arr_source=source_clean,
                file_path=file_path,
                detail=f"Imported by {source_clean} (direct/untracked download)",
            )
            row_after = conn.execute(
                "SELECT * FROM pipeline_traces WHERE id = ?",
                (int(trace["id"]),),
            ).fetchone()
            assert row_after is not None
            trace = _update_trace_row(
                conn,
                row_after,
                stage="probing",
                detail="Probing streams and Roku compatibility",
            )

    _emit_trace_event(trace)
    return trace


def record_arr_import_outcome(
    trace_id: int,
    *,
    arr_event_id: Optional[int] = None,
    video_file_id: Optional[int] = None,
    title: Optional[str] = None,
    file_path: Optional[str] = None,
    roku_status: Optional[str] = None,
    remux_job_id: Optional[int] = None,
    jellyfin_refresh_result: Optional[dict[str, Any]] = None,
    db_path: Optional[Path] = None,
) -> Optional[dict[str, Any]]:
    """
    Finalize the webhook intake phase of a trace while strictly preserving the Jellyfin Gatekeeper invariant:
      - If a remux job was queued: move to `remux_queued` with `jellyfin_refreshed=False`.
      - If DIRECT_PLAY_READY and no remux job queued: transition `jellyfin_refreshing` -> `ready`
        recording `jellyfin_refreshed` and `jellyfin_status_code`.
      - Otherwise (e.g. REVIEW_REQUIRED or manual remux pending): keep active at `probing` with
        `jellyfin_refreshed=False`.
    """
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    with db_write_session(target_db) as conn:
        row = conn.execute(
            "SELECT * FROM pipeline_traces WHERE id = ?",
            (int(trace_id),),
        ).fetchone()
        if row is None:
            return None

        if remux_job_id is not None:
            trace = _update_trace_row(
                conn,
                row,
                stage="remux_queued",
                detail=f"Queued remux job #{remux_job_id} (Jellyfin refresh held until post-swap)",
                title=title,
                file_path=file_path,
                arr_event_id=arr_event_id,
                video_file_id=video_file_id,
                remux_job_id=int(remux_job_id),
                roku_status=roku_status,
                jellyfin_refreshed=False,
                progress_pct=0.0,
            )
        elif roku_status == "DIRECT_PLAY_READY":
            jf_res = jellyfin_refresh_result or {}
            jf_ok = bool(jf_res.get("ok"))
            jf_code = jf_res.get("status_code")
            jf_detail = (
                f"Direct-play fast-path Jellyfin refresh (HTTP {jf_code})"
                if jf_code is not None
                else (
                    "Direct-play fast-path Jellyfin refresh triggered"
                    if jf_ok
                    else str(jf_res.get("reason") or jf_res.get("error") or "Jellyfin refresh skipped/unconfigured")
                )
            )
            mid = _update_trace_row(
                conn,
                row,
                stage="jellyfin_refreshing",
                detail=jf_detail,
                title=title,
                file_path=file_path,
                arr_event_id=arr_event_id,
                video_file_id=video_file_id,
                roku_status=roku_status,
                jellyfin_refreshed=jf_ok,
                jellyfin_status_code=int(jf_code) if jf_code is not None else None,
            )
            row2 = conn.execute(
                "SELECT * FROM pipeline_traces WHERE id = ?",
                (int(mid["id"]),),
            ).fetchone()
            assert row2 is not None
            trace = _update_trace_row(
                conn,
                row2,
                stage="ready",
                detail="Direct Play ready on Roku & Jellyfin",
                progress_pct=100.0,
                jellyfin_refreshed=jf_ok,
                jellyfin_status_code=int(jf_code) if jf_code is not None else None,
            )
        else:
            trace = _update_trace_row(
                conn,
                row,
                stage="probing",
                detail=f"Probed as {roku_status or 'pending'} (awaiting operator action)",
                title=title,
                file_path=file_path,
                arr_event_id=arr_event_id,
                video_file_id=video_file_id,
                roku_status=roku_status,
                jellyfin_refreshed=False,
            )

    _emit_trace_event(trace)
    return trace


def record_arr_loop_skipped(
    *,
    arr_source: str,
    title: str,
    file_path: str,
    media_type: str,
    arr_event_id: Optional[int] = None,
    video_file_id: Optional[int] = None,
    roku_status: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    """
    Record a post-swap loop-guard suppression as a `skipped_loop` trace without
    overwriting an already-completed `ready` trace for the swapped video file.
    """
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    source_clean = (arr_source or "arr").strip().lower()
    media_clean = "movie" if media_type in {"movie", "movies"} else ("tv" if media_type in {"tv", "series"} else "unknown")
    trace_key = (
        f"arr_loop:{source_clean}:{arr_event_id}"
        if arr_event_id is not None
        else f"arr_loop:{source_clean}:{uuid.uuid4().hex[:12]}"
    )

    with db_write_session(target_db) as conn:
        existing = conn.execute(
            "SELECT * FROM pipeline_traces WHERE trace_key = ? LIMIT 1",
            (trace_key,),
        ).fetchone()
        if existing is not None:
            trace = _format_trace_row(existing)
        else:
            trace = _insert_trace_row(
                conn,
                trace_key=trace_key,
                title=title or Path(file_path).stem,
                stage="skipped_loop",
                media_type=media_clean,
                arr_source=source_clean,
                arr_event_id=arr_event_id,
                video_file_id=video_file_id,
                file_path=file_path,
                roku_status=roku_status,
                jellyfin_refreshed=False,
                detail="Suppressed by post-swap mtime loop guard",
            )

    _emit_trace_event(trace)
    return trace


def _find_trace_for_remux_job(
    conn: sqlite3.Connection,
    *,
    remux_job_id: Optional[int] = None,
    video_file_id: Optional[int] = None,
) -> Optional[sqlite3.Row]:
    if remux_job_id is not None:
        row = conn.execute(
            "SELECT * FROM pipeline_traces WHERE remux_job_id = ? ORDER BY id DESC LIMIT 1",
            (int(remux_job_id),),
        ).fetchone()
        if row is not None:
            return row
    if video_file_id is not None:
        row = conn.execute(
            """
            SELECT * FROM pipeline_traces
            WHERE video_file_id = ?
              AND status = 'active'
            ORDER BY id DESC
            LIMIT 1
            """,
            (int(video_file_id),),
        ).fetchone()
        if row is not None:
            return row
    return None


def record_remux_job_enqueued(
    *,
    video_file_id: int,
    remux_job_id: int,
    title: Optional[str] = None,
    file_path: Optional[str] = None,
    media_type: Optional[str] = None,
    roku_status: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    """Attach a queued remux job to its active trace (or open one) at `remux_queued`."""
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    media_clean = (
        "movie"
        if media_type in {"movie", "movies"}
        else ("tv" if media_type in {"tv", "series"} else "unknown")
    )

    with db_write_session(target_db) as conn:
        existing = _find_trace_for_remux_job(
            conn,
            remux_job_id=remux_job_id,
            video_file_id=video_file_id,
        )
        if existing is not None:
            trace = _update_trace_row(
                conn,
                existing,
                stage="remux_queued",
                detail=f"Queued remux job #{remux_job_id}",
                title=title,
                media_type=media_clean,
                video_file_id=video_file_id,
                remux_job_id=remux_job_id,
                file_path=file_path,
                roku_status=roku_status,
                jellyfin_refreshed=False,
                progress_pct=0.0,
            )
        else:
            trace = _insert_trace_row(
                conn,
                trace_key=f"remux_job:{remux_job_id}",
                title=title or (Path(file_path).stem if file_path else f"Video #{video_file_id}"),
                stage="remux_queued",
                media_type=media_clean,
                video_file_id=video_file_id,
                remux_job_id=remux_job_id,
                file_path=file_path,
                roku_status=roku_status,
                jellyfin_refreshed=False,
                detail=f"Queued remux job #{remux_job_id}",
            )

    _emit_trace_event(trace)
    return trace


def record_remux_stage(
    *,
    remux_job_id: int,
    stage: str,
    video_file_id: Optional[int] = None,
    title: Optional[str] = None,
    file_path: Optional[str] = None,
    media_type: Optional[str] = None,
    progress_pct: Optional[float] = None,
    roku_status: Optional[str] = None,
    jellyfin_refreshed: Optional[bool] = None,
    jellyfin_status_code: Optional[int] = None,
    error_message: Optional[str] = None,
    detail: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> Optional[dict[str, Any]]:
    """
    Update a trace during video worker execution (`remuxing` -> `swapping` ->
    `jellyfin_refreshing` -> `ready` or `failed`).
    """
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    media_clean = (
        "movie"
        if media_type in {"movie", "movies"}
        else ("tv" if media_type in {"tv", "series"} else "unknown")
    )

    with db_write_session(target_db) as conn:
        existing = _find_trace_for_remux_job(
            conn,
            remux_job_id=remux_job_id,
            video_file_id=video_file_id,
        )
        if existing is None:
            trace = _insert_trace_row(
                conn,
                trace_key=f"remux_job:{remux_job_id}",
                title=title or (Path(file_path).stem if file_path else f"Remux Job #{remux_job_id}"),
                stage=stage,
                media_type=media_clean,
                video_file_id=video_file_id,
                remux_job_id=remux_job_id,
                file_path=file_path,
                progress_pct=float(progress_pct or 0.0),
                roku_status=roku_status,
                jellyfin_refreshed=bool(jellyfin_refreshed) if jellyfin_refreshed is not None else False,
                jellyfin_status_code=jellyfin_status_code,
                error_message=error_message,
                detail=detail,
            )
        else:
            trace = _update_trace_row(
                conn,
                existing,
                stage=stage,
                detail=detail,
                title=title,
                media_type=media_clean,
                video_file_id=video_file_id,
                remux_job_id=remux_job_id,
                file_path=file_path,
                progress_pct=progress_pct,
                roku_status=roku_status,
                jellyfin_refreshed=jellyfin_refreshed,
                jellyfin_status_code=jellyfin_status_code,
                error_message=error_message,
            )

    _emit_trace_event(trace)
    return trace


def list_pipeline_traces(
    *,
    db_path: Optional[Path] = None,
    status: Optional[str] = None,
    media_type: Optional[str] = None,
    active_only: bool = False,
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    """Return paginated unified pipeline traces plus status counts."""
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    clauses: list[str] = []
    params: list[Any] = []
    if active_only:
        clauses.append("status = 'active'")
    elif status and status.strip().lower() != "all":
        st_norm = status.strip().lower()
        if st_norm in {"complete", "completed"}:
            st_norm = "ready"
        clauses.append("status = ?")
        params.append(st_norm)

    if media_type and media_type.strip().lower() != "all":
        mt = media_type.strip().lower()
        if mt == "movies":
            mt = "movie"
        elif mt == "series":
            mt = "tv"
        clauses.append("media_type = ?")
        params.append(mt)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    safe_limit = max(1, min(int(limit), 200))
    safe_offset = max(0, int(offset))

    with db_session(target_db) as conn:
        total = int(
            conn.execute(
                f"SELECT COUNT(*) FROM pipeline_traces {where_sql}",
                params,
            ).fetchone()[0]
        )
        rows = conn.execute(
            f"""
            SELECT * FROM pipeline_traces
            {where_sql}
            ORDER BY
                CASE status WHEN 'active' THEN 0 WHEN 'stalled' THEN 1 ELSE 2 END,
                updated_at DESC,
                id DESC
            LIMIT ? OFFSET ?
            """,
            [*params, safe_limit, safe_offset],
        ).fetchall()

        count_rows = conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM pipeline_traces GROUP BY status"
        ).fetchall()
        media_rows = conn.execute(
            "SELECT media_type, COUNT(*) AS cnt FROM pipeline_traces GROUP BY media_type"
        ).fetchall()

    counts = {
        "all": 0,
        "active": 0,
        "stalled": 0,
        "ready": 0,
        "failed": 0,
        "skipped_loop": 0,
    }
    for cr in count_rows:
        st = str(cr["status"] or "active")
        cnt = int(cr["cnt"])
        counts["all"] += cnt
        counts[st] = counts.get(st, 0) + cnt

    media_counts = {
        "all": counts["all"],
        "tv": 0,
        "movie": 0,
        "music": 0,
        "unknown": 0,
    }
    for mr in media_rows:
        mt_key = str(mr["media_type"] or "unknown").lower()
        media_counts[mt_key] = media_counts.get(mt_key, 0) + int(mr["cnt"])

    return {
        "items": [_format_trace_row(r) for r in rows],
        "total": total,
        "limit": safe_limit,
        "offset": safe_offset,
        "counts": counts,
        "media_counts": media_counts,
    }


def get_pipeline_trace_detail(
    trace_id: int,
    *,
    db_path: Optional[Path] = None,
) -> Optional[dict[str, Any]]:
    """Return full trace detail including linked download, Arr webhook, video file, and remux job."""
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    with db_session(target_db) as conn:
        row = conn.execute(
            "SELECT * FROM pipeline_traces WHERE id = ?",
            (int(trace_id),),
        ).fetchone()
        if row is None:
            return None

        trace = _format_trace_row(row)

        download_record: Optional[dict[str, Any]] = None
        if trace["source_client"] and trace["external_download_id"]:
            dl_row = conn.execute(
                """
                SELECT * FROM download_bridge_seen
                WHERE client_type = ? AND external_id = ?
                LIMIT 1
                """,
                (trace["source_client"], trace["external_download_id"]),
            ).fetchone()
            if dl_row is not None:
                download_record = dict(dl_row)

        arr_event: Optional[dict[str, Any]] = None
        arr_raw_payload: Optional[dict[str, Any]] = None
        if trace["arr_event_id"] is not None:
            ev_row = conn.execute(
                """
                SELECT id, source, event_type, title, file_path, origin_lang,
                       action_taken, video_file_id, status, error_message,
                       payload_json, received_at, processed_at
                FROM arr_webhook_events
                WHERE id = ?
                LIMIT 1
                """,
                (int(trace["arr_event_id"]),),
            ).fetchone()
            if ev_row is not None:
                ev_dict = dict(ev_row)
                arr_raw_payload = _parse_json_dict(ev_dict.pop("payload_json", None))
                ev_dict["raw_payload"] = arr_raw_payload
                arr_event = ev_dict

        video_file: Optional[dict[str, Any]] = None
        if trace["video_file_id"] is not None:
            vf_row = conn.execute(
                """
                SELECT id, library_type, file_path, title, year, size_bytes,
                       duration_sec, container, video_codec, roku_status,
                       origin_lang, origin_confidence, is_foreign_film,
                       review_required, radarr_movie_id, sonarr_series_id,
                       last_probed_at, last_swapped_at
                FROM video_files
                WHERE id = ?
                LIMIT 1
                """,
                (int(trace["video_file_id"]),),
            ).fetchone()
            if vf_row is not None:
                video_file = dict(vf_row)
                video_file["is_foreign_film"] = bool(video_file.get("is_foreign_film"))
                video_file["review_required"] = bool(video_file.get("review_required"))

        remux_job: Optional[dict[str, Any]] = None
        if trace["remux_job_id"] is not None:
            job_row = conn.execute(
                """
                SELECT id, video_file_id, job_type, status, stage, progress_pct,
                       speed, eta_seconds, source_path, target_output_path,
                       backup_path, output_size_bytes, jellyfin_notified,
                       arr_notified, double_verified, verification_summary,
                       error_message, created_at, started_at, completed_at
                FROM video_jobs
                WHERE id = ?
                LIMIT 1
                """,
                (int(trace["remux_job_id"]),),
            ).fetchone()
            if job_row is not None:
                remux_job = dict(job_row)
                remux_job["jellyfin_notified"] = bool(remux_job.get("jellyfin_notified"))
                remux_job["arr_notified"] = bool(remux_job.get("arr_notified"))
                remux_job["double_verified"] = bool(remux_job.get("double_verified"))

    trace["download_client"] = download_record
    trace["arr_event"] = arr_event
    trace["video_file"] = video_file
    trace["remux_job"] = remux_job
    trace["raw_payloads"] = {
        "downloader_hook": trace.get("raw_hook_payload"),
        "arr_webhook": arr_raw_payload,
        "download_record": _scrub_json_obj(download_record) if download_record else None,
        "trace_metadata": {
            "id": trace["id"],
            "trace_key": trace["trace_key"],
            "media_type": trace["media_type"],
            "downloader_client": trace["downloader_client"],
            "download_id": trace["download_id"],
            "download_path": trace["download_path"],
            "download_size_bytes": trace["download_size_bytes"],
            "file_path": trace["file_path"],
            "canonical_stage": trace["canonical_stage"],
            "current_stage": trace["current_stage"],
            "status": trace["status"],
        },
    }
    return trace


def record_trace_operator_action(
    trace_id: int,
    *,
    detail: str,
    jellyfin_refreshed: Optional[bool] = None,
    jellyfin_status_code: Optional[int] = None,
    db_path: Optional[Path] = None,
) -> Optional[dict[str, Any]]:
    """Record an inline operator action (Arr Refresh / Jellyfin Scan) on an existing trace and emit SSE."""
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    with db_write_session(target_db) as conn:
        row = conn.execute(
            "SELECT * FROM pipeline_traces WHERE id = ? LIMIT 1",
            (int(trace_id),),
        ).fetchone()
        if row is None:
            return None
        trace = _update_trace_row(
            conn,
            row,
            stage=None,
            detail=detail,
            jellyfin_refreshed=jellyfin_refreshed,
            jellyfin_status_code=jellyfin_status_code,
        )
    _emit_trace_event(trace)
    return trace


def record_seerr_stage(
    *,
    trace_key: str,
    title: str,
    media_type: str,
    arr_source: str,
    stage: str,
    event_name: str,
    progress_pct: float = 5.0,
    stage_reason: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    """
    Create or advance a Seerr-originated trace cleanly through the canonical
    pipeline state machine (always storing list-shaped `stages_json`).
    """
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    media_clean = (
        "movie"
        if str(media_type or "").lower() in {"movie", "movies"}
        else ("tv" if str(media_type or "").lower() in {"tv", "series"} else "unknown")
    )
    target_sig = normalize_release_signature(title)

    with db_write_session(target_db) as conn:
        matched = conn.execute(
            "SELECT * FROM pipeline_traces WHERE trace_key = ? ORDER BY id DESC LIMIT 1",
            (trace_key,),
        ).fetchone()
        if matched is None and target_sig["core_tokens"]:
            recent = conn.execute(
                "SELECT * FROM pipeline_traces ORDER BY id DESC LIMIT 80"
            ).fetchall()
            for cand in recent:
                cand_media = str(cand["media_type"] or "unknown").lower()
                if media_clean != "unknown" and cand_media != "unknown" and cand_media != media_clean:
                    continue
                if _score_title_match(target_sig, normalize_release_signature(cand["title"])) >= 0.75:
                    matched = cand
                    break

        detail = f"Seerr event: {event_name} -> {arr_source}"
        if matched is not None:
            cur_pct = float(matched["progress_pct"] or 0.0)
            trace = _update_trace_row(
                conn,
                matched,
                stage=stage,
                detail=detail,
                media_type=media_clean,
                arr_source=arr_source,
                progress_pct=max(cur_pct, float(progress_pct)),
                stage_reason=stage_reason,
                enforce_transition=True,
            )
        else:
            trace = _insert_trace_row(
                conn,
                trace_key=trace_key,
                title=title or "Seerr Event",
                stage=stage,
                media_type=media_clean,
                source_client="seerr",
                arr_source=arr_source,
                progress_pct=float(progress_pct),
                stage_reason=stage_reason,
                detail=detail,
            )

    _emit_trace_event(trace)
    return trace


def transition_trace_stage(
    trace_id: int,
    *,
    stage: str,
    stage_reason: Optional[str] = None,
    detail: Optional[str] = None,
    progress_pct: Optional[float] = None,
    file_path: Optional[str] = None,
    roku_status: Optional[str] = None,
    jellyfin_refreshed: Optional[bool] = None,
    jellyfin_status_code: Optional[int] = None,
    reconciled_at: Optional[str] = None,
    enforce_transition: bool = True,
    db_path: Optional[Path] = None,
) -> Optional[dict[str, Any]]:
    """Explicitly transition a trace by ID through the canonical state machine."""
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    with db_write_session(target_db) as conn:
        row = conn.execute(
            "SELECT * FROM pipeline_traces WHERE id = ? LIMIT 1",
            (int(trace_id),),
        ).fetchone()
        if row is None:
            return None
        cur_stage = _sanitize_stored_stage(row["current_stage"], status=row["status"])
        if enforce_transition and not can_transition_stage(cur_stage, stage):
            return _format_trace_row(row)
        trace = _update_trace_row(
            conn,
            row,
            stage=stage,
            detail=detail or stage_reason,
            progress_pct=progress_pct,
            file_path=file_path,
            roku_status=roku_status,
            jellyfin_refreshed=jellyfin_refreshed,
            jellyfin_status_code=jellyfin_status_code,
            stage_reason=stage_reason,
            reconciled_at=reconciled_at,
            enforce_transition=enforce_transition,
        )
    _emit_trace_event(trace)
    return trace


# ---------------------------------------------------------------------------
# Pass 12 Section 12.3 — Stale-Trace Reconciliation Worker
# ---------------------------------------------------------------------------


def _sync_get_json(
    url: str,
    *,
    headers: Optional[dict[str, str]] = None,
    timeout: float = 8.0,
) -> tuple[int, Any]:
    req = urllib.request.Request(
        url,
        headers={"Accept": "application/json", **(headers or {})},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return int(resp.status), (json.loads(raw) if raw.strip() else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
        try:
            body = json.loads(raw) if raw.strip() else {}
        except Exception:
            body = {"error": raw}
        return int(exc.code), body


async def _fetch_json_with_client(
    url: str,
    *,
    headers: Optional[dict[str, str]] = None,
    client: Any = None,
    timeout: float = 8.0,
) -> tuple[int, Any]:
    if client is not None:
        if hasattr(client, "get"):
            resp = client.get(url, headers=headers or {}, timeout=timeout)
        elif hasattr(client, "request"):
            resp = client.request("GET", url, headers=headers or {}, timeout=timeout)
        else:
            resp = client("GET", url, headers=headers or {})
        if inspect.isawaitable(resp):
            resp = await resp
        status_code = int(getattr(resp, "status_code", 200))
        try:
            data = resp.json() if hasattr(resp, "json") else resp
        except Exception:
            data = {}
        return status_code, data

    return await asyncio.to_thread(_sync_get_json, url, headers=headers, timeout=timeout)


def _trace_matches_arr_record(
    trace: dict[str, Any],
    record: dict[str, Any],
) -> bool:
    ext_dl = str(trace.get("external_download_id") or "").strip().lower()
    rec_dl = str(record.get("downloadId") or "").strip().lower()
    if ext_dl and rec_dl and ext_dl == rec_dl:
        return True

    trace_path = str(trace.get("file_path") or "").replace("\\", "/").strip().lower()
    rec_paths = [
        str(record.get("outputPath") or ""),
        str((record.get("data") or {}).get("importedPath") or "") if isinstance(record.get("data"), dict) else "",
        str((record.get("data") or {}).get("droppedPath") or "") if isinstance(record.get("data"), dict) else "",
    ]
    if trace_path:
        trace_name = Path(trace_path).name.lower()
        for rp in rec_paths:
            rp_norm = rp.replace("\\", "/").strip().lower()
            if rp_norm and (rp_norm == trace_path or (trace_name and Path(rp_norm).name.lower() == trace_name)):
                return True

    trace_sig = normalize_release_signature(trace.get("title"))
    candidate_titles: list[str] = []
    for key in ("title", "sourceTitle"):
        if record.get(key):
            candidate_titles.append(str(record[key]))
    if isinstance(record.get("movie"), dict) and record["movie"].get("title"):
        candidate_titles.append(str(record["movie"]["title"]))
    if isinstance(record.get("series"), dict) and record["series"].get("title"):
        s_title = str(record["series"]["title"])
        ep = record.get("episode") if isinstance(record.get("episode"), dict) else {}
        if ep.get("seasonNumber") is not None and ep.get("episodeNumber") is not None:
            candidate_titles.append(
                f"{s_title} S{int(ep['seasonNumber']):02d}E{int(ep['episodeNumber']):02d}"
            )
        else:
            candidate_titles.append(s_title)

    for cand in candidate_titles:
        if _score_title_match(trace_sig, normalize_release_signature(cand)) >= 0.70:
            return True
    return False


def _trace_matches_jellyfin_item(
    trace: dict[str, Any],
    item: dict[str, Any],
) -> bool:
    trace_path = str(trace.get("file_path") or "").replace("\\", "/").strip().lower()
    item_path = str(item.get("Path") or item.get("path") or "").replace("\\", "/").strip().lower()
    if trace_path and item_path:
        if trace_path == item_path or Path(trace_path).name == Path(item_path).name:
            return True

    trace_sig = normalize_release_signature(trace.get("title"))
    item_name = str(item.get("Name") or item.get("name") or "").strip()
    series_name = str(item.get("SeriesName") or item.get("seriesName") or "").strip()
    s_num = item.get("ParentIndexNumber")
    e_num = item.get("IndexNumber")
    year = item.get("ProductionYear")

    candidates: list[str] = []
    if series_name and s_num is not None and e_num is not None:
        candidates.append(f"{series_name} S{int(s_num):02d}E{int(e_num):02d}")
    if item_name:
        candidates.append(f"{item_name} {year}" if year else item_name)
    if item_path:
        candidates.append(Path(item_path).stem)

    for cand in candidates:
        if _score_title_match(trace_sig, normalize_release_signature(cand)) >= 0.70:
            return True
    return False


def _extract_queue_reason(queue_rec: dict[str, Any]) -> str:
    tracked = str(queue_rec.get("trackedDownloadState") or "").strip()
    status_str = str(queue_rec.get("status") or "").strip()
    messages = queue_rec.get("statusMessages")
    msg_detail = ""
    if isinstance(messages, list):
        parts: list[str] = []
        for entry in messages[:2]:
            if isinstance(entry, dict):
                if entry.get("title"):
                    parts.append(str(entry["title"]))
                elif isinstance(entry.get("messages"), list) and entry["messages"]:
                    parts.append(str(entry["messages"][0]))
        msg_detail = "; ".join(p.strip() for p in parts if p and p.strip())
    if msg_detail:
        return f"Waiting on Arr import ({msg_detail})"
    if tracked and tracked.lower() not in {"ok", "downloading"}:
        return f"Waiting on Arr import ({tracked})"
    if status_str:
        return f"Waiting on Arr import ({status_str})"
    return "Waiting on Arr import"


async def reconcile_stale_traces(
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    stale_minutes: Optional[int] = None,
    client: Any = None,
    now_dt: Optional[datetime] = None,
) -> dict[str, Any]:
    """
    Scan active traces older than `STALE_TRACE_MINUTES` (default 30) and cross-check
    Sonarr/Radarr queue & history plus Jellyfin library indexing:
      - Already imported & indexed in Jellyfin -> auto-advance to `complete` (`ready`).
      - Stuck in queue or missing webhook / Jellyfin index -> transition to `stalled`
        with a clear, structured `stage_reason` and `reconciled_at` timestamp.
    """
    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    threshold_min = max(1, int(stale_minutes if stale_minutes is not None else cfg.stale_trace_minutes))
    now = now_dt or _utc_now()
    now_iso = now.isoformat()
    cutoff_iso = (now - timedelta(minutes=threshold_min)).isoformat()

    with db_session(target_db) as conn:
        stale_rows = conn.execute(
            """
            SELECT * FROM pipeline_traces
            WHERE status = 'active'
              AND COALESCE(updated_at, started_at) <= ?
            ORDER BY updated_at ASC, id ASC
            LIMIT 100
            """,
            (cutoff_iso,),
        ).fetchall()

    stale_traces = [_format_trace_row(r) for r in stale_rows]
    if not stale_traces:
        return {
            "ok": True,
            "checked": 0,
            "auto_completed": 0,
            "marked_stalled": 0,
            "unchanged": 0,
            "stale_minutes": threshold_min,
            "checked_at": now_iso,
            "errors": [],
            "items": [],
        }

    errors: list[str] = []
    need_sonarr = any(t["media_type"] in {"tv", "unknown"} for t in stale_traces)
    need_radarr = any(t["media_type"] in {"movie", "unknown"} for t in stale_traces)

    sonarr_queue: list[dict[str, Any]] = []
    sonarr_history: list[dict[str, Any]] = []
    radarr_queue: list[dict[str, Any]] = []
    radarr_history: list[dict[str, Any]] = []
    jellyfin_items: list[dict[str, Any]] = []

    if need_sonarr and cfg.sonarr_url and cfg.sonarr_api_key:
        s_base = cfg.sonarr_url.rstrip("/")
        s_hdrs = {"X-Api-Key": cfg.sonarr_api_key}
        try:
            code, q_data = await _fetch_json_with_client(
                f"{s_base}/api/v3/queue?pageSize=100&includeSeries=true&includeEpisode=true",
                headers=s_hdrs,
                client=client,
            )
            if 200 <= code < 300 and isinstance(q_data, dict):
                sonarr_queue = [r for r in (q_data.get("records") or []) if isinstance(r, dict)]
        except Exception as exc:
            errors.append(scrub_secrets(f"sonarr queue check failed: {exc}", cfg))
        try:
            code, h_data = await _fetch_json_with_client(
                f"{s_base}/api/v3/history?pageSize=100&sortKey=date&sortDirection=descending&includeSeries=true&includeEpisode=true",
                headers=s_hdrs,
                client=client,
            )
            if 200 <= code < 300 and isinstance(h_data, dict):
                sonarr_history = [r for r in (h_data.get("records") or []) if isinstance(r, dict)]
        except Exception as exc:
            errors.append(scrub_secrets(f"sonarr history check failed: {exc}", cfg))

    if need_radarr and cfg.radarr_url and cfg.radarr_api_key:
        r_base = cfg.radarr_url.rstrip("/")
        r_hdrs = {"X-Api-Key": cfg.radarr_api_key}
        try:
            code, q_data = await _fetch_json_with_client(
                f"{r_base}/api/v3/queue?pageSize=100&includeMovie=true",
                headers=r_hdrs,
                client=client,
            )
            if 200 <= code < 300 and isinstance(q_data, dict):
                radarr_queue = [r for r in (q_data.get("records") or []) if isinstance(r, dict)]
        except Exception as exc:
            errors.append(scrub_secrets(f"radarr queue check failed: {exc}", cfg))
        try:
            code, h_data = await _fetch_json_with_client(
                f"{r_base}/api/v3/history?pageSize=100&sortKey=date&sortDirection=descending&includeMovie=true",
                headers=r_hdrs,
                client=client,
            )
            if 200 <= code < 300 and isinstance(h_data, dict):
                radarr_history = [r for r in (h_data.get("records") or []) if isinstance(r, dict)]
        except Exception as exc:
            errors.append(scrub_secrets(f"radarr history check failed: {exc}", cfg))

    if cfg.jellyfin_url and cfg.jellyfin_api_key:
        jf_base = cfg.jellyfin_url.rstrip("/")
        jf_hdrs = {"Authorization": f'MediaBrowser Token="{cfg.jellyfin_api_key}"'}
        try:
            code, jf_data = await _fetch_json_with_client(
                f"{jf_base}/Items?Recursive=true&IncludeItemTypes=Movie,Episode&Fields=Path,ProductionYear&Limit=500",
                headers=jf_hdrs,
                client=client,
            )
            if 200 <= code < 300 and isinstance(jf_data, dict):
                jellyfin_items = [r for r in (jf_data.get("Items") or []) if isinstance(r, dict)]
            elif 200 <= code < 300 and isinstance(jf_data, list):
                jellyfin_items = [r for r in jf_data if isinstance(r, dict)]
        except Exception as exc:
            errors.append(scrub_secrets(f"jellyfin lookup failed: {exc}", cfg))

    auto_completed = 0
    marked_stalled = 0
    unchanged = 0
    reconciled_items: list[dict[str, Any]] = []

    for trace in stale_traces:
        try:
            import sqlite3 as _sq
            _rjid = trace.get("remux_job_id")
            _vfid = trace.get("video_file_id")
            if _rjid is not None or _vfid is not None:
                with _sq.connect(str(target_db)) as _vjc:
                    _active = _vjc.execute(
                        "SELECT id FROM video_jobs WHERE status IN ('queued', 'running') "
                        "AND ((? IS NOT NULL AND id = ?) OR (? IS NOT NULL AND video_file_id = ?)) LIMIT 1",
                        (_rjid, _rjid, _vfid, _vfid),
                    ).fetchone()
                if _active is not None:
                    unchanged += 1
                    continue
        except Exception:
            pass
        mtype = trace["media_type"]
        canonical = trace["canonical_stage"]

        if mtype == "tv":
            arr_q = sonarr_queue
            arr_h = sonarr_history
        elif mtype == "movie":
            arr_q = radarr_queue
            arr_h = radarr_history
        else:
            arr_q = sonarr_queue + radarr_queue
            arr_h = sonarr_history + radarr_history

        matched_queue = next((r for r in arr_q if _trace_matches_arr_record(trace, r)), None)
        matched_import = next(
            (
                r
                for r in arr_h
                if str(r.get("eventType") or "").lower() in {"downloadfolderimported", "moviefileimported", "episodefileimported"}
                and _trace_matches_arr_record(trace, r)
            ),
            None,
        )
        matched_jf = next((it for it in jellyfin_items if _trace_matches_jellyfin_item(trace, it)), None)

        already_imported = (
            matched_import is not None
            or canonical in {
                CanonicalPipelineStage.IMPORTED.value,
                CanonicalPipelineStage.REMUXING.value,
                CanonicalPipelineStage.INDEXED.value,
            }
            or bool(trace.get("file_path") and Path(str(trace["file_path"])).exists())
        )

        if matched_jf is not None and (already_imported or matched_queue is None):
            updated = transition_trace_stage(
                int(trace["id"]),
                stage="ready",
                stage_reason="Auto-completed by reconciler: imported and indexed in Jellyfin",
                detail="Auto-completed by stale-trace reconciler (indexed in Jellyfin)",
                progress_pct=100.0,
                jellyfin_refreshed=True,
                reconciled_at=now_iso,
                enforce_transition=True,
                db_path=target_db,
            )
            auto_completed += 1
            reconciled_items.append(
                {
                    "trace_id": int(trace["id"]),
                    "title": trace["title"],
                    "action": "auto_completed",
                    "canonical_stage": updated["canonical_stage"] if updated else "complete",
                    "stage_reason": updated["stage_reason"] if updated else None,
                }
            )
            continue

        if matched_queue is not None:
            reason = _extract_queue_reason(matched_queue)
        elif matched_import is not None and canonical in {
            CanonicalPipelineStage.REQUESTED.value,
            CanonicalPipelineStage.GRABBED.value,
            CanonicalPipelineStage.DOWNLOADING.value,
            CanonicalPipelineStage.DOWNLOADED.value,
            CanonicalPipelineStage.IMPORTING.value,
        }:
            reason = "Missing Arr webhook"
        elif already_imported:
            reason = "Not yet indexed in Jellyfin"
        else:
            reason = "Waiting on Arr import"

        updated = transition_trace_stage(
            int(trace["id"]),
            stage=CanonicalPipelineStage.STALLED.value,
            stage_reason=reason,
            detail=f"Stale trace (> {threshold_min}m): {reason}",
            reconciled_at=now_iso,
            enforce_transition=True,
            db_path=target_db,
        )
        if updated is not None:
            marked_stalled += 1
            reconciled_items.append(
                {
                    "trace_id": int(trace["id"]),
                    "title": trace["title"],
                    "action": "marked_stalled",
                    "canonical_stage": updated["canonical_stage"],
                    "stage_reason": updated["stage_reason"],
                }
            )
        else:
            unchanged += 1

    return {
        "ok": True,
        "checked": len(stale_traces),
        "auto_completed": auto_completed,
        "marked_stalled": marked_stalled,
        "unchanged": unchanged,
        "stale_minutes": threshold_min,
        "checked_at": now_iso,
        "errors": errors,
        "items": reconciled_items,
    }


class StaleTraceReconciler:
    """Lightweight async background worker that reconciles stale pipeline traces every 5 minutes."""

    def __init__(self) -> None:
        self._task: Optional[asyncio.Task[Any]] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._db_path: Optional[Path] = None
        self._last_run: Optional[dict[str, Any]] = None
        self._running: bool = False

    async def start(self, *, db_path: Optional[Path] = None) -> None:
        self._db_path = Path(db_path) if db_path is not None else get_db_path()
        if self._task is not None and not self._task.done():
            return
        self._stop_event = asyncio.Event()
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="mm-stale-trace-reconciler")

    async def stop(self) -> None:
        self._running = False
        if self._stop_event is not None:
            self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None

    async def run_once(
        self,
        *,
        db_path: Optional[Path] = None,
        settings: Optional[RuntimeSettings] = None,
        stale_minutes: Optional[int] = None,
        client: Any = None,
    ) -> dict[str, Any]:
        summary = await reconcile_stale_traces(
            db_path=db_path or self._db_path or get_db_path(),
            settings=settings,
            stale_minutes=stale_minutes,
            client=client,
        )
        self._last_run = summary
        return summary

    def status(self) -> dict[str, Any]:
        cfg = get_settings()
        return {
            "enabled": bool(cfg.stale_trace_reconciler_enabled),
            "running": bool(self._running and self._task is not None and not self._task.done()),
            "interval_seconds": int(cfg.stale_trace_reconcile_interval_seconds),
            "stale_trace_minutes": int(cfg.stale_trace_minutes),
            "last_run": self._last_run,
        }

    async def _loop(self) -> None:
        assert self._stop_event is not None
        while not self._stop_event.is_set():
            cfg = get_settings()
            interval = max(15, int(cfg.stale_trace_reconcile_interval_seconds))
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
                break
            except asyncio.TimeoutError:
                pass
            if not cfg.stale_trace_reconciler_enabled:
                continue
            try:
                await self.run_once(db_path=self._db_path, settings=cfg)
            except Exception as exc:  # pragma: no cover - defensive loop guard
                logger.warning("Stale-trace reconciliation tick failed: %s", exc)


_stale_trace_reconciler_singleton: Optional[StaleTraceReconciler] = None


def get_stale_trace_reconciler() -> StaleTraceReconciler:
    global _stale_trace_reconciler_singleton
    if _stale_trace_reconciler_singleton is None:
        _stale_trace_reconciler_singleton = StaleTraceReconciler()
    return _stale_trace_reconciler_singleton


__all__ = [
    "ALL_PIPELINE_STAGES",
    "CANONICAL_PIPELINE_STAGES",
    "CANONICAL_PROGRESS_STAGES",
    "CANONICAL_STAGE_ORDER",
    "CANONICAL_TERMINAL_STAGES",
    "CanonicalPipelineStage",
    "PIPELINE_STAGES",
    "StaleTraceReconciler",
    "TERMINAL_STAGES",
    "can_transition_stage",
    "correlate_arr_import_started",
    "get_pipeline_trace_detail",
    "get_stale_trace_reconciler",
    "infer_media_type_from_category",
    "list_pipeline_traces",
    "normalize_release_signature",
    "normalize_stage",
    "reconcile_stale_traces",
    "record_arr_import_outcome",
    "record_arr_loop_skipped",
    "record_download_stage",
    "record_remux_job_enqueued",
    "record_remux_stage",
    "record_seerr_stage",
    "record_trace_operator_action",
    "register_pipeline_trace_listener",
    "transition_trace_stage",
    "unregister_pipeline_trace_listener",
]
