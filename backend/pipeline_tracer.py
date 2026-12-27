from __future__ import annotations

import asyncio
import inspect
import json
import logging
import re
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Optional, Sequence

from .db import db_session, db_write_session, get_db_path, init_db

logger = logging.getLogger("media_medic.pipeline_tracer")

PIPELINE_STAGES: tuple[str, ...] = (
    "downloading",
    "downloaded",
    "arr_refresh_triggered",
    "imported",
    "probing",
    "remux_queued",
    "remuxing",
    "swapping",
    "jellyfin_refreshing",
    "ready",
)
TERMINAL_STAGES: frozenset[str] = frozenset({"ready", "failed", "skipped_loop"})
ALL_PIPELINE_STAGES: frozenset[str] = frozenset(PIPELINE_STAGES) | TERMINAL_STAGES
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
    return "unknown"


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


def _stage_to_status(stage: str) -> str:
    if stage == "ready":
        return "ready"
    if stage == "failed":
        return "failed"
    if stage == "skipped_loop":
        return "skipped_loop"
    return "active"


def _append_or_update_stage(
    stages: list[dict[str, Any]],
    stage: str,
    *,
    now_iso: str,
    detail: Optional[str] = None,
) -> list[dict[str, Any]]:
    updated = [dict(s) for s in stages if isinstance(s, dict)]
    now_dt = _parse_iso(now_iso) or _utc_now()

    if updated and updated[-1].get("stage") == stage:
        if detail:
            updated[-1]["detail"] = detail
        updated[-1]["updated_at"] = now_iso
        if stage in TERMINAL_STAGES:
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
        "stage": stage,
        "started_at": now_iso,
        "completed_at": now_iso if stage in TERMINAL_STAGES else None,
        "duration_sec": 0.0 if stage in TERMINAL_STAGES else None,
        "detail": detail,
    }
    updated.append(entry)
    return updated


def _parse_stages_json(raw: Optional[str]) -> list[dict[str, Any]]:
    if not raw:
        return []
    try:
        data = json.loads(raw)
        if isinstance(data, list):
            return [dict(item) for item in data if isinstance(item, dict)]
    except (json.JSONDecodeError, TypeError):
        pass
    return []


def _format_trace_row(row: sqlite3.Row) -> dict[str, Any]:
    raw = dict(row)
    stages = _parse_stages_json(raw.get("stages_json"))
    started_dt = _parse_iso(raw.get("started_at"))
    end_dt = _parse_iso(raw.get("completed_at")) or _parse_iso(raw.get("updated_at"))
    total_duration_sec: Optional[float] = None
    if started_dt is not None and end_dt is not None:
        total_duration_sec = max(0.0, round((end_dt - started_dt).total_seconds(), 3))

    return {
        "id": int(raw["id"]),
        "trace_key": str(raw["trace_key"]),
        "title": str(raw["title"]),
        "media_type": str(raw.get("media_type") or "unknown"),
        "source_client": raw.get("source_client"),
        "external_download_id": raw.get("external_download_id"),
        "arr_source": raw.get("arr_source"),
        "arr_event_id": int(raw["arr_event_id"]) if raw.get("arr_event_id") is not None else None,
        "video_file_id": int(raw["video_file_id"]) if raw.get("video_file_id") is not None else None,
        "remux_job_id": int(raw["remux_job_id"]) if raw.get("remux_job_id") is not None else None,
        "file_path": raw.get("file_path"),
        "current_stage": str(raw["current_stage"]),
        "status": str(raw["status"]),
        "progress_pct": round(float(raw.get("progress_pct") or 0.0), 2),
        "roku_status": raw.get("roku_status"),
        "jellyfin_refreshed": bool(raw.get("jellyfin_refreshed")),
        "jellyfin_status_code": (
            int(raw["jellyfin_status_code"])
            if raw.get("jellyfin_status_code") is not None
            else None
        ),
        "started_at": raw["started_at"],
        "updated_at": raw["updated_at"],
        "completed_at": raw.get("completed_at"),
        "total_duration_sec": total_duration_sec,
        "error_message": raw.get("error_message"),
        "stages": stages,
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
    progress_pct: Optional[float] = None,
    roku_status: Optional[str] = None,
    jellyfin_refreshed: Optional[bool] = None,
    jellyfin_status_code: Optional[int] = None,
    error_message: Optional[str] = None,
    clear_error: bool = False,
) -> dict[str, Any]:
    now_iso = _utc_now_iso()
    trace_id = int(row["id"])
    cur_stage = str(row["current_stage"])
    next_stage = stage if stage and stage in ALL_PIPELINE_STAGES else cur_stage
    stages = _parse_stages_json(row["stages_json"])

    if stage and stage in ALL_PIPELINE_STAGES:
        stages = _append_or_update_stage(stages, next_stage, now_iso=now_iso, detail=detail)
    elif detail and stages:
        stages[-1]["detail"] = detail

    next_status = _stage_to_status(next_stage)
    completed_at = row["completed_at"]
    if next_stage in TERMINAL_STAGES:
        completed_at = completed_at or now_iso
    else:
        completed_at = None

    next_media_type = str(row["media_type"] or "unknown")
    if media_type and media_type != "unknown":
        next_media_type = media_type

    next_title = str(row["title"])
    if title and title.strip():
        next_title = title.strip()

    next_progress = (
        round(max(0.0, min(100.0, float(progress_pct))), 2)
        if progress_pct is not None
        else float(row["progress_pct"] or 0.0)
    )
    if next_stage == "ready":
        next_progress = 100.0

    next_jf_refreshed = (
        (1 if jellyfin_refreshed else 0)
        if jellyfin_refreshed is not None
        else int(row["jellyfin_refreshed"] or 0)
    )
    next_jf_code = (
        int(jellyfin_status_code)
        if jellyfin_status_code is not None
        else row["jellyfin_status_code"]
    )
    next_err = None if clear_error else (error_message if error_message is not None else row["error_message"])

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
               current_stage = ?,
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
            next_stage,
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
    progress_pct: float = 0.0,
    roku_status: Optional[str] = None,
    jellyfin_refreshed: bool = False,
    jellyfin_status_code: Optional[int] = None,
    error_message: Optional[str] = None,
    detail: Optional[str] = None,
) -> dict[str, Any]:
    now_iso = _utc_now_iso()
    valid_stage = stage if stage in ALL_PIPELINE_STAGES else "downloading"
    status = _stage_to_status(valid_stage)
    completed_at = now_iso if valid_stage in TERMINAL_STAGES else None
    stages = _append_or_update_stage([], valid_stage, now_iso=now_iso, detail=detail)
    pct = 100.0 if valid_stage == "ready" else round(max(0.0, min(100.0, float(progress_pct))), 2)

    cur = conn.execute(
        """
        INSERT INTO pipeline_traces (
            trace_key, title, media_type, source_client, external_download_id,
            arr_source, arr_event_id, video_file_id, remux_job_id, file_path,
            current_stage, status, progress_pct, roku_status,
            jellyfin_refreshed, jellyfin_status_code,
            started_at, updated_at, completed_at, error_message, stages_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
            valid_stage,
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
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    """
    Create or advance a pipeline trace from a download client observation
    (`downloading` -> `downloaded` -> `arr_refresh_triggered` or `failed`).
    Never regresses a trace that has already progressed past download stages.
    """
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    client_clean = (client_type or "manual").strip().lower()
    ext_clean = str(external_id or "").strip() or uuid.uuid4().hex[:12]
    trace_key = f"dl:{client_clean}:{ext_clean}"
    media_type = infer_media_type_from_category(category)

    with db_write_session(target_db) as conn:
        existing = conn.execute(
            "SELECT * FROM pipeline_traces WHERE trace_key = ? LIMIT 1",
            (trace_key,),
        ).fetchone()
        if existing is None:
            trace = _insert_trace_row(
                conn,
                trace_key=trace_key,
                title=title or ext_clean,
                stage=stage,
                media_type=media_type,
                source_client=client_clean,
                external_download_id=ext_clean,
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
                trace = _format_trace_row(existing)
            else:
                trace = _update_trace_row(
                    conn,
                    existing,
                    stage=stage,
                    detail=detail,
                    title=title or None,
                    media_type=media_type,
                    progress_pct=progress_pct,
                    error_message=error_message,
                )

    _emit_trace_event(trace)
    return trace


def _find_matching_open_download_trace(
    conn: sqlite3.Connection,
    *,
    title: str,
    file_path: Optional[str],
    media_type: str,
    download_id: Optional[str] = None,
    window_hours: int = 24,
) -> Optional[sqlite3.Row]:
    # 1. Exact downloadId match (Sonarr/Radarr often pass nzo_id or torrent hash in payload.downloadId)
    if download_id and str(download_id).strip():
        dl_clean = str(download_id).strip().lower()
        row = conn.execute(
            """
            SELECT * FROM pipeline_traces
            WHERE LOWER(COALESCE(external_download_id, '')) = ?
              AND status = 'active'
            ORDER BY id DESC
            LIMIT 1
            """,
            (dl_clean,),
        ).fetchone()
        if row is not None:
            return row

    cutoff_iso = (_utc_now() - timedelta(hours=window_hours)).isoformat()
    candidates = conn.execute(
        """
        SELECT * FROM pipeline_traces
        WHERE status = 'active'
          AND current_stage IN ('downloading', 'downloaded', 'arr_refresh_triggered')
          AND updated_at >= ?
        ORDER BY updated_at DESC, id DESC
        LIMIT 100
        """,
        (cutoff_iso,),
    ).fetchall()
    if not candidates:
        return None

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
        cand_sig = normalize_release_signature(cand["title"])
        cand_best = 0.0
        for inc_sig in signatures:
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
        clauses.append("status = ?")
        params.append(status.strip().lower())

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
                CASE status WHEN 'active' THEN 0 ELSE 1 END,
                updated_at DESC,
                id DESC
            LIMIT ? OFFSET ?
            """,
            [*params, safe_limit, safe_offset],
        ).fetchall()

        count_rows = conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM pipeline_traces GROUP BY status"
        ).fetchall()

    counts = {
        "all": 0,
        "active": 0,
        "ready": 0,
        "failed": 0,
        "skipped_loop": 0,
    }
    for cr in count_rows:
        st = str(cr["status"])
        cnt = int(cr["cnt"])
        counts["all"] += cnt
        counts[st] = cnt

    return {
        "items": [_format_trace_row(r) for r in rows],
        "total": total,
        "limit": safe_limit,
        "offset": safe_offset,
        "counts": counts,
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
        if trace["arr_event_id"] is not None:
            ev_row = conn.execute(
                """
                SELECT id, source, event_type, title, file_path, origin_lang,
                       action_taken, video_file_id, status, error_message,
                       received_at, processed_at
                FROM arr_webhook_events
                WHERE id = ?
                LIMIT 1
                """,
                (int(trace["arr_event_id"]),),
            ).fetchone()
            if ev_row is not None:
                arr_event = dict(ev_row)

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
    return trace


__all__ = [
    "ALL_PIPELINE_STAGES",
    "PIPELINE_STAGES",
    "TERMINAL_STAGES",
    "correlate_arr_import_started",
    "get_pipeline_trace_detail",
    "infer_media_type_from_category",
    "list_pipeline_traces",
    "normalize_release_signature",
    "record_arr_import_outcome",
    "record_arr_loop_skipped",
    "record_download_stage",
    "record_remux_job_enqueued",
    "record_remux_stage",
    "register_pipeline_trace_listener",
    "unregister_pipeline_trace_listener",
]
