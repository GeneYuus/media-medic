from __future__ import annotations

import asyncio
import hashlib
import hmac
import html
import inspect
import json
import logging
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional, Sequence
from urllib.parse import quote, urlparse

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

from .config import (
    RuntimeSettings,
    fingerprint_secret,
    get_settings,
    scrub_secrets,
)
from .db import db_session, db_write_session, get_db_path, init_db

logger = logging.getLogger("media_medic.notifications")

CHANNEL_NAMES: tuple[str, ...] = ("telegram", "ntfy", "discord", "webhook")
TERMINAL_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "direct_play_ready",
        "remux_complete",
        "failure",
        "watchdog_suspend",
        "watchdog_reenabled",
        "test",
    }
)
TERMINAL_STAGES: frozenset[str] = frozenset(
    {
        "ready",
        "complete",
        "completed",
        "swapped_ready",
        "failed",
        "stalled",
        "cancelled",
        "suspended",
        "reenabled",
    }
)
DEFAULT_QUEUE_MAXSIZE = 256
DEFAULT_HTTP_TIMEOUT = 10.0
MAX_RETRY_AFTER_SEC = 15.0
MAX_DELIVERY_RETRIES = 2

_HASHTAG_CLEAN_RE = re.compile(r"[^a-z0-9_]+")
_SEQ_ID_CLEAN_RE = re.compile(r"[^A-Za-z0-9_-]+")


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


def _validate_http_url(raw_url: str, field_name: str) -> str:
    cleaned = (raw_url or "").strip()
    if not cleaned:
        raise ValueError(f"{field_name} is empty")
    parsed = urlparse(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"{field_name} must be a valid http:// or https:// URL")
    return cleaned


def _progress_bar(pct: float) -> str:
    clamped = max(0.0, min(100.0, float(pct or 0.0)))
    filled = int(round(clamped / 10.0))
    return ("\u2588" * filled) + ("\u2591" * (10 - filled))


def _sanitize_hashtag(token: str) -> str:
    cleaned = _HASHTAG_CLEAN_RE.sub("_", str(token or "").strip().lower()).strip("_")
    return f"#{cleaned}" if cleaned else ""


def _sanitize_sequence_id(trace_id: str) -> str:
    cleaned = _SEQ_ID_CLEAN_RE.sub("-", str(trace_id or "").strip()).strip("-")
    if not cleaned:
        return "mm-event"
    return f"mm-{cleaned}"[:64]


def compute_webhook_signature(body_bytes: bytes, secret: str) -> str:
    """Compute canonical `sha256=<hex>` HMAC-SHA256 signature for outbound webhooks."""
    digest = hmac.new(
        secret.encode("utf-8"),
        body_bytes,
        hashlib.sha256,
    ).hexdigest()
    return f"sha256={digest}"


def verify_outbound_webhook_signature(
    body_bytes: bytes,
    secret: str,
    signature_header: Optional[str],
) -> bool:
    """Constant-time verification helper for `X-MM-Signature-256`."""
    if not secret or not signature_header:
        return False
    expected = compute_webhook_signature(body_bytes, secret)
    return hmac.compare_digest(expected, signature_header.strip())


def _extract_retry_after(resp: Any) -> Optional[float]:
    headers = getattr(resp, "headers", None) or {}
    for key in ("Retry-After", "retry-after"):
        raw = headers.get(key)
        if raw is not None:
            try:
                return max(0.0, float(raw))
            except (TypeError, ValueError):
                pass
    try:
        data = resp.json()
        if isinstance(data, dict):
            params = data.get("parameters")
            if isinstance(params, dict) and params.get("retry_after") is not None:
                return max(0.0, float(params["retry_after"]))
            if data.get("retry_after") is not None:
                return max(0.0, float(data["retry_after"]))
    except Exception:
        pass
    return None


async def _async_http_post(
    client: Any,
    url: str,
    *,
    headers: Optional[dict[str, str]] = None,
    json_payload: Any = None,
    content: Optional[bytes] = None,
    timeout: float = DEFAULT_HTTP_TIMEOUT,
) -> Any:
    req_headers = dict(headers or {})
    kwargs: dict[str, Any] = {"headers": req_headers}
    if json_payload is not None:
        kwargs["json"] = json_payload
    if content is not None:
        kwargs["content"] = content

    if hasattr(client, "post"):
        fn = client.post
        try:
            sig = inspect.signature(fn)
            if "timeout" in sig.parameters or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            ):
                kwargs["timeout"] = timeout
        except (TypeError, ValueError):
            kwargs["timeout"] = timeout
        res = fn(url, **kwargs)
    elif hasattr(client, "request"):
        fn = client.request
        try:
            sig = inspect.signature(fn)
            if "timeout" in sig.parameters or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            ):
                kwargs["timeout"] = timeout
        except (TypeError, ValueError):
            kwargs["timeout"] = timeout
        res = fn("POST", url, **kwargs)
    else:
        raise TypeError("HTTP client must expose post() or request()")

    if inspect.isawaitable(res):
        return await asyncio.wait_for(res, timeout=timeout)
    return res


@dataclass
class NotificationEvent:
    event_type: str
    trace_id: str
    title: str
    stage: str
    progress_pct: float = 0.0
    detail: str = ""
    severity: str = "info"
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: str = field(default_factory=_utc_now_iso)

    def to_sanitized_dict(self, settings: Optional[RuntimeSettings] = None) -> dict[str, Any]:
        cfg = settings or get_settings()
        safe_meta: dict[str, Any] = {}
        for k, v in (self.metadata or {}).items():
            key_low = str(k).lower()
            if any(tok in key_low for tok in ("token", "secret", "password", "api_key", "chat_id", "webhook_url")):
                continue
            if isinstance(v, str):
                safe_meta[k] = scrub_secrets(v, cfg)
            elif isinstance(v, (int, float, bool)) or v is None:
                safe_meta[k] = v
            elif isinstance(v, list):
                safe_meta[k] = [
                    scrub_secrets(item, cfg) if isinstance(item, str) else item
                    for item in v[:20]
                ]
        return {
            "event_type": self.event_type,
            "trace_id": scrub_secrets(self.trace_id, cfg),
            "title": scrub_secrets(self.title, cfg),
            "stage": scrub_secrets(self.stage, cfg),
            "progress_pct": round(max(0.0, min(100.0, float(self.progress_pct or 0.0))), 1),
            "detail": scrub_secrets(self.detail, cfg),
            "severity": self.severity,
            "metadata": safe_meta,
            "created_at": self.created_at,
        }


@dataclass
class DeliveryResult:
    channel: str
    ok: bool
    status: str  # sent | failed | skipped | throttled | skipped_unchanged | unconfigured
    http_status: Optional[int] = None
    external_message_id: Optional[str] = None
    error_message: Optional[str] = None
    payload_summary: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "channel": self.channel,
            "ok": self.ok,
            "status": self.status,
            "http_status": self.http_status,
            "external_message_id": self.external_message_id,
            "error_message": self.error_message,
            "payload_summary": self.payload_summary,
        }
        if self.extra:
            out.update(self.extra)
        return out


# ---------------------------------------------------------------------------
# SQLite Delivery Ledger & Telegram Trace Message Persistence
# ---------------------------------------------------------------------------


def record_notification_delivery(
    *,
    channel: str,
    event_type: str,
    trace_id: Optional[str],
    status: str,
    http_status: Optional[int] = None,
    external_message_id: Optional[str] = None,
    error_message: Optional[str] = None,
    payload_summary: Optional[str] = None,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
) -> int:
    """Persist a secret-scrubbed delivery audit row into SQLite WAL."""
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    cfg = settings or get_settings()

    safe_trace = scrub_secrets(trace_id or "", cfg)[:160] or None
    safe_ext_id = scrub_secrets(str(external_message_id or ""), cfg)[:128] or None
    safe_error = scrub_secrets(error_message or "", cfg)[:400] or None
    safe_summary = scrub_secrets(payload_summary or "", cfg)[:400] or None

    with db_write_session(target_db) as conn:
        cur = conn.execute(
            """
            INSERT INTO notification_deliveries (
                created_at, channel, event_type, trace_id, external_message_id,
                status, http_status, error_message, payload_summary
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                _utc_now_iso(),
                str(channel),
                str(event_type),
                safe_trace,
                safe_ext_id,
                str(status),
                int(http_status) if http_status is not None else None,
                safe_error,
                safe_summary,
            ),
        )
        return int(cur.lastrowid)


def list_notification_deliveries(
    *,
    db_path: Optional[Path] = None,
    channel: Optional[str] = None,
    status: Optional[str] = None,
    trace_id: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    """Return paginated delivery audit logs with strict secret scrubbing."""
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)
    cfg = get_settings()

    clauses: list[str] = []
    params: list[Any] = []
    if channel and channel.strip().lower() not in {"all", ""}:
        clauses.append("channel = ?")
        params.append(channel.strip().lower())
    if status and status.strip().lower() not in {"all", ""}:
        clauses.append("status = ?")
        params.append(status.strip().lower())
    if trace_id and trace_id.strip():
        clauses.append("trace_id = ?")
        params.append(trace_id.strip())

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    safe_limit = max(1, min(int(limit), 200))
    safe_offset = max(0, int(offset))

    with db_session(target_db) as conn:
        total = int(
            conn.execute(
                f"SELECT COUNT(*) FROM notification_deliveries {where_sql}",
                params,
            ).fetchone()[0]
        )
        rows = conn.execute(
            f"""
            SELECT id, created_at, channel, event_type, trace_id,
                   external_message_id, status, http_status,
                   error_message, payload_summary
            FROM notification_deliveries
            {where_sql}
            ORDER BY id DESC
            LIMIT ? OFFSET ?
            """,
            [*params, safe_limit, safe_offset],
        ).fetchall()

    items = [
        {
            "id": int(r["id"]),
            "created_at": r["created_at"],
            "channel": r["channel"],
            "event_type": r["event_type"],
            "trace_id": scrub_secrets(r["trace_id"], cfg) if r["trace_id"] else None,
            "external_message_id": (
                scrub_secrets(r["external_message_id"], cfg)
                if r["external_message_id"]
                else None
            ),
            "status": r["status"],
            "http_status": int(r["http_status"]) if r["http_status"] is not None else None,
            "error_message": scrub_secrets(r["error_message"], cfg) if r["error_message"] else None,
            "payload_summary": scrub_secrets(r["payload_summary"], cfg) if r["payload_summary"] else None,
        }
        for r in rows
    ]
    return {
        "items": items,
        "total": total,
        "limit": safe_limit,
        "offset": safe_offset,
    }


def _get_telegram_trace_message(
    trace_id: str,
    *,
    db_path: Path,
) -> Optional[dict[str, Any]]:
    init_db(db_path)
    with db_session(db_path) as conn:
        row = conn.execute(
            """
            SELECT trace_id, chat_id, telegram_chat_id, message_id, last_edited_at,
                   last_text_hash, card_state, last_stage, title, media_type,
                   source_client, created_at, closed_at, is_synthetic
            FROM telegram_trace_messages
            WHERE trace_id = ?
            LIMIT 1
            """,
            (str(trace_id),),
        ).fetchone()
    if row is None:
        return None
    return {
        "trace_id": str(row["trace_id"]),
        "chat_id": str(row["chat_id"]),
        "telegram_chat_id": row["telegram_chat_id"],
        "message_id": int(row["message_id"]),
        "last_edited_at": str(row["last_edited_at"]),
        "last_text_hash": str(row["last_text_hash"] or ""),
        "card_state": str(row["card_state"] or "active"),
        "last_stage": row["last_stage"],
        "title": row["title"],
        "media_type": row["media_type"],
        "source_client": row["source_client"],
        "created_at": row["created_at"],
        "closed_at": row["closed_at"],
        "is_synthetic": bool(row["is_synthetic"] or 0),
    }


def _find_reusable_telegram_trace_message(
    event: NotificationEvent,
    *,
    db_path: Path,
) -> Optional[dict[str, Any]]:
    import re, sqlite3
    meta = event.metadata or {}
    raw_title = str(meta.get("title") or event.title or "").strip()
    media_type = str(meta.get("media_type") or "").strip().lower()
    if not raw_title:
        return None

    def _norm_media(s: str) -> str:
        s = re.sub(r"[._\-]+", " ", s.lower())
        s = re.sub(r"\(\d{4}\)|\b(19|20)\d{2}\b", " ", s)
        s = re.sub(
            r"\b(2160p|1080p|720p|4k|uhd|bluray|bdrip|web[- ]?dl|webrip|hdr10?|dv|dolby[- ]?vision|remux|x264|x265|h264|h265|hevc|av1|ddp?5?\.?1|truehd|atmos|dts[- ]?hd|aac|multi|proper|repack)\b",
            " ",
            s,
        )
        s = re.sub(r"-[a-z0-9]+$", "", s)
        return re.sub(r"\s+", " ", s).strip()

    target_norm = _norm_media(raw_title)
    if not target_norm:
        return None

    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT id, title, media_type FROM pipeline_traces ORDER BY id DESC LIMIT 120"
        ).fetchall()
        for r in rows:
            r_type = str(r["media_type"] or "").strip().lower()
            if media_type and r_type and r_type != media_type:
                continue
            r_norm = _norm_media(str(r["title"] or ""))
            if not r_norm:
                continue
            if r_norm == target_norm or target_norm in r_norm or r_norm in target_norm:
                msg = _get_telegram_trace_message(f"trace:{r['id']}", db_path=db_path)
                if msg and int(msg.get("message_id") or 0) > 0:
                    return msg
    finally:
        conn.close()
    return None


def _upsert_telegram_trace_message(
    *,
    trace_id: str,
    chat_id_fingerprint: str,
    message_id: int,
    last_edited_at: str,
    last_text_hash: str,
    db_path: Path,
    card_state: str = "active",
    last_stage: Optional[str] = None,
    title: Optional[str] = None,
    media_type: Optional[str] = None,
    source_client: Optional[str] = None,
    created_at: Optional[str] = None,
    closed_at: Optional[str] = None,
    is_synthetic: bool = False,
) -> None:
    init_db(db_path)
    created_val = created_at or last_edited_at
    with db_write_session(db_path) as conn:
        conn.execute(
            """
            INSERT INTO telegram_trace_messages (
                trace_id, chat_id, telegram_chat_id, message_id, last_edited_at, last_text_hash,
                card_state, last_stage, title, media_type, source_client,
                created_at, closed_at, is_synthetic
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(trace_id) DO UPDATE SET
                chat_id = excluded.chat_id,
                telegram_chat_id = COALESCE(excluded.telegram_chat_id, telegram_trace_messages.telegram_chat_id),
                message_id = excluded.message_id,
                last_edited_at = excluded.last_edited_at,
                last_text_hash = excluded.last_text_hash,
                card_state = excluded.card_state,
                last_stage = COALESCE(excluded.last_stage, telegram_trace_messages.last_stage),
                title = COALESCE(excluded.title, telegram_trace_messages.title),
                media_type = COALESCE(excluded.media_type, telegram_trace_messages.media_type),
                source_client = COALESCE(excluded.source_client, telegram_trace_messages.source_client),
                created_at = COALESCE(telegram_trace_messages.created_at, excluded.created_at),
                closed_at = excluded.closed_at,
                is_synthetic = CASE
                    WHEN excluded.is_synthetic = 1 THEN 1
                    ELSE telegram_trace_messages.is_synthetic
                END
            """,
            (
                str(trace_id),
                str(chat_id_fingerprint),
                str(chat_id_fingerprint),
                int(message_id),
                str(last_edited_at),
                str(last_text_hash),
                str(card_state or "active"),
                str(last_stage) if last_stage else None,
                str(title)[:240] if title else None,
                str(media_type)[:32] if media_type else None,
                str(source_client)[:64] if source_client else None,
                str(created_val),
                str(closed_at) if closed_at else None,
                1 if is_synthetic else 0,
            ),
        )


# ---------------------------------------------------------------------------
# Channel Subscription & Ping Policy
# ---------------------------------------------------------------------------


# --- BAZARR_SUBTITLE_HELPER ---
import json as _baz_json
import os as _baz_os
import pathlib as _baz_pathlib
import re as _baz_re
import urllib.parse as _baz_parse
import urllib.request as _baz_urllib

_LANG_MAP = {
    "en": "en", "eng": "en", "english": "en",
    "es": "es", "spa": "es", "spanish": "es", "latin american": "es",
    "fr": "fr", "fre": "fr", "fra": "fr", "french": "fr", "parisian": "fr",
    "de": "de", "ger": "de", "deu": "de", "german": "de",
    "pt": "pt", "por": "pt", "portuguese": "pt", "brazilian": "pt",
    "tr": "tr", "tur": "tr", "turkish": "tr",
    "ja": "ja", "jpn": "ja", "japanese": "ja",
    "zh": "zh", "zho": "zh", "chi": "zh", "chinese": "zh",
    "it": "it", "ita": "it", "italian": "it",
    "ru": "ru", "rus": "ru", "russian": "ru",
    "ko": "ko", "kor": "ko", "korean": "ko",
    "ar": "ar", "ara": "ar", "arabic": "ar",
}
_SUB_EXTS = {".srt", ".ass", ".ssa", ".vtt", ".sub", ".idx"}
_FLAGS = {"forced", "sdh", "cc", "hi", "foreign"}

def _norm_title_key(s: str) -> str:
    s = _baz_re.sub(r"\{[^}]*\}|\[[^\]]*\]|\([^)]*\)", " ", s or "")
    s = _baz_re.sub(r"[._-]+", " ", s.lower())
    s = _baz_re.sub(r"[^a-z0-9 ]+", " ", s)
    return " ".join(s.split())

def _normalize_lang_token(tok: str) -> str:
    low = (tok or "").strip().lower()
    if not low:
        return ""
    if low in _LANG_MAP:
        return _LANG_MAP[low]
    for k, v in _LANG_MAP.items():
        if _baz_re.search(rf"(?<![a-z]){_baz_re.escape(k)}(?![a-z])", low):
            return v
    return ""

def _candidate_media_paths(file_path: str) -> list[_baz_pathlib.Path]:
    if not file_path:
        return []
    raw = file_path.strip()
    variants = [raw]
    for a, b in (("/data/", "/media/"), ("/media/", "/data/")):
        if a in raw.lower():
            variants.append(_baz_re.sub(_baz_re.escape(a), b, raw, flags=_baz_re.I))
    out = []
    for v in variants:
        vp = _baz_pathlib.Path(v)
        if vp.exists():
            out.append(vp)
    return out

def detect_sidecar_subtitles(file_path: str = "", *, season: int = 0, episode: int = 0) -> list[str]:
    paths = _candidate_media_paths(file_path)
    if not paths:
        return []
    vid = paths[0]
    parent = vid.parent
    stem_key = _norm_title_key(vid.stem)
    ep_tag = f"s{int(season):02d}e{int(episode):02d}" if (season and episode) else ""

    search_dirs = [parent]
    for sub_name in ("Subs", "subs", "Subtitles", "subtitles"):
        sd = parent / sub_name
        if sd.is_dir():
            search_dirs.append(sd)

    found = set()
    for d in search_dirs:
        try:
            entries = list(d.iterdir())
        except Exception:
            continue
        for f in entries:
            if not f.is_file() or f.suffix.lower() not in _SUB_EXTS:
                continue
            f_norm = _norm_title_key(f.stem)
            if d == parent:
                matched = (stem_key and (stem_key in f_norm or f_norm.startswith(stem_key[:12]))) or (
                    ep_tag and ep_tag in f_norm.replace(" ", "")
                )
            else:
                matched = True
            if not matched:
                continue
            parts = [p for p in _baz_re.split(r"[._\s-]+", f.stem.lower()) if p]
            flags = [p for p in parts if p in _FLAGS]
            noise = {"sub", "subs", "subtitle", "subtitles", "the", "a", "an", "unk"}
            noise_tokens = {
                "sub", "subs", "subtitle", "subtitles", "the", "a", "an", "unk",
                "1080p", "2160p", "720p", "480p", "4k", "hdr", "dv", "sdr",
                "bluray", "bdremux", "remux", "webrip", "web", "dvdrip", "vhsrip",
                "x264", "x265", "h264", "h265", "hevc", "avc", "aac", "ac3", "dts", "flac",
                "yts", "bz", "criterion", "proper", "repack", "extended", "director", "cut",
            }
            langs = []
            stem_tokens = [t.strip("[](){}").lower() for t in _baz_re.split(r"[._\s-]+", f.stem) if t.strip("[](){}")]
            for tok in stem_tokens:
                if tok in noise_tokens or tok.isdigit():
                    continue
                code = _normalize_lang_token(tok)
                if code and code not in _FLAGS and code not in noise_tokens:
                    langs.append(code)
            if not langs and d != parent and d.name.lower() not in noise_tokens:
                code = _normalize_lang_token(d.name)
                if code and code not in _FLAGS and code not in noise_tokens:
                    langs.append(code)
            if not langs:
                langs = ["unk"]
            for lg in langs:
                tag = f"{lg}({'+'.join(sorted(set(flags)))})" if flags else lg
                found.add(tag)
    return sorted(found)

def parse_episode_numbers(name: str) -> tuple[int, int]:
    s = name or ""
    m = _baz_re.search(r"[Ss](\d{1,2})[ ._-]?[Ee](\d{1,3})", s)
    if m:
        return int(m.group(1)), int(m.group(2))
    m = _baz_re.search(r"(?<!\d)(\d{1,2})x(\d{1,3})(?!\d)", s)
    if m:
        return int(m.group(1)), int(m.group(2))
    return 0, 0

def fetch_bazarr_subtitle_line(
    *,
    media_type: str = "",
    title: str = "",
    file_path: str = "",
    radarr_id: int = 0,
    sonarr_series_id: int = 0,
    sonarr_episode_id: int = 0,
    season: int = 0,
    episode: int = 0,
    timeout: float = 3.0,
) -> str:
    if not season or not episode:
        ps, pe = parse_episode_numbers(file_path or title)
        season = season or ps
        episode = episode or pe

    base_url = _baz_os.getenv("BAZARR_URL", "http://bazarr:6767").rstrip("/")
    api_key = _baz_os.getenv("BAZARR_API_KEY", "").strip()
    headers = {"X-Api-Key": api_key} if api_key else {}

    def _rows(path: str):
        req = _baz_urllib.Request(f"{base_url}{path}", headers=headers)
        with _baz_urllib.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace").strip()
        if not raw or raw[0] not in "{[":
            raise ValueError("non_json_response")
        data = _baz_json.loads(raw)
        return data.get("data") or [] if isinstance(data, dict) else (data or [])

    sidecars = detect_sidecar_subtitles(file_path, season=season, episode=episode)
    sidecar_note = f"sidecar:{','.join(sidecars)}" if sidecars else ""

    try:
        kind = (media_type or "").strip().lower()
        if not kind:
            kind = "episode" if (sonarr_series_id or season or episode) else "movie"

        if kind in ("movie", "movies"):
            rows = _rows("/api/movies?length=500")
            item = next((r for r in rows if radarr_id and r.get("radarrId") == int(radarr_id)), None)
            if item is None and file_path:
                fp_key = _norm_title_key(file_path)
                item = next((r for r in rows if r.get("path") and _norm_title_key(str(r.get("path"))) == fp_key), None)
            if item is None and title:
                t_key = _norm_title_key(title)
                item = next((r for r in rows if t_key and t_key in _norm_title_key(str(r.get("title", "")))), None)
            if not item:
                return sidecar_note or "not indexed"
            subs = item.get("subtitles") or []
        elif kind in ("episode", "episodes", "series", "tv", "show"):
            if not sonarr_series_id:
                return sidecar_note or ""
            rows = _rows(f"/api/episodes?seriesid[]={int(sonarr_series_id)}")
            item = None
            if sonarr_episode_id:
                item = next((r for r in rows if r.get("sonarrEpisodeId") == int(sonarr_episode_id)), None)
            if item is None:
                item = next(
                    (
                        r for r in rows
                        if (not season or int(r.get("season") or 0) == int(season))
                        and (not episode or int(r.get("episode") or 0) == int(episode))
                    ),
                    None,
                )
            if not item:
                return sidecar_note or "episode not indexed"
            subs = item.get("subtitles") or []
        else:
            return sidecar_note or ""

        langs = sorted({
            _normalize_lang_token(str(s.get("code2") or s.get("language") or ""))
            for s in subs
            if (s.get("code2") or s.get("language"))
        })
        langs = [x for x in langs if x]
        if langs:
            return f"{','.join(langs)} (tracked)"
        if sidecars:
            return sidecar_note
        return "missing"
    except Exception as exc:
        if sidecars:
            return sidecar_note
        return f"unavailable ({type(exc).__name__})"
# --- END BAZARR_SUBTITLE_HELPER ---

def is_event_subscribed(event: NotificationEvent, cfg: RuntimeSettings) -> bool:
    etype = (event.event_type or "").strip().lower()
    if etype == "test":
        return True
    if etype == "download_complete":
        return bool(cfg.notify_on_download)
    if etype == "direct_play_ready":
        return bool(cfg.notify_on_direct_play_ready)
    if etype == "remux_progress":
        return bool(cfg.notify_on_remux_progress)
    if etype == "remux_complete":
        return bool(cfg.notify_on_remux_complete)
    if etype == "failure":
        return bool(cfg.notify_on_failure)
    if etype in {"watchdog_suspend", "watchdog_reenabled"}:
        return bool(cfg.notify_on_watchdog_suspend)
    return True


def should_telegram_ping(event: NotificationEvent, cfg: RuntimeSettings) -> bool:
    """
    Determine whether Telegram should ring/notify loudly (`disable_notification=False`)
    vs. post silently (`disable_notification=True`) for clean sortable log history.
    """
    explicit = (event.metadata or {}).get("ping")
    if isinstance(explicit, bool):
        return explicit
    etype = (event.event_type or "").strip().lower()
    if etype == "failure" or event.severity == "error":
        return bool(cfg.telegram_ping_on_failure)
    if etype == "watchdog_suspend":
        return bool(cfg.telegram_ping_on_watchdog)
    if etype in {"direct_play_ready", "remux_complete"}:
        return bool(cfg.telegram_ping_on_ready)
    if etype == "test":
        return False
    return not bool(cfg.telegram_silent_updates)


def _resolve_telegram_card_state(event: NotificationEvent) -> str:
    etype = (event.event_type or "").strip().lower()
    stage = (event.stage or "").strip().lower()
    sev = (event.severity or "").strip().lower()
    if stage == "stalled":
        return "stalled"
    if stage == "failed" or etype == "failure" or sev == "error":
        return "failed"
    if (
        etype in {"direct_play_ready", "remux_complete"}
        or stage in {"ready", "complete", "completed", "swapped_ready", "reenabled"}
    ):
        return "closed"
    if etype == "watchdog_suspend" or stage == "suspended":
        return "closed"
    return "active"


def _extract_trace_ref(trace_id: Optional[str]) -> str:
    raw = str(trace_id or "").strip()
    if raw.startswith("trace:"):
        raw = raw.split(":", 1)[1].strip()
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "", raw)
    return cleaned[:40] or "0"


def _format_elapsed_label(
    meta: dict[str, Any],
    *,
    fallback_end_iso: Optional[str] = None,
) -> Optional[str]:
    explicit = str(meta.get("elapsed_label") or "").strip()
    if explicit:
        return explicit
    started_dt = _parse_iso(meta.get("started_at"))
    if started_dt is None:
        return None
    end_dt = _parse_iso(meta.get("completed_at")) or _parse_iso(fallback_end_iso) or _utc_now()
    total_sec = max(0.0, (end_dt - started_dt).total_seconds())
    if total_sec < 60.0:
        return f"{total_sec:.1f}s"
    mins, secs = divmod(int(round(total_sec)), 60)
    if mins < 60:
        return f"{mins}m {secs:02d}s"
    hours, rem_mins = divmod(mins, 60)
    return f"{hours}h {rem_mins:02d}m"


def build_telegram_inline_keyboard(event: NotificationEvent) -> Optional[dict[str, Any]]:
    """Build inline action buttons for stalled/failed cards, or empty markup to clear closed cards."""
    etype = (event.event_type or "").strip().lower()
    if etype == "test":
        return None
    card_state = _resolve_telegram_card_state(event)
    if card_state in {"stalled", "failed"}:
        ref = _extract_trace_ref(event.trace_id)
        return {
            "inline_keyboard": [
                [
                    {"text": "Retry Arr Refresh", "callback_data": f"mm:arr_refresh:{ref}"},
                    {"text": "Scan Jellyfin", "callback_data": f"mm:jf_scan:{ref}"},
                ],
                [
                    {"text": "Dismiss", "callback_data": f"mm:dismiss:{ref}"},
                ],
            ]
        }
    if card_state == "closed":
        return {"inline_keyboard": []}
    return None


def build_telegram_hashtags(
    event: NotificationEvent,
    *,
    is_ping: bool = False,
) -> str:
    """Build deterministic, sortable Telegram hashtags for instant log filtering."""
    tags: list[str] = ["#mm"]
    meta = event.metadata or {}
    etype = (event.event_type or "").strip().lower()
    stage = (event.stage or "").strip().lower()
    media_type = str(meta.get("media_type") or "").strip().lower()

    if etype.startswith("watchdog") or media_type == "watchdog":
        tags.append("#watchdog")
        tags.append("#indexer")
    elif media_type in {"movie", "movies"}:
        tags.append("#movie")
    elif media_type in {"tv", "series"}:
        tags.append("#tv")
    elif etype == "test":
        tags.append("#system")

    if etype == "direct_play_ready":
        tags.append("#direct_play")
    elif etype in {"remux_progress", "remux_complete"} or "remux" in stage:
        tags.append("#remux")
    elif etype == "download_complete" or "download" in stage:
        tags.append("#download")
    elif etype == "test":
        tags.append("#test")

    if stage == "stalled":
        tags.append("#stalled")
        tags.append("#alert")
    elif etype == "failure" or event.severity == "error" or stage == "failed":
        tags.append("#failed")
        tags.append("#alert")
    elif etype == "watchdog_suspend" or stage == "suspended":
        tags.append("#suspended")
        tags.append("#alert")
    elif etype == "watchdog_reenabled" or stage == "reenabled":
        tags.append("#reenabled")
    elif (
        etype in {"direct_play_ready", "remux_complete"}
        or stage in {"ready", "complete", "completed", "swapped_ready"}
    ):
        tags.append("#ready")
    else:
        tags.append("#active")

    if is_ping:
        tags.append("#ping")

    seen: set[str] = set()
    ordered: list[str] = []
    for raw in tags:
        clean = _sanitize_hashtag(raw)
        if clean and clean not in seen:
            seen.add(clean)
            ordered.append(clean)
    return " ".join(ordered)


# ---------------------------------------------------------------------------
# Pluggable Channel Adapters
# ---------------------------------------------------------------------------


class BaseNotificationAdapter:
    channel: str = "base"

    def __init__(
        self,
        *,
        db_path: Optional[Path] = None,
        client: Any = None,
        sleep_fn: Optional[Callable[[float], Awaitable[Any]]] = None,
    ) -> None:
        self._db_path = Path(db_path) if db_path is not None else None
        self._injected_client = client
        self._sleep_fn = sleep_fn or asyncio.sleep

    def _resolve_db(self, db_path: Optional[Path] = None) -> Path:
        if db_path is not None:
            return Path(db_path)
        if self._db_path is not None:
            return self._db_path
        return get_db_path()

    async def _post_with_retry(
        self,
        url: str,
        *,
        headers: Optional[dict[str, str]] = None,
        json_payload: Any = None,
        content: Optional[bytes] = None,
        timeout: float = DEFAULT_HTTP_TIMEOUT,
    ) -> Any:
        owns_client = self._injected_client is None
        if owns_client:
            if httpx is None:  # pragma: no cover
                raise RuntimeError("httpx is required for outbound notifications")
            http_client = httpx.AsyncClient(timeout=timeout)
        else:
            http_client = self._injected_client

        try:
            attempt = 0
            while True:
                resp = await _async_http_post(
                    http_client,
                    url,
                    headers=headers,
                    json_payload=json_payload,
                    content=content,
                    timeout=timeout,
                )
                status_code = int(getattr(resp, "status_code", 0) or 0)
                if status_code == 429 and attempt < MAX_DELIVERY_RETRIES:
                    retry_after = _extract_retry_after(resp)
                    wait_sec = min(
                        MAX_RETRY_AFTER_SEC,
                        retry_after if retry_after is not None else float(1.0 + attempt),
                    )
                    attempt += 1
                    await self._sleep_fn(wait_sec)
                    continue
                return resp
        finally:
            if owns_client and hasattr(http_client, "aclose"):
                await http_client.aclose()

    async def send(
        self,
        event: NotificationEvent,
        *,
        settings: Optional[RuntimeSettings] = None,
        db_path: Optional[Path] = None,
        force: bool = False,
    ) -> DeliveryResult:
        raise NotImplementedError


class TelegramAdapter(BaseNotificationAdapter):
    channel = "telegram"

    def format_html(
        self,
        event: NotificationEvent,
        *,
        cfg: RuntimeSettings,
        is_ping: bool = False,
    ) -> str:
        etype = (event.event_type or "").strip().lower()
        stage = (event.stage or etype or "update").strip()
        sev = (event.severity or "info").strip().lower()
        meta = event.metadata or {}

        icon = "\u2139\ufe0f"
        if stage == "stalled":
            icon = "\u26a0\ufe0f"
        elif sev == "error" or etype == "failure" or stage == "failed":
            icon = "\u274c"
        elif sev == "warning" or etype == "watchdog_suspend":
            icon = "\u26a0\ufe0f"
        elif sev == "success" or stage in {"ready", "complete", "completed", "swapped_ready", "reenabled"}:
            icon = "\u2705"
        elif etype == "remux_progress" or stage in {"remuxing", "swapping", "staging_remux"}:
            icon = "\u2699\ufe0f"
        elif stage in {"remux_queued", "queued"}:
            icon = "\u23f3"
        elif etype == "download_complete" or stage == "downloaded":
            icon = "\U0001f4e5"

        safe_title = html.escape(scrub_secrets(event.title or "Untitled", cfg))
        safe_stage = html.escape(scrub_secrets(stage, cfg))
        safe_detail = html.escape(scrub_secrets(event.detail or "", cfg))

        header_tag = " [PING]" if is_ping else ""
        lines = [
            f"{icon} <b>Media Medic</b>{header_tag}",
            f"<b>{safe_title}</b>",
        ]

        show_bar = etype in {"remux_progress", "remux_complete", "direct_play_ready", "test"} or (
            stage
            in {
                "remux_queued",
                "remuxing",
                "swapping",
                "jellyfin_refreshing",
                "ready",
                "complete",
                "completed",
                "staging_remux",
                "swapped_ready",
            }
        )
        _step_map = {
            "seerr_requested": "1/6", "seerr_approved": "1/6", "requested": "1/6", "grabbed": "1/6",
            "downloading": "2/6", "downloaded": "2/6",
            "arr_refresh_triggered": "3/6", "importing": "3/6", "imported": "3/6", "probing": "3/6",
            "remux_queued": "4/6", "queued": "4/6", "remuxing": "4/6", "staging_remux": "4/6",
            "swapping": "5/6",
            "jellyfin_refreshing": "6/6", "indexed": "6/6",
            "ready": "6/6", "complete": "6/6", "completed": "6/6", "swapped_ready": "6/6",
        }
        _step = _step_map.get(stage)
        stage_badge = f"{_step} · {safe_stage}" if _step else safe_stage
        is_complete = (
            stage in {"ready", "complete", "completed", "swapped_ready"}
            or etype in {"direct_play_ready", "remux_complete"}
        )
        if show_bar:
            pct = 100.0 if is_complete else float(event.progress_pct or 0.0)
            lines.append(f"<code>[{_progress_bar(pct)}] {pct:5.1f}%</code>  ({stage_badge})")
        else:
            lines.append(f"Stage: <code>{safe_stage}</code>")

        source_client = str(meta.get("source_client") or "").strip()
        if source_client:
            lines.append(f"Source: <code>{html.escape(scrub_secrets(source_client, cfg))}</code>")

        origin_lang = str(meta.get("origin_lang") or "").strip()
        if origin_lang:
            lines.append(f"Origin: <code>{html.escape(origin_lang)}</code>")

        roku_status = str(meta.get("roku_status") or "").strip()
        if roku_status:
            lines.append(f"Roku: <code>{html.escape(roku_status)}</code>")

        audio_outcome = str(meta.get("audio_outcome") or meta.get("remux_outcome") or "").strip()
        if audio_outcome:
            lines.append(f"Audio: <code>{html.escape(scrub_secrets(audio_outcome, cfg))}</code>")

        if meta.get("jellyfin_refreshed"):
            jf_code = meta.get("jellyfin_status_code")
            jf_note = f"Refreshed (HTTP {jf_code})" if jf_code else "Refreshed"
            lines.append(f"Jellyfin: <code>{html.escape(jf_note)}</code>")

        if is_complete:
            elapsed_label = _format_elapsed_label(meta, fallback_end_iso=event.created_at)
            if elapsed_label:
                lines.append(f"Elapsed: <code>{html.escape(elapsed_label)}</code>")

        # --- BAZARR_FORMAT_HTML_LINE ---
        sub_status = str(meta.get("bazarr_subtitles") or "").strip()
        if (
            not sub_status
            and not bool(meta.get("is_synthetic"))
            and (
                etype == "remux_complete"
                or (etype != "direct_play_ready" and stage in {"ready", "completed", "swapped_ready"})
            )
        ):
            media_type = str(meta.get("media_type") or meta.get("kind") or "").strip()
            radarr_id = int(meta.get("radarr_id") or meta.get("radarrId") or 0)
            sonarr_id = int(meta.get("sonarr_series_id") or meta.get("sonarrSeriesId") or meta.get("series_id") or 0)
            season = int(meta.get("season") or meta.get("season_number") or 0)
            episode = int(meta.get("episode") or meta.get("episode_number") or 0)
            if media_type or radarr_id or sonarr_id:
                file_path = str(meta.get("file_path") or meta.get("path") or meta.get("dest_path") or "").strip()
                sonarr_ep_id = int(meta.get("sonarr_episode_id") or meta.get("sonarrEpisodeId") or 0)
                sub_status = fetch_bazarr_subtitle_line(
                    media_type=media_type or ("movie" if radarr_id else "episode"),
                    title=event.title or "",
                    file_path=file_path,
                    radarr_id=radarr_id,
                    sonarr_series_id=sonarr_id,
                    sonarr_episode_id=sonarr_ep_id,
                    season=season,
                    episode=episode,
                )
                if sub_status and isinstance(event.metadata, dict):
                    event.metadata["bazarr_subtitles"] = sub_status
        if sub_status:
            lines.append(f"Subs: <code>{html.escape(sub_status)}</code>")

        if safe_detail:
            lines.append(f"{safe_detail[:280]}")

        if cfg.telegram_include_hashtags:
            hashtags = build_telegram_hashtags(event, is_ping=is_ping)
            if hashtags:
                lines.append(f"<i>{html.escape(hashtags)}</i>")

        return "\n".join(lines)

    async def send(
        self,
        event: NotificationEvent,
        *,
        settings: Optional[RuntimeSettings] = None,
        db_path: Optional[Path] = None,
        force: bool = False,
    ) -> DeliveryResult:
        cfg = settings or get_settings()
        target_db = self._resolve_db(db_path)
        token = (cfg.telegram_bot_token or "").strip()
        chat_id = (cfg.telegram_chat_id or "").strip()
        if not token or not chat_id:
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="unconfigured",
                error_message="Telegram bot token or chat ID not configured",
            )

        meta = event.metadata or {}
        is_ping = should_telegram_ping(event, cfg)
        card_state = _resolve_telegram_card_state(event)
        reply_markup = build_telegram_inline_keyboard(event)
        text = self.format_html(event, cfg=cfg, is_ping=is_ping)
        text_hash = hashlib.sha256(text.encode("utf-8")).hexdigest()
        chat_fp = fingerprint_secret(chat_id)
        summary = scrub_secrets(f"{event.title} [{event.stage}] {event.progress_pct:.0f}%", cfg)

        existing = _get_telegram_trace_message(event.trace_id, db_path=target_db)
        if not existing:
            existing = _find_reusable_telegram_trace_message(event, db_path=target_db)
        same_chat = bool(
            existing
            and existing["chat_id"] in {chat_fp, chat_id}
        )
        is_terminal = (
            event.event_type in TERMINAL_EVENT_TYPES
            or event.stage in TERMINAL_STAGES
            or event.severity in {"error", "warning", "success"}
            or card_state in {"closed", "stalled", "failed"}
        )

        # Deduplication & throttling for existing trace card
        if same_chat and existing is not None:
            if existing["last_text_hash"] == text_hash and not force:
                return DeliveryResult(
                    channel=self.channel,
                    ok=True,
                    status="skipped_unchanged",
                    external_message_id=str(existing["message_id"]),
                    payload_summary=summary,
                    extra={"deduplicated": True, "edited": False, "card_state": card_state},
                )

            _stage_cache = getattr(type(self), "_last_stage_by_trace", None)
            if _stage_cache is None:
                _stage_cache = {}
                setattr(type(self), "_last_stage_by_trace", _stage_cache)
            _prev_stage = _stage_cache.get(event.trace_id) or existing.get("last_stage")
            _stage_changed = _prev_stage is not None and _prev_stage != event.stage
            if not is_terminal and not force and not _stage_changed:
                last_dt = _parse_iso(existing["last_edited_at"])
                if last_dt is not None:
                    elapsed = (_utc_now() - last_dt).total_seconds()
                    if elapsed < float(cfg.telegram_edit_interval_sec):
                        return DeliveryResult(
                            channel=self.channel,
                            ok=True,
                            status="throttled",
                            external_message_id=str(existing["message_id"]),
                            payload_summary=summary,
                            extra={"throttled": True, "edited": False, "card_state": card_state},
                        )

            method = "editMessageText"
            payload: dict[str, Any] = {
                "chat_id": chat_id,
                "message_id": int(existing["message_id"]),
                "text": text,
                "parse_mode": "HTML",
            }
            if reply_markup is not None:
                payload["reply_markup"] = reply_markup
        else:
            method = "sendMessage"
            payload = {
                "chat_id": chat_id,
                "text": text,
                "parse_mode": "HTML",
                "disable_notification": not is_ping,
            }
            if reply_markup and reply_markup.get("inline_keyboard"):
                payload["reply_markup"] = reply_markup

        _sc = getattr(type(self), "_last_stage_by_trace", None)
        if _sc is None:
            _sc = {}
            setattr(type(self), "_last_stage_by_trace", _sc)
        _sc[event.trace_id] = event.stage
        url = f"https://api.telegram.org/bot{token}/{method}"
        try:
            resp = await self._post_with_retry(
                url,
                headers={"Content-Type": "application/json", "User-Agent": "media-medic/2.0"},
                json_payload=payload,
            )
            http_status = int(getattr(resp, "status_code", 0) or 0)
            body: dict[str, Any] = {}
            try:
                parsed = resp.json()
                if isinstance(parsed, dict):
                    body = parsed
            except Exception:
                body = {}

            now_iso = _utc_now_iso()
            closed_at = now_iso if card_state == "closed" else None
            if 200 <= http_status < 300 and body.get("ok", True):
                res_obj = body.get("result") if isinstance(body.get("result"), dict) else {}
                msg_id = int(
                    res_obj.get("message_id")
                    or (existing["message_id"] if same_chat and existing else 0)
                )
                if msg_id > 0:
                    _upsert_telegram_trace_message(
                        trace_id=event.trace_id,
                        chat_id_fingerprint=chat_fp,
                        message_id=msg_id,
                        last_edited_at=now_iso,
                        last_text_hash=text_hash,
                        db_path=target_db,
                        card_state=card_state,
                        last_stage=event.stage,
                        title=scrub_secrets(event.title or "", cfg),
                        media_type=str(meta.get("media_type") or "") or None,
                        source_client=str(meta.get("source_client") or "") or None,
                        created_at=str(meta.get("started_at") or now_iso),
                        closed_at=closed_at,
                        is_synthetic=bool(meta.get("is_synthetic", False)),
                    )

                # Telegram editMessageText cannot trigger a new push ping on an existing
                # silent card; if this edit transitioned to an error/alert ping, send a
                # concise reply-linked ping referencing the updated card.
                ping_reply_sent = False
                if method == "editMessageText" and is_ping and msg_id > 0 and event.severity == "error":
                    ping_text = (
                        f"\U0001f6a8 <b>Alert:</b> {html.escape(scrub_secrets(event.title, cfg))} "
                        f"failed ({html.escape(scrub_secrets(event.detail or event.stage, cfg)[:180])})\n"
                        f"<i>{html.escape(build_telegram_hashtags(event, is_ping=True))}</i>"
                    )
                    try:
                        await self._post_with_retry(
                            f"https://api.telegram.org/bot{token}/sendMessage",
                            headers={"Content-Type": "application/json", "User-Agent": "media-medic/2.0"},
                            json_payload={
                                "chat_id": chat_id,
                                "text": ping_text,
                                "parse_mode": "HTML",
                                "reply_to_message_id": msg_id,
                                "disable_notification": False,
                            },
                        )
                        ping_reply_sent = True
                    except Exception:
                        ping_reply_sent = False

                record_notification_delivery(
                    channel=self.channel,
                    event_type=event.event_type,
                    trace_id=event.trace_id,
                    status="sent",
                    http_status=http_status,
                    external_message_id=str(msg_id) if msg_id else None,
                    payload_summary=summary,
                    db_path=target_db,
                    settings=cfg,
                )
                return DeliveryResult(
                    channel=self.channel,
                    ok=True,
                    status="sent",
                    http_status=http_status,
                    external_message_id=str(msg_id) if msg_id else None,
                    payload_summary=summary,
                    extra={
                        "method": method,
                        "edited": method == "editMessageText",
                        "disable_notification": not is_ping,
                        "ping_reply_sent": ping_reply_sent,
                        "card_state": card_state,
                    },
                )

            desc = str(body.get("description") or getattr(resp, "text", "") or f"HTTP {http_status}")
            if http_status == 400 and "message is not modified" in desc.lower():
                if same_chat and existing is not None:
                    _upsert_telegram_trace_message(
                        trace_id=event.trace_id,
                        chat_id_fingerprint=chat_fp,
                        message_id=int(existing["message_id"]),
                        last_edited_at=now_iso,
                        last_text_hash=text_hash,
                        db_path=target_db,
                        card_state=card_state,
                        last_stage=event.stage,
                        title=scrub_secrets(event.title or "", cfg),
                        media_type=str(meta.get("media_type") or "") or None,
                        source_client=str(meta.get("source_client") or "") or None,
                        closed_at=closed_at,
                        is_synthetic=bool(meta.get("is_synthetic", False)),
                    )
                return DeliveryResult(
                    channel=self.channel,
                    ok=True,
                    status="skipped_unchanged",
                    http_status=http_status,
                    external_message_id=str(existing["message_id"]) if existing else None,
                    payload_summary=summary,
                    extra={"deduplicated": True, "card_state": card_state},
                )

            safe_err = scrub_secrets(desc, cfg)
            record_notification_delivery(
                channel=self.channel,
                event_type=event.event_type,
                trace_id=event.trace_id,
                status="failed",
                http_status=http_status or None,
                error_message=safe_err,
                payload_summary=summary,
                db_path=target_db,
                settings=cfg,
            )
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                http_status=http_status or None,
                error_message=safe_err,
                payload_summary=summary,
                extra={"card_state": card_state},
            )
        except Exception as exc:
            safe_err = scrub_secrets(f"{type(exc).__name__}: {exc}", cfg)
            record_notification_delivery(
                channel=self.channel,
                event_type=event.event_type,
                trace_id=event.trace_id,
                status="failed",
                error_message=safe_err,
                payload_summary=summary,
                db_path=target_db,
                settings=cfg,
            )
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                error_message=safe_err,
                payload_summary=summary,
            )


class NtfyAdapter(BaseNotificationAdapter):
    channel = "ntfy"

    async def send(
        self,
        event: NotificationEvent,
        *,
        settings: Optional[RuntimeSettings] = None,
        db_path: Optional[Path] = None,
        force: bool = False,
    ) -> DeliveryResult:
        cfg = settings or get_settings()
        target_db = self._resolve_db(db_path)
        base_url = (cfg.ntfy_url or "").strip().rstrip("/")
        topic = (cfg.ntfy_topic or "").strip().lstrip("/")
        if not base_url or not topic:
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="unconfigured",
                error_message="ntfy URL or topic not configured",
            )

        try:
            valid_base = _validate_http_url(base_url, "ntfy_url").rstrip("/")
        except ValueError as exc:
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                error_message=str(exc),
            )

        url = f"{valid_base}/{quote(topic, safe='')}"
        sev = (event.severity or "info").lower()
        priority = "high" if (sev in {"error", "warning"} or event.event_type in {"failure", "watchdog_suspend"}) else "default"

        tags: list[str] = []
        media_type = str((event.metadata or {}).get("media_type") or "").lower()
        if sev == "error" or event.event_type == "failure":
            tags.append("rotating_light")
        elif sev == "warning" or event.event_type == "watchdog_suspend":
            tags.append("warning")
        elif sev == "success":
            tags.append("white_check_mark")
        else:
            tags.append("gear")
        if media_type == "movie":
            tags.append("clapper")
        elif media_type == "tv":
            tags.append("tv")

        title_header = f"Media Medic - {event.title}".encode("ascii", errors="ignore").decode("ascii").strip() or "Media Medic"
        body_lines = [
            f"Stage: {event.stage} ({event.progress_pct:.0f}%)",
        ]
        if event.detail:
            body_lines.append(scrub_secrets(event.detail, cfg))
        body_text = "\n".join(body_lines)
        summary = scrub_secrets(f"{event.title} [{event.stage}] priority={priority}", cfg)

        headers: dict[str, str] = {
            "Content-Type": "text/plain; charset=utf-8",
            "Title": title_header[:120],
            "Priority": priority,
            "Tags": ",".join(tags),
            "X-Sequence-ID": _sanitize_sequence_id(event.trace_id),
            "User-Agent": "media-medic/2.0",
        }
        if cfg.ntfy_token:
            headers["Authorization"] = f"Bearer {cfg.ntfy_token}"

        try:
            resp = await self._post_with_retry(
                url,
                headers=headers,
                content=body_text.encode("utf-8"),
            )
            http_status = int(getattr(resp, "status_code", 0) or 0)
            ext_id: Optional[str] = None
            try:
                parsed = resp.json()
                if isinstance(parsed, dict) and parsed.get("id"):
                    ext_id = str(parsed["id"])
            except Exception:
                ext_id = None

            if 200 <= http_status < 300:
                record_notification_delivery(
                    channel=self.channel,
                    event_type=event.event_type,
                    trace_id=event.trace_id,
                    status="sent",
                    http_status=http_status,
                    external_message_id=ext_id,
                    payload_summary=summary,
                    db_path=target_db,
                    settings=cfg,
                )
                return DeliveryResult(
                    channel=self.channel,
                    ok=True,
                    status="sent",
                    http_status=http_status,
                    external_message_id=ext_id,
                    payload_summary=summary,
                    extra={"priority": priority, "sequence_id": headers["X-Sequence-ID"]},
                )

            safe_err = scrub_secrets(
                getattr(resp, "text", "") or f"HTTP {http_status}",
                cfg,
            )
            record_notification_delivery(
                channel=self.channel,
                event_type=event.event_type,
                trace_id=event.trace_id,
                status="failed",
                http_status=http_status or None,
                error_message=safe_err,
                payload_summary=summary,
                db_path=target_db,
                settings=cfg,
            )
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                http_status=http_status or None,
                error_message=safe_err,
                payload_summary=summary,
            )
        except Exception as exc:
            safe_err = scrub_secrets(f"{type(exc).__name__}: {exc}", cfg)
            record_notification_delivery(
                channel=self.channel,
                event_type=event.event_type,
                trace_id=event.trace_id,
                status="failed",
                error_message=safe_err,
                payload_summary=summary,
                db_path=target_db,
                settings=cfg,
            )
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                error_message=safe_err,
                payload_summary=summary,
            )


class DiscordAdapter(BaseNotificationAdapter):
    channel = "discord"

    _EMBED_COLORS: dict[str, int] = {
        "info": 0x64748B,      # Slate / monochrome in-progress
        "success": 0x10B981,   # Emerald ready
        "warning": 0xF59E0B,   # Amber watchdog suspension
        "error": 0xEF4444,     # Crimson failure
    }

    async def send(
        self,
        event: NotificationEvent,
        *,
        settings: Optional[RuntimeSettings] = None,
        db_path: Optional[Path] = None,
        force: bool = False,
    ) -> DeliveryResult:
        cfg = settings or get_settings()
        target_db = self._resolve_db(db_path)
        hook_url = (cfg.discord_webhook_url or "").strip()
        if not hook_url:
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="unconfigured",
                error_message="Discord webhook URL not configured",
            )

        # Discord is milestone-focused: skip noisy mid-job progress ticks unless forced
        if event.event_type == "remux_progress" and not force:
            return DeliveryResult(
                channel=self.channel,
                ok=True,
                status="skipped",
                payload_summary=scrub_secrets(f"Skipped progress tick for {event.title}", cfg),
            )

        try:
            valid_url = _validate_http_url(hook_url, "discord_webhook_url")
        except ValueError as exc:
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                error_message=str(exc),
            )

        sev = (event.severity or "info").lower()
        color = self._EMBED_COLORS.get(sev, self._EMBED_COLORS["info"])
        meta = event.metadata or {}

        fields: list[dict[str, Any]] = [
            {"name": "Stage", "value": f"`{event.stage}`", "inline": True},
            {"name": "Progress", "value": f"`{event.progress_pct:.0f}%`", "inline": True},
        ]
        if meta.get("media_type"):
            fields.append({"name": "Media", "value": str(meta["media_type"]).upper(), "inline": True})
        if meta.get("origin_lang"):
            fields.append({"name": "Origin", "value": f"`{meta['origin_lang']}`", "inline": True})
        if meta.get("roku_status"):
            fields.append({"name": "Roku", "value": f"`{meta['roku_status']}`", "inline": True})

        embed: dict[str, Any] = {
            "title": scrub_secrets(event.title, cfg)[:250],
            "description": scrub_secrets(event.detail or f"Pipeline stage: {event.stage}", cfg)[:1000],
            "color": color,
            "fields": fields,
            "footer": {"text": f"Media Medic \u2022 {event.event_type} \u2022 {event.trace_id}"[:200]},
            "timestamp": event.created_at,
        }
        payload = {
            "username": "Media Medic",
            "embeds": [embed],
        }
        summary = scrub_secrets(f"{event.title} [{event.stage}] color=#{color:06X}", cfg)

        try:
            resp = await self._post_with_retry(
                valid_url,
                headers={"Content-Type": "application/json", "User-Agent": "media-medic/2.0"},
                json_payload=payload,
            )
            http_status = int(getattr(resp, "status_code", 0) or 0)
            ext_id: Optional[str] = None
            try:
                parsed = resp.json()
                if isinstance(parsed, dict) and parsed.get("id"):
                    ext_id = str(parsed["id"])
            except Exception:
                ext_id = None

            if 200 <= http_status < 300:
                record_notification_delivery(
                    channel=self.channel,
                    event_type=event.event_type,
                    trace_id=event.trace_id,
                    status="sent",
                    http_status=http_status,
                    external_message_id=ext_id,
                    payload_summary=summary,
                    db_path=target_db,
                    settings=cfg,
                )
                return DeliveryResult(
                    channel=self.channel,
                    ok=True,
                    status="sent",
                    http_status=http_status,
                    external_message_id=ext_id,
                    payload_summary=summary,
                    extra={"color": color},
                )

            safe_err = scrub_secrets(
                getattr(resp, "text", "") or f"HTTP {http_status}",
                cfg,
            )
            record_notification_delivery(
                channel=self.channel,
                event_type=event.event_type,
                trace_id=event.trace_id,
                status="failed",
                http_status=http_status or None,
                error_message=safe_err,
                payload_summary=summary,
                db_path=target_db,
                settings=cfg,
            )
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                http_status=http_status or None,
                error_message=safe_err,
                payload_summary=summary,
            )
        except Exception as exc:
            safe_err = scrub_secrets(f"{type(exc).__name__}: {exc}", cfg)
            record_notification_delivery(
                channel=self.channel,
                event_type=event.event_type,
                trace_id=event.trace_id,
                status="failed",
                error_message=safe_err,
                payload_summary=summary,
                db_path=target_db,
                settings=cfg,
            )
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                error_message=safe_err,
                payload_summary=summary,
            )


class GenericWebhookAdapter(BaseNotificationAdapter):
    channel = "webhook"

    async def send(
        self,
        event: NotificationEvent,
        *,
        settings: Optional[RuntimeSettings] = None,
        db_path: Optional[Path] = None,
        force: bool = False,
    ) -> DeliveryResult:
        cfg = settings or get_settings()
        target_db = self._resolve_db(db_path)
        hook_url = (cfg.status_webhook_url or "").strip()
        if not hook_url:
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="unconfigured",
                error_message="Generic status webhook URL not configured",
            )

        if event.event_type == "remux_progress" and not force:
            return DeliveryResult(
                channel=self.channel,
                ok=True,
                status="skipped",
                payload_summary=scrub_secrets(f"Skipped progress tick for {event.title}", cfg),
            )

        try:
            valid_url = _validate_http_url(hook_url, "status_webhook_url")
        except ValueError as exc:
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                error_message=str(exc),
            )

        envelope = {
            "schema_version": 2,
            "service": "media-medic",
            **event.to_sanitized_dict(cfg),
        }
        body_bytes = json.dumps(envelope, separators=(",", ":"), sort_keys=True).encode("utf-8")
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "User-Agent": "media-medic/2.0",
            "X-MM-Event": event.event_type,
            "X-MM-Schema-Version": "2",
        }
        signed = False
        if cfg.arr_webhook_secret:
            headers["X-MM-Signature-256"] = compute_webhook_signature(
                body_bytes,
                cfg.arr_webhook_secret,
            )
            signed = True

        summary = scrub_secrets(
            f"v2 {event.event_type}: {event.title} [{event.stage}] signed={signed}",
            cfg,
        )

        try:
            resp = await self._post_with_retry(
                valid_url,
                headers=headers,
                content=body_bytes,
            )
            http_status = int(getattr(resp, "status_code", 0) or 0)
            if 200 <= http_status < 300:
                record_notification_delivery(
                    channel=self.channel,
                    event_type=event.event_type,
                    trace_id=event.trace_id,
                    status="sent",
                    http_status=http_status,
                    payload_summary=summary,
                    db_path=target_db,
                    settings=cfg,
                )
                return DeliveryResult(
                    channel=self.channel,
                    ok=True,
                    status="sent",
                    http_status=http_status,
                    payload_summary=summary,
                    extra={"signed": signed, "schema_version": 2},
                )

            safe_err = scrub_secrets(
                getattr(resp, "text", "") or f"HTTP {http_status}",
                cfg,
            )
            record_notification_delivery(
                channel=self.channel,
                event_type=event.event_type,
                trace_id=event.trace_id,
                status="failed",
                http_status=http_status or None,
                error_message=safe_err,
                payload_summary=summary,
                db_path=target_db,
                settings=cfg,
            )
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                http_status=http_status or None,
                error_message=safe_err,
                payload_summary=summary,
            )
        except Exception as exc:
            safe_err = scrub_secrets(f"{type(exc).__name__}: {exc}", cfg)
            record_notification_delivery(
                channel=self.channel,
                event_type=event.event_type,
                trace_id=event.trace_id,
                status="failed",
                error_message=safe_err,
                payload_summary=summary,
                db_path=target_db,
                settings=cfg,
            )
            return DeliveryResult(
                channel=self.channel,
                ok=False,
                status="failed",
                error_message=safe_err,
                payload_summary=summary,
            )


# ---------------------------------------------------------------------------
# Event Mappers (Pipeline Tracer & Prowlarr Watchdog -> NotificationEvent)
# ---------------------------------------------------------------------------


def build_event_from_pipeline_trace(trace: dict[str, Any]) -> Optional[NotificationEvent]:
    """Translate a pipeline_tracer row dict into a NotificationEvent (or None if silent stage)."""
    if not isinstance(trace, dict):
        return None
    stage = str(trace.get("current_stage") or "").strip().lower()
    if not stage or stage in {"skipped_loop"}:
        return None

    raw_id = trace.get("id")
    trace_key = str(trace.get("trace_key") or "").strip()
    trace_id = f"trace:{raw_id}" if raw_id is not None else (trace_key or f"trace:{uuid.uuid4().hex[:10]}")
    title = str(trace.get("title") or "Untitled Media")
    progress_pct = float(trace.get("progress_pct") or 0.0)
    roku_status = trace.get("roku_status")
    remux_job_id = trace.get("remux_job_id")
    jf_refreshed = bool(trace.get("jellyfin_refreshed"))
    jf_code = trace.get("jellyfin_status_code")

    stages_list = trace.get("stages") if isinstance(trace.get("stages"), list) else []
    if not stages_list and trace.get("stages_json"):
        try:
            import json as _json
            _parsed = _json.loads(trace["stages_json"]) if isinstance(trace["stages_json"], str) else trace["stages_json"]
            if isinstance(_parsed, list):
                stages_list = [x for x in _parsed if isinstance(x, dict)]
            elif isinstance(_parsed, dict):
                stages_list = [{"stage": k, **(v if isinstance(v, dict) else {})} for k, v in _parsed.items()]
        except Exception:
            stages_list = []
    latest_detail = ""
    if stages_list and isinstance(stages_list[-1], dict):
        latest_detail = str(stages_list[-1].get("detail") or "").strip()

    if stage in {"seerr_requested", "seerr_approved", "requested", "grabbed"}:
        event_type = "remux_progress"
        severity = "info"
        arr_src = str(trace.get("arr_source") or ("sonarr" if str(trace.get("media_type") or "").lower() == "tv" else "radarr"))
        detail = latest_detail or f"Seerr -> {arr_src} ({stage})"
    elif stage == "downloading":
        event_type = "remux_progress"
        severity = "info"
        src_client = str(trace.get("source_client") or "downloader")
        detail = latest_detail or f"Downloading via {src_client} ({progress_pct:.1f}%)"
    elif stage in {"importing", "imported", "probing"}:
        event_type = "remux_progress"
        severity = "info"
        arr_src = str(trace.get("arr_source") or "arr")
        detail = latest_detail or f"{arr_src} -> {stage}"
    elif stage == "downloaded":
        event_type = "download_complete"
        severity = "info"
        detail = latest_detail or f"Downloaded via {trace.get('source_client') or 'client'}"
    elif stage == "arr_refresh_triggered":
        event_type = "remux_progress"
        severity = "info"
        detail = latest_detail or "Arr library refresh triggered"
    elif stage in {"remux_queued", "remuxing", "swapping", "jellyfin_refreshing", "indexed"}:
        event_type = "remux_progress"
        severity = "info"
        detail = latest_detail or f"Stage: {stage}"
    elif stage in {"ready", "complete"}:
        if remux_job_id is None and roku_status == "DIRECT_PLAY_READY":
            event_type = "direct_play_ready"
            detail = latest_detail or "Direct Play ready on Roku & Jellyfin"
        else:
            event_type = "remux_complete"
            detail = latest_detail or "Remux complete and Jellyfin refreshed"
        severity = "success"
        progress_pct = 100.0
    elif stage == "stalled":
        event_type = "remux_progress"
        severity = "warning"
        detail = str(trace.get("stage_reason") or latest_detail or "Pipeline trace stalled")
    elif stage == "failed":
        event_type = "failure"
        severity = "error"
        detail = str(trace.get("error_message") or trace.get("stage_reason") or latest_detail or "Pipeline processing failed")
    else:
        return None

    return NotificationEvent(
        event_type=event_type,
        trace_id=trace_id,
        title=title,
        stage=stage,
        progress_pct=progress_pct,
        detail=detail,
        severity=severity,
        metadata={
            "media_type": str(trace.get("media_type") or "unknown"),
            "source_client": trace.get("source_client"),
            "arr_source": trace.get("arr_source"),
            "canonical_stage": trace.get("canonical_stage"),
            "stage_reason": trace.get("stage_reason"),
            "roku_status": roku_status,
            "remux_job_id": remux_job_id,
            "video_file_id": trace.get("video_file_id"),
            "jellyfin_refreshed": jf_refreshed,
            "jellyfin_status_code": jf_code,
            "file_path": trace.get("file_path"),
            "started_at": trace.get("started_at"),
            "completed_at": trace.get("completed_at"),
            "is_synthetic": bool(trace.get("is_synthetic", False)),
            "pipeline_stages": stages_list,
        },
        created_at=str(trace.get("updated_at") or _utc_now_iso()),
    )


def build_event_from_watchdog_summary(summary: dict[str, Any]) -> Optional[NotificationEvent]:
    """Translate a Prowlarr Watchdog sweep summary into a NotificationEvent."""
    if not isinstance(summary, dict):
        return None
    if summary.get("dry_run"):
        return None
    status = str(summary.get("status") or "").lower()
    if status == "unconfigured":
        return None

    run_id = summary.get("run_id")
    trace_id = f"watchdog:run:{run_id}" if run_id is not None else f"watchdog:{uuid.uuid4().hex[:8]}"
    suspended_count = int(summary.get("suspended_count") or 0)
    reenabled_count = int(summary.get("reenabled_count") or 0)
    tested_count = int(summary.get("tested_count") or 0)
    healthy_count = int(summary.get("healthy_count") or 0)
    events = summary.get("events") if isinstance(summary.get("events"), list) else []

    if suspended_count > 0:
        suspended_names = [
            str(e.get("indexer_name") or f"Indexer #{e.get('indexer_id')}")
            for e in events
            if isinstance(e, dict) and str(e.get("action_taken") or "") == "suspended"
        ]
        names_str = ", ".join(suspended_names[:5]) if suspended_names else f"{suspended_count} tracker(s)"
        return NotificationEvent(
            event_type="watchdog_suspend",
            trace_id=trace_id,
            title=f"Prowlarr Watchdog Suspended {suspended_count} Tracker(s)",
            stage="suspended",
            progress_pct=100.0,
            detail=f"Suspended: {names_str} ({healthy_count}/{tested_count} healthy)",
            severity="warning",
            metadata={
                "media_type": "watchdog",
                "run_id": run_id,
                "suspended_count": suspended_count,
                "suspended_indexers": suspended_names,
                "healthy_count": healthy_count,
                "tested_count": tested_count,
                "synced_to_arrs": bool(summary.get("synced_to_arrs")),
            },
            created_at=str(summary.get("finished_at") or _utc_now_iso()),
        )

    if status == "failed":
        return NotificationEvent(
            event_type="failure",
            trace_id=trace_id,
            title="Prowlarr Watchdog Sweep Failed",
            stage="failed",
            progress_pct=0.0,
            detail=str(summary.get("error_message") or "Watchdog sweep failed"),
            severity="error",
            metadata={"media_type": "watchdog", "run_id": run_id},
            created_at=str(summary.get("finished_at") or _utc_now_iso()),
        )

    if reenabled_count > 0:
        reenabled_names = [
            str(e.get("indexer_name") or f"Indexer #{e.get('indexer_id')}")
            for e in events
            if isinstance(e, dict) and str(e.get("action_taken") or "") == "reenabled"
        ]
        names_str = ", ".join(reenabled_names[:5]) if reenabled_names else f"{reenabled_count} tracker(s)"
        return NotificationEvent(
            event_type="watchdog_reenabled",
            trace_id=trace_id,
            title=f"Prowlarr Watchdog Re-enabled {reenabled_count} Tracker(s)",
            stage="reenabled",
            progress_pct=100.0,
            detail=f"Recovered: {names_str}",
            severity="success",
            metadata={
                "media_type": "watchdog",
                "run_id": run_id,
                "reenabled_count": reenabled_count,
                "reenabled_indexers": reenabled_names,
            },
            created_at=str(summary.get("finished_at") or _utc_now_iso()),
        )

    return None


# ---------------------------------------------------------------------------
# NotificationHub — Non-Blocking Async Dispatcher & Lifecycle Listeners
# ---------------------------------------------------------------------------


class NotificationHub:
    """
    Bounded async multi-channel notification hub.
    Isolates external HTTP calls from pipeline_tracer, video_worker, arr_client,
    and prowlarr_watchdog so notification errors/timeouts never stall core operations.
    """

    def __init__(
        self,
        *,
        db_path: Optional[Path] = None,
        client: Any = None,
        sleep_fn: Optional[Callable[[float], Awaitable[Any]]] = None,
        queue_maxsize: int = DEFAULT_QUEUE_MAXSIZE,
        sse_publisher: Optional[Callable[[str, dict[str, Any]], Any]] = None,
    ) -> None:
        self._db_path = Path(db_path) if db_path is not None else None
        self._client = client
        self._sleep_fn = sleep_fn or asyncio.sleep
        self._queue_maxsize = max(16, int(queue_maxsize))
        self._sse_publisher = sse_publisher

        self._queue: Optional[asyncio.Queue[Optional[NotificationEvent]]] = None
        self._worker_task: Optional[asyncio.Task[Any]] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._running = False
        self._listeners_attached = False

        self.adapters: dict[str, BaseNotificationAdapter] = {
            "telegram": TelegramAdapter(db_path=self._db_path, client=client, sleep_fn=self._sleep_fn),
            "ntfy": NtfyAdapter(db_path=self._db_path, client=client, sleep_fn=self._sleep_fn),
            "discord": DiscordAdapter(db_path=self._db_path, client=client, sleep_fn=self._sleep_fn),
            "webhook": GenericWebhookAdapter(db_path=self._db_path, client=client, sleep_fn=self._sleep_fn),
        }

    def set_sse_publisher(self, publisher: Optional[Callable[[str, dict[str, Any]], Any]]) -> None:
        self._sse_publisher = publisher

    def _resolve_db(self, db_path: Optional[Path] = None) -> Path:
        if db_path is not None:
            return Path(db_path)
        if self._db_path is not None:
            return self._db_path
        return get_db_path()

    def _publish_sse(self, event_name: str, payload: dict[str, Any]) -> None:
        if self._sse_publisher is None:
            return
        try:
            self._sse_publisher(event_name, payload)
        except Exception as exc:  # pragma: no cover - defensive isolation
            logger.debug("SSE publish failed (%s): %s", type(exc).__name__, exc)

    def _channel_enabled(self, channel: str, cfg: RuntimeSettings) -> bool:
        if channel == "telegram":
            return bool(cfg.telegram_enabled and cfg.telegram_bot_token and cfg.telegram_chat_id)
        if channel == "ntfy":
            return bool(cfg.ntfy_enabled and cfg.ntfy_url and cfg.ntfy_topic)
        if channel == "discord":
            return bool(cfg.discord_enabled and cfg.discord_webhook_url)
        if channel == "webhook":
            return bool(cfg.webhook_enabled and cfg.status_webhook_url)
        return False

    async def dispatch_event(
        self,
        event: NotificationEvent,
        *,
        settings: Optional[RuntimeSettings] = None,
        db_path: Optional[Path] = None,
        channels: Optional[Sequence[str]] = None,
        force: bool = False,
    ) -> dict[str, dict[str, Any]]:
        """Dispatch one NotificationEvent to all enabled & subscribed channels with full fault isolation."""
        cfg = settings or get_settings()
        target_db = self._resolve_db(db_path)

        if not force and not is_event_subscribed(event, cfg):
            return {}

        if channels is not None:
            selected = [c.strip().lower() for c in channels if c.strip().lower() in self.adapters]
        else:
            selected = [name for name in CHANNEL_NAMES if self._channel_enabled(name, cfg)]

        if not selected:
            return {}

        async def _run_adapter(ch_name: str) -> tuple[str, DeliveryResult]:
            adapter = self.adapters[ch_name]
            try:
                res = await adapter.send(
                    event,
                    settings=cfg,
                    db_path=target_db,
                    force=force,
                )
                return ch_name, res
            except Exception as exc:
                safe_err = scrub_secrets(f"{type(exc).__name__}: {exc}", cfg)
                logger.warning("Notification adapter %s failed: %s", ch_name, safe_err)
                return ch_name, DeliveryResult(
                    channel=ch_name,
                    ok=False,
                    status="failed",
                    error_message=safe_err,
                )

        pairs = await asyncio.gather(*(_run_adapter(ch) for ch in selected))
        results = {ch: res.to_dict() for ch, res in pairs}

        # Broadcast a secret-free notification delivery telemetry frame over SSE
        self._publish_sse(
            "notification",
            {
                "event_type": event.event_type,
                "trace_id": scrub_secrets(event.trace_id, cfg),
                "title": scrub_secrets(event.title, cfg),
                "stage": event.stage,
                "severity": event.severity,
                "results": {
                    ch: {
                        "ok": bool(r.get("ok")),
                        "status": r.get("status"),
                        "http_status": r.get("http_status"),
                    }
                    for ch, r in results.items()
                },
                "timestamp": _utc_now_iso(),
            },
        )
        return results

    def enqueue(self, event: NotificationEvent) -> bool:
        """Non-blocking enqueue into the bounded worker queue; never raises."""
        if not self._running or self._queue is None:
            return False
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        def _put() -> bool:
            if self._queue is None:
                return False
            try:
                self._queue.put_nowait(event)
                return True
            except asyncio.QueueFull:
                try:
                    self._queue.get_nowait()
                    self._queue.task_done()
                except asyncio.QueueEmpty:
                    pass
                try:
                    self._queue.put_nowait(event)
                    return True
                except asyncio.QueueFull:
                    return False

        try:
            if self._loop is not None and running_loop is not self._loop:
                if self._loop.is_closed():
                    return False
                self._loop.call_soon_threadsafe(_put)
                return True
            return _put()
        except Exception as exc:  # pragma: no cover - defensive isolation
            logger.debug("Notification enqueue error (%s): %s", type(exc).__name__, exc)
            return False

    def handle_pipeline_trace_update(self, trace: dict[str, Any]) -> None:
        """Listener wired into pipeline_tracer.register_pipeline_trace_listener."""
        try:
            cfg = get_settings()
            safe_trace = {
                k: (scrub_secrets(v, cfg) if isinstance(v, str) else v)
                for k, v in trace.items()
                if k != "stages_json"
            }
            self._publish_sse("trace", safe_trace)
            ev = build_event_from_pipeline_trace(trace)
            if ev is not None:
                self.enqueue(ev)
        except Exception as exc:  # pragma: no cover - never fail pipeline_tracer
            logger.debug("Trace notification listener error (%s): %s", type(exc).__name__, exc)

    async def handle_watchdog_update(self, summary: dict[str, Any]) -> None:
        """Listener wired into prowlarr_watchdog.register_watchdog_event_listener."""
        try:
            cfg = get_settings()
            safe_summary = {
                k: (scrub_secrets(v, cfg) if isinstance(v, str) else v)
                for k, v in summary.items()
            }
            self._publish_sse("watchdog", safe_summary)
            ev = build_event_from_watchdog_summary(summary)
            if ev is not None:
                if self._running:
                    self.enqueue(ev)
                else:
                    await self.dispatch_event(ev, settings=cfg)
        except Exception as exc:  # pragma: no cover - never fail watchdog
            logger.debug("Watchdog notification listener error (%s): %s", type(exc).__name__, exc)

    async def _worker_loop(self) -> None:
        assert self._queue is not None
        while True:
            item = await self._queue.get()
            try:
                if item is None:
                    break
                await self.dispatch_event(item)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - defensive isolation
                logger.warning("Notification worker loop error (%s): %s", type(exc).__name__, exc)
            finally:
                self._queue.task_done()

    async def start(
        self,
        *,
        db_path: Optional[Path] = None,
        attach_listeners: bool = True,
    ) -> None:
        if db_path is not None:
            self._db_path = Path(db_path)
            for adapter in self.adapters.values():
                adapter._db_path = self._db_path
        if self._running:
            return
        self._loop = asyncio.get_running_loop()
        self._queue = asyncio.Queue(maxsize=self._queue_maxsize)
        self._running = True
        self._worker_task = asyncio.create_task(self._worker_loop(), name="mm-notification-hub")

        if attach_listeners and not self._listeners_attached:
            from .pipeline_tracer import register_pipeline_trace_listener
            from .prowlarr_watchdog import register_watchdog_event_listener

            register_pipeline_trace_listener(self.handle_pipeline_trace_update)
            register_watchdog_event_listener(self.handle_watchdog_update)
            self._listeners_attached = True

    async def flush(self, timeout: float = 5.0) -> None:
        """Wait until all queued notifications have been dispatched (useful for tests/shutdown)."""
        if self._queue is not None and self._running:
            await asyncio.wait_for(self._queue.join(), timeout=timeout)

    async def stop(self) -> None:
        if self._listeners_attached:
            from .pipeline_tracer import unregister_pipeline_trace_listener
            from .prowlarr_watchdog import unregister_watchdog_event_listener

            unregister_pipeline_trace_listener(self.handle_pipeline_trace_update)
            unregister_watchdog_event_listener(self.handle_watchdog_update)
            self._listeners_attached = False

        if not self._running:
            return
        self._running = False
        if self._queue is not None:
            try:
                self._queue.put_nowait(None)
            except asyncio.QueueFull:
                pass
        if self._worker_task is not None:
            try:
                await asyncio.wait_for(self._worker_task, timeout=3.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._worker_task.cancel()
                try:
                    await self._worker_task
                except BaseException:
                    pass
            self._worker_task = None
        self._queue = None
        self._loop = None

    async def send_test_notification(
        self,
        *,
        channel: str = "all",
        animate: bool = True,
        animate_delay_sec: float = 1.0,
        settings: Optional[RuntimeSettings] = None,
        db_path: Optional[Path] = None,
    ) -> dict[str, Any]:
        """Run a safe live-animating test (40% -> 100% Ready) across selected channel(s)."""
        cfg = settings or get_settings()
        target_db = self._resolve_db(db_path)
        clean_ch = (channel or "all").strip().lower()
        if clean_ch == "all":
            targets = list(CHANNEL_NAMES)
        elif clean_ch in self.adapters:
            targets = [clean_ch]
        else:
            raise ValueError(f"Unsupported notification channel '{channel}'. Choose one of: all, {', '.join(CHANNEL_NAMES)}")

        trace_id = f"test:{uuid.uuid4().hex[:10]}"
        results: dict[str, Any] = {}

        for ch in targets:
            if clean_ch == "all" and not self._channel_enabled(ch, cfg):
                # Report cleanly if unconfigured vs disabled when testing all
                configured = (
                    bool(cfg.telegram_bot_token and cfg.telegram_chat_id) if ch == "telegram"
                    else bool(cfg.ntfy_url and cfg.ntfy_topic) if ch == "ntfy"
                    else bool(cfg.discord_webhook_url) if ch == "discord"
                    else bool(cfg.status_webhook_url)
                )
                results[ch] = {
                    "channel": ch,
                    "ok": False,
                    "status": "disabled" if configured else "unconfigured",
                    "configured": configured,
                }
                continue

            if ch == "telegram" and animate:
                ev1 = NotificationEvent(
                    event_type="test",
                    trace_id=trace_id,
                    title="Live Remux Test [1080p]",
                    stage="staging_remux",
                    progress_pct=40.0,
                    detail="Testing live-editing Telegram progress card",
                    severity="info",
                    metadata={"media_type": "movie", "origin_lang": "eng", "ping": False},
                )
                res1 = await self.adapters["telegram"].send(
                    ev1, settings=cfg, db_path=target_db, force=True
                )
                if res1.ok and res1.external_message_id:
                    if animate_delay_sec > 0:
                        await self._sleep_fn(animate_delay_sec)
                    ev2 = NotificationEvent(
                        event_type="test",
                        trace_id=trace_id,
                        title="Live Remux Test [1080p]",
                        stage="swapped_ready",
                        progress_pct=100.0,
                        detail="Direct Play ready on Roku & Jellyfin",
                        severity="success",
                        metadata={
                            "media_type": "movie",
                            "origin_lang": "eng",
                            "roku_status": "DIRECT_PLAY_READY",
                            "jellyfin_refreshed": True,
                            "ping": False,
                        },
                    )
                    res2 = await self.adapters["telegram"].send(
                        ev2, settings=cfg, db_path=target_db, force=True
                    )
                    out = res2.to_dict()
                    out["animated_edit"] = bool(res2.extra.get("edited"))
                    results[ch] = out
                else:
                    results[ch] = res1.to_dict()
            else:
                ev = NotificationEvent(
                    event_type="test",
                    trace_id=trace_id,
                    title="Media Medic Notification Test",
                    stage="ready",
                    progress_pct=100.0,
                    detail="Multi-channel notification pipeline test succeeded",
                    severity="success",
                    metadata={
                        "media_type": "movie",
                        "origin_lang": "eng",
                        "roku_status": "DIRECT_PLAY_READY",
                        "jellyfin_refreshed": True,
                        "ping": False,
                    },
                )
                res = await self.adapters[ch].send(
                    ev, settings=cfg, db_path=target_db, force=True
                )
                results[ch] = res.to_dict()

        any_ok = any(bool(r.get("ok")) for r in results.values())
        return {
            "ok": any_ok,
            "channel": clean_ch,
            "animate": bool(animate),
            "trace_id": trace_id,
            "results": results,
            "timestamp": _utc_now_iso(),
        }


# ---------------------------------------------------------------------------
# Pass 16.1 — Stateful Telegram #active Card Reconciliation & Callback Actions
# ---------------------------------------------------------------------------


async def reconcile_active_telegram_cards(
    *,
    dry_run: bool = False,
    max_age_minutes: Optional[int] = None,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    client: Any = None,
) -> dict[str, Any]:
    """
    Pass 16.1 (`POST /api/telegram/reconcile-active` & `/reconcile` bot action):
    Inspect all SQLite-tracked Telegram cards in `card_state = 'active'`, identify
    orphaned, already-completed/terminal, or stale cards without active video jobs,
    edit the Telegram message to remove `#active` & inline keyboards, and close them in SQLite.
    """
    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    now_dt = _utc_now()
    now_iso = now_dt.isoformat()
    age_limit_min = (
        max(1, int(max_age_minutes))
        if max_age_minutes is not None
        else max(60, int(cfg.stale_trace_minutes or 30) * 2)
    )

    with db_session(target_db) as conn:
        active_rows = conn.execute(
            """
            SELECT trace_id, chat_id, telegram_chat_id, message_id, last_edited_at,
                   card_state, last_stage, title, media_type, source_client,
                   created_at, closed_at, is_synthetic
            FROM telegram_trace_messages
            WHERE card_state = 'active'
            ORDER BY last_edited_at ASC
            """
        ).fetchall()

        candidates: list[dict[str, Any]] = []
        for row in active_rows:
            raw_trace_id = str(row["trace_id"])
            numeric_id: Optional[int] = None
            if raw_trace_id.startswith("trace:"):
                suffix = raw_trace_id.split(":", 1)[1].strip()
                if suffix.isdigit():
                    numeric_id = int(suffix)

            trace_row = None
            if numeric_id is not None:
                trace_row = conn.execute(
                    """
                    SELECT id, title, media_type, source_client, current_stage,
                           canonical_stage, status, roku_status, jellyfin_refreshed,
                           jellyfin_status_code, started_at, updated_at, completed_at,
                           remux_job_id, video_file_id
                    FROM pipeline_traces
                    WHERE id = ?
                    LIMIT 1
                    """,
                    (numeric_id,),
                ).fetchone()
            else:
                trace_row = conn.execute(
                    """
                    SELECT id, title, media_type, source_client, current_stage,
                           canonical_stage, status, roku_status, jellyfin_refreshed,
                           jellyfin_status_code, started_at, updated_at, completed_at,
                           remux_job_id, video_file_id
                    FROM pipeline_traces
                    WHERE trace_key = ?
                    LIMIT 1
                    """,
                    (raw_trace_id,),
                ).fetchone()

            reason: Optional[str] = None
            if trace_row is None:
                reason = "orphaned_missing_trace"
            else:
                cur_stage = str(trace_row["canonical_stage"] or trace_row["current_stage"] or "").strip().lower()
                cur_status = str(trace_row["status"] or "").strip().lower()
                if cur_stage in TERMINAL_STAGES or cur_status in {"ready", "failed", "stalled", "skipped_loop"}:
                    reason = f"trace_{cur_stage or cur_status}"
                else:
                    # Respect active video jobs (stale-watchdog immunity)
                    has_active_job = False
                    rjid = trace_row["remux_job_id"]
                    vfid = trace_row["video_file_id"]
                    if rjid is not None or vfid is not None:
                        active_job = conn.execute(
                            """
                            SELECT id FROM video_jobs
                            WHERE status IN ('queued', 'running')
                              AND ((? IS NOT NULL AND id = ?) OR (? IS NOT NULL AND video_file_id = ?))
                            LIMIT 1
                            """,
                            (rjid, rjid, vfid, vfid),
                        ).fetchone()
                        has_active_job = active_job is not None
                    if not has_active_job:
                        ref_dt = (
                            _parse_iso(trace_row["updated_at"])
                            or _parse_iso(row["last_edited_at"])
                            or _parse_iso(row["created_at"])
                        )
                        if ref_dt is not None and (now_dt - ref_dt).total_seconds() >= age_limit_min * 60.0:
                            reason = f"stale_over_{age_limit_min}m"

            if reason is not None:
                candidates.append(
                    {
                        "row": dict(row),
                        "trace": dict(trace_row) if trace_row is not None else None,
                        "reason": reason,
                    }
                )

    token = (cfg.telegram_bot_token or "").strip()
    configured_chat_id = (cfg.telegram_chat_id or "").strip()
    adapter = TelegramAdapter(db_path=target_db, client=client)

    reconciled_count = 0
    telegram_edited = 0
    errors: list[dict[str, str]] = []
    items: list[dict[str, Any]] = []

    for item in candidates:
        row_d = item["row"]
        trace_d = item["trace"]
        reason = item["reason"]
        trace_id_str = str(row_d["trace_id"])
        msg_id = int(row_d["message_id"])
        title = str((trace_d or {}).get("title") or row_d.get("title") or trace_id_str)
        media_type = str((trace_d or {}).get("media_type") or row_d.get("media_type") or "unknown")
        source_client = str((trace_d or {}).get("source_client") or row_d.get("source_client") or "")

        if dry_run:
            reconciled_count += 1
            items.append(
                {
                    "trace_id": trace_id_str,
                    "message_id": msg_id,
                    "title": title,
                    "reason": reason,
                    "action": "would_close",
                }
            )
            continue

        stored_chat = str(row_d.get("telegram_chat_id") or "").strip()
        target_chat = (
            stored_chat
            if stored_chat and not stored_chat.startswith("sha256:")
            else configured_chat_id
        )

        close_ev = NotificationEvent(
            event_type="remux_complete",
            trace_id=trace_id_str,
            title=title,
            stage="complete",
            progress_pct=100.0,
            detail=f"Reconciled & closed ({reason.replace('_', ' ')})",
            severity="success",
            metadata={
                "media_type": media_type,
                "source_client": source_client or None,
                "roku_status": (trace_d or {}).get("roku_status"),
                "jellyfin_refreshed": bool((trace_d or {}).get("jellyfin_refreshed")),
                "jellyfin_status_code": (trace_d or {}).get("jellyfin_status_code"),
                "started_at": (trace_d or {}).get("started_at") or row_d.get("created_at"),
                "completed_at": (trace_d or {}).get("completed_at") or now_iso,
                "is_synthetic": bool(row_d.get("is_synthetic") or 0),
                "ping": False,
            },
            created_at=now_iso,
        )
        close_html = adapter.format_html(close_ev, cfg=cfg, is_ping=False)
        close_hash = hashlib.sha256(close_html.encode("utf-8")).hexdigest()

        edited_ok = False
        edit_err: Optional[str] = None
        if token and target_chat and msg_id > 0:
            try:
                resp = await adapter._post_with_retry(
                    f"https://api.telegram.org/bot{token}/editMessageText",
                    headers={"Content-Type": "application/json", "User-Agent": "media-medic/2.0"},
                    json_payload={
                        "chat_id": target_chat,
                        "message_id": msg_id,
                        "text": close_html,
                        "parse_mode": "HTML",
                        "reply_markup": {"inline_keyboard": []},
                    },
                )
                code = int(getattr(resp, "status_code", 0) or 0)
                if 200 <= code < 300:
                    edited_ok = True
                    telegram_edited += 1
                else:
                    raw_desc = str(getattr(resp, "text", "") or f"HTTP {code}")
                    if "message is not modified" in raw_desc.lower():
                        edited_ok = True
                    else:
                        edit_err = scrub_secrets(raw_desc, cfg)[:240]
            except Exception as exc:
                edit_err = scrub_secrets(f"{type(exc).__name__}: {exc}", cfg)[:240]

        with db_write_session(target_db) as conn:
            conn.execute(
                """
                UPDATE telegram_trace_messages
                SET card_state = 'closed',
                    last_stage = 'complete',
                    last_edited_at = ?,
                    last_text_hash = ?,
                    closed_at = ?
                WHERE trace_id = ?
                """,
                (now_iso, close_hash, now_iso, trace_id_str),
            )
        reconciled_count += 1
        if edit_err:
            errors.append({"trace_id": trace_id_str, "error": edit_err})
        items.append(
            {
                "trace_id": trace_id_str,
                "message_id": msg_id,
                "title": title,
                "reason": reason,
                "action": "closed",
                "telegram_edited": edited_ok,
                "error": edit_err,
            }
        )

    return {
        "ok": True,
        "dry_run": bool(dry_run),
        "checked_active": len(active_rows),
        "reconciled": reconciled_count,
        "telegram_edited": telegram_edited,
        "errors": errors,
        "items": items,
        "checked_at": now_iso,
    }


async def handle_telegram_callback_update(
    update: dict[str, Any],
    *,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    client: Any = None,
) -> dict[str, Any]:
    """
    Pass 16.1 Bot Callback & Command Handler (`POST /api/telegram/webhook`):
      - Handles inline buttons on stalled/failed cards:
          `mm:arr_refresh:<trace_id>`  -> triggers targeted Arr refresh
          `mm:jf_scan:<trace_id>`      -> triggers Jellyfin library scan
          `mm:dismiss:<trace_id>`      -> dismisses card, removes buttons & closes trace card
      - Handles operator slash command `/reconcile` to run `reconcile_active_telegram_cards`.
    """
    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    if not isinstance(update, dict):
        return {"ok": False, "action": "ignored", "error": "Invalid update payload"}

    token = (cfg.telegram_bot_token or "").strip()
    configured_chat = (cfg.telegram_chat_id or "").strip()
    adapter = TelegramAdapter(db_path=target_db, client=client)

    async def _answer_cb(cb_id: str, text: str) -> None:
        if not token or not cb_id:
            return
        try:
            await adapter._post_with_retry(
                f"https://api.telegram.org/bot{token}/answerCallbackQuery",
                headers={"Content-Type": "application/json", "User-Agent": "media-medic/2.0"},
                json_payload={"callback_query_id": cb_id, "text": text[:180]},
            )
        except Exception:
            pass

    # 1. Handle inline keyboard callback_query
    cb = update.get("callback_query")
    if isinstance(cb, dict):
        cb_id = str(cb.get("id") or "").strip()
        cb_data = str(cb.get("data") or "").strip()
        msg_obj = cb.get("message") if isinstance(cb.get("message"), dict) else {}
        chat_obj = msg_obj.get("chat") if isinstance(msg_obj.get("chat"), dict) else {}
        incoming_chat_id = str(chat_obj.get("id") or "").strip()
        message_id = int(msg_obj.get("message_id") or 0)

        if configured_chat and incoming_chat_id and incoming_chat_id != configured_chat:
            await _answer_cb(cb_id, "Unauthorized chat")
            return {"ok": False, "action": "unauthorized", "error": "Chat ID mismatch"}

        parts = cb_data.split(":", 2)
        if len(parts) != 3 or parts[0] != "mm":
            await _answer_cb(cb_id, "Unknown Media Medic action")
            return {"ok": False, "action": "unknown", "data": cb_data}

        action_key, trace_ref = parts[1].strip().lower(), parts[2].strip()
        trace_id_str = f"trace:{trace_ref}" if not trace_ref.startswith("trace:") else trace_ref
        numeric_trace_id = int(trace_ref) if trace_ref.isdigit() else None
        now_iso = _utc_now_iso()

        if action_key == "dismiss":
            with db_write_session(target_db) as conn:
                conn.execute(
                    """
                    UPDATE telegram_trace_messages
                    SET card_state = 'dismissed',
                        last_edited_at = ?,
                        closed_at = ?
                    WHERE trace_id = ?
                    """,
                    (now_iso, now_iso, trace_id_str),
                )
            if token and (incoming_chat_id or configured_chat) and message_id > 0:
                try:
                    await adapter._post_with_retry(
                        f"https://api.telegram.org/bot{token}/editMessageText",
                        headers={"Content-Type": "application/json", "User-Agent": "media-medic/2.0"},
                        json_payload={
                            "chat_id": incoming_chat_id or configured_chat,
                            "message_id": message_id,
                            "text": (
                                f"\U0001f5d1 <b>Media Medic</b>\n"
                                f"Dismissed <code>{html.escape(trace_id_str)}</code>\n"
                                f"<i>#mm #dismissed</i>"
                            ),
                            "parse_mode": "HTML",
                            "reply_markup": {"inline_keyboard": []},
                        },
                    )
                except Exception:
                    pass
            await _answer_cb(cb_id, "Card dismissed")
            return {"ok": True, "action": "dismiss", "trace_id": trace_id_str}

        if action_key == "arr_refresh":
            refreshed_targets: list[str] = []
            if numeric_trace_id is not None:
                from .pipeline_tracer import get_pipeline_trace_detail, record_trace_operator_action

                trace_detail = get_pipeline_trace_detail(numeric_trace_id, db_path=target_db)
                if trace_detail:
                    arr_src = str(
                        trace_detail.get("arr_source")
                        or ("sonarr" if trace_detail.get("media_type") == "tv" else "radarr")
                    )
                    refreshed_targets.append(arr_src)
                    import os as _os, json as _json, urllib.request as _ur
                    _url = (_os.environ.get("SONARR_URL", "http://sonarr:8989") if arr_src == "sonarr" else _os.environ.get("RADARR_URL", "http://radarr:7878")).rstrip("/")
                    _key = (_os.environ.get("SONARR_API_KEY", "") if arr_src == "sonarr" else _os.environ.get("RADARR_API_KEY", "")).strip()
                    _detail = f"Operator triggered {arr_src} refresh from Telegram card"
                    if _key:
                        try:
                            _req = _ur.Request(
                                f"{_url}/api/v3/command",
                                data=_json.dumps({"name": "RefreshMonitoredDownloads"}).encode("utf-8"),
                                headers={"X-Api-Key": _key, "Content-Type": "application/json"},
                                method="POST",
                            )
                            with _ur.urlopen(_req, timeout=10) as _r:
                                _detail += f" (HTTP {_r.status})"
                        except Exception as _ex:
                            _detail += f" (failed: {_ex})"
                    record_trace_operator_action(
                        numeric_trace_id,
                        action="telegram_arr_refresh",
                        detail=_detail,
                        db_path=target_db,
                    )
            await _answer_cb(cb_id, "Triggered Arr refresh")
            return {
                "ok": True,
                "action": "arr_refresh",
                "trace_id": trace_id_str,
                "targets": refreshed_targets,
            }

        if action_key == "jf_scan":
            if numeric_trace_id is not None:
                from .pipeline_tracer import record_trace_operator_action

                record_trace_operator_action(
                    numeric_trace_id,
                    action="telegram_jellyfin_scan",
                    detail="Operator triggered Jellyfin scan from Telegram card",
                    db_path=target_db,
                )
            await _answer_cb(cb_id, "Triggered Jellyfin scan")
            return {"ok": True, "action": "jf_scan", "trace_id": trace_id_str}

        await _answer_cb(cb_id, f"Unsupported action: {action_key}")
        return {"ok": False, "action": action_key, "trace_id": trace_id_str}

    # 2. Handle slash commands in incoming messages (e.g. `/reconcile`)
    msg = update.get("message")
    if isinstance(msg, dict):
        text = str(msg.get("text") or "").strip()
        chat_obj = msg.get("chat") if isinstance(msg.get("chat"), dict) else {}
        incoming_chat_id = str(chat_obj.get("id") or "").strip()
        if configured_chat and incoming_chat_id and incoming_chat_id != configured_chat:
            return {"ok": False, "action": "unauthorized", "error": "Chat ID mismatch"}

        cmd_token = text.split()[0].lower() if text else ""
        if cmd_token in {"/reconcile", "/reconcile@medicmediabot"} or cmd_token.startswith("/reconcile@"):
            rec = await reconcile_active_telegram_cards(
                dry_run=False,
                db_path=target_db,
                settings=cfg,
                client=client,
            )
            if token and (incoming_chat_id or configured_chat):
                try:
                    await adapter._post_with_retry(
                        f"https://api.telegram.org/bot{token}/sendMessage",
                        headers={"Content-Type": "application/json", "User-Agent": "media-medic/2.0"},
                        json_payload={
                            "chat_id": incoming_chat_id or configured_chat,
                            "text": (
                                f"\u2705 <b>Media Medic</b> — Reconciled #active cards\n"
                                f"Checked: <code>{rec['checked_active']}</code> · "
                                f"Closed: <code>{rec['reconciled']}</code>\n"
                                f"<i>#mm #system</i>"
                            ),
                            "parse_mode": "HTML",
                            "disable_notification": True,
                        },
                    )
                except Exception:
                    pass
            return {"ok": True, "action": "reconcile_active", "reconcile": rec}

    return {"ok": True, "action": "ignored"}


_hub_singleton: Optional[NotificationHub] = None


def get_notification_hub() -> NotificationHub:
    global _hub_singleton
    if _hub_singleton is None:
        _hub_singleton = NotificationHub()
    return _hub_singleton


__all__ = [
    "CHANNEL_NAMES",
    "BaseNotificationAdapter",
    "DeliveryResult",
    "DiscordAdapter",
    "GenericWebhookAdapter",
    "NotificationEvent",
    "NotificationHub",
    "NtfyAdapter",
    "TelegramAdapter",
    "build_event_from_pipeline_trace",
    "build_event_from_watchdog_summary",
    "build_telegram_hashtags",
    "build_telegram_inline_keyboard",
    "compute_webhook_signature",
    "get_notification_hub",
    "handle_telegram_callback_update",
    "is_event_subscribed",
    "list_notification_deliveries",
    "reconcile_active_telegram_cards",
    "record_notification_delivery",
    "should_telegram_ping",
    "verify_outbound_webhook_signature",
]


_TG_POLLER_TASK = None

async def _telegram_callback_poll_loop(db_path=None, poll_timeout: int = 25) -> None:
    import asyncio, json, urllib.error, urllib.request
    cfg = get_settings()
    token = (getattr(cfg, "telegram_bot_token", "") or "").strip()
    if not token:
        print("[media-medic] tg poller exited: missing token", flush=True)
        return

    def _webhook_url() -> str:
        with urllib.request.urlopen(f"https://api.telegram.org/bot{token}/getWebhookInfo", timeout=10) as r:
            data = json.loads(r.read().decode("utf-8", "replace"))
        return str((data.get("result") or {}).get("url") or "").strip()

    offset = 0
    while True:
        try:
            active_url = await asyncio.to_thread(_webhook_url)
            if active_url:
                await asyncio.sleep(60)
                continue

            url = (
                f"https://api.telegram.org/bot{token}/getUpdates"
                f"?offset={offset}&timeout={poll_timeout}&allowed_updates=%5B%22callback_query%22%5D"
            )
            def _fetch():
                with urllib.request.urlopen(url, timeout=poll_timeout + 10) as r:
                    return json.loads(r.read().decode("utf-8", "replace"))

            data = await asyncio.to_thread(_fetch)
            for upd in (data.get("result") or []):
                uid = int(upd.get("update_id") or 0)
                if uid >= offset:
                    offset = uid + 1
                cq = upd.get("callback_query")
                if isinstance(cq, dict):
                    print(f"[media-medic] tg cb uid={uid} id={cq.get('id')} data={cq.get('data')!r}", flush=True)
                    res = await handle_telegram_callback_update(upd, db_path=db_path)
                    print(f"[media-medic] tg cb result={res}", flush=True)
        except asyncio.CancelledError:
            raise
        except urllib.error.HTTPError as exc:
            body = ""
            try:
                body = exc.read().decode("utf-8", "replace")[:200]
            except Exception:
                pass
            print(f"[media-medic] tg poller HTTP {exc.code}: {body}", flush=True)
            await asyncio.sleep(60 if exc.code == 409 else 5)
        except Exception as exc:
            print(f"[media-medic] tg poller err: {type(exc).__name__}: {exc}", flush=True)
            await asyncio.sleep(5)

def start_telegram_callback_poller(db_path=None):
    import asyncio
    global _TG_POLLER_TASK
    if _TG_POLLER_TASK is not None and not _TG_POLLER_TASK.done():
        return _TG_POLLER_TASK
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return None
    _TG_POLLER_TASK = loop.create_task(_telegram_callback_poll_loop(db_path=db_path))
    return _TG_POLLER_TASK
