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
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Optional

from fastapi import APIRouter, Query
from fastapi.responses import StreamingResponse

from .config import get_settings

router = APIRouter(prefix="/api/webhooks", tags=["webhooks-live"])
RUNTIME_SETTINGS_FILE = "runtime_settings.json"
BOOL_PERSIST_MAP: dict[str, str] = {
    "arr_auto_remux_on_import": "ARR_AUTO_REMUX_ON_IMPORT",
    "keep_lossless_audio_default": "KEEP_LOSSLESS_AUDIO_DEFAULT",
    "always_use_staging": "ALWAYS_USE_STAGING",
    "external_enrichment_default": "EXTERNAL_ENRICHMENT_DEFAULT",
    "relocate_files_default": "RELOCATE_FILES_DEFAULT",
}
_notifier_lock = threading.Lock()
_notifier_started = False


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _resolve_db_path(db_path: Optional[Path] = None) -> Path:
    if db_path is not None:
        return Path(db_path)
    cfg = get_settings()
    cfg_path = getattr(cfg, "db_path", None)
    return Path(cfg_path) if cfg_path else Path(os.getenv("MUSIC_CURATOR_DB_PATH", "/data/music_curator.db"))


def _runtime_settings_path(db_path: Optional[Path] = None) -> Path:
    return _resolve_db_path(db_path).parent / RUNTIME_SETTINGS_FILE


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
    allowed = set(BOOL_PERSIST_MAP.values()) | {"FOREIGN_DEFAULT_AUDIO", "MM_STATUS_WEBHOOK_URL"}
    applied: dict[str, str] = {}
    for k, v in raw.items():
        if k in allowed and isinstance(v, str):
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
    changed = False
    for key, env_key in BOOL_PERSIST_MAP.items():
        if key in payload and isinstance(payload[key], bool):
            cur[env_key] = "true" if payload[key] else "false"
            changed = True
    if payload.get("foreign_default_audio") in {"original", "english"}:
        cur["FOREIGN_DEFAULT_AUDIO"] = str(payload["foreign_default_audio"])
        changed = True
    if "status_webhook_url" in payload and isinstance(payload["status_webhook_url"], str):
        cur["MM_STATUS_WEBHOOK_URL"] = payload["status_webhook_url"].strip()
        changed = True
    if changed:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(cur, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(tmp, path)
    return cur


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


def get_live_webhook_snapshot(db_path: Optional[Path] = None, limit: int = 20) -> dict[str, Any]:
    target = _resolve_db_path(db_path)
    cfg = get_settings()
    recent_events: list[dict[str, Any]] = []
    active_jobs: list[dict[str, Any]] = []
    recent_jobs: list[dict[str, Any]] = []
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
        finally:
            conn.close()
    return {
        "ok": True, "timestamp": _utc_now_iso(),
        "runtime": {
            "arr_auto_remux_on_import": cfg.arr_auto_remux_on_import,
            "keep_lossless_audio_default": cfg.keep_lossless_audio_default,
            "foreign_default_audio": cfg.foreign_default_audio,
            "always_use_staging": cfg.always_use_staging,
            "telegram_configured": bool(os.getenv("TELEGRAM_BOT_TOKEN", "").strip() and os.getenv("TELEGRAM_CHAT_ID", "").strip()),
            "status_webhook_url_configured": bool(os.getenv("MM_STATUS_WEBHOOK_URL", "").strip()),
        },
        "summary": summary, "active_jobs": active_jobs, "recent_jobs": recent_jobs, "recent_events": recent_events,
    }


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


def _tg_call(method: str, payload: dict[str, Any], timeout: float = 8.0) -> dict[str, Any]:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        return {"ok": False, "reason": "telegram_not_configured"}
    body = json.dumps({"chat_id": chat_id, **payload}).encode("utf-8")
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/{method}",
        data=body,
        headers={"Content-Type": "application/json", "User-Agent": "media-medic/2.0"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        return {"ok": False, "status_code": exc.code, "error": detail}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def dispatch_generic_webhook(url: str, event_name: str, data: dict[str, Any], timeout: float = 8.0) -> dict[str, Any]:
    clean = (url or "").strip()
    if not clean:
        return {"sent": False, "reason": "MM_STATUS_WEBHOOK_URL_empty"}
    summary = f"[Media Medic] {event_name}: {data.get('title') or data.get('file_path') or data.get('id')} -> {data.get('status') or data.get('action_taken')}"
    low = clean.lower()
    if "discord.com/api/webhooks" in low or "discordapp.com/api/webhooks" in low:
        body = json.dumps({"username": "Media Medic", "content": summary}).encode("utf-8")
        headers = {"Content-Type": "application/json", "User-Agent": "media-medic/2.0"}
    elif "ntfy" in low:
        body = summary.encode("utf-8")
        headers = {"Content-Type": "text/plain; charset=utf-8", "Title": "Media Medic", "User-Agent": "media-medic/2.0"}
    else:
        body = json.dumps({"service": "media-medic", "event": event_name, "summary": summary, "timestamp": _utc_now_iso(), "data": data}).encode("utf-8")
        headers = {"Content-Type": "application/json", "User-Agent": "media-medic/2.0"}
    req = urllib.request.Request(clean, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return {"sent": True, "status_code": resp.status}
    except Exception as exc:
        return {"sent": False, "error": str(exc)}


def _sse_frame(event_name: str, payload: dict[str, Any]) -> str:
    return f"event: {event_name}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n"


async def webhook_live_event_generator(db_path: Optional[Path] = None, poll_interval: float = 1.0, once: bool = False) -> AsyncIterator[str]:
    snap = get_live_webhook_snapshot(db_path=db_path, limit=15)
    yield _sse_frame("snapshot", snap)
    if once:
        return
    seen_ev = max((int(e["id"]) for e in snap["recent_events"] if e.get("id")), default=0)
    seen_jobs = {int(j["id"]): (j.get("status"), j.get("progress_pct"), j.get("stage"), j.get("error_message")) for j in snap["recent_jobs"] if j.get("id")}
    last_ka = time.monotonic()
    while True:
        await asyncio.sleep(max(0.25, poll_interval))
        cur = get_live_webhook_snapshot(db_path=db_path, limit=25)
        emitted = False
        for ev in reversed(cur["recent_events"]):
            eid = int(ev.get("id") or 0)
            if eid > seen_ev:
                seen_ev = eid
                yield _sse_frame("webhook", ev)
                emitted = True
        for job in reversed(cur["recent_jobs"]):
            jid = int(job.get("id") or 0)
            if not jid:
                continue
            sig = (job.get("status"), job.get("progress_pct"), job.get("stage"), job.get("error_message"))
            if seen_jobs.get(jid) != sig:
                seen_jobs[jid] = sig
                yield _sse_frame("job", job)
                emitted = True
        now = time.monotonic()
        if emitted:
            last_ka = now
        elif now - last_ka >= 15.0:
            yield f": keepalive {_utc_now_iso()}\n\n"
            last_ka = now


def _outbound_worker(db_path_fn: Callable[[], Path]) -> None:
    seeded = False
    seen_ev = 0
    seen_job_sig: dict[int, tuple[Any, ...]] = {}
    tg_cards: dict[int, dict[str, Any]] = {}
    while True:
        time.sleep(2.0)
        has_tg = bool(os.getenv("TELEGRAM_BOT_TOKEN", "").strip() and os.getenv("TELEGRAM_CHAT_ID", "").strip())
        hook_url = os.getenv("MM_STATUS_WEBHOOK_URL", "").strip()
        if not has_tg and not hook_url:
            seeded = False
            continue
        try:
            snap = get_live_webhook_snapshot(db_path=db_path_fn(), limit=25)
            if not seeded:
                seen_ev = max((int(e["id"]) for e in snap["recent_events"] if e.get("id")), default=0)
                seen_job_sig = {int(j["id"]): (j.get("status"), j.get("progress_pct"), j.get("stage"), j.get("error_message")) for j in snap["recent_jobs"] if j.get("id")}
                seeded = True
                continue
            for ev in reversed(snap["recent_events"]):
                eid = int(ev.get("id") or 0)
                if eid <= seen_ev:
                    continue
                seen_ev = eid
                ev_type = str(ev.get("event_type") or "").lower()
                action = str(ev.get("action_taken") or "")
                if ev_type == "test" or action.startswith("ignored_"):
                    continue
                if hook_url:
                    dispatch_generic_webhook(hook_url, "webhook", ev)
                if has_tg and not action.startswith("probed_and_enqueued_job:"):
                    _tg_call("sendMessage", {"text": _format_telegram_event(ev), "parse_mode": "HTML"})
            for job in reversed(snap["recent_jobs"]):
                jid = int(job.get("id") or 0)
                if not jid:
                    continue
                st = str(job.get("status") or "").lower()
                sig = (st, job.get("progress_pct"), job.get("stage"), job.get("error_message"))
                prev = seen_job_sig.get(jid)
                if prev == sig:
                    continue
                if hook_url and (prev is None or prev[0] != st):
                    dispatch_generic_webhook(hook_url, "job", job)
                if has_tg:
                    text = _format_telegram_job(job)
                    card = tg_cards.get(jid)
                    terminal = st in {"completed", "failed", "cancelled"}
                    now = time.monotonic()
                    if card is None:
                        res = _tg_call("sendMessage", {"text": text, "parse_mode": "HTML"})
                        mid = (res.get("result") or {}).get("message_id")
                        if mid:
                            tg_cards[jid] = {"mid": mid, "text": text, "ts": now}
                        seen_job_sig[jid] = sig
                    elif text != card["text"] and (terminal or (now - card["ts"]) >= 3.0):
                        _tg_call("editMessageText", {"message_id": card["mid"], "text": text, "parse_mode": "HTML"})
                        card["text"] = text
                        card["ts"] = now
                        seen_job_sig[jid] = sig
                        if terminal:
                            tg_cards.pop(jid, None)
                else:
                    seen_job_sig[jid] = sig
        except Exception:
            continue


def start_outbound_notifier(db_path_fn: Callable[[], Path]) -> None:
    global _notifier_started
    with _notifier_lock:
        if _notifier_started:
            return
        threading.Thread(target=_outbound_worker, args=(db_path_fn,), name="mm-webhook-notifier", daemon=True).start()
        _notifier_started = True


@router.get("/status")
def api_webhooks_status(limit: int = Query(20, ge=1, le=100)) -> dict[str, Any]:
    return get_live_webhook_snapshot(limit=limit)


@router.get("/live")
async def api_webhooks_live(poll_interval: float = Query(1.0, ge=0.25, le=10.0), once: bool = Query(False)) -> StreamingResponse:
    return StreamingResponse(
        webhook_live_event_generator(poll_interval=poll_interval, once=once),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )


@router.post("/notify/test")
def api_webhooks_notify_test(animate: bool = Query(True)) -> dict[str, Any]:
    out: dict[str, Any] = {}
    sample = {"id": 0, "video_file_id": 0, "title": "Live Remux Test", "origin_lang": "eng", "status": "running", "progress_pct": 40.0, "stage": "staging_remux"}
    res1 = _tg_call("sendMessage", {"text": _format_telegram_job(sample), "parse_mode": "HTML"})
    mid = (res1.get("result") or {}).get("message_id")
    if mid and animate:
        time.sleep(1.5)
        sample["status"] = "completed"
        sample["progress_pct"] = 100.0
        sample["stage"] = "swapped_ready"
        res2 = _tg_call("editMessageText", {"message_id": mid, "text": _format_telegram_job(sample), "parse_mode": "HTML"})
        out["telegram"] = {"ok": bool(res2.get("ok")), "message_id": mid, "animated_edit": True}
    else:
        out["telegram"] = res1
    hook_url = os.getenv("MM_STATUS_WEBHOOK_URL", "").strip()
    if hook_url:
        out["webhook"] = dispatch_generic_webhook(hook_url, "job", sample)
    return out
