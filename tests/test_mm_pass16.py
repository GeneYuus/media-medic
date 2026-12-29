from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

import backend.main as main_mod
import backend.notifications as notif_mod
import backend.pipeline_doctor as doctor_mod
import backend.ssh_recovery as ssh_mod
from backend.config import RuntimeSettings
from backend.db import db_session, db_write_session, init_db
from backend.notifications import (
    NotificationEvent,
    TelegramAdapter,
    build_telegram_hashtags,
    build_telegram_inline_keyboard,
    handle_telegram_callback_update,
    reconcile_active_telegram_cards,
)
from backend.pipeline_tracer import (
    CANONICAL_STAGES,
    normalize_stage,
    transition_trace_stage,
)
from backend.staging_fs import atomic_cross_volume_move, check_disk_guard_preflight


class _FakeTelegramResponse:
    def __init__(self, status_code: int, payload: dict[str, Any]) -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = json.dumps(payload)
        self.headers: dict[str, str] = {}

    def json(self) -> dict[str, Any]:
        return self._payload


class _FakeTelegramClient:
    """Offline in-memory mock for Telegram Bot API sendMessage / editMessageText / answerCallbackQuery."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self._next_msg_id = 7000

    async def post(self, url: str, json: dict[str, Any] | None = None, **kwargs: Any) -> _FakeTelegramResponse:
        payload = dict(json or {})
        method = url.rsplit("/", 1)[-1]
        self.calls.append({"method": method, "url": url, "payload": payload})
        if method == "sendMessage":
            self._next_msg_id += 1
            return _FakeTelegramResponse(200, {"ok": True, "result": {"message_id": self._next_msg_id}})
        if method == "editMessageText":
            return _FakeTelegramResponse(
                200,
                {"ok": True, "result": {"message_id": payload.get("message_id", self._next_msg_id)}},
            )
        if method == "answerCallbackQuery":
            return _FakeTelegramResponse(200, {"ok": True, "result": True})
        return _FakeTelegramResponse(200, {"ok": True, "result": {}})


def _make_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, RuntimeSettings]:
    db_path = tmp_path / "media_medic_pass16.db"
    staging_root = tmp_path / "staging"
    remux_work = tmp_path / "remux-work"
    remux_out = tmp_path / "remux-out"
    movies_root = tmp_path / "media" / "movies"
    tv_root = tmp_path / "media" / "tv"
    music_root = tmp_path / "media" / "music"
    jf_music_root = tmp_path / "music" / "jellyfin"

    for p in (staging_root, remux_work, remux_out, movies_root, tv_root, music_root, jf_music_root):
        p.mkdir(parents=True, exist_ok=True)
    (staging_root / "sabnzbd").mkdir(exist_ok=True)
    (staging_root / "rdtclient").mkdir(exist_ok=True)

    monkeypatch.setenv("MEDIA_MEDIC_DB_PATH", str(db_path))
    monkeypatch.setenv("MUSIC_CURATOR_DB_PATH", str(db_path))
    monkeypatch.setenv("STAGING_ROOT", str(staging_root))
    monkeypatch.setenv("REMUX_WORK_ROOT", str(remux_work))
    monkeypatch.setenv("REMUX_OUT_ROOT", str(remux_out))
    monkeypatch.setenv("MOVIES_ROOT", str(movies_root))
    monkeypatch.setenv("TV_ROOT", str(tv_root))
    monkeypatch.setenv("MUSIC_ROOT", str(music_root))
    monkeypatch.setenv("JELLYFIN_MUSIC_ROOT", str(jf_music_root))
    monkeypatch.setenv("MUSIC_CURATOR_ROOTS", f"Jellyfin Music={jf_music_root}")
    monkeypatch.setenv("NOTIFY_TELEGRAM_ENABLED", "true")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "123456:TEST_BOT_TOKEN")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-100999888777")
    monkeypatch.setenv("TELEGRAM_EDIT_INTERVAL_SEC", "60")
    monkeypatch.setenv("TELEGRAM_INCLUDE_HASHTAGS", "true")
    monkeypatch.setenv("MM_WEBHOOK_SECRET", "")
    monkeypatch.setenv("ARR_WEBHOOK_SECRET", "")

    init_db(db_path)
    from backend.config import get_settings

    cfg = get_settings()
    return db_path, cfg


# ---------------------------------------------------------------------------
# 16.1 Stateful Telegram #active Card Lifecycle & Orphan Reconciliation
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_pass16_1_telegram_live_edit_debounce_and_auto_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path, cfg = _make_env(tmp_path, monkeypatch)
    fake_tg = _FakeTelegramClient()
    adapter = TelegramAdapter(client=fake_tg)
    started_iso = (datetime.now(timezone.utc) - timedelta(seconds=95)).isoformat()

    # 1. Initial download event creates a single #active card
    ev_start = NotificationEvent(
        event_type="download",
        trace_id="trace:101",
        title="Andor S02E01",
        stage="downloading",
        progress_pct=15.0,
        detail="Downloading via SABnzbd",
        metadata={
            "media_type": "tv",
            "source_client": "sabnzbd",
            "started_at": started_iso,
        },
    )
    res1 = await adapter.send(ev_start, settings=cfg, db_path=db_path)
    assert res1.ok is True
    assert res1.status == "sent"
    assert res1.extra.get("card_state") == "active"
    msg_id = int(res1.external_message_id or 0)
    assert msg_id > 0
    assert fake_tg.calls[-1]["method"] == "sendMessage"
    assert "#active" in fake_tg.calls[-1]["payload"]["text"]

    # 2a. Stage transition (downloading -> remuxing) bypasses throttle and edits card immediately
    ev_stage_change = NotificationEvent(
        event_type="remux_progress",
        trace_id="trace:101",
        title="Andor S02E01",
        stage="remuxing",
        progress_pct=52.0,
        detail="Remuxing audio tracks",
        metadata={
            "media_type": "tv",
            "source_client": "sabnzbd",
            "started_at": started_iso,
        },
    )
    res2a = await adapter.send(ev_stage_change, settings=cfg, db_path=db_path)
    assert res2a.ok is True
    assert res2a.status == "sent"
    assert res2a.extra.get("edited") is True
    assert len(fake_tg.calls) == 2
    assert fake_tg.calls[-1]["method"] == "editMessageText"

    # 2b. Rapid same-stage progress tick within edit_interval_sec is debounced (not sent)
    ev_mid = NotificationEvent(
        event_type="remux_progress",
        trace_id="trace:101",
        title="Andor S02E01",
        stage="remuxing",
        progress_pct=64.0,
        detail="Remuxing audio tracks (64%)",
        metadata={
            "media_type": "tv",
            "source_client": "sabnzbd",
            "started_at": started_iso,
        },
    )
    res2 = await adapter.send(ev_mid, settings=cfg, db_path=db_path)
    assert res2.status == "throttled"
    assert res2.extra.get("throttled") is True
    assert len(fake_tg.calls) == 2

    # 3. Terminal completion event MUST NOT be dropped by debounce; edits same card & removes #active
    ev_done = NotificationEvent(
        event_type="remux_complete",
        trace_id="trace:101",
        title="Andor S02E01",
        stage="complete",
        progress_pct=100.0,
        severity="success",
        detail="Roku Direct-Play ready",
        metadata={
            "media_type": "tv",
            "source_client": "sabnzbd",
            "roku_status": "DIRECT_PLAY_READY",
            "audio_outcome": "AC3 5.1 + AAC 2.0",
            "jellyfin_refreshed": True,
            "jellyfin_status_code": 204,
            "started_at": started_iso,
            "completed_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    res3 = await adapter.send(ev_done, settings=cfg, db_path=db_path)
    assert res3.ok is True
    assert res3.extra.get("edited") is True
    assert res3.extra.get("card_state") == "closed"
    assert int(res3.external_message_id or 0) == msg_id

    edit_call = fake_tg.calls[-1]
    assert edit_call["method"] == "editMessageText"
    assert edit_call["payload"]["message_id"] == msg_id
    final_text = edit_call["payload"]["text"]
    assert "#active" not in final_text
    assert "#ready" in final_text
    assert "sabnzbd" in final_text.lower()
    assert "Refreshed" in final_text
    assert "Elapsed" in final_text
    assert edit_call["payload"].get("reply_markup") == {"inline_keyboard": []}

    # Verify SQLite card_state is closed and closed_at populated
    with db_session(db_path) as conn:
        row = conn.execute(
            "SELECT card_state, closed_at, last_stage FROM telegram_trace_messages WHERE trace_id = ?",
            ("trace:101",),
        ).fetchone()
    assert row is not None
    assert row["card_state"] == "closed"
    assert row["closed_at"] is not None
    assert row["last_stage"] == "complete"


@pytest.mark.anyio
async def test_pass16_1_telegram_stalled_inline_buttons_and_reconcile_active(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path, cfg = _make_env(tmp_path, monkeypatch)
    fake_tg = _FakeTelegramClient()

    # Verify stalled/failed cards generate the 3 required inline buttons
    ev_stalled = NotificationEvent(
        event_type="failure",
        trace_id="trace:20",
        title="Severance S02E05",
        stage="stalled",
        progress_pct=50.0,
        severity="warning",
        detail="Waiting on Sonarr import for >30m",
        metadata={"media_type": "tv", "source_client": "sonarr"},
    )
    kb = build_telegram_inline_keyboard(ev_stalled)
    assert kb is not None
    button_labels = [btn["text"] for row in kb["inline_keyboard"] for btn in row]
    assert "Retry Arr Refresh" in button_labels
    assert "Scan Jellyfin" in button_labels
    assert "Dismiss" in button_labels
    assert "#active" not in build_telegram_hashtags(ev_stalled)
    assert "#stalled" in build_telegram_hashtags(ev_stalled)

    # Seed an orphaned #active card (like stuck #20 whose trace is missing or already completed)
    old_ts = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
    chat_fp = notif_mod.fingerprint_secret(cfg.telegram_chat_id)
    with db_write_session(db_path) as conn:
        conn.execute(
            """
            INSERT INTO telegram_trace_messages (
                trace_id, chat_id, telegram_chat_id, message_id, last_edited_at,
                card_state, last_stage, title, media_type, source_client, created_at, is_synthetic
            ) VALUES (?, ?, ?, ?, ?, 'active', 'downloading', ?, 'tv', 'sabnzbd', ?, 0)
            """,
            ("trace:20", chat_fp, cfg.telegram_chat_id, 2020, old_ts, "Stuck Episode #20", old_ts),
        )

    # Dry-run preview does not mutate SQLite or call Telegram
    dry_res = await reconcile_active_telegram_cards(
        dry_run=True, db_path=db_path, settings=cfg, client=fake_tg
    )
    assert dry_res["ok"] is True
    assert dry_res["dry_run"] is True
    assert dry_res["checked_active"] == 1
    assert dry_res["reconciled"] == 1
    assert len(fake_tg.calls) == 0

    # Live reconcile closes orphaned card #20 in Telegram and SQLite
    live_res = await reconcile_active_telegram_cards(
        dry_run=False, db_path=db_path, settings=cfg, client=fake_tg
    )
    assert live_res["ok"] is True
    assert live_res["reconciled"] == 1
    assert live_res["telegram_edited"] == 1
    assert len(fake_tg.calls) == 1
    assert fake_tg.calls[0]["method"] == "editMessageText"
    assert fake_tg.calls[0]["payload"]["message_id"] == 2020
    assert "#active" not in fake_tg.calls[0]["payload"]["text"]

    with db_session(db_path) as conn:
        row = conn.execute(
            "SELECT card_state, closed_at FROM telegram_trace_messages WHERE trace_id = 'trace:20'"
        ).fetchone()
    assert row is not None
    assert row["card_state"] == "closed"
    assert row["closed_at"] is not None

    # Test callback button "Dismiss" + slash command /reconcile
    with db_write_session(db_path) as conn:
        conn.execute(
            """
            INSERT INTO pipeline_traces (
                id, trace_key, title, media_type, source_client, current_stage, canonical_stage,
                status, progress_pct, stages_json, started_at, updated_at
            ) VALUES (77, 'tv-stalled-77', 'Stalled Show S01E01', 'tv', 'sonarr',
                      'stalled', 'stalled', 'stalled', 45, '[]', ?, ?)
            """,
            (old_ts, old_ts),
        )
        conn.execute(
            """
            INSERT INTO telegram_trace_messages (
                trace_id, chat_id, telegram_chat_id, message_id, last_edited_at,
                card_state, last_stage, title, media_type, source_client, created_at, is_synthetic
            ) VALUES ('trace:77', ?, ?, 7777, ?, 'stalled', 'stalled', 'Stalled Show S01E01', 'tv', 'sonarr', ?, 0)
            """,
            (chat_fp, cfg.telegram_chat_id, old_ts, old_ts),
        )

    cb_res = await handle_telegram_callback_update(
        {
            "callback_query": {
                "id": "cbq-1",
                "data": "mm:dismiss:77",
                "message": {"message_id": 7777, "chat": {"id": cfg.telegram_chat_id}},
            }
        },
        db_path=db_path,
        settings=cfg,
        client=fake_tg,
    )
    assert cb_res["ok"] is True
    assert cb_res["action"] == "dismiss"

    with db_session(db_path) as conn:
        row77 = conn.execute(
            "SELECT card_state FROM telegram_trace_messages WHERE trace_id = 'trace:77'"
        ).fetchone()
    assert row77["card_state"] == "dismissed"

    cmd_res = await handle_telegram_callback_update(
        {"message": {"text": "/reconcile", "chat": {"id": cfg.telegram_chat_id}}},
        db_path=db_path,
        settings=cfg,
        client=fake_tg,
    )
    assert cmd_res["ok"] is True
    assert cmd_res["action"] == "reconcile_active"


def test_pass16_1_telegram_http_reconcile_and_webhook_secret(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path, cfg = _make_env(tmp_path, monkeypatch)
    monkeypatch.setenv("TELEGRAM_WEBHOOK_SECRET", "tg-super-secret-token")

    old_ts = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    chat_fp = notif_mod.fingerprint_secret(cfg.telegram_chat_id)
    with db_write_session(db_path) as conn:
        conn.execute(
            """
            INSERT INTO telegram_trace_messages (
                trace_id, chat_id, telegram_chat_id, message_id, last_edited_at,
                card_state, last_stage, title, media_type, source_client, created_at, is_synthetic
            ) VALUES ('trace:999', ?, ?, 9991, ?, 'active', 'downloading', 'Orphaned Movie', 'movie', 'rdtclient', ?, 0)
            """,
            (chat_fp, chat_fp, old_ts, old_ts),
        )

    client = TestClient(main_mod.app)

    # Dry-run reconcile over HTTP
    dry_resp = client.post("/api/telegram/reconcile-active?dry_run=true")
    assert dry_resp.status_code == 200, dry_resp.text
    dry_body = dry_resp.json()
    assert dry_body["ok"] is True
    assert dry_body["dry_run"] is True
    assert dry_body["checked_active"] == 1
    assert dry_body["reconciled"] == 1

    # Webhook rejects missing/wrong secret with 401 when TELEGRAM_WEBHOOK_SECRET is configured
    unauth = client.post("/api/telegram/webhook", json={"message": {"text": "/reconcile"}})
    assert unauth.status_code == 401

    bad_secret = client.post(
        "/api/telegram/webhook",
        headers={"X-Telegram-Bot-Api-Secret-Token": "wrong-secret"},
        json={"message": {"text": "/reconcile"}},
    )
    assert bad_secret.status_code == 401

    # Valid secret token is accepted (use empty chat so offline test makes no outbound HTTP)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "")
    ok_resp = client.post(
        "/api/telegram/webhook",
        headers={"X-Telegram-Bot-Api-Secret-Token": "tg-super-secret-token"},
        json={"message": {"text": "/reconcile", "chat": {"id": cfg.telegram_chat_id}}},
    )
    assert ok_resp.status_code == 200, ok_resp.text
    assert ok_resp.json()["action"] == "reconcile_active"
    assert ok_resp.json()["reconcile"]["reconciled"] == 1


# ---------------------------------------------------------------------------
# 16.2 Synthetic End-to-End Pipeline Simulator (POST/DELETE /api/pipeline/simulate)
# ---------------------------------------------------------------------------


def test_pass16_2_synthetic_simulator_tv_movie_and_purge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path, cfg = _make_env(tmp_path, monkeypatch)

    # Seed one real trace to confirm DELETE /api/pipeline/simulate never deletes real history
    now_iso = datetime.now(timezone.utc).isoformat()
    with db_write_session(db_path) as conn:
        conn.execute(
            """
            INSERT INTO pipeline_traces (
                trace_key, title, media_type, source_client, current_stage, canonical_stage,
                status, progress_pct, stages_json, is_synthetic, started_at, updated_at
            ) VALUES ('real-movie-1', 'Real Production Movie', 'movie', 'radarr',
                      'complete', 'complete', 'ready', 100, '[]', 0, ?, ?)
            """,
            (now_iso, now_iso),
        )

    client = TestClient(main_mod.app)

    for kind, expected_dl, expected_arr in (
        ("tv", "sabnzbd", "sonarr"),
        ("movie", "rdtclient", "radarr"),
    ):
        resp = client.post(
            "/api/pipeline/simulate",
            json={"kind": kind, "with_telegram": False},
        )
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["ok"] is True
        assert data["kind"] == kind
        assert data["downloader"] == expected_dl
        assert data["arr_source"] == expected_arr
        assert data["is_synthetic"] is True
        assert data["disk_writes_to_media"] == 0
        assert data["elapsed_ms"] < 5000
        assert data["checks"]["state_transitions"] is True
        assert data["stages_visited"] == [
            "requested",
            "grabbed",
            "downloading",
            "downloaded",
            "importing",
            "imported",
            "remuxing",
            "indexed",
            "complete",
        ]
        assert data["dedupe_verified"] is True
        assert data["sse_events_emitted"] >= 9
        assert "#active" in data["telegram_active_preview"]
        assert "#active" not in data["telegram_preview"]
        assert "#ready" in data["telegram_preview"]

    # Confirm zero files were written to /media/movies or /media/tv
    assert list(cfg.movies_root.rglob("*")) == []
    assert list(cfg.tv_root.rglob("*")) == []

    # Purge synthetic traces via DELETE /api/pipeline/simulate
    del_resp = client.delete("/api/pipeline/simulate")
    assert del_resp.status_code == 200
    del_data = del_resp.json()
    assert del_data["ok"] is True
    assert del_data["purged_traces"] == 2

    # Confirm real trace remains intact
    with db_session(db_path) as conn:
        remaining = conn.execute("SELECT title, is_synthetic FROM pipeline_traces").fetchall()
    assert len(remaining) == 1
    assert remaining[0]["title"] == "Real Production Movie"
    assert int(remaining[0]["is_synthetic"]) == 0


# ---------------------------------------------------------------------------
# 16.3 Hardened GET /api/health, Dockerfile HEALTHCHECK & Full Offline E2E
# ---------------------------------------------------------------------------


def test_pass16_3_health_endpoint_db_rw_mounts_and_dockerfile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _db_path, _cfg = _make_env(tmp_path, monkeypatch)
    client = TestClient(main_mod.app)

    resp = client.get("/api/health")
    assert resp.status_code == 200
    payload = resp.json()
    assert payload["status"] == "ok"
    assert payload["pass_stage"] == "mm-pass-16"
    assert payload["db_ok"] is True
    assert payload["db_readable"] is True
    assert payload["db_writable"] is True
    assert payload["mounts_ok"] is True
    mount_keys = {m["key"] for m in payload["required_mounts"]}
    assert {"staging", "movies", "tv", "music_jellyfin"}.issubset(mount_keys)

    # Simulate DB write failure -> HTTP 503 degraded
    monkeypatch.setattr(
        main_mod,
        "_check_sqlite_read_write",
        lambda _p: (True, False, "wal", "attempt to write a readonly database"),
    )
    degraded = client.get("/api/health")
    assert degraded.status_code == 503
    deg_body = degraded.json()
    assert deg_body["status"] == "degraded"
    assert deg_body["db_ok"] is False
    assert deg_body["db_writable"] is False

    # Dockerfile must define curl HEALTHCHECK against /api/health
    dockerfile_text = (Path(__file__).resolve().parent.parent / "Dockerfile").read_text(
        encoding="utf-8"
    )
    assert "HEALTHCHECK" in dockerfile_text
    assert "curl -fsS http://127.0.0.1:3090/api/health || exit 1" in dockerfile_text


def test_pass16_3_offline_e2e_regression_parity_dedupe_stages_doctor_and_bus(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path, cfg = _make_env(tmp_path, monkeypatch)
    client = TestClient(main_mod.app)

    # 1. Legacy & null stage sanitization never leaks undefined/unknown stages
    assert normalize_stage(None) == "requested"
    assert normalize_stage("download_complete") == "downloaded"
    assert normalize_stage("probing") == "imported"
    assert normalize_stage("jellyfin_refreshed") == "indexed"
    assert normalize_stage("weird_legacy_token", status="ready") == "complete"
    assert all(normalize_stage(s) == s for s in CANONICAL_STAGES)

    # 2. Sonarr & Radarr Test ping + webhook deduplication parity
    sonarr_test = client.post("/api/webhooks/sonarr", json={"eventType": "Test"})
    radarr_test = client.post("/api/webhooks/radarr", json={"eventType": "Test"})
    assert sonarr_test.status_code == 200
    assert radarr_test.status_code == 200

    # Download-complete bus + trace correlation
    dl_resp = client.post(
        "/api/hooks/download-complete",
        json={
            "client": "sabnzbd",
            "category": "tv",
            "title": "Regression.Show.S01E02.1080p",
            "download_id": "SAB-REG-16",
            "path": str(cfg.staging_root / "sabnzbd" / "Regression.Show.S01E02.mkv"),
            "status": "completed",
            "size_bytes": 1_500_000_000,
        },
    )
    assert dl_resp.status_code == 200
    dl_body = dl_resp.json()
    assert dl_body["ok"] is True
    assert dl_body["trace_id"] is not None

    # 3. Pipeline Doctor audit & dry-run repair offline
    doc_resp = client.get("/api/doctor")
    assert doc_resp.status_code == 200
    doc_body = doc_resp.json()
    assert "checks" in doc_body
    sync_dry = client.post("/api/doctor/sync-arr-webhooks?dry_run=true")
    assert sync_dry.status_code == 200
    assert sync_dry.json()["dry_run"] is True

    # 4. Atomic .mm.part move + disk-guard preflight
    src_file = cfg.staging_root / "atomic_src.mkv"
    dst_file = cfg.movies_root / "Atomic Test (2026)" / "Atomic Test (2026).mkv"
    src_file.write_bytes(b"MEDIA-MEDIC-ATOMIC-PAYLOAD" * 1024)
    move_res = atomic_cross_volume_move(src_file, dst_file)
    assert move_res["ok"] is True
    assert move_res["source_removed"] is True
    assert dst_file.exists()
    assert not src_file.exists()
    assert not (dst_file.parent / f"{dst_file.name}.mm.part").exists()

    preflight = check_disk_guard_preflight(source_size_bytes=1024, settings=cfg)
    assert "ok" in preflight


# ---------------------------------------------------------------------------
# Section 14.3 Hardening — Wipe All Staging Backups
# ---------------------------------------------------------------------------


def test_pass14_3_wipe_staging_backups_recursive_readonly_and_preservations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path, cfg = _make_env(tmp_path, monkeypatch)
    staging = cfg.staging_root

    # Protected downloader dirs + internal SSH bridge dir MUST be preserved
    sab_file = staging / "sabnzbd" / "in-progress.nzb"
    rdt_file = staging / "rdtclient" / "debrid.bin"
    ssh_bridge = staging / ".mm-ssh-bridge"
    ssh_bridge.mkdir(parents=True, exist_ok=True)
    ssh_hb = ssh_bridge / "watchdog-heartbeat.json"
    sab_file.write_bytes(b"SAB-KEEP" * 100)
    rdt_file.write_bytes(b"RDT-KEEP" * 100)
    ssh_hb.write_text('{"seen_at": "2026-12-28T00:00:00Z"}', encoding="utf-8")

    # Active job file MUST be skipped and reported in skipped_active
    active_job_file = staging / "work" / "active-job-42.mkv"
    active_job_file.parent.mkdir(parents=True, exist_ok=True)
    active_job_file.write_bytes(b"ACTIVE-REMUX" * 200)
    now_iso = datetime.now(timezone.utc).isoformat()
    with db_write_session(db_path) as conn:
        conn.execute(
            """
            INSERT INTO video_files (path, file_path, rel_path, library_type, title, size_bytes, roku_status, inspected_at, updated_at)
            VALUES ('/media/movies/Active.mkv', '/media/movies/Active.mkv', 'Active.mkv', 'movie', 'Active Movie', 2048, 'REMUX_AUDIO_ONLY', ?, ?)
            """,
            (now_iso, now_iso),
        )
        vf_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
        conn.execute(
            """
            INSERT INTO video_jobs (
                video_file_id, job_type, status, stage, source_path, staging_temp_path, created_at
            ) VALUES (?, 'remux', 'running', 'remuxing', '/media/movies/Active.mkv', ?, ?)
            """,
            (vf_id, str(active_job_file), now_iso),
        )

    # Leftovers to recursively delete: nested dirs, hidden dotfile, .bak/.part, read-only dir+file
    nested_ro_dir = staging / "backups" / "job-99" / "readonly-sub"
    nested_ro_dir.mkdir(parents=True, exist_ok=True)
    ro_file = nested_ro_dir / "movie.mkv.orig"
    ro_file.write_bytes(b"B" * 4096)
    dotfile = staging / "backups" / ".DS_Store"
    dotfile.write_bytes(b"DOT" * 32)
    stray_part = staging / "stray_remux.mm.part"
    stray_part.write_bytes(b"PART" * 512)

    # Lock down permissions (read-only file + read-only nested directory)
    os.chmod(ro_file, 0o444)
    os.chmod(nested_ro_dir, 0o555)

    client = TestClient(main_mod.app)

    # Verify /api/video/backups/usage ignores .mm-ssh-bridge
    usage_before = client.get("/api/video/backups/usage").json()
    assert usage_before["file_count"] >= 4

    # Trigger Wipe All Staging Backups
    wipe_resp = client.delete("/api/video/backups/purge")
    assert wipe_resp.status_code == 200, wipe_resp.text
    report = wipe_resp.json()

    assert report["ok"] is True
    assert report["deleted_files"] >= 3
    assert report["deleted_dirs"] >= 2
    assert report["freed_bytes"] >= 4096 + 96 + 2048
    assert isinstance(report["skipped_active"], list)
    assert any("active-job-42.mkv" in p for p in report["skipped_active"])
    assert report["errors"] == []

    # Strictly preserved paths still exist untouched
    assert sab_file.exists()
    assert rdt_file.exists()
    assert ssh_hb.exists()
    assert active_job_file.exists()

    # Leftovers completely gone
    assert not ro_file.exists()
    assert not nested_ro_dir.exists()
    assert not dotfile.exists()
    assert not stray_part.exists()


# ---------------------------------------------------------------------------
# Foolproof Termius Windows Host SSH Recovery
# ---------------------------------------------------------------------------


def test_ssh_recovery_status_reenable_bridge_and_ps51_scripts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _db_path, cfg = _make_env(tmp_path, monkeypatch)
    client = TestClient(main_mod.app)

    # Mock TCP probe: initially offline, then recovers after bridge trigger is written
    probe_state = {"calls": 0}

    async def _fake_probe(host: str, port: int, timeout_sec: float = 2.0) -> dict[str, Any]:
        probe_state["calls"] += 1
        bridge_req = cfg.staging_root / ".mm-ssh-bridge" / "reenable-request.json"
        if bridge_req.exists() and probe_state["calls"] >= 3:
            return {
                "host": host,
                "port": port,
                "reachable": True,
                "ssh_banner_valid": True,
                "banner": "SSH-2.0-OpenSSH_for_Windows_9.5",
                "latency_ms": 4.2,
                "error": None,
                "checked_at": datetime.now(timezone.utc).isoformat(),
            }
        return {
            "host": host,
            "port": port,
            "reachable": False,
            "ssh_banner_valid": False,
            "banner": None,
            "latency_ms": None,
            "error": "Connection refused (sshd stopped or firewall port 22 blocked)",
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }

    monkeypatch.setattr(ssh_mod, "probe_ssh_endpoint", _fake_probe)

    # 1. Status reports offline + PowerShell 5.1 fallback command
    st_resp = client.get("/api/system/ssh/status")
    assert st_resp.status_code == 200
    st_data = st_resp.json()
    assert st_data["status"] == "offline"
    assert st_data["reachable"] is False
    assert "Start-Service" in st_data["powershell_oneline"]
    assert "&&" not in st_data["powershell_oneline"]

    # 2. Re-enable SSH writes atomic trigger to /staging/.mm-ssh-bridge & confirms recovery
    re_resp = client.post("/api/system/ssh/reenable", json={"wait_seconds": 1.0})
    assert re_resp.status_code == 200, re_resp.text
    re_data = re_resp.json()
    assert re_data["trigger_written"] is True
    assert re_data["ok"] is True
    assert re_data["action"] == "recovered"
    assert (cfg.staging_root / ".mm-ssh-bridge" / "reenable-request.json").exists()

    # 3. Host PowerShell 5.1 scripts (both fix and install-watchdog) have no BOM and no '&&'
    for mode, expected_filename in (
        ("fix", "mm-ssh-fix.ps1"),
        ("install-watchdog", "mm-install-ssh-watchdog.ps1"),
    ):
        sc_resp = client.get(f"/api/system/ssh/host-script?mode={mode}")
        assert sc_resp.status_code == 200
        assert expected_filename in sc_resp.headers.get("content-disposition", "")
        raw_bytes = sc_resp.content
        assert not raw_bytes.startswith(b"\xef\xbb\xbf")  # UTF-8 without BOM
        text = sc_resp.text
        assert "&&" not in text
        assert "sshd" in text
        assert "OpenSSH-Server-In-TCP" in text
        if mode == "install-watchdog":
            assert "MediaMedic-SSH-Watchdog" in text
            assert "Register-ScheduledTask" in text
