from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from typing import Any, Callable, Optional
from unittest.mock import patch

try:
    from fastapi.testclient import TestClient
    from backend.main import app as fastapi_app
except ImportError:  # pragma: no cover - stdlib-only test environment fallback
    TestClient = None  # type: ignore[assignment]
    fastapi_app = None  # type: ignore[assignment]

from backend.arr_client import handle_radarr_webhook, handle_sonarr_webhook
from backend.config import (
    get_settings,
    redact_notification_config_for_api,
)
from backend.db import init_db
from backend.notifications import (
    DiscordAdapter,
    GenericWebhookAdapter,
    NotificationEvent,
    NotificationHub,
    NtfyAdapter,
    TelegramAdapter,
    build_event_from_watchdog_summary,
    list_notification_deliveries,
    verify_outbound_webhook_signature,
)
from backend.pipeline_tracer import (
    correlate_arr_import_started,
    record_remux_stage,
)
from backend.prowlarr_watchdog import (
    register_watchdog_event_listener,
    run_prowlarr_watchdog_sweep,
    unregister_watchdog_event_listener,
)
from backend.webhook_tracker import (
    EventHub,
    apply_runtime_settings_patch,
    get_event_hub,
    load_persisted_runtime_settings,
    webhook_live_event_generator,
)


class _MockResponse:
    def __init__(
        self,
        status_code: int = 200,
        json_data: Any = None,
        text: str = "",
        headers: Optional[dict[str, str]] = None,
    ) -> None:
        self.status_code = status_code
        self._json_data = json_data
        self.text = text if text else (json.dumps(json_data) if json_data is not None else "")
        self.headers = headers or {}

    def json(self) -> Any:
        if self._json_data is not None:
            return self._json_data
        return json.loads(self.text)


class _MockAsyncHttpClient:
    """In-memory async HTTP transport recorder (zero live network calls)."""

    def __init__(self, handler: Callable[[str, str, dict[str, Any]], _MockResponse]) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    async def post(
        self,
        url: str,
        *,
        headers: Optional[dict[str, str]] = None,
        json: Any = None,
        content: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> _MockResponse:
        call = {
            "method": "POST",
            "url": url,
            "headers": dict(headers or {}),
            "json": json,
            "content": content,
            "timeout": timeout,
        }
        self.calls.append(call)
        return self._handler("POST", url, call)

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[dict[str, str]] = None,
        json: Any = None,
        content: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> _MockResponse:
        call = {
            "method": method.upper(),
            "url": url,
            "headers": dict(headers or {}),
            "json": json,
            "content": content,
            "timeout": timeout,
        }
        self.calls.append(call)
        return self._handler(method.upper(), url, call)


def _base_secret_env(db_path: Path) -> dict[str, str]:
    return {
        "MEDIA_MEDIC_DB_PATH": str(db_path),
        "TELEGRAM_BOT_TOKEN": "123456789:AAFakeSecretTelegramBotTokenXYZ987",
        "TELEGRAM_CHAT_ID": "-1009988776655",
        "NOTIFY_TELEGRAM_ENABLED": "true",
        "TELEGRAM_EDIT_INTERVAL_SEC": "4.0",
        "TELEGRAM_SILENT_UPDATES": "true",
        "TELEGRAM_PING_ON_FAILURE": "true",
        "TELEGRAM_PING_ON_WATCHDOG": "true",
        "TELEGRAM_PING_ON_READY": "false",
        "TELEGRAM_INCLUDE_HASHTAGS": "true",
        "NTFY_URL": "https://ntfy.example.test",
        "NTFY_TOPIC": "supersecret-mm-topic-991",
        "NTFY_TOKEN": "tk_supersecret_ntfy_bearer_token_4421",
        "NOTIFY_NTFY_ENABLED": "true",
        "DISCORD_WEBHOOK_URL": "https://discord.com/api/webhooks/1122334455/SuperSecretDiscordWebhookTokenABC",
        "NOTIFY_DISCORD_ENABLED": "true",
        "MM_STATUS_WEBHOOK_URL": "https://hooks.example.test/status/SuperSecretWebhookPathToken99",
        "NOTIFY_WEBHOOK_ENABLED": "true",
        "ARR_WEBHOOK_SECRET": "SuperSecretHmacSigningKey2026!",
        "NOTIFY_ON_DOWNLOAD": "false",
        "NOTIFY_ON_DIRECT_PLAY_READY": "true",
        "NOTIFY_ON_REMUX_PROGRESS": "true",
        "NOTIFY_ON_REMUX_COMPLETE": "true",
        "NOTIFY_ON_FAILURE": "true",
        "NOTIFY_ON_WATCHDOG_SUSPEND": "true",
    }


class TestMMPass12NotificationsAndSSE(unittest.TestCase):
    def test_1_telegram_single_card_throttle_dedupe_restart_and_ping_policy(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)
            env = _base_secret_env(db_path)

            def _tg_handler(_method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
                if url.endswith("/sendMessage"):
                    return _MockResponse(200, {"ok": True, "result": {"message_id": 7701}})
                if url.endswith("/editMessageText"):
                    return _MockResponse(200, {"ok": True, "result": {"message_id": 7701}})
                return _MockResponse(404, {"ok": False, "description": "not found"})

            client = _MockAsyncHttpClient(_tg_handler)
            with patch.dict(os.environ, env, clear=False):
                cfg = get_settings()
                adapter = TelegramAdapter(db_path=db_path, client=client)

                # 1. Initial sendMessage (silent routine card with sortable hashtags)
                ev_start = NotificationEvent(
                    event_type="remux_progress",
                    trace_id="trace:42",
                    title="Andor S01E05",
                    stage="remuxing",
                    progress_pct=20.0,
                    detail="Transcoding audio to AC3 5.1 + AAC 2.0",
                    severity="info",
                    metadata={"media_type": "tv", "origin_lang": "eng"},
                )
                r1 = asyncio.run(adapter.send(ev_start, settings=cfg, db_path=db_path))
                self.assertTrue(r1.ok)
                self.assertEqual(r1.status, "sent")
                self.assertEqual(r1.external_message_id, "7701")
                self.assertEqual(len(client.calls), 1)
                self.assertTrue(client.calls[0]["url"].endswith("/sendMessage"))
                self.assertTrue(client.calls[0]["json"]["disable_notification"])
                self.assertIn("#mm", client.calls[0]["json"]["text"])
                self.assertIn("#tv", client.calls[0]["json"]["text"])
                self.assertIn("#remux", client.calls[0]["json"]["text"])
                self.assertNotIn("#ping", client.calls[0]["json"]["text"])

                # Verify SQLite persistence and zero plaintext chat_id
                conn = sqlite3.connect(str(db_path))
                row = conn.execute(
                    "SELECT trace_id, chat_id, message_id FROM telegram_trace_messages WHERE trace_id = 'trace:42'"
                ).fetchone()
                conn.close()
                self.assertIsNotNone(row)
                self.assertEqual(row[2], 7701)
                self.assertNotIn(env["TELEGRAM_CHAT_ID"], str(row[1]))

                # 2. Identical text is deduplicated (never triggers 400 message is not modified)
                r_dup = asyncio.run(adapter.send(ev_start, settings=cfg, db_path=db_path))
                self.assertTrue(r_dup.ok)
                self.assertEqual(r_dup.status, "skipped_unchanged")
                self.assertEqual(len(client.calls), 1)

                # 3. Rapid progress tick within 4.0s interval is throttled
                ev_mid = NotificationEvent(
                    event_type="remux_progress",
                    trace_id="trace:42",
                    title="Andor S01E05",
                    stage="remuxing",
                    progress_pct=55.0,
                    detail="Halfway done",
                    severity="info",
                    metadata={"media_type": "tv", "origin_lang": "eng"},
                )
                r_throt = asyncio.run(adapter.send(ev_mid, settings=cfg, db_path=db_path))
                self.assertTrue(r_throt.ok)
                self.assertEqual(r_throt.status, "throttled")
                self.assertEqual(len(client.calls), 1)

                # 4. Simulate container restart: brand-new adapter instance reads message_id from SQLite
                fresh_adapter = TelegramAdapter(db_path=db_path, client=client)
                ev_done = NotificationEvent(
                    event_type="remux_complete",
                    trace_id="trace:42",
                    title="Andor S01E05",
                    stage="ready",
                    progress_pct=100.0,
                    detail="Swapped and Jellyfin refreshed",
                    severity="success",
                    metadata={"media_type": "tv", "roku_status": "DIRECT_PLAY_READY", "jellyfin_refreshed": True},
                )
                r_done = asyncio.run(fresh_adapter.send(ev_done, settings=cfg, db_path=db_path))
                self.assertTrue(r_done.ok)
                self.assertEqual(r_done.status, "sent")
                self.assertEqual(len(client.calls), 2)
                self.assertTrue(client.calls[1]["url"].endswith("/editMessageText"))
                self.assertEqual(client.calls[1]["json"]["message_id"], 7701)
                self.assertIn("100.0%", client.calls[1]["json"]["text"])
                self.assertIn("#ready", client.calls[1]["json"]["text"])

                # 5. Failure on an existing card edits card AND sends a loud reply-linked ping
                ev_fail = NotificationEvent(
                    event_type="failure",
                    trace_id="trace:42",
                    title="Andor S01E05",
                    stage="failed",
                    progress_pct=55.0,
                    detail="FFmpeg exited with code 1",
                    severity="error",
                    metadata={"media_type": "tv"},
                )
                r_fail = asyncio.run(fresh_adapter.send(ev_fail, settings=cfg, db_path=db_path))
                self.assertTrue(r_fail.ok)
                self.assertTrue(r_fail.extra.get("ping_reply_sent"))
                self.assertEqual(len(client.calls), 4)
                self.assertTrue(client.calls[2]["url"].endswith("/editMessageText"))
                self.assertTrue(client.calls[3]["url"].endswith("/sendMessage"))
                self.assertFalse(client.calls[3]["json"]["disable_notification"])
                self.assertEqual(client.calls[3]["json"]["reply_to_message_id"], 7701)
                self.assertIn("#ping", client.calls[3]["json"]["text"])
                self.assertIn("#failed", client.calls[3]["json"]["text"])

    def test_2_telegram_html_escaping_and_429_retry_after(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)
            env = _base_secret_env(db_path)

            attempts = {"count": 0}
            slept: list[float] = []

            async def _fake_sleep(sec: float) -> None:
                slept.append(sec)

            def _handler(_method: str, _url: str, _call: dict[str, Any]) -> _MockResponse:
                attempts["count"] += 1
                if attempts["count"] == 1:
                    return _MockResponse(
                        429,
                        {"ok": False, "error_code": 429, "parameters": {"retry_after": 2}},
                        headers={"Retry-After": "2"},
                    )
                return _MockResponse(200, {"ok": True, "result": {"message_id": 8802}})

            client = _MockAsyncHttpClient(_handler)
            with patch.dict(os.environ, env, clear=False):
                cfg = get_settings()
                adapter = TelegramAdapter(db_path=db_path, client=client, sleep_fn=_fake_sleep)
                ev = NotificationEvent(
                    event_type="direct_play_ready",
                    trace_id="trace:escape-1",
                    title="Show [S01E05] <1080p> & More_Stuff",
                    stage="ready",
                    progress_pct=100.0,
                    detail="Audio <EAC3> & *clean* _tags_",
                    severity="success",
                    metadata={"media_type": "tv"},
                )
                res = asyncio.run(adapter.send(ev, settings=cfg, db_path=db_path))
                self.assertTrue(res.ok)
                self.assertEqual(attempts["count"], 2)
                self.assertEqual(slept, [2.0])
                sent_html = client.calls[1]["json"]["text"]
                self.assertIn("Show [S01E05] &lt;1080p&gt; &amp; More_Stuff", sent_html)
                self.assertIn("Audio &lt;EAC3&gt; &amp; *clean* _tags_", sent_html)
                self.assertNotIn("<1080p>", sent_html)

    def test_3_ntfy_discord_and_hmac_webhook_adapters_and_delivery_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)
            env = _base_secret_env(db_path)

            def _handler(_method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
                if "ntfy.example.test" in url:
                    return _MockResponse(200, {"id": "ntfy_msg_123"})
                if "discord.com" in url:
                    return _MockResponse(204, text="")
                if "hooks.example.test" in url:
                    return _MockResponse(200, {"received": True})
                return _MockResponse(500, {"error": "unexpected"})

            client = _MockAsyncHttpClient(_handler)
            with patch.dict(os.environ, env, clear=False):
                cfg = get_settings()
                ntfy = NtfyAdapter(db_path=db_path, client=client)
                discord = DiscordAdapter(db_path=db_path, client=client)
                webhook = GenericWebhookAdapter(db_path=db_path, client=client)

                ev_ready = NotificationEvent(
                    event_type="direct_play_ready",
                    trace_id="trace:901",
                    title="Dune Part Two (2024)",
                    stage="ready",
                    progress_pct=100.0,
                    detail="Direct Play ready on Roku & Jellyfin",
                    severity="success",
                    metadata={"media_type": "movie", "origin_lang": "eng", "roku_status": "DIRECT_PLAY_READY"},
                )

                r_ntfy = asyncio.run(ntfy.send(ev_ready, settings=cfg, db_path=db_path))
                r_disc = asyncio.run(discord.send(ev_ready, settings=cfg, db_path=db_path))
                r_hook = asyncio.run(webhook.send(ev_ready, settings=cfg, db_path=db_path))

                self.assertTrue(r_ntfy.ok)
                self.assertEqual(r_ntfy.external_message_id, "ntfy_msg_123")
                self.assertTrue(r_disc.ok)
                self.assertTrue(r_hook.ok)

                # Verify ntfy headers
                ntfy_call = client.calls[0]
                self.assertEqual(ntfy_call["headers"]["Priority"], "default")
                self.assertEqual(ntfy_call["headers"]["X-Sequence-ID"], "mm-trace-901")
                self.assertEqual(ntfy_call["headers"]["Authorization"], f"Bearer {env['NTFY_TOKEN']}")

                # Verify Discord emerald color-coded embed
                disc_call = client.calls[1]
                self.assertEqual(disc_call["json"]["embeds"][0]["color"], 0x10B981)
                self.assertEqual(disc_call["json"]["embeds"][0]["title"], "Dune Part Two (2024)")

                # Verify Generic Webhook schema_version=2 + HMAC-SHA256 signature
                hook_call = client.calls[2]
                raw_body: bytes = hook_call["content"]
                sig_hdr = hook_call["headers"]["X-MM-Signature-256"]
                self.assertTrue(sig_hdr.startswith("sha256="))
                self.assertTrue(verify_outbound_webhook_signature(raw_body, env["ARR_WEBHOOK_SECRET"], sig_hdr))
                parsed_body = json.loads(raw_body.decode("utf-8"))
                self.assertEqual(parsed_body["schema_version"], 2)
                self.assertEqual(parsed_body["event_type"], "direct_play_ready")
                self.assertEqual(parsed_body["trace_id"], "trace:901")

                # Verify all 3 deliveries persisted in notification_deliveries
                ledger = list_notification_deliveries(db_path=db_path, limit=20)
                self.assertEqual(ledger["total"], 3)
                channels_logged = {item["channel"] for item in ledger["items"]}
                self.assertEqual(channels_logged, {"ntfy", "discord", "webhook"})

    def test_4_prowlarr_watchdog_suspension_subscription_gating(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)
            env = _base_secret_env(db_path)
            env["PROWLARR_URL"] = "http://prowlarr.test:9696"
            env["PROWLARR_API_KEY"] = "prowlarr-secret-key-999"

            def _notif_handler(_method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
                if "api.telegram.org" in url:
                    return _MockResponse(200, {"ok": True, "result": {"message_id": 5510}})
                return _MockResponse(200, {"ok": True})

            notif_client = _MockAsyncHttpClient(_notif_handler)

            def _prowlarr_handler(method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
                if method == "GET" and url.endswith("/api/v1/indexer"):
                    return _MockResponse(
                        200,
                        [
                            {"id": 10, "name": "DeadTracker", "protocol": "torrent", "enable": True},
                            {"id": 11, "name": "NZBgeek", "protocol": "usenet", "enable": True},
                        ],
                    )
                if method == "POST" and url.endswith("/api/v1/indexer/test"):
                    return _MockResponse(525, {"message": "Cloudflare SSL handshake failed"})
                if method == "PUT" and "/api/v1/indexer/10" in url:
                    return _MockResponse(200, {"id": 10, "enable": False})
                if method == "POST" and url.endswith("/api/v1/command"):
                    return _MockResponse(201, {"id": 1})
                return _MockResponse(404, {})

            prowlarr_client = _MockAsyncHttpClient(_prowlarr_handler)
            hub = NotificationHub(db_path=db_path, client=notif_client)

            # Case 1: notify_on_watchdog_suspend=True -> sends loud Telegram ping + Amber Discord embed + High ntfy
            with patch.dict(os.environ, {**env, "NOTIFY_ON_WATCHDOG_SUSPEND": "true"}, clear=False):
                register_watchdog_event_listener(hub.handle_watchdog_update)
                try:
                    summary = asyncio.run(
                        run_prowlarr_watchdog_sweep(
                            db_path=db_path,
                            settings=get_settings(),
                            client=prowlarr_client,
                        )
                    )
                finally:
                    unregister_watchdog_event_listener(hub.handle_watchdog_update)

                self.assertEqual(summary["suspended_count"], 1)
                self.assertEqual(len(notif_client.calls), 4)
                tg_call = next(c for c in notif_client.calls if "api.telegram.org" in c["url"])
                self.assertFalse(tg_call["json"]["disable_notification"])
                self.assertIn("#watchdog", tg_call["json"]["text"])
                self.assertIn("#suspended", tg_call["json"]["text"])
                self.assertIn("#ping", tg_call["json"]["text"])

                disc_call = next(c for c in notif_client.calls if "discord.com" in c["url"])
                self.assertEqual(disc_call["json"]["embeds"][0]["color"], 0xF59E0B)

                ntfy_call = next(c for c in notif_client.calls if "ntfy.example.test" in c["url"])
                self.assertEqual(ntfy_call["headers"]["Priority"], "high")

            # Case 2: notify_on_watchdog_suspend=False -> completely silent
            notif_client.calls.clear()
            with patch.dict(os.environ, {**env, "NOTIFY_ON_WATCHDOG_SUSPEND": "false"}, clear=False):
                ev = build_event_from_watchdog_summary(summary)
                self.assertIsNotNone(ev)
                res = asyncio.run(hub.dispatch_event(ev, settings=get_settings(), db_path=db_path))
                self.assertEqual(res, {})
                self.assertEqual(len(notif_client.calls), 0)

    def test_5_sse_last_event_id_replay_ring_buffer_and_secret_scrubbing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)
            env = _base_secret_env(db_path)

            hub = EventHub(maxlen=200)
            with patch.dict(os.environ, env, clear=False):
                id1 = hub.publish("trace", {"title": "Item One", "stage": "probing"})
                id2 = hub.publish(
                    "trace",
                    {"title": "Item Two", "stage": "remuxing", "token": env["TELEGRAM_BOT_TOKEN"]},
                )
                id3 = hub.publish(
                    "watchdog",
                    {"status": "completed", "detail": f"leaked {env['NTFY_TOKEN']}"},
                )
                self.assertEqual((id1, id2, id3), (1, 2, 3))

                async def _collect(last_id: Optional[int]) -> list[str]:
                    frames: list[str] = []
                    async for frame in webhook_live_event_generator(
                        db_path=db_path,
                        once=True,
                        last_event_id=last_id,
                        hub=hub,
                    ):
                        frames.append(frame)
                    return frames

                # Reconnect with Last-Event-ID=1 -> replays events 2 and 3 only
                replayed_frames = asyncio.run(_collect(id1))
                self.assertEqual(len(replayed_frames), 2)
                joined = "".join(replayed_frames)
                self.assertIn("Item Two", joined)
                self.assertIn(f"id: {id2}", joined)
                self.assertIn(f"id: {id3}", joined)
                self.assertNotIn("Item One", joined)
                # Zero plaintext secrets in SSE stream
                self.assertNotIn(env["TELEGRAM_BOT_TOKEN"], joined)
                self.assertNotIn(env["NTFY_TOKEN"], joined)

                # Initial snapshot (?once=true, no Last-Event-ID) remains backwards-compatible
                snap_frames = asyncio.run(_collect(None))
                self.assertEqual(len(snap_frames), 1)
                lines = snap_frames[0].strip().splitlines()
                self.assertEqual(lines[0], "event: snapshot")
                self.assertTrue(lines[1].startswith("data: "))
                snap_payload = json.loads(lines[1][6:])
                self.assertTrue(snap_payload["ok"])
                self.assertEqual(snap_payload["runtime"]["telegram_configured"], True)
                self.assertNotIn(env["TELEGRAM_BOT_TOKEN"], snap_frames[0])

    def test_6_config_persistence_animated_test_and_zero_plaintext_secrets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)
            env = _base_secret_env(db_path)

            def _leaky_error_handler(_method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
                if "api.telegram.org" in url and url.endswith("/sendMessage"):
                    return _MockResponse(200, {"ok": True, "result": {"message_id": 9100}})
                if "api.telegram.org" in url and url.endswith("/editMessageText"):
                    return _MockResponse(200, {"ok": True, "result": {"message_id": 9100}})
                return _MockResponse(
                    500,
                    text=(
                        f"Upstream rejected {env['NTFY_TOKEN']} and "
                        f"{env['DISCORD_WEBHOOK_URL']} and {env['ARR_WEBHOOK_SECRET']}"
                    ),
                )

            mock_client = _MockAsyncHttpClient(_leaky_error_handler)
            test_hub = NotificationHub(
                db_path=db_path,
                client=mock_client,
                sleep_fn=lambda _s: asyncio.sleep(0),
            )

            with patch.dict(os.environ, env, clear=False):
                # 1. Redacted config contains zero plaintext secrets
                cfg_dict = redact_notification_config_for_api(get_settings())
                cfg_text = json.dumps(cfg_dict)
                for secret_key in (
                    "TELEGRAM_BOT_TOKEN",
                    "TELEGRAM_CHAT_ID",
                    "NTFY_TOKEN",
                    "NTFY_TOPIC",
                    "DISCORD_WEBHOOK_URL",
                    "MM_STATUS_WEBHOOK_URL",
                    "ARR_WEBHOOK_SECRET",
                ):
                    self.assertNotIn(env[secret_key], cfg_text, f"Leaked {secret_key} in redacted config")
                self.assertTrue(cfg_dict["telegram_configured"])
                self.assertTrue(cfg_dict["ntfy_configured"])
                self.assertTrue(cfg_dict["discord_configured"])
                self.assertTrue(cfg_dict["webhook_configured"])
                self.assertTrue(cfg_dict["hmac_signing_configured"])

                # 2. Persist runtime notification config to runtime_settings.json & reload
                apply_runtime_settings_patch(
                    db_path,
                    {
                        "notify_on_download": True,
                        "telegram_edit_interval_sec": 6.5,
                        "telegram_ping_on_ready": True,
                    },
                )
                self.assertTrue((db_path.parent / "runtime_settings.json").is_file())
                with patch.dict(os.environ, {"NOTIFY_ON_DOWNLOAD": "false", "TELEGRAM_EDIT_INTERVAL_SEC": "4.0"}):
                    load_persisted_runtime_settings(db_path)
                    reloaded = get_settings()
                    self.assertTrue(reloaded.notify_on_download)
                    self.assertEqual(reloaded.telegram_edit_interval_sec, 6.5)
                    self.assertTrue(reloaded.telegram_ping_on_ready)

                # 3. Animated live test across all channels (Telegram 40%->100% edit + leaky errors on others)
                test_res = asyncio.run(
                    test_hub.send_test_notification(
                        channel="all",
                        animate=True,
                        animate_delay_sec=0.0,
                        settings=get_settings(),
                        db_path=db_path,
                    )
                )
                self.assertTrue(test_res["results"]["telegram"]["ok"])
                self.assertTrue(test_res["results"]["telegram"]["animated_edit"])
                self.assertFalse(test_res["results"]["ntfy"]["ok"])
                res_text = json.dumps(test_res)
                for secret_key in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "NTFY_TOKEN", "DISCORD_WEBHOOK_URL", "ARR_WEBHOOK_SECRET"):
                    self.assertNotIn(env[secret_key], res_text)

                # 4. Delivery ledger API output & raw SQLite tables contain zero plaintext secrets
                ledger = list_notification_deliveries(db_path=db_path, limit=20, offset=0)
                self.assertGreaterEqual(ledger["total"], 4)
                ledger_text = json.dumps(ledger)
                conn = sqlite3.connect(str(db_path))
                raw_deliv = str(conn.execute("SELECT * FROM notification_deliveries").fetchall())
                raw_tg = str(conn.execute("SELECT * FROM telegram_trace_messages").fetchall())
                conn.close()
                for secret_key in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "NTFY_TOKEN", "DISCORD_WEBHOOK_URL", "ARR_WEBHOOK_SECRET"):
                    self.assertNotIn(env[secret_key], ledger_text)
                    self.assertNotIn(env[secret_key], raw_deliv)
                    self.assertNotIn(env[secret_key], raw_tg)

    def test_7_adapter_exceptions_never_fail_arr_webhooks_or_remux_pipeline(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)
            movies_dir = Path(td) / "movies"
            tv_dir = Path(td) / "tv"
            movies_dir.mkdir(parents=True, exist_ok=True)
            tv_dir.mkdir(parents=True, exist_ok=True)
            movie_file = movies_dir / "Example.Movie.2025.mkv"
            tv_file = tv_dir / "Example.Show.S01E01.mkv"
            movie_file.write_bytes(b"\x00" * 1024)
            tv_file.write_bytes(b"\x00" * 1024)

            def _exploding_handler(_method: str, _url: str, _call: dict[str, Any]) -> _MockResponse:
                raise TimeoutError("Simulated notification network timeout")

            exploding_client = _MockAsyncHttpClient(_exploding_handler)
            hub = NotificationHub(db_path=db_path, client=exploding_client)

            env = {
                **_base_secret_env(db_path),
                "MOVIES_ROOT": str(movies_dir),
                "TV_ROOT": str(tv_dir),
                "ARR_AUTO_REMUX_ON_IMPORT": "false",
            }

            async def _run_scenario() -> None:
                await hub.start(db_path=db_path, attach_listeners=True)
                try:
                    radarr_res = handle_radarr_webhook({"eventType": "Test"}, db_path=db_path)
                    sonarr_res = handle_sonarr_webhook({"eventType": "Test"}, db_path=db_path)
                    self.assertTrue(radarr_res["ok"])
                    self.assertTrue(sonarr_res["ok"])

                    trace = correlate_arr_import_started(
                        arr_source="sonarr",
                        title="Fault Tolerance Test S01E01",
                        file_path=str(tv_file),
                        media_type="tv",
                        db_path=db_path,
                    )
                    updated = record_remux_stage(
                        remux_job_id=501,
                        video_file_id=10,
                        title="Fault Tolerance Test S01E01",
                        file_path=str(tv_file),
                        media_type="tv",
                        stage="ready",
                        progress_pct=100.0,
                        db_path=db_path,
                    )
                    self.assertIsNotNone(updated)
                    self.assertEqual(updated["current_stage"], "ready")
                    self.assertIsNotNone(trace["id"])
                    await hub.flush(timeout=5.0)
                finally:
                    await hub.stop()

            with patch.dict(os.environ, env, clear=False):
                asyncio.run(_run_scenario())
                ledger = list_notification_deliveries(db_path=db_path, limit=20)
                self.assertGreaterEqual(ledger["total"], 1)
                self.assertTrue(all(item["status"] == "failed" for item in ledger["items"]))

    @unittest.skipIf(TestClient is None or fastapi_app is None, "FastAPI TestClient not installed")
    def test_8_fastapi_routes_and_resumable_pipeline_sse(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)
            env = _base_secret_env(db_path)

            def _ok_handler(_method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
                if "api.telegram.org" in url:
                    return _MockResponse(200, {"ok": True, "result": {"message_id": 9200}})
                return _MockResponse(200, {"ok": True})

            test_hub = NotificationHub(
                db_path=db_path,
                client=_MockAsyncHttpClient(_ok_handler),
                sleep_fn=lambda _s: asyncio.sleep(0),
            )
            ev_hub = get_event_hub()
            ev_hub.reset()
            try:
                with patch.dict(os.environ, env, clear=False), patch(
                    "backend.main.get_notification_hub", return_value=test_hub
                ):
                    id1 = ev_hub.publish("trace", {"title": "First", "stage": "probing"})
                    id2 = ev_hub.publish("trace", {"title": "Second", "stage": "ready"})

                    client = TestClient(fastapi_app)

                    r_sse = client.get("/api/pipeline/live?once=true", headers={"Last-Event-ID": str(id1)})
                    self.assertEqual(r_sse.status_code, 200)
                    self.assertIn("Second", r_sse.text)
                    self.assertIn(f"id: {id2}", r_sse.text)
                    self.assertNotIn("First", r_sse.text)

                    r_legacy = client.get("/api/webhooks/live?once=true")
                    self.assertEqual(r_legacy.status_code, 200)
                    self.assertIn("event: snapshot", r_legacy.text)

                    r_cfg = client.get("/api/notifications/config")
                    self.assertEqual(r_cfg.status_code, 200)
                    self.assertNotIn(env["TELEGRAM_BOT_TOKEN"], r_cfg.text)

                    r_patch = client.patch("/api/notifications/config", json={"notify_on_download": True})
                    self.assertEqual(r_patch.status_code, 200)
                    self.assertTrue(r_patch.json()["notify_on_download"])

                    r_test = client.post("/api/notifications/test", json={"channel": "all", "animate": True})
                    self.assertEqual(r_test.status_code, 200)
                    self.assertTrue(r_test.json()["results"]["telegram"]["animated_edit"])

                    r_deliv = client.get("/api/notifications/deliveries?limit=10&offset=0")
                    self.assertEqual(r_deliv.status_code, 200)
                    self.assertGreaterEqual(r_deliv.json()["total"], 4)
            finally:
                ev_hub.reset()


if __name__ == "__main__":
    unittest.main()
