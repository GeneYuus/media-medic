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


class TestMMPass12PipelineStateMachine(unittest.TestCase):
    """Pass 12.1 — Canonical 11-stage enum, fallback mapper, forward enforcement, and null safety."""

    def test_1_canonical_enum_and_fallback_mapper(self) -> None:
        from backend.pipeline_tracer import (
            CANONICAL_PIPELINE_STAGES,
            CanonicalPipelineStage,
            normalize_stage,
        )

        expected_stages = (
            "requested",
            "grabbed",
            "downloading",
            "downloaded",
            "importing",
            "imported",
            "remuxing",
            "indexed",
            "complete",
            "stalled",
            "failed",
        )
        self.assertEqual(CANONICAL_PIPELINE_STAGES, expected_stages)
        self.assertEqual(len(CanonicalPipelineStage), 11)

        # Every canonical value maps cleanly to itself
        for stage in expected_stages:
            self.assertEqual(normalize_stage(stage), stage)
            self.assertEqual(normalize_stage(CanonicalPipelineStage(stage)), stage)

        # Legacy & Seerr stage names map deterministically
        legacy_cases = {
            "media_pending": "requested",
            "media_approved": "requested",
            "media_auto_approved": "requested",
            "grab": "grabbed",
            "download_queued": "downloading",
            "download_complete": "downloaded",
            "arr_refresh_triggered": "importing",
            "probing": "imported",
            "remux_queued": "remuxing",
            "swapping": "remuxing",
            "jellyfin_refreshing": "indexed",
            "ready": "complete",
            "skipped_loop": "complete",
            "media_available": "complete",
            "timeout": "stalled",
            "media_declined": "failed",
            "error": "failed",
        }
        for raw, expected in legacy_cases.items():
            self.assertEqual(normalize_stage(raw), expected, f"Failed mapping {raw}")

        # Null, blank, and completely unknown strings never crash
        self.assertEqual(normalize_stage(None), "requested")
        self.assertEqual(normalize_stage(""), "requested")
        self.assertEqual(normalize_stage("totally_unknown_stage_xyz"), "requested")
        self.assertEqual(normalize_stage(None, status="ready"), "complete")
        self.assertEqual(normalize_stage(None, status="stalled"), "stalled")
        self.assertEqual(normalize_stage(None, status="failed"), "failed")

    def test_2_forward_transition_enforcement_and_explicit_stalled_failed(self) -> None:
        from backend.pipeline_tracer import (
            can_transition_stage,
            record_seerr_stage,
            transition_trace_stage,
        )

        # Forward progression allowed
        self.assertTrue(can_transition_stage("requested", "grabbed"))
        self.assertTrue(can_transition_stage("grabbed", "downloading"))
        self.assertTrue(can_transition_stage("downloading", "downloaded"))
        self.assertTrue(can_transition_stage("downloaded", "importing"))
        self.assertTrue(can_transition_stage("importing", "imported"))
        self.assertTrue(can_transition_stage("imported", "remuxing"))
        self.assertTrue(can_transition_stage("remuxing", "indexed"))
        self.assertTrue(can_transition_stage("indexed", "complete"))
        self.assertTrue(can_transition_stage("probing", "remux_queued"))
        self.assertTrue(can_transition_stage("remuxing", "ready"))

        # Backwards regressions blocked
        self.assertFalse(can_transition_stage("imported", "downloading"))
        self.assertFalse(can_transition_stage("remuxing", "grabbed"))
        self.assertFalse(can_transition_stage("complete", "remuxing"))
        self.assertFalse(can_transition_stage("complete", "imported"))

        # Explicit stalled and failed transitions always permitted, and stalled can recover
        self.assertTrue(can_transition_stage("downloading", "stalled"))
        self.assertTrue(can_transition_stage("importing", "failed"))
        self.assertTrue(can_transition_stage("stalled", "imported"))
        self.assertTrue(can_transition_stage("stalled", "complete"))

        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)

            trace = record_seerr_stage(
                trace_key="seerr:movie:129",
                title="Spirited Away",
                media_type="movie",
                arr_source="radarr",
                stage="seerr_approved",
                event_name="MEDIA_APPROVED",
                db_path=db_path,
            )
            self.assertEqual(trace["canonical_stage"], "requested")

            t_imp = transition_trace_stage(
                trace["id"],
                stage="imported",
                stage_reason="Imported by Radarr",
                db_path=db_path,
            )
            self.assertEqual(t_imp["canonical_stage"], "imported")
            self.assertEqual(t_imp["stage_reason"], "Imported by Radarr")

            # Backward regression is rejected (stage remains imported) when enforce_transition=True
            t_regressed = transition_trace_stage(
                trace["id"],
                stage="downloading",
                enforce_transition=True,
                db_path=db_path,
            )
            self.assertEqual(t_regressed["canonical_stage"], "imported")

            # Explicit transition to stalled with structured reason
            t_stalled = transition_trace_stage(
                trace["id"],
                stage="stalled",
                stage_reason="Waiting on Arr import",
                db_path=db_path,
            )
            self.assertEqual(t_stalled["canonical_stage"], "stalled")
            self.assertEqual(t_stalled["status"], "stalled")
            self.assertEqual(t_stalled["stage_reason"], "Waiting on Arr import")

            # Recovery from stalled to complete succeeds
            t_done = transition_trace_stage(
                trace["id"],
                stage="complete",
                stage_reason="Recovered via reconciler",
                db_path=db_path,
            )
            self.assertEqual(t_done["canonical_stage"], "complete")
            self.assertEqual(t_done["status"], "ready")

    def test_3_null_and_legacy_sqlite_rows_never_crash(self) -> None:
        from backend.db import db_write_session
        from backend.pipeline_tracer import _format_trace_row, list_pipeline_traces
        from backend.webhook_tracker import get_live_webhook_snapshot

        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)

            now = "2026-01-01T00:00:00+00:00"
            with db_write_session(db_path) as conn:
                # Row 1: blank current_stage & legacy dict-shaped stages_json (older Seerr patch)
                conn.execute(
                    """
                    INSERT INTO pipeline_traces (
                        trace_key, title, media_type, current_stage, canonical_stage,
                        status, progress_pct, started_at, updated_at, stages_json
                    ) VALUES (?, ?, ?, ?, NULL, ?, ?, ?, ?, ?)
                    """,
                    (
                        "legacy:blank-stage",
                        "Legacy Blank Stage Movie",
                        "movie",
                        "",
                        "active",
                        0.0,
                        now,
                        now,
                        '{"seerr": {"stage": "requested", "at": "2026-01-01T00:00:00+00:00"}}',
                    ),
                )
                # Row 2: Unknown legacy string + corrupt JSON
                conn.execute(
                    """
                    INSERT INTO pipeline_traces (
                        trace_key, title, media_type, current_stage, canonical_stage,
                        status, progress_pct, started_at, updated_at, stages_json
                    ) VALUES (?, ?, ?, ?, NULL, ?, ?, ?, ?, ?)
                    """,
                    (
                        "legacy:unknown-stage",
                        "Legacy Weird Stage Show",
                        "tv",
                        "totally_bogus_stage",
                        "ready",
                        100.0,
                        now,
                        now,
                        "{not-valid-json",
                    ),
                )

            # Direct NULL row formatting guard (handles pre-NOT-NULL legacy rows)
            formatted_null = _format_trace_row(
                {
                    "id": 999,
                    "trace_key": "legacy:null-stage",
                    "title": "Null Stage Row",
                    "media_type": "movie",
                    "current_stage": None,
                    "canonical_stage": None,
                    "status": None,
                    "progress_pct": None,
                    "started_at": now,
                    "updated_at": now,
                    "stages_json": '{"seerr": {"stage": "requested", "at": "2026-01-01T00:00:00+00:00"}}',
                }  # type: ignore[arg-type]
            )
            self.assertEqual(formatted_null["canonical_stage"], "requested")
            self.assertEqual(formatted_null["stage"], "requested")
            self.assertIsInstance(formatted_null["stage_history"], list)
            self.assertGreaterEqual(len(formatted_null["stage_history"]), 1)

            listed = list_pipeline_traces(db_path=db_path, limit=20)
            self.assertEqual(listed["total"], 2)
            by_key = {item["trace_key"]: item for item in listed["items"]}

            row1 = by_key["legacy:blank-stage"]
            self.assertEqual(row1["canonical_stage"], "requested")
            self.assertEqual(row1["stage"], "requested")
            self.assertIsInstance(row1["stage_history"], list)
            self.assertGreaterEqual(len(row1["stage_history"]), 1)

            row2 = by_key["legacy:unknown-stage"]
            self.assertEqual(row2["canonical_stage"], "complete")
            self.assertIsNotNone(row2["stage"])
            self.assertEqual(row2["stage_history"], [])

            snap = get_live_webhook_snapshot(db_path=db_path, limit=20)
            self.assertEqual(len(snap["recent_traces"]), 2)
            for item in snap["recent_traces"]:
                self.assertTrue(bool(item.get("stage")))
                self.assertTrue(bool(item.get("canonical_stage")))

            if TestClient is not None and fastapi_app is not None:
                with patch.dict(os.environ, {"MEDIA_MEDIC_DB_PATH": str(db_path)}, clear=False):
                    client = TestClient(fastapi_app)
                    res = client.get("/api/pipeline/traces")
                    self.assertEqual(res.status_code, 200)
                    body = res.json()
                    self.assertEqual(body["total"], 2)
                    self.assertTrue(all(it["stage"] and it["canonical_stage"] for it in body["items"]))


class TestMMPass12WebhookDedupeAndRouting(unittest.TestCase):
    """Pass 12.2 — Idempotent Sonarr/Radarr/Seerr webhook dedupe, Test ping normalization, and routing."""

    def test_1_sonarr_and_radarr_duplicate_downloads_ignored(self) -> None:
        from backend.arr_client import (
            get_webhook_source_health,
            handle_radarr_webhook,
            handle_sonarr_webhook,
            list_arr_events,
        )
        from backend.pipeline_tracer import list_pipeline_traces

        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)

            tv_root = Path(td) / "tv"
            movies_root = Path(td) / "movies"
            tv_root.mkdir()
            movies_root.mkdir()
            ep_file = tv_root / "Show.S01E01.mkv"
            ep_file.write_bytes(b"fake-mkv-episode")
            mv_file = movies_root / "Movie.2025.mkv"
            mv_file.write_bytes(b"fake-mkv-movie")

            sonarr_payload = {
                "eventType": "Download",
                "downloadId": "sab-ep-101",
                "series": {
                    "id": 77,
                    "title": "Andor",
                    "tvdbId": 393189,
                    "originalLanguage": {"name": "English"},
                },
                "episodes": [{"id": 501, "seasonNumber": 1, "episodeNumber": 1}],
                "episodeFile": {"id": 901, "path": str(ep_file)},
            }
            radarr_payload = {
                "eventType": "Download",
                "downloadId": "sab-mv-202",
                "movie": {
                    "id": 88,
                    "title": "Dune",
                    "tmdbId": 438631,
                    "originalLanguage": {"name": "English"},
                },
                "movieFile": {"id": 902, "path": str(mv_file)},
            }

            def _fake_inspect_and_upsert(file_path: Path, **_kwargs: Any) -> dict[str, Any]:
                from backend.db import db_write_session

                p_str = str(file_path)
                lib_type = "tv" if "tv" in p_str.lower() else "movies"
                with db_write_session(db_path) as conn:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO video_files (
                            library_type, path, rel_path, roku_status, origin_lang, origin_confidence, updated_at
                        ) VALUES (?, ?, ?, 'DIRECT_PLAY_READY', 'eng', 1.0, '2026-01-01T00:00:00+00:00')
                        """,
                        (lib_type, p_str, file_path.name),
                    )
                    vid_id = int(
                        conn.execute("SELECT id FROM video_files WHERE path = ?", (p_str,)).fetchone()[0]
                    )
                return {
                    "video": {
                        "id": vid_id,
                        "title": file_path.stem,
                        "file_path": p_str,
                        "roku_status": "DIRECT_PLAY_READY",
                        "origin_lang": "eng",
                        "origin_confidence": 1.0,
                        "is_foreign_film": False,
                        "review_required": False,
                    },
                    "plan": {
                        "roku_status": "DIRECT_PLAY_READY",
                        "action": "none",
                        "origin_lang": "eng",
                        "origin_confidence": 1.0,
                    },
                    "roku_status": "DIRECT_PLAY_READY",
                    "origin_lang": "eng",
                    "origin_confidence": 1.0,
                }

            env = {
                "MEDIA_MEDIC_DB_PATH": str(db_path),
                "TV_ROOT": str(tv_root),
                "MOVIES_ROOT": str(movies_root),
                "ARR_AUTO_REMUX_ON_IMPORT": "false",
                "WEBHOOK_DEDUPE_SECONDS": "120",
            }
            with patch.dict(os.environ, env, clear=False), patch(
                "backend.arr_client.inspect_and_upsert_video_file",
                side_effect=_fake_inspect_and_upsert,
            ), patch(
                "backend.arr_client.trigger_jellyfin_video_refresh",
                return_value={"refreshed": True, "status_code": 204},
            ):
                # Sonarr duplicate within 1 second
                s1 = handle_sonarr_webhook(sonarr_payload, db_path=db_path)
                s2 = handle_sonarr_webhook(sonarr_payload, db_path=db_path)
                self.assertNotEqual(s1.get("status"), "duplicate_ignored")
                self.assertEqual(s2["status"], "duplicate_ignored")
                self.assertEqual(s1["dedupe_key"], s2["dedupe_key"])

                # Radarr duplicate within 1 second
                r1 = handle_radarr_webhook(radarr_payload, db_path=db_path)
                r2 = handle_radarr_webhook(radarr_payload, db_path=db_path)
                self.assertNotEqual(r1.get("status"), "duplicate_ignored")
                self.assertEqual(r2["status"], "duplicate_ignored")
                self.assertEqual(r1["dedupe_key"], r2["dedupe_key"])

                # Exactly 1 Sonarr event + 1 Radarr event in arr_webhook_events
                sonarr_events = list_arr_events(db_path=db_path, source="sonarr")
                radarr_events = list_arr_events(db_path=db_path, source="radarr")
                self.assertEqual(sonarr_events["total"], 1)
                self.assertEqual(radarr_events["total"], 1)

                # Exactly 2 traces total (1 per media item)
                traces = list_pipeline_traces(db_path=db_path, limit=20)
                self.assertEqual(traces["total"], 2)

                # Dedupe ledger tracks hit_count == 2 for both keys
                from backend.db import db_session

                with db_session(db_path) as conn:
                    hits = {
                        r["source"]: int(r["hit_count"])
                        for r in conn.execute("SELECT source, hit_count FROM webhook_dedupe_log").fetchall()
                    }
                self.assertEqual(hits.get("sonarr"), 2)
                self.assertEqual(hits.get("radarr"), 2)

    def test_1b_seerr_dedupe_and_test_ping_normalization_direct(self) -> None:
        from backend.arr_client import (
            get_webhook_source_health,
            handle_radarr_webhook,
            handle_seerr_webhook,
            handle_sonarr_webhook,
        )
        from backend.pipeline_tracer import list_pipeline_traces

        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)

            profile_calls: list[dict[str, Any]] = []

            def _fake_profile_search(payload: dict[str, Any], **_kw: Any) -> dict[str, Any]:
                profile_calls.append(payload)
                return {"triggered": True, "action": "profile_search"}

            seerr_payload = {
                "notification_type": "MEDIA_APPROVED",
                "subject": "Parasite (2019)",
                "media": {"media_type": "movie", "tmdbId": 496243},
                "request": {"request_id": 42, "requestedBy_username": "gene"},
            }
            with patch.dict(
                os.environ,
                {"MEDIA_MEDIC_DB_PATH": str(db_path), "WEBHOOK_DEDUPE_SECONDS": "120"},
                clear=False,
            ), patch(
                "backend.arr_client.maybe_trigger_seerr_profile_search",
                side_effect=_fake_profile_search,
            ):
                # Test pings across all 3 sources record last_test_at with ZERO pipeline_traces
                st = handle_sonarr_webhook({"eventType": "Test"}, db_path=db_path)
                rt = handle_radarr_webhook({"eventType": "Test"}, db_path=db_path)
                ot = handle_seerr_webhook(
                    {"notification_type": "TEST_NOTIFICATION", "subject": "Test"},
                    db_path=db_path,
                )
                self.assertEqual(st["action_taken"], "test_ok")
                self.assertEqual(rt["action_taken"], "test_ok")
                self.assertEqual(ot["action_taken"], "test_ok")
                self.assertEqual(list_pipeline_traces(db_path=db_path)["total"], 0)

                health = get_webhook_source_health(db_path=db_path)
                for src in ("sonarr", "radarr", "seerr"):
                    self.assertIsNotNone(health[src]["last_test_at"])
                    self.assertGreaterEqual(int(health[src]["test_count"]), 1)

                # Duplicate Seerr webhook ignored cleanly, profile search fires once
                o1 = handle_seerr_webhook(seerr_payload, db_path=db_path)
                o2 = handle_seerr_webhook(seerr_payload, db_path=db_path)
                self.assertEqual(o1["status"], "ok")
                self.assertEqual(o1["canonical_stage"], "requested")
                self.assertEqual(o2["status"], "duplicate_ignored")
                self.assertEqual(o2["dedupe_key"], o1["dedupe_key"])
                self.assertEqual(len(profile_calls), 1)
                self.assertEqual(list_pipeline_traces(db_path=db_path)["total"], 1)

    def test_1c_main_py_webhook_route_bindings_consolidated(self) -> None:
        import ast

        main_path = Path(__file__).resolve().parent.parent / "backend" / "main.py"
        tree = ast.parse(main_path.read_text(encoding="utf-8"))
        seerr_defs = 0
        route_map: dict[tuple[str, str], str] = {}
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if node.name == "api_webhook_seerr":
                    seerr_defs += 1
                for dec in node.decorator_list:
                    if (
                        isinstance(dec, ast.Call)
                        and isinstance(dec.func, ast.Attribute)
                        and isinstance(dec.func.value, ast.Name)
                        and dec.func.value.id == "app"
                        and dec.args
                        and isinstance(dec.args[0], ast.Constant)
                        and isinstance(dec.args[0].value, str)
                    ):
                        route_map[(dec.func.attr.upper(), dec.args[0].value)] = node.name

        self.assertEqual(seerr_defs, 1, "Duplicate api_webhook_seerr definitions found in backend/main.py")
        self.assertEqual(route_map.get(("POST", "/api/webhooks/sonarr")), "api_webhook_sonarr")
        self.assertEqual(route_map.get(("POST", "/api/webhooks/radarr")), "api_webhook_radarr")
        self.assertEqual(route_map.get(("POST", "/api/webhooks/seerr")), "api_webhook_seerr")
        self.assertEqual(route_map.get(("GET", "/api/webhooks/health")), "api_webhooks_health")
        self.assertEqual(route_map.get(("POST", "/api/pipeline/reconcile")), "api_pipeline_reconcile")
        self.assertEqual(route_map.get(("GET", "/api/pipeline/reconciler/status")), "api_pipeline_reconciler_status")

    @unittest.skipIf(TestClient is None or fastapi_app is None, "FastAPI TestClient not installed")
    def test_2_fastapi_sonarr_radarr_seerr_routes_dedupe_and_profile_search(self) -> None:
        from backend.pipeline_tracer import list_pipeline_traces

        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)

            seerr_payload = {
                "notification_type": "MEDIA_APPROVED",
                "subject": "Parasite (2019)",
                "media": {"media_type": "movie", "tmdbId": 496243},
                "request": {"request_id": 42, "requestedBy_username": "gene"},
            }
            sonarr_test_payload = {"eventType": "Test"}
            radarr_test_payload = {"eventType": "Test"}
            seerr_test_payload = {"notification_type": "TEST_NOTIFICATION", "subject": "Test"}

            env = {
                "MEDIA_MEDIC_DB_PATH": str(db_path),
                "WEBHOOK_DEDUPE_SECONDS": "120",
                "ARR_WEBHOOK_SECRET": "",
            }
            profile_calls: list[dict[str, Any]] = []

            def _fake_profile_search(payload: dict[str, Any], **_kw: Any) -> dict[str, Any]:
                profile_calls.append(payload)
                return {"triggered": True, "action": "profile_search"}

            with patch.dict(os.environ, env, clear=False), patch(
                "backend.arr_client.maybe_trigger_seerr_profile_search",
                side_effect=_fake_profile_search,
            ):
                client = TestClient(fastapi_app)

                # Verify Test pings across Sonarr, Radarr, Seerr return 200 and DO NOT pollute traces
                r_st = client.post("/api/webhooks/sonarr", json=sonarr_test_payload)
                self.assertEqual(r_st.status_code, 200)
                self.assertEqual(r_st.json()["source"], "sonarr")
                self.assertEqual(r_st.json()["action_taken"], "test_ok")

                r_rt = client.post("/api/webhooks/radarr", json=radarr_test_payload)
                self.assertEqual(r_rt.status_code, 200)
                self.assertEqual(r_rt.json()["source"], "radarr")
                self.assertEqual(r_rt.json()["action_taken"], "test_ok")

                r_ot = client.post("/api/webhooks/seerr", json=seerr_test_payload)
                self.assertEqual(r_ot.status_code, 200)
                self.assertEqual(r_ot.json()["source"], "seerr")
                self.assertEqual(r_ot.json()["action_taken"], "test_ok")

                # Zero traces created by Test pings
                self.assertEqual(list_pipeline_traces(db_path=db_path)["total"], 0)

                # Health endpoint records last_test_at for all 3 sources
                r_health = client.get("/api/webhooks/health")
                self.assertEqual(r_health.status_code, 200)
                sources = r_health.json()["sources"]
                for src in ("sonarr", "radarr", "seerr"):
                    self.assertIsNotNone(sources[src]["last_test_at"], f"Missing last_test_at for {src}")

                # Seerr duplicate MEDIA_APPROVED fires profile search and trace creation ONCE
                r_seerr_1 = client.post("/api/webhooks/seerr", json=seerr_payload)
                self.assertEqual(r_seerr_1.status_code, 200)
                self.assertEqual(r_seerr_1.json()["status"], "ok")
                self.assertEqual(r_seerr_1.json()["canonical_stage"], "requested")
                self.assertEqual(len(profile_calls), 1)

                r_seerr_2 = client.post("/api/webhooks/seerr", json=seerr_payload)
                self.assertEqual(r_seerr_2.status_code, 200)
                self.assertEqual(r_seerr_2.json()["status"], "duplicate_ignored")
                self.assertEqual(r_seerr_2.json()["dedupe_key"], r_seerr_1.json()["dedupe_key"])
                self.assertEqual(len(profile_calls), 1)
                self.assertEqual(list_pipeline_traces(db_path=db_path)["total"], 1)


class TestMMPass12StaleTraceReconciler(unittest.TestCase):
    """Pass 12.3 — Background stale-trace reconciler against Arr queue/history and Jellyfin."""

    def _backdate_trace(self, db_path: Path, trace_id: int, minutes_ago: int) -> None:
        from datetime import datetime, timedelta, timezone
        from backend.db import db_write_session

        ts = (datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)).isoformat()
        with db_write_session(db_path) as conn:
            conn.execute(
                "UPDATE pipeline_traces SET started_at = ?, updated_at = ? WHERE id = ?",
                (ts, ts, trace_id),
            )

    def test_1_reconciler_completes_indexed_and_stalls_stuck_traces(self) -> None:
        from backend.pipeline_tracer import (
            get_pipeline_trace_detail,
            reconcile_stale_traces,
            record_download_stage,
            record_seerr_stage,
            transition_trace_stage,
        )

        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)

            # Trace A: imported 60m ago, present in Radarr history AND indexed in Jellyfin -> complete
            trace_a = record_download_stage(
                client_type="sabnzbd",
                external_id="sab-a",
                title="Blade Runner 2049",
                category="movies",
                stage="downloaded",
                db_path=db_path,
            )
            transition_trace_stage(trace_a["id"], stage="imported", db_path=db_path)
            self._backdate_trace(db_path, trace_a["id"], 60)

            # Trace B: downloading 60m ago, still in Radarr queue -> stalled ("Waiting on Arr import")
            trace_b = record_download_stage(
                client_type="sabnzbd",
                external_id="sab-b",
                title="Arrival",
                category="movies",
                stage="downloading",
                db_path=db_path,
            )
            self._backdate_trace(db_path, trace_b["id"], 60)

            # Trace C: downloaded 60m ago, already imported in Sonarr history (webhook missed), NOT in Jellyfin -> stalled ("Missing Arr webhook")
            trace_c = record_download_stage(
                client_type="sabnzbd",
                external_id="sab-c",
                title="Severance",
                category="tv",
                stage="downloaded",
                db_path=db_path,
            )
            self._backdate_trace(db_path, trace_c["id"], 60)

            # Trace D: imported 60m ago, NOT indexed in Jellyfin -> stalled ("Not yet indexed in Jellyfin")
            trace_d = record_seerr_stage(
                trace_key="seerr:movie:264660",
                title="Ex Machina",
                media_type="movie",
                arr_source="radarr",
                stage="seerr_approved",
                event_name="MEDIA_APPROVED",
                db_path=db_path,
            )
            transition_trace_stage(trace_d["id"], stage="imported", db_path=db_path)
            self._backdate_trace(db_path, trace_d["id"], 60)

            # Trace E: fresh trace (0m ago) -> untouched
            trace_e = record_download_stage(
                client_type="sabnzbd",
                external_id="sab-e",
                title="Fresh Movie",
                category="movies",
                stage="downloading",
                db_path=db_path,
            )

            def _fake_http(_method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
                if "radarr" in url and "/queue" in url:
                    return _MockResponse(
                        200,
                        {
                            "records": [
                                {
                                    "title": "Arrival",
                                    "downloadId": "sab-b",
                                    "trackedDownloadStatus": "warning",
                                    "statusMessages": [{"title": "Manual import required"}],
                                }
                            ]
                        },
                    )
                if "radarr" in url and "/history" in url:
                    return _MockResponse(
                        200,
                        {
                            "records": [
                                {
                                    "eventType": "downloadFolderImported",
                                    "sourceTitle": "Blade Runner 2049",
                                    "downloadId": "sab-a",
                                    "movie": {"title": "Blade Runner 2049"},
                                }
                            ]
                        },
                    )
                if "sonarr" in url and "/queue" in url:
                    return _MockResponse(200, {"records": []})
                if "sonarr" in url and "/history" in url:
                    return _MockResponse(
                        200,
                        {
                            "records": [
                                {
                                    "eventType": "downloadFolderImported",
                                    "sourceTitle": "Severance",
                                    "downloadId": "sab-c",
                                    "series": {"title": "Severance"},
                                }
                            ]
                        },
                    )
                if "jellyfin" in url and "/Items" in url:
                    return _MockResponse(
                        200,
                        {
                            "Items": [
                                {
                                    "Name": "Blade Runner 2049",
                                    "Path": "/media/movies/Blade Runner 2049.mkv",
                                }
                            ]
                        },
                    )
                return _MockResponse(200, {})

            env = {
                "MEDIA_MEDIC_DB_PATH": str(db_path),
                "RADARR_URL": "http://radarr:7878",
                "RADARR_API_KEY": "radarr-test-key",
                "SONARR_URL": "http://sonarr:8989",
                "SONARR_API_KEY": "sonarr-test-key",
                "JELLYFIN_URL": "http://jellyfin:8096",
                "JELLYFIN_API_KEY": "jf-test-key",
                "STALE_TRACE_MINUTES": "30",
            }
            mock_client = _MockAsyncHttpClient(_fake_http)
            with patch.dict(os.environ, env, clear=False):
                summary = asyncio.run(
                    reconcile_stale_traces(
                        db_path=db_path,
                        stale_minutes=30,
                        client=mock_client,
                    )
                )

            self.assertTrue(summary["ok"])
            self.assertEqual(summary["checked"], 4)
            self.assertEqual(summary["auto_completed"], 1)
            self.assertEqual(summary["marked_stalled"], 3)

            res_a = get_pipeline_trace_detail(trace_a["id"], db_path=db_path)
            self.assertEqual(res_a["canonical_stage"], "complete")
            self.assertEqual(res_a["status"], "ready")
            self.assertTrue(res_a["jellyfin_refreshed"])
            self.assertIsNotNone(res_a["reconciled_at"])

            res_b = get_pipeline_trace_detail(trace_b["id"], db_path=db_path)
            self.assertEqual(res_b["canonical_stage"], "stalled")
            self.assertEqual(res_b["status"], "stalled")
            self.assertIn("Waiting on Arr import", res_b["stage_reason"])
            self.assertIsNotNone(res_b["reconciled_at"])

            res_c = get_pipeline_trace_detail(trace_c["id"], db_path=db_path)
            self.assertEqual(res_c["canonical_stage"], "stalled")
            self.assertIn("Missing Arr webhook", res_c["stage_reason"])

            res_d = get_pipeline_trace_detail(trace_d["id"], db_path=db_path)
            self.assertEqual(res_d["canonical_stage"], "stalled")
            self.assertIn("Not yet indexed in Jellyfin", res_d["stage_reason"])

            res_e = get_pipeline_trace_detail(trace_e["id"], db_path=db_path)
            self.assertEqual(res_e["canonical_stage"], "downloading")
            self.assertEqual(res_e["status"], "active")
            self.assertIsNone(res_e["reconciled_at"])

    @unittest.skipIf(TestClient is None or fastapi_app is None, "FastAPI TestClient not installed")
    def test_2_reconciler_api_endpoints(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "media_medic.db"
            init_db(db_path)
            with patch.dict(os.environ, {"MEDIA_MEDIC_DB_PATH": str(db_path)}, clear=False):
                client = TestClient(fastapi_app)
                r_status = client.get("/api/pipeline/reconciler/status")
                self.assertEqual(r_status.status_code, 200)
                self.assertIn("stale_trace_minutes", r_status.json())

                r_run = client.post("/api/pipeline/reconcile?stale_minutes=30")
                self.assertEqual(r_run.status_code, 200)
                self.assertTrue(r_run.json()["ok"])
                self.assertEqual(r_run.json()["checked"], 0)


if __name__ == "__main__":
    unittest.main()
