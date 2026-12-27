from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

try:
    from fastapi.testclient import TestClient
    from backend.main import app as fastapi_app
except ImportError:  # pragma: no cover
    TestClient = None  # type: ignore[assignment]
    fastapi_app = None  # type: ignore[assignment]

from backend.config import get_settings, redact_settings_for_api
from backend.db import db_session, init_db
from backend.prowlarr_watchdog import (
    ProwlarrWatchdogScheduler,
    WATCHDOG_MAX_CONCURRENCY,
    get_prowlarr_watchdog_history,
    get_prowlarr_watchdog_status,
    is_indexer_protected,
    reenable_prowlarr_indexer,
    register_watchdog_event_listener,
    run_prowlarr_watchdog_sweep,
    unregister_watchdog_event_listener,
)
from backend.webhook_tracker import (
    get_live_webhook_snapshot,
    load_persisted_runtime_settings,
    webhook_live_event_generator,
)


def _make_indexer(
    idx_id: int,
    name: str,
    *,
    protocol: str = "torrent",
    enable: bool = True,
) -> dict[str, Any]:
    return {
        "id": idx_id,
        "name": name,
        "protocol": protocol,
        "enable": enable,
        "implementation": "Cardigann" if protocol == "torrent" else "Newznab",
        "fields": [{"name": "baseUrl", "value": f"https://tracker{idx_id}.example.test"}],
    }


class _MockProwlarrTransport:
    """
    In-memory async HTTP transport for zero-network Pass 10 unit tests.
    Works seamlessly as an `httpx.MockTransport` handler (when `httpx` is installed)
    and as a direct async client fallback.
    """

    def __init__(
        self,
        indexers: list[dict[str, Any]],
        *,
        test_behavior: dict[int, Any] | None = None,
        expected_api_key: str = "test-prowlarr-key-9999",
    ) -> None:
        self.indexers: dict[int, dict[str, Any]] = {
            int(item["id"]): dict(item) for item in indexers
        }
        self.test_behavior: dict[int, Any] = dict(test_behavior or {})
        self.expected_api_key = expected_api_key
        self.calls: list[dict[str, Any]] = []
        self.active_probes = 0
        self.max_concurrent_probes = 0

    def build_client(self) -> Any:
        if httpx is not None:
            return httpx.AsyncClient(transport=httpx.MockTransport(self._httpx_handler))
        return self

    def _response(self, status_code: int, payload: Any = None, text: str = "") -> Any:
        if httpx is not None:
            if payload is not None:
                return httpx.Response(status_code=status_code, json=payload)
            return httpx.Response(status_code=status_code, text=text)

        class _SimpleResp:
            def __init__(self, code: int, data: Any, raw: str) -> None:
                self.status_code = code
                self._data = data
                self.text = raw if raw else (json.dumps(data) if data is not None else "")

            def json(self) -> Any:
                if self._data is not None:
                    return self._data
                return json.loads(self.text) if self.text else {}

        return _SimpleResp(status_code, payload, text)

    async def _httpx_handler(self, request: Any) -> Any:
        body = None
        if request.content:
            try:
                body = json.loads(request.content.decode("utf-8"))
            except Exception:
                body = None
        return await self._dispatch(
            request.method,
            str(request.url),
            dict(request.headers),
            body,
        )

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json: Any = None,
        timeout: float = 15.0,
    ) -> Any:
        return await self._dispatch(method, url, dict(headers or {}), json)

    async def _dispatch(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: Any,
    ) -> Any:
        method_u = method.upper()
        api_key = headers.get("x-api-key") or headers.get("X-Api-Key") or ""
        self.calls.append(
            {
                "method": method_u,
                "url": url,
                "api_key": api_key,
                "json": body,
            }
        )
        if self.expected_api_key and api_key != self.expected_api_key:
            return self._response(401, {"message": "Unauthorized"})

        if method_u == "GET" and url.endswith("/api/v1/indexer"):
            return self._response(200, list(self.indexers.values()))

        if method_u == "GET" and "/api/v1/indexer/" in url:
            idx_id = int(url.rstrip("/").split("/")[-1])
            item = self.indexers.get(idx_id)
            if item is None:
                return self._response(404, {"message": "Not found"})
            return self._response(200, dict(item))

        if method_u == "POST" and url.endswith("/api/v1/indexer/test"):
            idx_id = int((body or {}).get("id", -1))
            self.active_probes += 1
            self.max_concurrent_probes = max(self.max_concurrent_probes, self.active_probes)
            try:
                behavior = self.test_behavior.get(idx_id, "ok")
                if callable(behavior):
                    res = behavior(body)
                    if asyncio.iscoroutine(res):
                        res = await res
                    return res
                if isinstance(behavior, dict) and behavior.get("delay"):
                    await asyncio.sleep(float(behavior["delay"]))
                    behavior = behavior.get("result", "ok")
                if behavior == "ok":
                    return self._response(200, {})
                if behavior == "timeout":
                    if httpx is not None:
                        raise httpx.ReadTimeout("Simulated tracker hang exceeding timeout")
                    raise asyncio.TimeoutError("Simulated tracker hang")
                if isinstance(behavior, tuple):
                    code, detail = behavior
                    if isinstance(detail, (dict, list)):
                        return self._response(int(code), detail)
                    return self._response(int(code), text=str(detail))
                return self._response(500, {"message": str(behavior)})
            finally:
                self.active_probes -= 1

        if method_u == "PUT" and "/api/v1/indexer/" in url:
            idx_id = int(url.rstrip("/").split("/")[-1])
            if idx_id not in self.indexers:
                return self._response(404, {"message": "Not found"})
            updated = dict(body or {})
            self.indexers[idx_id] = updated
            return self._response(202, updated)

        if method_u == "POST" and url.endswith("/api/v1/command"):
            return self._response(201, {"id": 901, "name": (body or {}).get("name")})

        return self._response(404, {"message": f"Unhandled mock route: {method_u} {url}"})

    async def aclose(self) -> None:
        return None


class TestPass10ProwlarrWatchdog(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _env(self, **overrides: str) -> dict[str, str]:
        env = {
            "MEDIA_MEDIC_DB_PATH": self.db_path.as_posix(),
            "PROWLARR_URL": "http://prowlarr.local.test:9696",
            "PROWLARR_API_KEY": "test-prowlarr-key-9999",
            "PROWLARR_WATCHDOG_ENABLED": "true",
            "PROWLARR_WATCHDOG_INTERVAL_MINUTES": "360",
            "PROWLARR_WATCHDOG_TIMEOUT_SECONDS": "15",
            "PROWLARR_WATCHDOG_PROTECT_USENET": "true",
            "PROWLARR_WATCHDOG_PROTECTED_NAMES": "NZBgeek",
            "PROWLARR_WATCHDOG_AUTO_REENABLE_PROBE": "false",
        }
        env.update(overrides)
        return env

    # 1. Fast torrent tracker passes (outcome="ok", latency recorded) and remains enabled
    def test_1_fast_torrent_tracker_passes_and_remains_enabled(self) -> None:
        mock = _MockProwlarrTransport(
            [_make_indexer(10, "1337x", protocol="torrent", enable=True)],
            test_behavior={10: "ok"},
        )

        async def _run() -> dict[str, Any]:
            with patch.dict(os.environ, self._env(), clear=False):
                client = mock.build_client()
                try:
                    return await run_prowlarr_watchdog_sweep(
                        db_path=self.db_path,
                        settings=get_settings(),
                        trigger_source="manual",
                        dry_run=False,
                        client=client,
                    )
                finally:
                    await client.aclose()

        res = asyncio.run(_run())
        self.assertEqual(res["status"], "completed")
        self.assertEqual(res["tested_count"], 1)
        self.assertEqual(res["healthy_count"], 1)
        self.assertEqual(res["suspended_count"], 0)
        self.assertFalse(res["synced_to_arrs"])
        self.assertEqual(len(res["events"]), 1)
        ev = res["events"][0]
        self.assertEqual(ev["outcome"], "ok")
        self.assertEqual(ev["action_taken"], "none")
        self.assertIsNotNone(ev["latency_ms"])
        self.assertGreaterEqual(ev["latency_ms"], 0.0)
        self.assertEqual(ev["http_status"], 200)
        self.assertTrue(mock.indexers[10]["enable"])
        self.assertFalse(any(c["method"] == "PUT" for c in mock.calls))
        self.assertFalse(any(c["url"].endswith("/api/v1/command") for c in mock.calls))

    # 2. Hanging tracker is auto-suspended, logged in DB, and triggers ApplicationIndexerSync once per sweep
    def test_2_hanging_trackers_suspended_and_single_sync_triggered(self) -> None:
        mock = _MockProwlarrTransport(
            [
                _make_indexer(11, "FastTorrent", protocol="torrent", enable=True),
                _make_indexer(12, "SlowTrackerA", protocol="torrent", enable=True),
                _make_indexer(13, "SlowTrackerB", protocol="torrent", enable=True),
            ],
            test_behavior={11: "ok", 12: "timeout", 13: "timeout"},
        )

        async def _run() -> dict[str, Any]:
            with patch.dict(os.environ, self._env(), clear=False):
                client = mock.build_client()
                try:
                    return await run_prowlarr_watchdog_sweep(
                        db_path=self.db_path,
                        settings=get_settings(),
                        trigger_source="scheduled",
                        dry_run=False,
                        client=client,
                    )
                finally:
                    await client.aclose()

        res = asyncio.run(_run())
        self.assertEqual(res["status"], "completed")
        self.assertEqual(res["tested_count"], 3)
        self.assertEqual(res["healthy_count"], 1)
        self.assertEqual(res["suspended_count"], 2)
        self.assertTrue(res["synced_to_arrs"])

        # Both hanging trackers disabled via PUT
        self.assertTrue(mock.indexers[11]["enable"])
        self.assertFalse(mock.indexers[12]["enable"])
        self.assertFalse(mock.indexers[13]["enable"])

        put_calls = [c for c in mock.calls if c["method"] == "PUT"]
        self.assertEqual(len(put_calls), 2)
        for pcall in put_calls:
            self.assertFalse(pcall["json"]["enable"])

        # ApplicationIndexerSync triggered EXACTLY ONCE per sweep
        cmd_calls = [c for c in mock.calls if c["url"].endswith("/api/v1/command")]
        self.assertEqual(len(cmd_calls), 1)
        self.assertEqual(cmd_calls[0]["json"], {"name": "ApplicationIndexerSync"})

        # Verify persisted in SQLite indexer_watchdog_runs + indexer_watchdog_events
        with db_session(self.db_path) as conn:
            run_row = conn.execute(
                "SELECT * FROM indexer_watchdog_runs WHERE id = ?", (res["run_id"],)
            ).fetchone()
            self.assertIsNotNone(run_row)
            self.assertEqual(run_row["suspended_count"], 2)
            self.assertEqual(run_row["synced_to_arrs"], 1)

            ev_rows = conn.execute(
                "SELECT * FROM indexer_watchdog_events WHERE run_id = ? ORDER BY indexer_id",
                (res["run_id"],),
            ).fetchall()
            self.assertEqual(len(ev_rows), 3)
            self.assertEqual(ev_rows[1]["outcome"], "timeout")
            self.assertEqual(ev_rows[1]["action_taken"], "suspended")
            self.assertIn("Timed out", ev_rows[1]["reason"])

    # 3. Cloudflare HTTP 525 tracker is auto-suspended with reason captured
    def test_3_cloudflare_525_auto_suspended_with_reason(self) -> None:
        mock = _MockProwlarrTransport(
            [_make_indexer(21, "YTS", protocol="torrent", enable=True)],
            test_behavior={
                21: (525, [{"errorMessage": "Cloudflare SSL handshake failed (525)"}])
            },
        )

        async def _run() -> dict[str, Any]:
            with patch.dict(os.environ, self._env(), clear=False):
                client = mock.build_client()
                try:
                    return await run_prowlarr_watchdog_sweep(
                        db_path=self.db_path,
                        settings=get_settings(),
                        trigger_source="manual",
                        dry_run=False,
                        client=client,
                    )
                finally:
                    await client.aclose()

        res = asyncio.run(_run())
        self.assertEqual(res["suspended_count"], 1)
        self.assertTrue(res["synced_to_arrs"])
        self.assertFalse(mock.indexers[21]["enable"])
        ev = res["events"][0]
        self.assertEqual(ev["outcome"], "error")
        self.assertEqual(ev["http_status"], 525)
        self.assertEqual(ev["action_taken"], "suspended")
        self.assertIn("525", ev["reason"])
        self.assertIn("Cloudflare", ev["reason"])

    # 4. Usenet indexers and pinned names (NZBgeek, case-insensitive) are strictly skipped
    def test_4_usenet_and_pinned_names_strictly_protected(self) -> None:
        mock = _MockProwlarrTransport(
            [
                _make_indexer(31, "DrunkenSlug", protocol="usenet", enable=True),
                _make_indexer(32, "my-nzbgeek-mirror", protocol="torrent", enable=True),
                _make_indexer(33, "DisabledTorrent", protocol="torrent", enable=False),
                _make_indexer(34, "PublicTracker", protocol="torrent", enable=True),
            ],
            test_behavior={
                31: "timeout",
                32: "timeout",
                33: "timeout",
                34: "ok",
            },
        )

        # Direct helper verification
        prot_usenet, _ = is_indexer_protected(
            {"name": "AnyUsenet", "protocol": "usenet"},
            protect_usenet=True,
            protected_names=("NZBgeek",),
        )
        self.assertTrue(prot_usenet)
        prot_pin, _ = is_indexer_protected(
            {"name": "nzbGEEK VIP", "protocol": "torrent"},
            protect_usenet=False,
            protected_names=("NZBgeek",),
        )
        self.assertTrue(prot_pin)

        async def _run() -> dict[str, Any]:
            with patch.dict(os.environ, self._env(), clear=False):
                client = mock.build_client()
                try:
                    return await run_prowlarr_watchdog_sweep(
                        db_path=self.db_path,
                        settings=get_settings(),
                        trigger_source="manual",
                        dry_run=False,
                        client=client,
                    )
                finally:
                    await client.aclose()

        res = asyncio.run(_run())
        self.assertEqual(res["tested_count"], 1)
        self.assertEqual(res["healthy_count"], 1)
        self.assertEqual(res["skipped_count"], 3)
        self.assertEqual(res["suspended_count"], 0)
        self.assertFalse(res["synced_to_arrs"])

        by_id = {ev["indexer_id"]: ev for ev in res["events"]}
        self.assertEqual(by_id[31]["outcome"], "skipped_protected")
        self.assertEqual(by_id[32]["outcome"], "skipped_protected")
        self.assertEqual(by_id[33]["outcome"], "skipped_disabled")
        self.assertEqual(by_id[34]["outcome"], "ok")

        # Protected indexers were never probed or disabled
        test_calls = [c for c in mock.calls if c["url"].endswith("/api/v1/indexer/test")]
        self.assertEqual([c["json"]["id"] for c in test_calls], [34])
        self.assertTrue(mock.indexers[31]["enable"])
        self.assertTrue(mock.indexers[32]["enable"])

    # 5. dry_run=True records would_suspend without calling PUT or ApplicationIndexerSync
    def test_5_dry_run_records_would_suspend_without_mutations(self) -> None:
        mock = _MockProwlarrTransport(
            [
                _make_indexer(41, "HangingTracker", protocol="torrent", enable=True),
                _make_indexer(42, "HealthyTracker", protocol="torrent", enable=True),
            ],
            test_behavior={41: "timeout", 42: "ok"},
        )

        async def _run() -> dict[str, Any]:
            with patch.dict(os.environ, self._env(), clear=False):
                client = mock.build_client()
                try:
                    return await run_prowlarr_watchdog_sweep(
                        db_path=self.db_path,
                        settings=get_settings(),
                        trigger_source="manual",
                        dry_run=True,
                        client=client,
                    )
                finally:
                    await client.aclose()

        res = asyncio.run(_run())
        self.assertEqual(res["status"], "dry_run")
        self.assertTrue(res["dry_run"])
        self.assertEqual(res["suspended_count"], 0)
        self.assertEqual(res["would_suspend_count"], 1)
        self.assertFalse(res["synced_to_arrs"])

        by_id = {ev["indexer_id"]: ev for ev in res["events"]}
        self.assertEqual(by_id[41]["outcome"], "timeout")
        self.assertEqual(by_id[41]["action_taken"], "would_suspend")
        self.assertEqual(by_id[42]["outcome"], "ok")

        # Zero PUT or ApplicationIndexerSync calls
        self.assertTrue(mock.indexers[41]["enable"])
        self.assertFalse(any(c["method"] == "PUT" for c in mock.calls))
        self.assertFalse(any(c["url"].endswith("/api/v1/command") for c in mock.calls))

    # 6. reenable_prowlarr_indexer(test_first=True) aborts on timeout and succeeds + syncs when healthy
    def test_6_reenable_test_first_abort_then_succeed_and_sync(self) -> None:
        mock = _MockProwlarrTransport(
            [_make_indexer(51, "FlakyTracker", protocol="torrent", enable=False)],
            test_behavior={51: "timeout"},
        )

        async def _run() -> tuple[dict[str, Any], dict[str, Any]]:
            with patch.dict(os.environ, self._env(), clear=False):
                client = mock.build_client()
                try:
                    aborted = await reenable_prowlarr_indexer(
                        51,
                        test_first=True,
                        db_path=self.db_path,
                        settings=get_settings(),
                        client=client,
                    )
                    # Tracker recovers -> re-enable should succeed and sync
                    mock.test_behavior[51] = "ok"
                    recovered = await reenable_prowlarr_indexer(
                        51,
                        test_first=True,
                        db_path=self.db_path,
                        settings=get_settings(),
                        client=client,
                    )
                    return aborted, recovered
                finally:
                    await client.aclose()

        aborted, recovered = asyncio.run(_run())

        self.assertFalse(aborted["ok"])
        self.assertEqual(aborted["status"], "test_failed")
        self.assertFalse(aborted["reenabled"])
        self.assertFalse(aborted["synced_to_arrs"])
        self.assertEqual(aborted["outcome"], "timeout")

        self.assertTrue(recovered["ok"])
        self.assertEqual(recovered["status"], "reenabled")
        self.assertTrue(recovered["reenabled"])
        self.assertTrue(recovered["synced_to_arrs"])
        self.assertEqual(recovered["outcome"], "reenabled")
        self.assertTrue(mock.indexers[51]["enable"])

        # Only 1 PUT and 1 ApplicationIndexerSync occurred (during recovery, not abort)
        put_calls = [c for c in mock.calls if c["method"] == "PUT"]
        cmd_calls = [c for c in mock.calls if c["url"].endswith("/api/v1/command")]
        self.assertEqual(len(put_calls), 1)
        self.assertTrue(put_calls[0]["json"]["enable"])
        self.assertEqual(len(cmd_calls), 1)
        self.assertEqual(cmd_calls[0]["json"], {"name": "ApplicationIndexerSync"})

    # 7. Missing PROWLARR_URL/PROWLARR_API_KEY degrades gracefully without crashing scheduler
    def test_7_unconfigured_prowlarr_graceful_status_and_scheduler_startup(self) -> None:
        unconfigured_env = self._env(
            PROWLARR_URL="",
            PROWLARR_API_KEY="",
            PROWLARR_WATCHDOG_ENABLED="",
        )

        async def _run() -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
            with patch.dict(os.environ, unconfigured_env, clear=False):
                scheduler = ProwlarrWatchdogScheduler(startup_delay_seconds=0.05)
                await scheduler.start(db_path=self.db_path)
                await asyncio.sleep(0.05)
                try:
                    status = await get_prowlarr_watchdog_status(
                        db_path=self.db_path,
                        settings=get_settings(),
                        scheduler=scheduler,
                    )
                    sweep = await scheduler.trigger_sweep(
                        trigger_source="manual",
                        dry_run=False,
                        db_path=self.db_path,
                        settings=get_settings(),
                    )
                    reenable = await reenable_prowlarr_indexer(
                        99,
                        test_first=True,
                        db_path=self.db_path,
                        settings=get_settings(),
                    )
                    return status, sweep, reenable
                finally:
                    await scheduler.stop()

        status, sweep, reenable = asyncio.run(_run())
        self.assertEqual(status["status"], "unconfigured")
        self.assertFalse(status["configured"])
        self.assertEqual(status["indexers"], [])
        self.assertIsNone(status["scheduler"]["next_run_at"])

        self.assertEqual(sweep["status"], "unconfigured")
        self.assertFalse(sweep["configured"])
        self.assertIsNone(sweep["run_id"])

        self.assertFalse(reenable["ok"])
        self.assertEqual(reenable["status"], "unconfigured")

    # 8. Bounded concurrency (<= 3), event hook emission, and SSE watchdog stream frame
    def test_8_bounded_concurrency_event_hook_and_sse_emission(self) -> None:
        indexers = [
            _make_indexer(100 + i, f"Tracker{i}", protocol="torrent", enable=True)
            for i in range(6)
        ]
        mock = _MockProwlarrTransport(
            indexers,
            test_behavior={
                100 + i: {"delay": 0.03, "result": "ok"} for i in range(6)
            },
        )
        received_events: list[dict[str, Any]] = []

        def _listener(payload: dict[str, Any]) -> None:
            received_events.append(payload)

        async def _run() -> tuple[dict[str, Any], list[str]]:
            register_watchdog_event_listener(_listener)
            try:
                with patch.dict(os.environ, self._env(), clear=False):
                    client = mock.build_client()
                    try:
                        sweep = await run_prowlarr_watchdog_sweep(
                            db_path=self.db_path,
                            settings=get_settings(),
                            trigger_source="manual",
                            dry_run=False,
                            client=client,
                        )
                    finally:
                        await client.aclose()

                    # Verify snapshot + once SSE generator contains recent_watchdog_runs
                    frames: list[str] = []
                    async for frame in webhook_live_event_generator(
                        db_path=self.db_path, poll_interval=0.25, once=True
                    ):
                        frames.append(frame)
                    return sweep, frames
            finally:
                unregister_watchdog_event_listener(_listener)

        sweep, frames = asyncio.run(_run())
        self.assertEqual(sweep["tested_count"], 6)
        self.assertEqual(sweep["healthy_count"], 6)
        self.assertLessEqual(mock.max_concurrent_probes, WATCHDOG_MAX_CONCURRENCY)
        self.assertGreaterEqual(mock.max_concurrent_probes, 2)
        self.assertEqual(len(received_events), 1)
        self.assertEqual(received_events[0]["run_id"], sweep["run_id"])

        snap = get_live_webhook_snapshot(db_path=self.db_path)
        self.assertGreaterEqual(len(snap["recent_watchdog_runs"]), 1)
        self.assertEqual(snap["recent_watchdog_runs"][0]["id"], sweep["run_id"])
        self.assertTrue(any("recent_watchdog_runs" in f for f in frames))

    # 9. Auto-reenable probe only recovers previously watchdog-suspended trackers (not user-disabled)
    def test_9_auto_reenable_probe_recovers_only_watchdog_suspended_trackers(self) -> None:
        mock = _MockProwlarrTransport(
            [
                _make_indexer(71, "WatchdogSuspended", protocol="torrent", enable=True),
                _make_indexer(72, "ManuallyDisabled", protocol="torrent", enable=False),
            ],
            test_behavior={71: "timeout", 72: "ok"},
        )

        async def _run() -> tuple[dict[str, Any], dict[str, Any]]:
            with patch.dict(
                os.environ,
                self._env(PROWLARR_WATCHDOG_AUTO_REENABLE_PROBE="true"),
                clear=False,
            ):
                client = mock.build_client()
                try:
                    first = await run_prowlarr_watchdog_sweep(
                        db_path=self.db_path,
                        settings=get_settings(),
                        trigger_source="scheduled",
                        dry_run=False,
                        client=client,
                    )
                    # Now 71 recovers; next sweep should auto-reenable 71 but keep 72 disabled
                    mock.test_behavior[71] = "ok"
                    second = await run_prowlarr_watchdog_sweep(
                        db_path=self.db_path,
                        settings=get_settings(),
                        trigger_source="scheduled",
                        dry_run=False,
                        client=client,
                    )
                    return first, second
                finally:
                    await client.aclose()

        first, second = asyncio.run(_run())
        self.assertEqual(first["suspended_count"], 1)
        self.assertFalse(mock.indexers[72]["enable"])

        self.assertEqual(second["reenabled_count"], 1)
        self.assertTrue(second["synced_to_arrs"])
        self.assertTrue(mock.indexers[71]["enable"])
        self.assertFalse(mock.indexers[72]["enable"])
        by_id = {ev["indexer_id"]: ev for ev in second["events"]}
        self.assertEqual(by_id[71]["outcome"], "reenabled")
        self.assertEqual(by_id[71]["action_taken"], "reenabled")
        self.assertEqual(by_id[72]["outcome"], "skipped_disabled")

    # 10. Runtime config persistence, bounds validation, connected status enrichment, history pagination, and secret redaction
    def test_10_config_persistence_status_enrichment_history_and_secret_redaction(self) -> None:
        from backend.webhook_tracker import apply_runtime_settings_patch

        secret_key = "prowlarr-ultra-secret-key-zx99"
        mock = _MockProwlarrTransport(
            [
                _make_indexer(81, "NZBgeek", protocol="usenet", enable=True),
                _make_indexer(82, "TorrentGalaxy", protocol="torrent", enable=True),
            ],
            test_behavior={82: "timeout"},
            expected_api_key=secret_key,
        )

        env = self._env(PROWLARR_API_KEY=secret_key)
        with patch.dict(os.environ, env, clear=False):
            # Validation rejects out-of-bounds interval & timeout
            with self.assertRaises(ValueError):
                apply_runtime_settings_patch(
                    self.db_path, {"prowlarr_watchdog_interval_minutes": 5}
                )
            with self.assertRaises(ValueError):
                apply_runtime_settings_patch(
                    self.db_path, {"prowlarr_watchdog_timeout_seconds": 1.5}
                )
            with self.assertRaises(ValueError):
                apply_runtime_settings_patch(
                    self.db_path, {"prowlarr_watchdog_timeout_seconds": 120.0}
                )

            # Valid runtime patch persists to runtime_settings.json & updates os.environ
            apply_runtime_settings_patch(
                self.db_path,
                {
                    "prowlarr_watchdog_enabled": True,
                    "prowlarr_watchdog_interval_minutes": 180,
                    "prowlarr_watchdog_timeout_seconds": 12.5,
                    "prowlarr_watchdog_protect_usenet": True,
                    "prowlarr_watchdog_protected_names": ["NZBgeek", "IPT"],
                    "prowlarr_watchdog_auto_reenable_probe": True,
                },
            )
            loaded = load_persisted_runtime_settings(self.db_path)
            self.assertEqual(loaded["PROWLARR_WATCHDOG_INTERVAL_MINUTES"], "180")
            self.assertEqual(loaded["PROWLARR_WATCHDOG_TIMEOUT_SECONDS"], "12.5")
            self.assertEqual(loaded["PROWLARR_WATCHDOG_PROTECTED_NAMES"], "NZBgeek,IPT")
            self.assertEqual(loaded["PROWLARR_WATCHDOG_AUTO_REENABLE_PROBE"], "true")

            cfg = get_settings()
            self.assertEqual(cfg.prowlarr_watchdog_interval_minutes, 180)
            self.assertEqual(cfg.prowlarr_watchdog_timeout_seconds, 12.5)
            self.assertEqual(cfg.prowlarr_watchdog_protected_names, ("NZBgeek", "IPT"))
            self.assertTrue(cfg.prowlarr_watchdog_auto_reenable_probe)

            # Run a sweep and then verify enriched status + paginated history + zero secret leak
            async def _run() -> tuple[dict[str, Any], dict[str, Any]]:
                client = mock.build_client()
                try:
                    sweep = await run_prowlarr_watchdog_sweep(
                        db_path=self.db_path,
                        settings=cfg,
                        trigger_source="manual",
                        dry_run=False,
                        client=client,
                    )
                    status = await get_prowlarr_watchdog_status(
                        db_path=self.db_path,
                        settings=cfg,
                        client=client,
                    )
                    return sweep, status
                finally:
                    await client.aclose()

            sweep, status = asyncio.run(_run())
            self.assertEqual(status["status"], "connected")
            self.assertTrue(status["configured"])
            self.assertEqual(status["last_run"]["id"], sweep["run_id"])
            by_id = {idx["id"]: idx for idx in status["indexers"]}
            self.assertTrue(by_id[81]["protected"])
            self.assertEqual(by_id[81]["last_outcome"], "skipped_protected")
            self.assertTrue(by_id[82]["watchdog_suspended"])
            self.assertEqual(by_id[82]["last_outcome"], "timeout")

            hist = get_prowlarr_watchdog_history(
                db_path=self.db_path, limit=5, offset=0, outcome="timeout"
            )
            self.assertEqual(hist["total_runs"], 1)
            self.assertEqual(hist["total_events"], 1)
            self.assertEqual(hist["events"][0]["indexer_id"], 82)

            redacted = redact_settings_for_api(cfg)
            for blob in (sweep, status, hist, redacted):
                self.assertNotIn(secret_key, json.dumps(blob))

    # 11. FastAPI REST routes & lifespan integration (runs when FastAPI TestClient is installed)
    def test_11_fastapi_watchdog_rest_routes(self) -> None:
        if TestClient is None or fastapi_app is None:  # pragma: no cover
            self.skipTest("FastAPI TestClient not installed")

        env = self._env(PROWLARR_URL="", PROWLARR_API_KEY="", PROWLARR_WATCHDOG_ENABLED="true")
        with patch.dict(os.environ, env, clear=False):
            with TestClient(fastapi_app) as client:
                st_resp = client.get("/api/watchdog/prowlarr/status")
                self.assertEqual(st_resp.status_code, 200)
                self.assertEqual(st_resp.json()["status"], "unconfigured")

                bad_resp = client.patch(
                    "/api/watchdog/prowlarr/config",
                    json={"interval_minutes": 5},
                )
                self.assertEqual(bad_resp.status_code, 422)

                ok_resp = client.patch(
                    "/api/watchdog/prowlarr/config",
                    json={
                        "enabled": True,
                        "interval_minutes": 180,
                        "timeout_seconds": 12.5,
                        "protect_usenet": True,
                        "protected_names": ["NZBgeek", "IPT"],
                        "auto_reenable_probe": True,
                    },
                )
                self.assertEqual(ok_resp.status_code, 200)
                self.assertEqual(ok_resp.json()["config"]["interval_minutes"], 180)

                run_resp = client.post("/api/watchdog/prowlarr/run", json={"dry_run": True})
                self.assertEqual(run_resp.status_code, 200)
                self.assertEqual(run_resp.json()["status"], "unconfigured")

                hist_resp = client.get("/api/watchdog/prowlarr/history?limit=10&offset=0")
                self.assertEqual(hist_resp.status_code, 200)
                self.assertIn("runs", hist_resp.json())

                reenable_resp = client.post(
                    "/api/watchdog/prowlarr/indexers/99/reenable",
                    json={"test_first": True},
                )
                self.assertEqual(reenable_resp.status_code, 200)
                self.assertEqual(reenable_resp.json()["status"], "unconfigured")


if __name__ == "__main__":
    unittest.main()
