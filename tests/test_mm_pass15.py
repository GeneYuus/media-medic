from __future__ import annotations

import asyncio
import json
import os
import py_compile
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

from backend.arr_client import handle_radarr_webhook, handle_sonarr_webhook
from backend.config import get_settings
from backend.db import db_session, init_db
from backend.download_bridge import (
    DownloadBridgeService,
    generate_portable_hook_script,
    resolve_target_arrs,
)
from backend.maintenance import archive_single_pipeline_trace, read_archive_log
from backend.pipeline_tracer import (
    get_pipeline_trace_detail,
    list_pipeline_traces,
    record_download_stage,
    record_trace_operator_action,
)
from backend.webhook_tracker import (
    EventHub,
    get_event_hub,
    webhook_live_event_generator,
)

try:
    from fastapi.testclient import TestClient
    from backend.main import app as fastapi_app

    HAS_FASTAPI_TESTCLIENT = True
except Exception:  # pragma: no cover
    TestClient = None  # type: ignore[assignment]
    fastapi_app = None  # type: ignore[assignment]
    HAS_FASTAPI_TESTCLIENT = False


class _MockHttpResponse:
    def __init__(self, status_code: int = 200, payload: Any = None, text: str = "") -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = text or (json.dumps(payload) if payload is not None else "")

    def json(self) -> Any:
        if self._payload is not None:
            return self._payload
        return json.loads(self.text) if self.text else {}


class _SequencedAsyncClient:
    """Async HTTP test double supporting per-attempt response sequences."""

    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    async def request(self, method: str, url: str, **kwargs: Any) -> _MockHttpResponse:
        call = {"method": method, "url": url, **kwargs}
        self.calls.append(call)
        res = self._handler(method, url, kwargs, len(self.calls))
        if isinstance(res, Exception):
            raise res
        return res


class TestMMPass15DownloaderBusAndCorrelation(unittest.TestCase):
    """Section 15.1 — Unified download-complete hook, Arr retry, and single-trace correlation."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        self.movies_dir = self.root / "media" / "movies"
        self.tv_dir = self.root / "media" / "tv"
        self.movies_dir.mkdir(parents=True, exist_ok=True)
        self.tv_dir.mkdir(parents=True, exist_ok=True)
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _base_env(self) -> dict[str, str]:
        return {
            "MEDIA_MEDIC_DB_PATH": str(self.db_path),
            "MUSIC_CURATOR_DB_PATH": str(self.db_path),
            "SONARR_URL": "http://sonarr.test:8989",
            "SONARR_API_KEY": "sonarr-pass15-secret",
            "RADARR_URL": "http://radarr.test:7878",
            "RADARR_API_KEY": "radarr-pass15-secret",
            "MOVIES_ROOT": str(self.movies_dir),
            "TV_ROOT": str(self.tv_dir),
            "ARR_AUTO_REMUX_ON_IMPORT": "false",
            "JELLYFIN_URL": "",
            "JELLYFIN_API_KEY": "",
        }

    def test_sabnzbd_completion_correlates_with_sonarr_download_into_single_trace(self) -> None:
        ep_file = self.tv_dir / "Severance" / "Season 02" / "Severance - S02E03 - Who Is Alive.mkv"
        ep_file.parent.mkdir(parents=True, exist_ok=True)
        ep_file.write_bytes(b"\x00" * 1024)

        client = _SequencedAsyncClient(
            lambda method, url, kwargs, n: _MockHttpResponse(201, {"id": 501, "name": "RefreshMonitoredDownloads"})
        )
        bridge = DownloadBridgeService()

        with patch.dict(os.environ, self._base_env(), clear=False):
            cfg = get_settings()
            hook_res = asyncio.run(
                bridge.handle_download_complete_webhook(
                    client_type="sabnzbd",
                    download_id="SABnzbd_nzo_pass15_sev_s02e03",
                    title="Severance.S02E03.1080p.WEB-DL.H264",
                    category="tv",
                    path="/staging/sabnzbd/complete/tv/Severance.S02E03.1080p.WEB-DL.H264",
                    status="completed",
                    size_bytes=2_147_483_648,
                    settle_delay_seconds=0.0,
                    raw_payload={
                        "client": "sabnzbd",
                        "category": "tv",
                        "title": "Severance.S02E03.1080p.WEB-DL.H264",
                        "download_id": "SABnzbd_nzo_pass15_sev_s02e03",
                        "path": "/staging/sabnzbd/complete/tv/Severance.S02E03.1080p.WEB-DL.H264",
                        "status": "completed",
                        "size_bytes": 2_147_483_648,
                        "api_key": "sonarr-pass15-secret",
                    },
                    db_path=self.db_path,
                    settings=cfg,
                    arr_client=client,
                )
            )
            self.assertTrue(hook_res["ok"])
            self.assertEqual(hook_res["downloader_client"], "sabnzbd")
            self.assertEqual(hook_res["target_arrs"], ["sonarr"])
            self.assertTrue(hook_res["dispatched_targets"]["sonarr"]["ok"])
            self.assertEqual(len(client.calls), 1)
            self.assertIn("/api/v3/command", client.calls[0]["url"])
            self.assertEqual(
                client.calls[0]["json"].get("name"),
                "RefreshMonitoredDownloads",
            )
            trace_id = hook_res["trace_id"]
            self.assertEqual(hook_res["size_bytes"], 2_147_483_648)
            self.assertEqual(hook_res["correlation_hint"]["trace_id"], trace_id)

            # Now Sonarr posts its Download import webhook referencing the same downloadId
            sonarr_payload = {
                "eventType": "Download",
                "downloadId": "SABnzbd_nzo_pass15_sev_s02e03",
                "series": {
                    "id": 77,
                    "title": "Severance",
                    "path": str(self.tv_dir / "Severance"),
                },
                "episodes": [{"id": 7703, "seasonNumber": 2, "episodeNumber": 3, "title": "Who Is Alive"}],
                "episodeFile": {
                    "id": 8803,
                    "path": str(ep_file),
                    "relativePath": "Season 02/Severance - S02E03 - Who Is Alive.mkv",
                },
            }
            direct_play_probe = {
                "format": {"format_name": "matroska,webm", "duration": "3200.0"},
                "streams": [
                    {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080},
                    {
                        "index": 1,
                        "codec_type": "audio",
                        "codec_name": "aac",
                        "channels": 2,
                        "tags": {"language": "eng"},
                        "disposition": {"default": 1},
                    },
                ],
            }
            arr_res = handle_sonarr_webhook(
                sonarr_payload,
                db_path=self.db_path,
                probe_payload=direct_play_probe,
            )
            self.assertTrue(arr_res.get("ok", True))

            traces = list_pipeline_traces(db_path=self.db_path)
            self.assertEqual(traces["total"], 1, "SABnzbd hook + Sonarr Download must share ONE trace")
            only_trace = traces["items"][0]
            self.assertEqual(only_trace["id"], trace_id)
            self.assertEqual(only_trace["downloader_client"], "sabnzbd")
            self.assertEqual(only_trace["media_type"], "tv")

            detail = get_pipeline_trace_detail(trace_id, db_path=self.db_path)
            self.assertIsNotNone(detail)
            raw_payloads = detail["raw_payloads"]
            self.assertIsInstance(raw_payloads["downloader_hook"], dict)
            # Secrets must be scrubbed from stored raw payloads
            self.assertNotIn("sonarr-pass15-secret", json.dumps(raw_payloads))

    def test_rdtclient_completion_correlates_with_radarr_download_into_single_trace(self) -> None:
        movie_file = self.movies_dir / "Dune Part Two (2024)" / "Dune Part Two (2024).mkv"
        movie_file.parent.mkdir(parents=True, exist_ok=True)
        movie_file.write_bytes(b"\x00" * 2048)

        client = _SequencedAsyncClient(
            lambda method, url, kwargs, n: _MockHttpResponse(201, {"id": 602, "name": "RefreshMonitoredDownloads"})
        )
        bridge = DownloadBridgeService()

        with patch.dict(os.environ, self._base_env(), clear=False):
            cfg = get_settings()
            hook_res = asyncio.run(
                bridge.handle_download_complete_webhook(
                    client_type="rdt-client",
                    download_id="rdt_pass15_dune2_hash",
                    title="Dune.Part.Two.2024.2160p.WEB-DL",
                    category="radarr",
                    path="/staging/rdtclient/movies/Dune.Part.Two.2024.2160p.WEB-DL/Dune Part Two (2024).mkv",
                    status="completed",
                    size_bytes=8_589_934_592,
                    settle_delay_seconds=0.0,
                    db_path=self.db_path,
                    settings=cfg,
                    arr_client=client,
                )
            )
            self.assertTrue(hook_res["ok"])
            self.assertEqual(hook_res["downloader_client"], "rdtclient")
            self.assertEqual(hook_res["target_arrs"], ["radarr"])
            self.assertTrue(hook_res["dispatched_targets"]["radarr"]["ok"])
            trace_id = hook_res["trace_id"]

            # Radarr Download webhook omits downloadId to also exercise path/release correlation
            radarr_payload = {
                "eventType": "Download",
                "movie": {
                    "id": 99,
                    "title": "Dune: Part Two",
                    "year": 2024,
                    "folderPath": str(movie_file.parent),
                },
                "movieFile": {
                    "id": 9901,
                    "path": str(movie_file),
                    "relativePath": movie_file.name,
                },
            }
            direct_play_probe = {
                "format": {"format_name": "matroska,webm", "duration": "9900.0"},
                "streams": [
                    {"index": 0, "codec_type": "video", "codec_name": "hevc", "width": 3840, "height": 2160},
                    {
                        "index": 1,
                        "codec_type": "audio",
                        "codec_name": "aac",
                        "channels": 6,
                        "tags": {"language": "eng"},
                        "disposition": {"default": 1},
                    },
                ],
            }
            handle_radarr_webhook(
                radarr_payload,
                db_path=self.db_path,
                probe_payload=direct_play_probe,
            )

            traces = list_pipeline_traces(db_path=self.db_path)
            self.assertEqual(traces["total"], 1, "RDT-Client hook + Radarr Download must share ONE trace")
            self.assertEqual(traces["items"][0]["id"], trace_id)
            self.assertEqual(traces["items"][0]["downloader_client"], "rdtclient")
            self.assertEqual(traces["items"][0]["media_type"], "movie")

    def test_arr_refresh_exponential_retry_and_fail_fast_on_401(self) -> None:
        # 503 twice, then 201 on 3rd attempt
        def _flaky_handler(method: str, url: str, kwargs: dict, attempt: int) -> _MockHttpResponse:
            if attempt < 3:
                return _MockHttpResponse(503, {"error": "busy"})
            return _MockHttpResponse(201, {"id": 9001, "name": "RefreshMonitoredDownloads"})

        flaky_client = _SequencedAsyncClient(_flaky_handler)
        bridge = DownloadBridgeService()

        with patch.dict(os.environ, self._base_env(), clear=False):
            cfg = get_settings()
            res = asyncio.run(
                bridge.trigger_arr_refresh_now(
                    ("sonarr",),
                    settings=cfg,
                    arr_client=flaky_client,
                    max_retries=3,
                    retry_base_delay=0.0,
                )
            )
            self.assertTrue(res["sonarr"]["ok"])
            self.assertEqual(res["sonarr"]["attempts"], 3)
            self.assertEqual(res["sonarr"]["status_code"], 201)

        # 401 unauthorized must fail fast on attempt 1 without wasting retries
        unauth_client = _SequencedAsyncClient(
            lambda method, url, kwargs, attempt: _MockHttpResponse(401, {"error": "unauthorized"})
        )
        bridge2 = DownloadBridgeService()
        with patch.dict(os.environ, self._base_env(), clear=False):
            cfg = get_settings()
            res2 = asyncio.run(
                bridge2.trigger_arr_refresh_now(
                    ("radarr",),
                    settings=cfg,
                    arr_client=unauth_client,
                    max_retries=3,
                    retry_base_delay=0.0,
                )
            )
            self.assertFalse(res2["radarr"]["ok"])
            self.assertEqual(res2["radarr"]["attempts"], 1)
            self.assertEqual(res2["radarr"]["status_code"], 401)

    def test_music_category_routing_and_media_counts(self) -> None:
        self.assertEqual(resolve_target_arrs("music"), ())
        self.assertEqual(resolve_target_arrs("lidarr"), ())
        self.assertEqual(resolve_target_arrs("tv"), ("sonarr",))
        self.assertEqual(resolve_target_arrs("movies"), ("radarr",))
        self.assertEqual(resolve_target_arrs("misc"), ("sonarr", "radarr"))

        tr = record_download_stage(
            client_type="sabnzbd",
            external_id="music-001",
            title="Miles Davis - Kind of Blue (FLAC)",
            category="music",
            stage="downloaded",
            db_path=self.db_path,
        )
        with db_session(self.db_path) as conn:
            conn.execute(
                "UPDATE pipeline_traces SET status = 'ready', canonical_stage = 'complete' WHERE id = ?",
                (tr["id"],),
            )
            conn.commit()
        listed = list_pipeline_traces(status="completed", media_type="music", db_path=self.db_path)
        self.assertEqual(listed["total"], 1)
        self.assertEqual(listed["items"][0]["media_type"], "music")
        self.assertEqual(listed["media_counts"]["music"], 1)


class TestMMPass15ReadOnlyHookScripts(unittest.TestCase):
    """Section 15.2 — Read-only /hooks:ro-safe script syntax, bytecode isolation, and exit-0 behavior."""

    def test_sabnzbd_hook_script_is_readonly_safe_and_exits_zero_on_network_error(self) -> None:
        with patch.dict(
            os.environ,
            {
                "PUBLIC_MEDIA_MEDIC_URL": "http://127.0.0.1:1",
                "MM_WEBHOOK_SECRET": "super-secret-pass15-token",
            },
            clear=False,
        ):
            bundle = generate_portable_hook_script("sabnzbd", settings=get_settings())

        script = bundle["script"]
        self.assertTrue(bundle["read_only_safe"])
        self.assertEqual(bundle["canonical_url"], "http://127.0.0.1:1/api/hooks/download-complete")
        self.assertIn("sys.dont_write_bytecode = True", script)
        self.assertIn("/api/hooks/download-complete", script)
        self.assertIn("/api/pipeline/download-complete", script)
        self.assertIn('headers["X-Media-Medic-Secret"] = MM_WEBHOOK_SECRET', script)
        self.assertNotIn("super-secret-pass15-token", script)

        with tempfile.TemporaryDirectory() as td:
            hooks_dir = Path(td) / "hooks_ro"
            hooks_dir.mkdir(parents=True)
            script_path = hooks_dir / bundle["filename"]
            script_path.write_text(script, encoding="utf-8")
            # Lock down directory as read-only (simulating Docker /hooks:ro mount)
            os.chmod(hooks_dir, stat.S_IRUSR | stat.S_IXUSR | stat.S_IRGRP | stat.S_IXGRP)
            try:
                tmp_pyc = Path(td) / "compiled_sab.pyc"
                py_compile.compile(str(script_path), cfile=str(tmp_pyc), doraise=True)
                self.assertTrue(tmp_pyc.is_file())
                # Verify zero __pycache__ or temp files in hooks_ro
                self.assertEqual([p.name for p in hooks_dir.iterdir()], [bundle["filename"]])

                # Execute against unreachable port 1 with no writable hooks_ro dir
                env = os.environ.copy()
                env.update(
                    {
                        "MM_URL": "http://127.0.0.1:1/api/hooks/download-complete",
                        "MM_FALLBACK_URL": "http://127.0.0.1:1/api/pipeline/download-complete",
                        "MM_WEBHOOK_SECRET": "test-secret",
                        "MM_TIMEOUT": "1",
                        "MM_RETRIES": "1",
                        "SAB_NZO_ID": "SABnzbd_nzo_ro_test",
                        "SAB_BYTES": "1048576",
                    }
                )
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        str(script_path),
                        "/tmp/nonexistent-final-dir",
                        "Test.Show.S01E01.nzb",
                        "Test.Show.S01E01",
                        "",
                        "tv",
                        "",
                        "0",
                    ],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(proc.returncode, 0, f"Expected exit 0, stderr={proc.stderr}")
                self.assertIn("media-medic hook=sabnzbd", proc.stdout)
                self.assertEqual(len(proc.stdout.strip().splitlines()), 1)
                self.assertEqual([p.name for p in hooks_dir.iterdir()], [bundle["filename"]])
            finally:
                os.chmod(hooks_dir, stat.S_IRWXU)

    def test_rdtclient_hook_script_passes_sh_n_and_exits_zero_on_network_error(self) -> None:
        with patch.dict(
            os.environ,
            {
                "PUBLIC_MEDIA_MEDIC_URL": "http://127.0.0.1:1",
                "MM_WEBHOOK_SECRET": "super-secret-rdt-token",
            },
            clear=False,
        ):
            bundle = generate_portable_hook_script("rdtclient", settings=get_settings())

        script = bundle["script"]
        self.assertTrue(bundle["read_only_safe"])
        self.assertTrue(script.startswith("#!/bin/sh\n"))
        self.assertIn("/api/hooks/download-complete", script)
        self.assertIn("${MM_WEBHOOK_SECRET:-}", script)
        self.assertIn('-H "X-Media-Medic-Secret: ${MM_WEBHOOK_SECRET}"', script)
        self.assertNotIn("super-secret-rdt-token", script)

        with tempfile.TemporaryDirectory() as td:
            hooks_dir = Path(td) / "hooks_ro"
            hooks_dir.mkdir(parents=True)
            script_path = hooks_dir / bundle["filename"]
            script_path.write_text(script, encoding="utf-8")
            os.chmod(script_path, stat.S_IRUSR | stat.S_IXUSR)
            os.chmod(hooks_dir, stat.S_IRUSR | stat.S_IXUSR)
            try:
                syntax = subprocess.run(
                    ["sh", "-n", str(script_path)],
                    capture_output=True,
                    text=True,
                    timeout=5,
                )
                self.assertEqual(syntax.returncode, 0, f"sh -n failed: {syntax.stderr}")

                env = os.environ.copy()
                env.update(
                    {
                        "MM_URL": "http://127.0.0.1:1/api/hooks/download-complete",
                        "MM_FALLBACK_URL": "http://127.0.0.1:1/api/pipeline/download-complete",
                        "MM_TIMEOUT": "1",
                        "MM_RETRIES": "1",
                    }
                )
                proc = subprocess.run(
                    [
                        "sh",
                        str(script_path),
                        "Dune.Part.Two.2024",
                        "radarr",
                        "/tmp/nonexistent-movie",
                        "rdt_ro_hash_123",
                        "4096",
                    ],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(proc.returncode, 0, f"Expected exit 0, stderr={proc.stderr}")
                self.assertIn("media-medic hook=rdtclient", proc.stdout)
                self.assertEqual(len(proc.stdout.strip().splitlines()), 1)
                self.assertEqual([p.name for p in hooks_dir.iterdir()], [bundle["filename"]])
            finally:
                os.chmod(hooks_dir, stat.S_IRWXU)
                os.chmod(script_path, stat.S_IRWXU)


class TestMMPass15SSEAndOperatorActions(unittest.TestCase):
    """Sections 15.3 & 15.4 — Unified SSE (/api/webhooks/live + /api/pipeline/stream) and inline operator routes."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        init_db(self.db_path)

    def tearDown(self) -> None:
        get_event_hub().reset()
        self._tmp.cleanup()

    def test_sse_generator_emits_live_trace_transition_and_replay(self) -> None:
        hub = EventHub(maxlen=50)

        async def _run_stream() -> list[str]:
            frames: list[str] = []
            gen = webhook_live_event_generator(
                db_path=self.db_path,
                poll_interval=0.25,
                once=False,
                hub=hub,
                keepalive_interval=60.0,
            )
            try:
                first = await asyncio.wait_for(gen.__anext__(), timeout=3.0)
                frames.append(first)
                # Mutate trace directly in SQLite (verifies DB-poll fallback as well as EventHub push)
                record_download_stage(
                    client_type="sabnzbd",
                    external_id="sse-nzo-1",
                    title="Andor.S02E01.1080p",
                    category="tv",
                    stage="downloaded",
                    db_path=self.db_path,
                )
                second = await asyncio.wait_for(gen.__anext__(), timeout=3.0)
                frames.append(second)
            finally:
                await gen.aclose()
            return frames

        frames = asyncio.run(_run_stream())
        self.assertGreaterEqual(len(frames), 2)
        self.assertTrue(frames[0].startswith("event: snapshot\n"))
        self.assertTrue(frames[1].startswith("event: trace\n"))
        self.assertIn("Andor.S02E01.1080p", frames[1])
        self.assertIn("\nid: ", frames[1])

        # Verify Last-Event-ID replay returns events after ID 0
        async def _run_replay() -> list[str]:
            out: list[str] = []
            async for frame in webhook_live_event_generator(
                db_path=self.db_path,
                once=True,
                last_event_id=0,
                hub=hub,
            ):
                out.append(frame)
            return out

        replayed = asyncio.run(_run_replay())
        self.assertTrue(any("event: trace\n" in f and "Andor.S02E01.1080p" in f for f in replayed))

    def test_single_trace_archive_writes_json_log_before_deleting(self) -> None:
        tr = record_download_stage(
            client_type="rdtclient",
            external_id="arch-hash-1",
            title="Arrival (2016)",
            category="movies",
            stage="downloaded",
            download_path="/staging/rdtclient/movies/Arrival.2016",
            size_bytes=4_000_000_000,
            db_path=self.db_path,
        )
        tid = tr["id"]

        archived = archive_single_pipeline_trace(
            tid,
            actor="ui",
            db_path=self.db_path,
            settings=get_settings(),
        )
        self.assertIsNotNone(archived)
        self.assertTrue(archived["ok"])
        self.assertEqual(archived["trace_id"], tid)
        self.assertTrue(archived["archive_filename"].endswith(".json"))

        # Confirm trace is deleted from SQLite live view
        self.assertIsNone(get_pipeline_trace_detail(tid, db_path=self.db_path))

        # Confirm archive file exists on disk and holds the trace record
        log_entry = read_archive_log(archived["archive_filename"], db_path=self.db_path)
        self.assertEqual(log_entry["content"]["record_count"], 1)
        self.assertEqual(log_entry["content"]["records"][0]["title"], "Arrival (2016)")

        # Second call returns None (already gone)
        self.assertIsNone(archive_single_pipeline_trace(tid, db_path=self.db_path))

    @unittest.skipUnless(HAS_FASTAPI_TESTCLIENT, "fastapi TestClient unavailable")
    def test_fastapi_routes_hooks_stream_and_operator_actions(self) -> None:
        env = {
            "MEDIA_MEDIC_DB_PATH": str(self.db_path),
            "MUSIC_CURATOR_DB_PATH": str(self.db_path),
            "SONARR_URL": "http://sonarr.test:8989",
            "SONARR_API_KEY": "sonarr-key-15",
            "RADARR_URL": "http://radarr.test:7878",
            "RADARR_API_KEY": "radarr-key-15",
            "MM_WEBHOOK_SECRET": "pass15-shared-secret",
        }
        mock_client = _SequencedAsyncClient(
            lambda method, url, kwargs, n: _MockHttpResponse(201, {"id": 777})
        )
        test_bridge = DownloadBridgeService()
        orig_handle = test_bridge.handle_download_complete_webhook
        orig_trigger = test_bridge.trigger_arr_refresh_now

        async def _patched_handle(*args: Any, **kwargs: Any) -> dict[str, Any]:
            kwargs.setdefault("arr_client", mock_client)
            return await orig_handle(*args, **kwargs)

        async def _patched_trigger(*args: Any, **kwargs: Any) -> dict[str, Any]:
            kwargs.setdefault("arr_client", mock_client)
            return await orig_trigger(*args, **kwargs)

        test_bridge.handle_download_complete_webhook = _patched_handle  # type: ignore[method-assign]
        test_bridge.trigger_arr_refresh_now = _patched_trigger  # type: ignore[method-assign]

        with patch.dict(os.environ, env, clear=False), patch(
            "backend.main.get_download_bridge", return_value=test_bridge
        ):
            client = TestClient(fastapi_app)

            # 1) Unauthorized hook call rejected with 401
            r_unauth = client.post(
                "/api/hooks/download-complete",
                json={"client": "sabnzbd", "category": "tv", "title": "Blocked.Show.S01E01"},
            )
            self.assertEqual(r_unauth.status_code, 401)

            # 2) Authorized canonical /api/hooks/download-complete succeeds
            r_hook = client.post(
                "/api/hooks/download-complete",
                headers={"X-Media-Medic-Secret": "pass15-shared-secret"},
                json={
                    "client": "sabnzbd",
                    "category": "tv",
                    "title": "Silo.S02E05.1080p",
                    "download_id": "SAB_nzo_silo_205",
                    "path": "/staging/sabnzbd/complete/tv/Silo.S02E05.1080p",
                    "status": "completed",
                    "size_bytes": 1_500_000_000,
                    "settle_delay_seconds": 0,
                },
            )
            self.assertEqual(r_hook.status_code, 200, r_hook.text)
            body = r_hook.json()
            self.assertTrue(body["ok"])
            trace_id = body["trace_id"]

            # 3) Legacy alias /api/pipeline/download-complete also works with ?secret=
            r_legacy = client.post(
                "/api/pipeline/download-complete?secret=pass15-shared-secret",
                json={
                    "client": "rdtclient",
                    "category": "movies",
                    "title": "Alien.Romulus.2024.1080p",
                    "download_id": "rdt_romulus_01",
                    "status": "completed",
                    "settle_delay_seconds": 0,
                },
            )
            self.assertEqual(r_legacy.status_code, 200, r_legacy.text)

            # 4) Unified SSE endpoints (/api/pipeline/stream and /api/webhooks/live) both serve SSE
            r_stream = client.get("/api/pipeline/stream?once=true")
            self.assertEqual(r_stream.status_code, 200)
            self.assertIn("text/event-stream", r_stream.headers.get("content-type", ""))
            self.assertEqual(r_stream.headers.get("x-accel-buffering"), "no")
            self.assertIn("event: snapshot", r_stream.text)

            r_live = client.get("/api/webhooks/live?once=true")
            self.assertEqual(r_live.status_code, 200)
            self.assertIn("event: snapshot", r_live.text)

            # 5) Operator action: Trigger Arr Refresh
            r_arr = client.post(f"/api/pipeline/traces/{trace_id}/arr-refresh")
            self.assertEqual(r_arr.status_code, 200, r_arr.text)
            self.assertTrue(r_arr.json()["ok"])
            self.assertEqual(r_arr.json()["targets"], ["sonarr"])

            # 6) Operator action: Trigger Jellyfin Scan (mocked async_trigger_jellyfin_refresh)
            from backend.models import JellyfinSyncResponse

            async def _fake_jf_refresh(**kwargs: Any) -> JellyfinSyncResponse:
                return JellyfinSyncResponse(
                    ok=True,
                    status_code=204,
                    target="http://jellyfin:8096",
                    scope=kwargs.get("scope", "tv"),
                    library_id="tv-lib-1",
                    already_running=False,
                    message="Triggered tv library scan",
                    triggered_at="2026-12-28T00:00:00Z",
                )

            with patch("backend.main.async_trigger_jellyfin_refresh", side_effect=_fake_jf_refresh):
                r_jf = client.post(f"/api/pipeline/traces/{trace_id}/jellyfin-scan")
            self.assertEqual(r_jf.status_code, 200, r_jf.text)
            self.assertEqual(r_jf.json()["scope"], "tv")
            self.assertTrue(r_jf.json()["trace"]["jellyfin_refreshed"])

            # 7) Operator action: Archive single trace removes it from live list
            r_arch = client.post(f"/api/pipeline/traces/{trace_id}/archive")
            self.assertEqual(r_arch.status_code, 200, r_arch.text)
            self.assertTrue(r_arch.json()["ok"])
            self.assertEqual(client.get(f"/api/pipeline/traces/{trace_id}").status_code, 404)


if __name__ == "__main__":
    unittest.main()
