from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
import tempfile
import unittest
from pathlib import Path
from typing import Any, Callable, Optional
from unittest.mock import patch

try:
    from fastapi.testclient import TestClient
    from backend.main import app as fastapi_app
except ImportError:  # pragma: no cover - stdlib-only environment fallback
    TestClient = None  # type: ignore[assignment]
    fastapi_app = None  # type: ignore[assignment]

from backend.config import get_settings
from backend.db import init_db
from backend.maintenance import (
    archive_and_clear_list,
    list_archive_logs,
    read_archive_log,
    resolve_archive_dir,
)
from backend.notifications import (
    NotificationEvent,
    TelegramAdapter,
    list_notification_deliveries,
)
from backend.pipeline_tracer import (
    correlate_arr_import_started,
    get_pipeline_trace_detail,
    list_pipeline_traces,
    record_arr_import_outcome,
    record_download_stage,
    record_remux_stage,
)
from backend.prowlarr_watchdog import run_prowlarr_watchdog_sweep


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

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[dict[str, str]] = None,
        params: Optional[dict[str, Any]] = None,
        json: Any = None,
        data: Any = None,
        content: Any = None,
        timeout: Optional[float] = None,
    ) -> _MockResponse:
        call = {
            "method": method.upper(),
            "url": url,
            "headers": headers or {},
            "params": params or {},
            "json": json,
            "data": data,
            "content": content,
        }
        self.calls.append(call)
        return self._handler(method.upper(), url, call)

    async def get(self, url: str, **kwargs: Any) -> _MockResponse:
        return await self.request("GET", url, **kwargs)

    async def post(self, url: str, **kwargs: Any) -> _MockResponse:
        return await self.request("POST", url, **kwargs)

    async def put(self, url: str, **kwargs: Any) -> _MockResponse:
        return await self.request("PUT", url, **kwargs)

    async def __aenter__(self) -> "_MockAsyncHttpClient":
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None


class TestPass13ArchiveMaintenance(unittest.TestCase):
    """Verify safe archive-before-clear queue & history maintenance."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        self.staging_dir = self.root / "staging"
        self.staging_dir.mkdir(parents=True, exist_ok=True)
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _seed_video_jobs(self) -> Path:
        backup_file = self.staging_dir / "movie_keep.orig"
        backup_file.write_bytes(b"backup-data")

        conn = sqlite3.connect(str(self.db_path))
        conn.execute(
            """
            INSERT INTO video_files (
                id, library_type, path, rel_path, file_size, container, roku_status, updated_at
            ) VALUES (1, 'movies', '/media/movies/Sample (2024)/Sample.mkv',
                      'Sample (2024)/Sample.mkv', 1000000, 'matroska', 'DIRECT_PLAY_OK',
                      '2026-01-01T00:00:00Z')
            """
        )
        # Job 1: completed without active backup -> MUST be archived and cleared
        conn.execute(
            """
            INSERT INTO video_jobs (id, video_file_id, job_type, status, progress_pct, error_message, created_at)
            VALUES (1, 1, 'remux_audio', 'completed', 100.0, 'ok', '2026-01-01T00:00:00Z')
            """
        )
        # Job 2: running -> MUST be protected
        conn.execute(
            """
            INSERT INTO video_jobs (id, video_file_id, job_type, status, progress_pct, created_at)
            VALUES (2, 1, 'remux_audio', 'running', 42.0, '2026-01-01T00:00:01Z')
            """
        )
        # Job 3: completed WITH live .orig backup on disk -> MUST be protected
        conn.execute(
            """
            INSERT INTO video_jobs (id, video_file_id, job_type, status, progress_pct, backup_orig_path, created_at)
            VALUES (3, 1, 'remux_audio', 'completed', 100.0, ?, '2026-01-01T00:00:02Z')
            """,
            (str(backup_file),),
        )
        # Job 4: queued -> skipped unless include_queued=True
        conn.execute(
            """
            INSERT INTO video_jobs (id, video_file_id, job_type, status, progress_pct, created_at)
            VALUES (4, 1, 'remux_audio', 'queued', 0.0, '2026-01-01T00:00:03Z')
            """
        )
        # Job 5: failed with embedded secret-looking string -> archived & scrubbed
        conn.execute(
            """
            INSERT INTO video_jobs (id, video_file_id, job_type, status, progress_pct, error_message, created_at)
            VALUES (5, 1, 'remux_audio', 'failed', 10.0, ?, '2026-01-01T00:00:04Z')
            """,
            ("token=" + "123456789:" + "AAFakeSecretTokenValueForScrubbingTest12345",),
        )
        conn.commit()
        conn.close()
        return backup_file

    def test_video_jobs_archive_before_clear_protects_running_and_backups(self) -> None:
        self._seed_video_jobs()

        res = archive_and_clear_list(
            "video_jobs",
            include_queued=False,
            actor="unit-test",
            note="routine cleanup",
            db_path=self.db_path,
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["cleared_count"], 2)  # jobs 1 and 5
        self.assertEqual(res["skipped_count"], 3)  # running (2), backup (3), queued (4)
        self.assertIsNotNone(res["archive_filename"])

        # Archive file exists and is valid JSON with secrets scrubbed
        archive_dir = resolve_archive_dir(self.db_path)
        archive_path = archive_dir / res["archive_filename"]
        self.assertTrue(archive_path.is_file())
        raw_text = archive_path.read_text(encoding="utf-8")
        self.assertNotIn("AAFakeSecretTokenValueForScrubbingTest12345", raw_text)

        payload = json.loads(raw_text)
        self.assertEqual(payload["scope"], "video_jobs")
        self.assertEqual(payload["record_count"], 2)
        archived_ids = sorted(int(r["id"]) for r in payload["records"])
        self.assertEqual(archived_ids, [1, 5])

        # Verify DB still retains protected jobs (2, 3, 4)
        conn = sqlite3.connect(str(self.db_path))
        remaining = [r[0] for r in conn.execute("SELECT id FROM video_jobs ORDER BY id").fetchall()]
        conn.close()
        self.assertEqual(remaining, [2, 3, 4])

        # Now opt-in include_queued=True -> clears job 4, still protects 2 and 3
        res2 = archive_and_clear_list(
            "video_jobs",
            include_queued=True,
            actor="unit-test",
            db_path=self.db_path,
        )
        self.assertEqual(res2["cleared_count"], 1)
        self.assertEqual(res2["skipped_count"], 2)

        # Listing and reading archives works
        listing = list_archive_logs(scope="video_jobs", db_path=self.db_path)
        self.assertEqual(listing["total"], 2)
        detail = read_archive_log(res["archive_filename"], db_path=self.db_path)
        self.assertEqual(detail["content"]["record_count"], 2)

    def test_archive_filename_path_traversal_rejected(self) -> None:
        for bad in [
            "../media_medic.db",
            "../../etc/passwd",
            "sub/file.json",
            "bad\\name.json",
            "not-json.txt",
        ]:
            with self.assertRaises(ValueError):
                read_archive_log(bad, db_path=self.db_path)

    def test_intake_and_watchdog_and_notifications_archive_and_clear(self) -> None:
        conn = sqlite3.connect(str(self.db_path))
        conn.execute(
            """
            INSERT INTO intake_items (
                intake_id, kind, source, filename, source_path, extension,
                size_bytes, status, created_at, updated_at
            ) VALUES ('intk-1', 'video', 'upload', 'clip.mkv', '/staging/intake/clip.mkv', '.mkv',
                      4096, 'inspected', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')
            """
        )
        conn.execute(
            """
            INSERT INTO indexer_watchdog_runs (
                id, trigger_source, started_at, finished_at, tested_count, status
            ) VALUES (1, 'manual', '2026-01-01T00:00:00Z', '2026-01-01T00:00:05Z', 4, 'completed')
            """
        )
        conn.execute(
            """
            INSERT INTO notification_deliveries (
                id, created_at, channel, event_type, status, http_status, payload_summary
            ) VALUES (1, '2026-01-01T00:00:10Z', 'telegram', 'remux_complete', 'sent', 200, 'Ready')
            """
        )
        conn.commit()
        conn.close()

        for scope in ["intake_items", "watchdog_history", "notification_deliveries"]:
            res = archive_and_clear_list(scope, actor="unit-test", db_path=self.db_path)
            self.assertTrue(res["ok"])
            self.assertEqual(res["cleared_count"], 1)
            self.assertIsNotNone(res["archive_filename"])

        all_logs = list_archive_logs(db_path=self.db_path)
        self.assertEqual(all_logs["total"], 3)


class TestPass13EndToEndPipelineSimulation(unittest.TestCase):
    """Simulated full pipeline lifecycle with mocked HTTP (zero live network calls)."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_simulated_watchdog_download_remux_jellyfin_telegram_and_archive(self) -> None:
        mock_bot_token = "123456789:" + "AAFakeTelegramBotTokenPass13TestXYZ987"
        env = {
            "MEDIA_MEDIC_DB_PATH": str(self.db_path),
            "PROWLARR_URL": "http://prowlarr:9696",
            "PROWLARR_API_KEY": "test-prowlarr-key",
            "PROWLARR_WATCHDOG_TIMEOUT_SEC": "5",
            "PROWLARR_WATCHDOG_PROTECT_USENET": "true",
            "TELEGRAM_BOT_TOKEN": mock_bot_token,
            "TELEGRAM_CHAT_ID": "-100123456789",
            "NOTIFY_TELEGRAM_ENABLED": "true",
            "TELEGRAM_EDIT_INTERVAL_SEC": "0.0",
            "TELEGRAM_SILENT_UPDATES": "true",
            "TELEGRAM_PING_ON_READY": "true",
        }

        with patch.dict(os.environ, env, clear=False):
            cfg = get_settings()

            # 1. Watchdog sweep suspends broken public torrent indexer, protects Usenet
            prowlarr_indexers = [
                {"id": 10, "name": "NZBgeek", "protocol": "usenet", "enable": True},
                {"id": 20, "name": "SlowPublicTorrent", "protocol": "torrent", "enable": True},
            ]
            suspended_ids: list[int] = []
            sync_called = {"count": 0}

            def prowlarr_handler(method: str, url: str, call: dict[str, Any]) -> _MockResponse:
                if method == "GET" and url.endswith("/api/v1/indexer"):
                    return _MockResponse(200, prowlarr_indexers)
                if method == "POST" and "/api/v1/indexer/test" in url:
                    body = call.get("json") or {}
                    if body.get("id") == 20:
                        return _MockResponse(400, [{"errorMessage": "Cloudflare timeout"}])
                    return _MockResponse(200, {})
                if method == "PUT" and "/api/v1/indexer/20" in url:
                    suspended_ids.append(20)
                    return _MockResponse(200, call.get("json") or {})
                if method == "POST" and "/api/v1/command" in url:
                    sync_called["count"] += 1
                    return _MockResponse(201, {"id": 99})
                return _MockResponse(200, {})

            mock_prowlarr_http = _MockAsyncHttpClient(prowlarr_handler)
            run_summary = asyncio.run(
                run_prowlarr_watchdog_sweep(
                    db_path=self.db_path,
                    settings=cfg,
                    trigger_source="test",
                    dry_run=False,
                    client=mock_prowlarr_http,
                )
            )
            self.assertEqual(run_summary["suspended_count"], 1)
            self.assertEqual(suspended_ids, [20])
            self.assertTrue(run_summary["synced_to_arrs"])
            self.assertEqual(sync_called["count"], 1)

            # 2. Download complete -> Arr import -> Remux -> Jellyfin 204 -> Ready
            trace = record_download_stage(
                client_type="sabnzbd",
                external_id="sab-job-42",
                title="Show.S01E01.2160p.WEB-DL.mkv",
                stage="downloaded",
                category="tv",
                progress_pct=100.0,
                db_path=self.db_path,
            )
            trace_id = int(trace["id"])
            correlate_arr_import_started(
                arr_source="sonarr",
                title="Show S01E01",
                file_path="/media/tv/Show/Season 01/Show - S01E01.mkv",
                media_type="tv",
                download_id="sab-job-42",
                db_path=self.db_path,
            )
            gated = record_arr_import_outcome(
                trace_id,
                video_file_id=101,
                title="Show S01E01",
                file_path="/media/tv/Show/Season 01/Show - S01E01.mkv",
                roku_status="REMUX_AUDIO_ONLY",
                remux_job_id=501,
                db_path=self.db_path,
            )
            self.assertIsNotNone(gated)
            self.assertFalse(gated["jellyfin_refreshed"])
            record_remux_stage(
                remux_job_id=501,
                stage="remuxing",
                video_file_id=101,
                progress_pct=55.0,
                roku_status="REMUX_AUDIO_ONLY",
                db_path=self.db_path,
            )
            record_remux_stage(
                remux_job_id=501,
                stage="ready",
                video_file_id=101,
                progress_pct=100.0,
                roku_status="DIRECT_PLAY_OK",
                jellyfin_refreshed=True,
                jellyfin_status_code=204,
                db_path=self.db_path,
            )

            detail = get_pipeline_trace_detail(trace_id, db_path=self.db_path)
            self.assertIsNotNone(detail)
            fetched = detail["trace"] if "trace" in detail else detail
            self.assertEqual(fetched["status"], "ready")
            self.assertEqual(fetched["jellyfin_status_code"], 204)
            self.assertTrue(fetched["jellyfin_refreshed"])

            # 3. Live-editing Telegram notification (sendMessage -> editMessageText)
            tg_actions: list[str] = []

            def tg_handler(_method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
                if url.endswith("/sendMessage"):
                    tg_actions.append("sendMessage")
                    return _MockResponse(200, {"ok": True, "result": {"message_id": 777}})
                if url.endswith("/editMessageText"):
                    tg_actions.append("editMessageText")
                    return _MockResponse(200, {"ok": True, "result": {"message_id": 777}})
                return _MockResponse(200, {"ok": True})

            mock_tg_http = _MockAsyncHttpClient(tg_handler)
            tg_adapter = TelegramAdapter(db_path=self.db_path, client=mock_tg_http)

            r1 = asyncio.run(
                tg_adapter.send(
                    NotificationEvent(
                        event_type="remux_progress",
                        title="Show S01E01",
                        trace_id=f"trace:{trace_id}",
                        stage="remuxing",
                        progress_pct=55.0,
                        detail="Remuxing AC3 5.1 + AAC 2.0",
                    ),
                    settings=cfg,
                    db_path=self.db_path,
                )
            )
            r2 = asyncio.run(
                tg_adapter.send(
                    NotificationEvent(
                        event_type="remux_complete",
                        title="Show S01E01",
                        trace_id=f"trace:{trace_id}",
                        stage="ready",
                        progress_pct=100.0,
                        detail="Jellyfin HTTP 204 refreshed",
                    ),
                    settings=cfg,
                    db_path=self.db_path,
                )
            )
            self.assertTrue(r1.ok)
            self.assertTrue(r2.ok)
            self.assertEqual(tg_actions, ["sendMessage", "editMessageText"])

            deliveries = list_notification_deliveries(db_path=self.db_path, limit=10)
            self.assertEqual(deliveries["total"], 2)

            # 4. Safe archive-before-clear on finished pipeline traces
            cleared = archive_and_clear_list(
                "pipeline_traces", actor="e2e-test", db_path=self.db_path
            )
            self.assertEqual(cleared["cleared_count"], 1)
            remaining_traces = list_pipeline_traces(db_path=self.db_path)
            self.assertEqual(remaining_traces["total"], 0)


class TestPass13FastApiEndpoints(unittest.TestCase):
    """Verify Pass 13 API routes via FastAPI TestClient when FastAPI is available."""

    def setUp(self) -> None:
        if TestClient is None or fastapi_app is None:
            self.skipTest("FastAPI TestClient not available in this Python environment")
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        init_db(self.db_path)
        self._prev_db_env = os.environ.get("MEDIA_MEDIC_DB_PATH")
        os.environ["MEDIA_MEDIC_DB_PATH"] = str(self.db_path)
        self.client = TestClient(fastapi_app)

    def tearDown(self) -> None:
        if self._prev_db_env is None:
            os.environ.pop("MEDIA_MEDIC_DB_PATH", None)
        else:
            os.environ["MEDIA_MEDIC_DB_PATH"] = self._prev_db_env
        self._tmp.cleanup()

    def test_maintenance_endpoints_and_traversal_guard(self) -> None:
        conn = sqlite3.connect(str(self.db_path))
        conn.execute(
            """
            INSERT INTO intake_items (
                intake_id, kind, source, filename, source_path, extension,
                size_bytes, status, created_at, updated_at
            ) VALUES ('api-intk-1', 'audio', 'upload', 'track.flac', '/staging/intake/track.flac',
                      '.flac', 2048, 'inspected', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')
            """
        )
        conn.commit()
        conn.close()

        resp = self.client.post(
            "/api/maintenance/clear",
            json={"scope": "intake_items", "actor": "api-test"},
        )
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertTrue(body["ok"])
        self.assertEqual(body["cleared_count"], 1)
        fname = body["archive_filename"]
        self.assertTrue(fname and fname.endswith(".json"))

        list_resp = self.client.get("/api/maintenance/archives?scope=intake_items")
        self.assertEqual(list_resp.status_code, 200)
        self.assertEqual(list_resp.json()["total"], 1)

        dl_resp = self.client.get(f"/api/maintenance/archives/{fname}?download=true")
        self.assertEqual(dl_resp.status_code, 200)
        self.assertIn("attachment", dl_resp.headers.get("content-disposition", ""))

        for bad_url in (
            "/api/maintenance/archives/..%2Fmedia_medic.db",
            "/api/maintenance/archives/sub/file.json",
            "/api/maintenance/archives/bad%5Cname.json",
            "/api/maintenance/archives/..hidden.json",
        ):
            bad_resp = self.client.get(bad_url)
            self.assertEqual(bad_resp.status_code, 400, f"Expected 400 for {bad_url}, got {bad_resp.status_code}")

        # Unmatched /api/* routes must return HTTP 404 JSON (never SPA index.html with 200)
        for missing_api in ("/api/nonexistent-endpoint", "/api/maintenance/unknown", "/api"):
            missing_resp = self.client.get(missing_api)
            self.assertEqual(missing_resp.status_code, 404, f"Expected 404 for {missing_api}")
            self.assertIn("application/json", missing_resp.headers.get("content-type", ""))
            self.assertEqual(missing_resp.json().get("detail"), "Not Found")


class TestPass13PortabilityAndHygiene(unittest.TestCase):
    """Verify Pass 13 deliverables, 4-theme tokens, and zero leaked secrets/IPs/paths."""

    def test_required_pass13_files_exist(self) -> None:
        repo = Path(__file__).resolve().parent.parent
        required = [
            "README.md",
            ".env.example",
            "docker-compose.example.yml",
            ".github/workflows/ci.yml",
            "backend/maintenance.py",
            "src/lib/pipelineApi.ts",
            "src/hooks/usePipelineStream.ts",
            "src/pages/PipelineWorkspace.tsx",
            "src/components/pipeline/PipelineLiveView.tsx",
            "src/components/pipeline/SetupWizard.tsx",
            "src/components/pipeline/IndexerWatchdogPanel.tsx",
            "src/components/pipeline/NotificationsPanel.tsx",
            "src/components/pipeline/ArchiveLogsDrawer.tsx",
        ]
        for rel in required:
            self.assertTrue((repo / rel).is_file(), f"Missing Pass 13 deliverable: {rel}")

    def test_four_arena_themes_and_twilight_present(self) -> None:
        repo = Path(__file__).resolve().parent.parent
        hook_src = (repo / "src/hooks/use-theme.ts").read_text(encoding="utf-8")
        css_src = (repo / "src/styles/arena.css").read_text(encoding="utf-8")
        for token in ("'light'", "'dark'", "'dawn'", "'dusk'", "'system'", "'twilight'"):
            self.assertIn(token, hook_src)
        self.assertIn('[data-theme="dawn"]', css_src)
        self.assertIn('[data-theme="dusk"]', css_src)

    def test_no_leaked_secrets_private_ips_or_windows_host_paths_in_active_scope(self) -> None:
        repo = Path(__file__).resolve().parent.parent
        targets: list[Path] = [
            repo / "README.md",
            repo / ".env.example",
            repo / "docker-compose.example.yml",
            repo / "backend/maintenance.py",
        ]
        for p in (repo / "src").rglob("*"):
            if p.is_file() and p.suffix in {".ts", ".tsx", ".css"}:
                targets.append(p)

        forbidden = [
            ("Telegram token", re.compile(r"\b\d{8,10}:AA[A-Za-z0-9_-]{30,}\b")),
            ("Private 192.168 IP", re.compile(r"\b192\.168\.\d{1,3}\.\d{1,3}\b")),
            (
                "Tailscale CGNAT IP",
                re.compile(r"\b100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b"),
            ),
            (
                "Windows drive host path",
                re.compile(r"(?:[CD]:\\(?:Jellymedia|Temp)|[CD]:/(?:Jellymedia|Temp))", re.I),
            ),
            ("Personal C4 project", re.compile(r"Sincavage_Greenville\.c4p", re.I)),
            ("Legacy music-curator URL", re.compile(r"http://music-curator:3090", re.I)),
        ]

        violations: list[str] = []
        for path in targets:
            text = path.read_text(encoding="utf-8", errors="ignore")
            for label, pat in forbidden:
                for m in pat.finditer(text):
                    line_no = text.count("\n", 0, m.start()) + 1
                    violations.append(
                        f"{path.relative_to(repo).as_posix()}:{line_no} [{label}] -> {m.group(0)}"
                    )

        self.assertEqual(violations, [], "Hygiene violations detected:\n" + "\n".join(violations))


class _SyncMockHttpClient:
    """Synchronous in-memory HTTP mock for Pipeline Doctor & Arr webhook sync tests."""

    def __init__(self, handler: Callable[[str, str, dict[str, Any]], _MockResponse]) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[dict[str, str]] = None,
        params: Optional[dict[str, Any]] = None,
        json: Any = None,
        data: Any = None,
    ) -> _MockResponse:
        call = {
            "method": method.upper(),
            "url": url,
            "headers": headers or {},
            "params": params or {},
            "json": json,
            "data": data,
        }
        self.calls.append(call)
        return self._handler(method.upper(), url, call)


class TestPass13PipelineDoctorDiagnostics(unittest.TestCase):
    """Section 13.1 & 13.4: GET /api/doctor parity, Jellyfin, heartbeat, mount, and auth checks."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        init_db(self.db_path)

        self.mounts: dict[str, Path] = {}
        for name in (
            "staging",
            "remux_work",
            "remux_out",
            "movies",
            "tv",
            "music",
            "jellyfin_music",
        ):
            p = self.root / name
            p.mkdir(parents=True, exist_ok=True)
            self.mounts[name] = p

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _base_env(self, **overrides: str) -> dict[str, str]:
        env = {
            "MEDIA_MEDIC_DB_PATH": str(self.db_path),
            "PUBLIC_MEDIA_MEDIC_URL": "http://media-medic:3090",
            "SONARR_URL": "http://sonarr:8989",
            "SONARR_API_KEY": "sonarr-secret-key-999",
            "RADARR_URL": "http://radarr:7878",
            "RADARR_API_KEY": "radarr-secret-key-888",
            "JELLYFIN_URL": "http://jellyfin:8096",
            "JELLYFIN_API_KEY": "jellyfin-secret-key-777",
            "MM_WEBHOOK_SECRET": "mm-doctor-secret-42",
            "ARR_WEBHOOK_SECRET": "",
            "STAGING_ROOT": str(self.mounts["staging"]),
            "REMUX_WORK_ROOT": str(self.mounts["remux_work"]),
            "REMUX_OUT_ROOT": str(self.mounts["remux_out"]),
            "MOVIES_ROOT": str(self.mounts["movies"]),
            "TV_ROOT": str(self.mounts["tv"]),
            "MUSIC_ROOT": str(self.mounts["music"]),
            "JELLYFIN_MUSIC_ROOT": str(self.mounts["jellyfin_music"]),
        }
        env.update(overrides)
        return env

    @staticmethod
    def _compliant_webhook(
        service: str,
        *,
        hook_id: int = 10,
        name: str = "Media Medic",
        url: Optional[str] = None,
        secret: str = "mm-doctor-secret-42",
        on_rename: bool = False,
        on_import_complete: bool = True,
    ) -> dict[str, Any]:
        target = url or f"http://media-medic:3090/api/webhooks/{service}"
        fields: list[dict[str, Any]] = [
            {"name": "url", "value": target},
            {"name": "method", "value": 1},
        ]
        if secret:
            fields.append(
                {
                    "name": "headers",
                    "value": [{"key": "X-Media-Medic-Secret", "value": secret}],
                }
            )
        hook: dict[str, Any] = {
            "id": hook_id,
            "name": name,
            "implementation": "Webhook",
            "implementationName": "Webhook",
            "configContract": "WebhookSettings",
            "onDownload": True,
            "onUpgrade": True,
            "onRename": on_rename,
            "fields": fields,
            "tags": [],
        }
        if service == "sonarr":
            hook["onImportComplete"] = on_import_complete
        return hook

    def test_doctor_all_healthy_passes_with_zero_secret_leakage(self) -> None:
        from backend.arr_client import record_webhook_source_health
        from backend.pipeline_doctor import run_pipeline_doctor

        record_webhook_source_health(self.db_path, source="sabnzbd", event_type="download_completed")
        record_webhook_source_health(self.db_path, source="rdtclient", event_type="download_completed")

        sonarr_hooks = [self._compliant_webhook("sonarr", hook_id=1)]
        radarr_hooks = [self._compliant_webhook("radarr", hook_id=2)]

        def handler(method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
            if url == "http://sonarr:8989/api/v3/system/status":
                return _MockResponse(200, {"version": "4.0.9"})
            if url == "http://radarr:7878/api/v3/system/status":
                return _MockResponse(200, {"version": "5.14.0"})
            if url == "http://sonarr:8989/api/v3/notification":
                return _MockResponse(200, sonarr_hooks)
            if url == "http://radarr:7878/api/v3/notification":
                return _MockResponse(200, radarr_hooks)
            if url == "http://jellyfin:8096/System/Info":
                return _MockResponse(200, {"ServerName": "HomeJellyfin", "Version": "10.10.3"})
            return _MockResponse(404, {})

        mock_http = _SyncMockHttpClient(handler)
        env = self._base_env()
        with patch.dict(os.environ, env, clear=False):
            report = run_pipeline_doctor(
                settings=get_settings(),
                db_path=self.db_path,
                http_client=mock_http,
            )

        self.assertTrue(report["ok"])
        self.assertEqual(report["status"], "pass")
        self.assertEqual(report["summary"]["fail"], 0)
        self.assertEqual(report["summary"]["warn"], 0)
        self.assertEqual(report["heartbeats"]["sabnzbd"]["status"], "pass")
        self.assertEqual(report["heartbeats"]["rdtclient"]["status"], "pass")
        self.assertTrue(report["heartbeats"]["sabnzbd"]["auth_configured"])
        self.assertEqual(report["auth"]["status"], "pass")
        self.assertEqual(report["auth"]["source"], "MM_WEBHOOK_SECRET")

        # Never leak raw secrets in Doctor output
        serialized = json.dumps(report)
        for canary in (
            "sonarr-secret-key-999",
            "radarr-secret-key-888",
            "jellyfin-secret-key-777",
            "mm-doctor-secret-42",
        ):
            self.assertNotIn(canary, serialized)

    def test_doctor_flags_missing_sonarr_webhook_duplicate_radarr_unwritable_staging_and_unreachable_jellyfin(
        self,
    ) -> None:
        from backend.pipeline_doctor import run_pipeline_doctor

        jellyfin_connect = {
            "id": 99,
            "name": "Jellyfin",
            "implementation": "MediaBrowser",
            "onDownload": False,
            "onUpgrade": False,
            "onRename": True,
            "fields": [],
        }
        sonarr_hooks = [jellyfin_connect]  # Missing Media Medic webhook!
        radarr_hooks = [
            self._compliant_webhook("radarr", hook_id=10, secret=""),
            self._compliant_webhook(
                "radarr",
                hook_id=11,
                name="Media Medic Duplicate",
                url="http://media-medic:3090/api/webhooks/radarr",
                secret="",
            ),
            jellyfin_connect,
        ]

        def handler(method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
            if url == "http://sonarr:8989/api/v3/system/status":
                return _MockResponse(200, {"version": "4.0.9"})
            if url == "http://radarr:7878/api/v3/system/status":
                return _MockResponse(200, {"version": "5.14.0"})
            if url == "http://sonarr:8989/api/v3/notification":
                return _MockResponse(200, sonarr_hooks)
            if url == "http://radarr:7878/api/v3/notification":
                return _MockResponse(200, radarr_hooks)
            if url == "http://jellyfin:8096/System/Info":
                raise ConnectionError("Connection refused to jellyfin:8096 token=jellyfin-secret-key-777")
            return _MockResponse(404, {})

        mock_http = _SyncMockHttpClient(handler)
        staging_path = self.mounts["staging"]

        def fake_writable(p: Path) -> bool:
            return Path(p) != staging_path

        env = self._base_env(MM_WEBHOOK_SECRET="", ARR_WEBHOOK_SECRET="")
        with (
            patch.dict(os.environ, env, clear=False),
            patch("backend.pipeline_doctor._is_dir_writable", side_effect=fake_writable),
        ):
            report = run_pipeline_doctor(
                settings=get_settings(),
                db_path=self.db_path,
                http_client=mock_http,
            )

        self.assertFalse(report["ok"])
        self.assertEqual(report["status"], "fail")
        checks_by_id = {c["id"]: c for c in report["checks"]}

        # 1. Missing Sonarr webhook flagged as fail
        self.assertEqual(checks_by_id["webhook_parity_sonarr"]["status"], "fail")
        self.assertIn("sync-arr-webhooks", checks_by_id["webhook_parity_sonarr"]["remediation"])

        # 2. Duplicate media-medic webhook on Radarr flagged as fail
        self.assertEqual(checks_by_id["webhook_parity_radarr"]["status"], "fail")
        self.assertEqual(checks_by_id["webhook_parity_radarr"]["details"]["duplicate_count"], 1)
        self.assertEqual(checks_by_id["webhook_parity_radarr"]["details"]["duplicate_ids"], [11])

        # 3. Unwritable staging mount flagged as fail
        self.assertEqual(checks_by_id["mount_staging"]["status"], "fail")
        self.assertFalse(checks_by_id["mount_staging"]["details"]["writable"])
        self.assertEqual(checks_by_id["mount_movies"]["status"], "pass")

        # 4. Unreachable Jellyfin flagged as fail without leaking API key
        self.assertEqual(checks_by_id["jellyfin"]["status"], "fail")
        self.assertNotIn("jellyfin-secret-key-777", json.dumps(checks_by_id["jellyfin"]))

        # 5. Unset MM_WEBHOOK_SECRET surfaces non-blocking warn
        self.assertEqual(checks_by_id["webhook_secret"]["status"], "warn")
        self.assertFalse(checks_by_id["webhook_secret"]["details"]["configured"])

        # 6. Missing downloader heartbeats surface warn
        self.assertEqual(checks_by_id["heartbeat_sabnzbd"]["status"], "warn")
        self.assertEqual(checks_by_id["heartbeat_rdtclient"]["status"], "warn")


class TestPass13ArrWebhookSync(unittest.TestCase):
    """Section 13.2 & 13.4: POST /api/doctor/sync-arr-webhooks idempotency, dry_run, and Jellyfin preservation."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _base_env(self, **overrides: str) -> dict[str, str]:
        env = {
            "MEDIA_MEDIC_DB_PATH": str(self.db_path),
            "PUBLIC_MEDIA_MEDIC_URL": "http://media-medic:3090",
            "SONARR_URL": "http://sonarr:8989",
            "SONARR_API_KEY": "sonarr-key-abc",
            "RADARR_URL": "http://radarr:7878",
            "RADARR_API_KEY": "radarr-key-def",
            "MM_WEBHOOK_SECRET": "sync-secret-xyz",
            "ARR_WEBHOOK_SECRET": "",
        }
        env.update(overrides)
        return env

    def test_sync_arr_webhooks_dry_run_then_apply_then_idempotent_preserves_jellyfin(self) -> None:
        from backend.pipeline_doctor import sync_arr_webhooks

        sonarr_jellyfin = {
            "id": 50,
            "name": "Jellyfin",
            "implementation": "MediaBrowser",
            "onDownload": False,
            "onUpgrade": False,
            "onRename": True,
            "fields": [{"name": "host", "value": "jellyfin"}],
        }
        radarr_jellyfin = {
            "id": 60,
            "name": "Jellyfin",
            "implementation": "MediaBrowser",
            "onDownload": True,  # Intentionally distinct so we prove Doctor NEVER mutates Jellyfin
            "onUpgrade": False,
            "onRename": True,
            "fields": [{"name": "host", "value": "jellyfin"}],
        }
        state: dict[str, list[dict[str, Any]]] = {
            # Sonarr has ONLY Jellyfin (Media Medic webhook missing -> must create from schema)
            "sonarr": [json.loads(json.dumps(sonarr_jellyfin))],
            # Radarr has a drifted Media Medic webhook + 1 duplicate media-medic webhook + Jellyfin
            "radarr": [
                {
                    "id": 21,
                    "name": "Media Medic",
                    "implementation": "Webhook",
                    "implementationName": "Webhook",
                    "configContract": "WebhookSettings",
                    "onDownload": True,
                    "onUpgrade": False,
                    "onRename": False,
                    "fields": [
                        {"name": "url", "value": "http://old-media-medic:3090/api/webhooks/radarr"},
                        {"name": "method", "value": 1},
                    ],
                    "tags": [],
                },
                {
                    "id": 22,
                    "name": "Legacy Media Medic",
                    "implementation": "Webhook",
                    "implementationName": "Webhook",
                    "configContract": "WebhookSettings",
                    "onDownload": True,
                    "onUpgrade": True,
                    "onRename": True,
                    "fields": [
                        {"name": "url", "value": "http://media-medic:3090/api/webhooks/radarr"},
                        {"name": "method", "value": 1},
                    ],
                    "tags": [],
                },
                json.loads(json.dumps(radarr_jellyfin)),
            ],
        }
        next_id = {"val": 100}
        tested_services: list[str] = []

        def handler(method: str, url: str, call: dict[str, Any]) -> _MockResponse:
            svc = "sonarr" if "sonarr:8989" in url else "radarr"
            if method == "GET" and url.endswith("/api/v3/notification"):
                return _MockResponse(200, json.loads(json.dumps(state[svc])))
            if method == "GET" and url.endswith("/api/v3/notification/schema"):
                return _MockResponse(
                    200,
                    [
                        {
                            "name": "",
                            "implementation": "Webhook",
                            "implementationName": "Webhook",
                            "configContract": "WebhookSettings",
                            "onDownload": False,
                            "onUpgrade": False,
                            "onRename": False,
                            "onImportComplete": False,
                            "fields": [
                                {"name": "url", "value": ""},
                                {"name": "method", "value": 1},
                                {"name": "headers", "value": []},
                            ],
                            "tags": [],
                        }
                    ],
                )
            if method == "POST" and url.endswith("/api/v3/notification"):
                body = json.loads(json.dumps(call["json"]))
                body["id"] = next_id["val"]
                next_id["val"] += 1
                state[svc].append(body)
                return _MockResponse(201, body)
            if method == "PUT" and "/api/v3/notification/" in url:
                target_id = int(url.rsplit("/", 1)[-1])
                body = json.loads(json.dumps(call["json"]))
                body["id"] = target_id
                state[svc] = [body if n.get("id") == target_id else n for n in state[svc]]
                return _MockResponse(200, body)
            if method == "DELETE" and "/api/v3/notification/" in url:
                target_id = int(url.rsplit("/", 1)[-1])
                state[svc] = [n for n in state[svc] if n.get("id") != target_id]
                return _MockResponse(200, {})
            if method == "POST" and url.endswith("/api/v3/notification/test"):
                tested_services.append(svc)
                return _MockResponse(200, {})
            return _MockResponse(404, {})

        with patch.dict(os.environ, self._base_env(), clear=False):
            # 1. Dry run: ZERO mutations, ZERO test pings, full planned diff
            dry_http = _SyncMockHttpClient(handler)
            dry_res = sync_arr_webhooks(dry_run=True, settings=get_settings(), http_client=dry_http)
            self.assertTrue(dry_res["ok"])
            self.assertTrue(dry_res["dry_run"])
            self.assertTrue(dry_res["changed"])
            self.assertEqual(dry_res["services"]["sonarr"]["action"], "create")
            self.assertEqual(dry_res["services"]["radarr"]["action"], "update")
            self.assertEqual(len(dry_res["services"]["radarr"]["deleted_duplicates"]), 1)
            self.assertEqual(dry_res["services"]["radarr"]["deleted_duplicates"][0]["resource_id"], 22)
            self.assertFalse(dry_res["services"]["sonarr"]["test_ping"]["attempted"])
            mutating_dry = [c for c in dry_http.calls if c["method"] in {"POST", "PUT", "DELETE"}]
            self.assertEqual(mutating_dry, [])

            # 2. Apply sync: creates Sonarr hook from schema, updates Radarr hook, deletes dup #22, pings both
            apply_http = _SyncMockHttpClient(handler)
            apply_res = sync_arr_webhooks(dry_run=False, settings=get_settings(), http_client=apply_http)
            self.assertTrue(apply_res["ok"])
            self.assertFalse(apply_res["dry_run"])
            self.assertTrue(apply_res["changed"])
            self.assertEqual(apply_res["services"]["sonarr"]["action"], "create")
            self.assertTrue(apply_res["services"]["sonarr"]["diff"]["seeded_from_schema"])
            self.assertEqual(apply_res["services"]["radarr"]["action"], "update")
            self.assertEqual(apply_res["services"]["radarr"]["deleted_duplicates"][0]["applied"], True)
            self.assertTrue(apply_res["services"]["sonarr"]["test_ping"]["ok"])
            self.assertTrue(apply_res["services"]["radarr"]["test_ping"]["ok"])
            self.assertEqual(tested_services, ["sonarr", "radarr"])
            self.assertNotIn("sync-secret-xyz", json.dumps(apply_res))

            # Verify both apps now have identical single Media Medic webhook + untouched Jellyfin
            for svc in ("sonarr", "radarr"):
                webhooks = [n for n in state[svc] if n.get("implementation") == "Webhook"]
                self.assertEqual(len(webhooks), 1, f"{svc} should have exactly 1 Media Medic webhook")
                wh = webhooks[0]
                self.assertEqual(wh["name"], "Media Medic")
                self.assertTrue(wh["onDownload"])
                self.assertTrue(wh["onUpgrade"])
                self.assertFalse(wh["onRename"])
                if svc == "sonarr":
                    self.assertTrue(wh["onImportComplete"])
                fields_map = {f["name"]: f["value"] for f in wh["fields"]}
                self.assertEqual(fields_map["url"], f"http://media-medic:3090/api/webhooks/{svc}")
                self.assertEqual(fields_map["method"], 1)
                self.assertEqual(
                    fields_map["headers"],
                    [{"key": "X-Media-Medic-Secret", "value": "sync-secret-xyz"}],
                )

            # Verify Jellyfin entries are completely untouched on both apps
            sonarr_jf_after = [n for n in state["sonarr"] if n.get("implementation") == "MediaBrowser"]
            radarr_jf_after = [n for n in state["radarr"] if n.get("implementation") == "MediaBrowser"]
            self.assertEqual(sonarr_jf_after, [sonarr_jellyfin])
            self.assertEqual(radarr_jf_after, [radarr_jellyfin])

            # 3. Second apply is strictly idempotent (zero changes, zero POST/PUT/DELETE to /notification)
            idemp_http = _SyncMockHttpClient(handler)
            idemp_res = sync_arr_webhooks(dry_run=False, settings=get_settings(), http_client=idemp_http)
            self.assertTrue(idemp_res["ok"])
            self.assertFalse(idemp_res["changed"])
            self.assertEqual(idemp_res["services"]["sonarr"]["action"], "unchanged")
            self.assertEqual(idemp_res["services"]["radarr"]["action"], "unchanged")
            non_test_mutations = [
                c
                for c in idemp_http.calls
                if c["method"] in {"POST", "PUT", "DELETE"} and not c["url"].endswith("/test")
            ]
            self.assertEqual(non_test_mutations, [])


class TestPass13WebhookSecretHardeningAndHookScripts(unittest.TestCase):
    """Section 13.3 & 13.4: MM_WEBHOOK_SECRET auth, legacy fallback, hook scripts, and FastAPI routes."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_verify_webhook_secret_priority_fallback_header_and_query(self) -> None:
        from backend.arr_client import verify_webhook_secret

        # 1. Both unset -> open for local Docker network
        with patch.dict(os.environ, {"MM_WEBHOOK_SECRET": "", "ARR_WEBHOOK_SECRET": ""}, clear=False):
            self.assertTrue(verify_webhook_secret({}))

        # 2. MM_WEBHOOK_SECRET enabled -> accepts X-Media-Medic-Secret, ?secret=, and legacy header
        with patch.dict(
            os.environ,
            {"MM_WEBHOOK_SECRET": "primary-mm-secret", "ARR_WEBHOOK_SECRET": "legacy-arr-secret"},
            clear=False,
        ):
            self.assertTrue(verify_webhook_secret({"X-Media-Medic-Secret": "primary-mm-secret"}))
            self.assertTrue(verify_webhook_secret({"X-MM-Webhook-Secret": "primary-mm-secret"}))
            self.assertTrue(verify_webhook_secret({}, query_params={"secret": "primary-mm-secret"}))

            with self.assertRaises(PermissionError):
                verify_webhook_secret({})
            with self.assertRaises(PermissionError):
                verify_webhook_secret({"X-Media-Medic-Secret": "wrong-secret"})
            # MM_WEBHOOK_SECRET takes priority over ARR_WEBHOOK_SECRET
            with self.assertRaises(PermissionError):
                verify_webhook_secret({"X-Media-Medic-Secret": "legacy-arr-secret"})

        # 3. Fallback to ARR_WEBHOOK_SECRET when MM_WEBHOOK_SECRET is unset
        with patch.dict(
            os.environ,
            {"MM_WEBHOOK_SECRET": "", "ARR_WEBHOOK_SECRET": "legacy-only-secret"},
            clear=False,
        ):
            self.assertTrue(verify_webhook_secret({"X-MM-Webhook-Secret": "legacy-only-secret"}))
            self.assertTrue(verify_webhook_secret({"X-Media-Medic-Secret": "legacy-only-secret"}))
            self.assertTrue(verify_webhook_secret({}, query_params={"secret": "legacy-only-secret"}))
            with self.assertRaises(PermissionError):
                verify_webhook_secret({})

    def test_hook_scripts_read_mm_webhook_secret_env_and_use_canonical_header(self) -> None:
        from backend.download_bridge import generate_portable_hook_script

        with patch.dict(
            os.environ,
            {
                "MM_WEBHOOK_SECRET": "super-secret-canary-13",
                "PUBLIC_MEDIA_MEDIC_URL": "http://media-medic:3090",
            },
            clear=False,
        ):
            cfg = get_settings()
            sab = generate_portable_hook_script("sabnzbd", settings=cfg)
            rdt = generate_portable_hook_script("rdtclient", settings=cfg)

        self.assertTrue(sab["secret_configured"])
        self.assertTrue(rdt["secret_configured"])
        self.assertEqual(sab["secret_env_var"], "MM_WEBHOOK_SECRET")
        self.assertEqual(rdt["secret_env_var"], "MM_WEBHOOK_SECRET")
        self.assertEqual(sab["secret_header"], "X-Media-Medic-Secret")
        self.assertEqual(rdt["secret_header"], "X-Media-Medic-Secret")
        self.assertFalse(sab["contains_secrets"])
        self.assertFalse(rdt["contains_secrets"])
        self.assertIn('headers["X-Media-Medic-Secret"] = MM_WEBHOOK_SECRET', sab["script"])
        self.assertIn('-H "X-Media-Medic-Secret: ${MM_WEBHOOK_SECRET}"', rdt["script"])
        compile(sab["script"], sab["filename"], "exec")
        self.assertNotIn("super-secret-canary-13", json.dumps(sab) + json.dumps(rdt))

    @unittest.skipIf(
        TestClient is None or fastapi_app is None,
        "FastAPI TestClient not available in this Python environment",
    )
    def test_fastapi_doctor_sync_and_secret_enforcement_routes(self) -> None:
        env_enabled = {
            "MEDIA_MEDIC_DB_PATH": str(self.db_path),
            "MM_WEBHOOK_SECRET": "route-mm-secret-99",
            "ARR_WEBHOOK_SECRET": "",
            "SONARR_URL": "",
            "SONARR_API_KEY": "",
            "RADARR_URL": "",
            "RADARR_API_KEY": "",
        }
        with patch.dict(os.environ, env_enabled, clear=False):
            client = TestClient(fastapi_app)

            # 1. /api/webhooks/* and /api/hooks/* reject missing/wrong secret with 401
            for path, body in (
                ("/api/webhooks/sonarr", {"eventType": "Test"}),
                ("/api/webhooks/radarr", {"eventType": "Test"}),
                ("/api/webhooks/seerr", {"notification_type": "TEST_NOTIFICATION"}),
                (
                    "/api/hooks/download-complete",
                    {"client": "sabnzbd", "external_id": "nzo-13", "title": "Ep1", "category": "tv"},
                ),
                (
                    "/api/pipeline/download-complete",
                    {"client": "rdtclient", "external_id": "rdt-13", "title": "Mov1", "category": "movies"},
                ),
            ):
                r_missing = client.post(path, json=body)
                self.assertEqual(r_missing.status_code, 401, f"Expected 401 without secret on {path}")
                r_bad = client.post(path, json=body, headers={"X-Media-Medic-Secret": "nope"})
                self.assertEqual(r_bad.status_code, 401, f"Expected 401 with bad secret on {path}")

            # 2. Header X-Media-Medic-Secret and ?secret= query parameter succeed with 200
            r_sonarr_hdr = client.post(
                "/api/webhooks/sonarr",
                json={"eventType": "Test"},
                headers={"X-Media-Medic-Secret": "route-mm-secret-99"},
            )
            self.assertEqual(r_sonarr_hdr.status_code, 200)

            r_radarr_qs = client.post(
                "/api/webhooks/radarr?secret=route-mm-secret-99",
                json={"eventType": "Test"},
            )
            self.assertEqual(r_radarr_qs.status_code, 200)

            r_seerr_legacy = client.post(
                "/api/webhooks/seerr",
                json={"notification_type": "TEST_NOTIFICATION"},
                headers={"X-MM-Webhook-Secret": "route-mm-secret-99"},
            )
            self.assertEqual(r_seerr_legacy.status_code, 200)

            with patch(
                "backend.download_bridge._dispatch_arr_refresh_command",
                return_value={"ok": True, "service": "sonarr"},
            ):
                r_hook = client.post(
                    "/api/hooks/download-complete?secret=route-mm-secret-99",
                    json={"client": "sabnzbd", "external_id": "nzo-ok-1", "title": "Show.S01E01", "category": "tv"},
                )
            self.assertEqual(r_hook.status_code, 200)

            # 3. GET /api/doctor returns structured checks and shows recorded sabnzbd heartbeat
            r_doc = client.get("/api/doctor")
            self.assertEqual(r_doc.status_code, 200)
            doc_body = r_doc.json()
            self.assertIn("checks", doc_body)
            self.assertEqual(doc_body["auth"]["status"], "pass")
            self.assertEqual(doc_body["heartbeats"]["sabnzbd"]["status"], "pass")
            self.assertNotIn("route-mm-secret-99", r_doc.text)

            # 4. POST /api/doctor/sync-arr-webhooks?dry_run=true returns structured diff
            r_sync = client.post("/api/doctor/sync-arr-webhooks?dry_run=true")
            self.assertEqual(r_sync.status_code, 200)
            self.assertTrue(r_sync.json()["dry_run"])

        # 5. Disabled mode: MM_WEBHOOK_SECRET unset allows local traffic and Doctor warns
        env_disabled = {**env_enabled, "MM_WEBHOOK_SECRET": "", "ARR_WEBHOOK_SECRET": ""}
        with patch.dict(os.environ, env_disabled, clear=False):
            client = TestClient(fastapi_app)
            r_open = client.post("/api/webhooks/sonarr", json={"eventType": "Test"})
            self.assertEqual(r_open.status_code, 200)
            r_doc_open = client.get("/api/doctor")
            self.assertEqual(r_doc_open.status_code, 200)
            self.assertEqual(r_doc_open.json()["auth"]["status"], "warn")


if __name__ == "__main__":
    unittest.main()
