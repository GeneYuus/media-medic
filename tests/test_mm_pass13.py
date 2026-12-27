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
        css_src = (repo / "src/styles/fluent.css").read_text(encoding="utf-8")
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


if __name__ == "__main__":
    unittest.main()
