from __future__ import annotations

import io
import json
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import zipfile
from contextlib import redirect_stderr
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest import mock

from backend import c4_rebuild
from backend.db import db_session, init_db
from backend.sync import (
    JellyfinSyncError,
    build_sync_status_payload,
    increment_control4_dirty,
    mark_control4_scanned,
    trigger_jellyfin_refresh,
)


def _make_sample_c4p(target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("mm.db", b"SQLite format 3\x00" + b"\x00" * 64)
        zf.writestr("project.xml", "<project name='Sincavage_Greenville'/>")


def _make_stub_builder(script_path: Path) -> None:
    script_path.write_text(
        "print('ALBUMS=42 | SONGS=512 | ART_KEPT=40 | DUPS=3', flush=True)\n",
        encoding="utf-8",
    )


class _MockJellyfinServer:
    def __init__(self, *, mode: str = "idle") -> None:
        self.mode = mode
        self.requests: list[tuple[str, str]] = []
        server_ref = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:  # noqa: N802
                server_ref.requests.append(("GET", self.path))
                if server_ref.mode == "401":
                    self.send_response(401)
                    self.end_headers()
                    return
                if server_ref.mode == "503":
                    self.send_response(503)
                    self.end_headers()
                    return
                if self.path.startswith("/ScheduledTasks"):
                    state = "Running" if server_ref.mode == "running" else "Idle"
                    body = json.dumps(
                        [
                            {
                                "Name": "Scan Media Library",
                                "Key": "RefreshLibrary",
                                "State": state,
                                "CurrentProgressPercentage": 64.0 if state == "Running" else 0.0,
                            }
                        ]
                    ).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path.startswith("/Library/VirtualFolders"):
                    body = json.dumps(
                        [
                            {"Name": "Music", "CollectionType": "music", "ItemId": "lib-music"},
                            {"Name": "Movies", "CollectionType": "movies", "ItemId": "lib-movies"},
                            {"Name": "TV Shows", "CollectionType": "tvshows", "ItemId": "lib-tv"},
                        ]
                    ).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self) -> None:  # noqa: N802
                server_ref.requests.append(("POST", self.path))
                if server_ref.mode == "401":
                    self.send_response(401)
                    self.end_headers()
                    return
                if server_ref.mode == "503":
                    self.send_response(503)
                    self.end_headers()
                    return
                self.send_response(204)
                self.end_headers()

        self._httpd = HTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._httpd.server_address[1]}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()


class TestMmPass8Control4AndJellyfin(unittest.TestCase):
    def test_preflight_failures_persist_last_build_and_raise_typed_status(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            missing_src = tmp_path / "control4" / "Sincavage_Greenville.c4p"
            out_c4p = tmp_path / "control4" / "MM_Clean_Music.c4p"
            last_build = tmp_path / "data" / "c4_last_build.json"
            db_path = tmp_path / "data" / "media_medic.db"
            init_db(db_path)

            with (
                mock.patch.object(c4_rebuild, "SRC_C4P", missing_src),
                mock.patch.object(c4_rebuild, "OUT_C4P", out_c4p),
                mock.patch.object(c4_rebuild, "LAST_BUILD_PATH", last_build),
            ):
                c4_rebuild._set_state(status="idle", stage="idle", error=None)
                with self.assertRaises(c4_rebuild.C4PreflightError) as ctx:
                    c4_rebuild.start_c4_rebuild(db_path=db_path)
                self.assertEqual(ctx.exception.status_code, 400)
                self.assertTrue(last_build.is_file())
                persisted = json.loads(last_build.read_text(encoding="utf-8"))
                self.assertEqual(persisted["status"], "failed")
                self.assertIn("Sincavage_Greenville.c4p", persisted["error"])

    def test_rebuild_persists_metadata_hydrates_after_restart_and_clears_dirty_before_completed(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            src_c4p = tmp_path / "control4" / "Sincavage_Greenville.c4p"
            out_c4p = tmp_path / "control4" / "MM_Clean_Music.c4p"
            work_db = tmp_path / "staging" / "c4_rebuild_mm.db"
            last_build = tmp_path / "data" / "c4_last_build.json"
            db_path = tmp_path / "data" / "media_medic.db"
            stub_builder = tmp_path / "build_c4_mm_stub.py"

            _make_sample_c4p(src_c4p)
            _make_stub_builder(stub_builder)
            init_db(db_path)
            increment_control4_dirty(db_path=db_path, delta=3)

            observed_status_inside_callback: list[str] = []

            def _on_complete() -> None:
                observed_status_inside_callback.append(c4_rebuild.get_c4_rebuild_status()["status"])
                mark_control4_scanned(db_path=db_path)

            with (
                mock.patch.object(c4_rebuild, "SRC_C4P", src_c4p),
                mock.patch.object(c4_rebuild, "OUT_C4P", out_c4p),
                mock.patch.object(c4_rebuild, "WORK_DB", work_db),
                mock.patch.object(c4_rebuild, "LAST_BUILD_PATH", last_build),
                mock.patch.object(c4_rebuild, "BUILDER_SCRIPT", stub_builder),
            ):
                c4_rebuild._set_state(status="idle", stage="idle", error=None)
                c4_rebuild.start_c4_rebuild(on_complete=_on_complete, db_path=db_path)

                deadline = time.time() + 10.0
                final_status = c4_rebuild.get_c4_rebuild_status()
                while final_status["status"] == "running" and time.time() < deadline:
                    time.sleep(0.05)
                    final_status = c4_rebuild.get_c4_rebuild_status()

                self.assertEqual(final_status["status"], "completed")
                self.assertEqual(observed_status_inside_callback, ["running"])
                self.assertEqual(final_status["albums"], 42)
                self.assertEqual(final_status["songs"], 512)
                self.assertEqual(final_status["art_kept"], 40)
                self.assertEqual(final_status["dups"], 3)
                self.assertTrue(out_c4p.is_file())
                self.assertTrue(last_build.is_file())

                # Verify sync_state is clean immediately after status transitions to completed
                with db_session(db_path) as conn:
                    sync_payload = build_sync_status_payload(conn, poll_jellyfin=False)
                    self.assertFalse(sync_payload["control4_dirty"])
                    self.assertEqual(sync_payload["control4_dirty_count"], 0)

                # Simulate container restart: reset in-memory state to idle and ensure hydration works
                c4_rebuild._set_state(
                    status="idle",
                    stage="idle",
                    albums=None,
                    songs=None,
                    art_kept=None,
                    covers=None,
                    dups=None,
                    size_mb=None,
                    completed_at=None,
                )
                hydrated = c4_rebuild.get_c4_rebuild_status()
                self.assertEqual(hydrated["status"], "completed")
                self.assertEqual(hydrated["albums"], 42)
                self.assertEqual(hydrated["songs"], 512)
                self.assertEqual(hydrated["art_kept"], 40)
                self.assertEqual(hydrated["dups"], 3)
                self.assertIsNotNone(hydrated["completed_at"])

    def test_on_complete_callback_exception_logged_to_stderr(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            src_c4p = tmp_path / "control4" / "Sincavage_Greenville.c4p"
            out_c4p = tmp_path / "control4" / "MM_Clean_Music.c4p"
            work_db = tmp_path / "staging" / "c4_rebuild_mm.db"
            last_build = tmp_path / "data" / "c4_last_build.json"
            db_path = tmp_path / "data" / "media_medic.db"
            stub_builder = tmp_path / "build_c4_mm_stub.py"

            _make_sample_c4p(src_c4p)
            _make_stub_builder(stub_builder)
            init_db(db_path)

            def _boom() -> None:
                raise sqlite3.OperationalError("simulated db lock")

            err_buf = io.StringIO()
            with (
                mock.patch.object(c4_rebuild, "SRC_C4P", src_c4p),
                mock.patch.object(c4_rebuild, "OUT_C4P", out_c4p),
                mock.patch.object(c4_rebuild, "WORK_DB", work_db),
                mock.patch.object(c4_rebuild, "LAST_BUILD_PATH", last_build),
                mock.patch.object(c4_rebuild, "BUILDER_SCRIPT", stub_builder),
                redirect_stderr(err_buf),
            ):
                c4_rebuild._set_state(status="idle", stage="idle", error=None)
                c4_rebuild._run_rebuild(on_complete=_boom, db_path=db_path)

            self.assertIn("simulated db lock", err_buf.getvalue())
            self.assertEqual(c4_rebuild.get_c4_rebuild_status()["status"], "completed")

    def test_jellyfin_refresh_diagnostics_running_401_503_and_video_scope(self) -> None:
        srv = _MockJellyfinServer(mode="idle")
        def _as_dict(val: object) -> dict:
            return val.model_dump() if hasattr(val, "model_dump") else val  # type: ignore[return-value]

        try:
            # 1. Idle -> 204 Refresh triggered (music + video scopes)
            res_music = _as_dict(
                trigger_jellyfin_refresh(
                    scope="music",
                    jellyfin_url=srv.base_url,
                    api_key="valid-key",
                    check_active_scan=True,
                )
            )
            self.assertTrue(res_music["ok"])
            self.assertFalse(res_music["already_running"])
            self.assertIn("Refresh triggered", res_music["message"])

            res_video = _as_dict(
                trigger_jellyfin_refresh(
                    scope="video",
                    jellyfin_url=srv.base_url,
                    api_key="valid-key",
                    check_active_scan=True,
                )
            )
            self.assertTrue(res_video["ok"])
            self.assertIn("Refresh triggered", res_video["message"])

            # 2. Already running scan
            srv.mode = "running"
            res_running = _as_dict(
                trigger_jellyfin_refresh(
                    scope="music",
                    jellyfin_url=srv.base_url,
                    api_key="valid-key",
                    check_active_scan=True,
                )
            )
            self.assertTrue(res_running["ok"])
            self.assertTrue(res_running["already_running"])
            self.assertIn("Jellyfin scan already running", res_running["message"])

            # 3. 401 unauthorized API key
            srv.mode = "401"
            with self.assertRaises(JellyfinSyncError) as auth_ctx:
                trigger_jellyfin_refresh(
                    scope="music",
                    jellyfin_url=srv.base_url,
                    api_key="bad-key",
                    check_active_scan=True,
                )
            self.assertEqual(auth_ctx.exception.status_code, 401)
            self.assertIn("JELLYFIN_API_KEY", auth_ctx.exception.detail)

            # 4. 503 busy/unreachable
            srv.mode = "503"
            with self.assertRaises(JellyfinSyncError) as unavail_ctx:
                trigger_jellyfin_refresh(
                    scope="music",
                    jellyfin_url=srv.base_url,
                    api_key="valid-key",
                    check_active_scan=True,
                )
            self.assertEqual(unavail_ctx.exception.status_code, 503)
            self.assertIn("503", unavail_ctx.exception.detail)
        finally:
            srv.stop()


if __name__ == "__main__":
    unittest.main()
