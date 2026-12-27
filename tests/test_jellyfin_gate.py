from __future__ import annotations

import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from backend import arr_client
from backend.db import init_db


class TestJellyfinDirectPlayGate(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.movies_dir = self.root / "movies"
        self.tv_dir = self.root / "tv"
        self.movies_dir.mkdir(parents=True, exist_ok=True)
        self.tv_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.root / "mm.db"
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _seed_video(self, video_id: int, title: str, file_path: Path, library_type: str, roku_status: str) -> None:
        from backend.db import db_session
        root = self.movies_dir if library_type == "movie" else self.tv_dir
        try:
            rel = file_path.relative_to(root).as_posix()
        except ValueError:
            rel = file_path.name
        with db_session(self.db_path) as conn:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(video_files)").fetchall()}
            data = {}
            if "id" in cols: data["id"] = video_id
            if "file_path" in cols: data["file_path"] = file_path.as_posix()
            if "path" in cols: data["path"] = file_path.as_posix()
            if "rel_path" in cols: data["rel_path"] = rel
            if "library_type" in cols: data["library_type"] = library_type
            if "title" in cols: data["title"] = title
            if "roku_status" in cols: data["roku_status"] = roku_status
            if "origin_lang" in cols: data["origin_lang"] = "eng"
            if "origin_confidence" in cols: data["origin_confidence"] = 1.0
            if "is_foreign_film" in cols: data["is_foreign_film"] = 0
            now = datetime.now(timezone.utc).isoformat()
            if "created_at" in cols: data["created_at"] = now
            if "updated_at" in cols: data["updated_at"] = now
            if data:
                keys = ", ".join(data.keys())
                qs = ", ".join("?" for _ in data)
                conn.execute(f"INSERT OR REPLACE INTO video_files ({keys}) VALUES ({qs})", list(data.values()))

    def _env(self) -> dict[str, str]:
        return {
            "MOVIES_ROOT": self.movies_dir.as_posix(),
            "TV_ROOT": self.tv_dir.as_posix(),
            "ARR_PATH_MAPS": f"/data/Movies={self.movies_dir.as_posix()},/data/TV={self.tv_dir.as_posix()}",
        }

    def test_radarr_direct_play_ready_refreshes_jellyfin_immediately(self) -> None:
        f = self.movies_dir / "Movie (2024)" / "Movie.mkv"
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(b"ok")
        payload = {
            "eventType": "Download",
            "movie": {"id": 1, "title": "Movie", "year": 2024},
            "movieFile": {"path": "/data/Movies/Movie (2024)/Movie.mkv"},
        }
        self._seed_video(10, "Movie", f, "movie", "DIRECT_PLAY_READY")
        inspected = {
            "video": {"id": 10, "title": "Movie", "file_path": f.as_posix(), "origin_lang": "eng", "origin_confidence": 1.0, "is_foreign_film": False, "roku_status": "DIRECT_PLAY_READY"},
            "plan": {"status": "DIRECT_PLAY_READY"},
        }
        with (
            patch.dict(os.environ, self._env()),
            patch.object(arr_client, "_check_post_swap_loop_guard", return_value=None),
            patch.object(arr_client, "inspect_and_upsert_video_file", return_value=inspected),
            patch.object(arr_client, "_maybe_enqueue_auto_remux", return_value=None),
            patch.object(arr_client, "trigger_jellyfin_video_refresh", return_value={"ok": True, "status_code": 204}) as mock_jf,
        ):
            res = arr_client.handle_radarr_webhook(payload, db_path=self.db_path)
        self.assertTrue(res["ok"])
        mock_jf.assert_called_once_with(scope="movies", db_path=self.db_path)

    def test_radarr_remux_enqueued_holds_jellyfin_refresh(self) -> None:
        f = self.movies_dir / "Movie (2024)" / "Movie.mkv"
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(b"ok")
        payload = {
            "eventType": "Download",
            "movie": {"id": 1, "title": "Movie", "year": 2024},
            "movieFile": {"path": "/data/Movies/Movie (2024)/Movie.mkv"},
        }
        self._seed_video(11, "Movie", f, "movie", "REMUX_AUDIO_ONLY")
        inspected = {
            "video": {"id": 11, "title": "Movie", "file_path": f.as_posix(), "origin_lang": "eng", "origin_confidence": 1.0, "is_foreign_film": False, "roku_status": "REMUX_AUDIO_ONLY"},
            "plan": {"status": "REMUX_AUDIO_ONLY"},
        }
        with (
            patch.dict(os.environ, self._env()),
            patch.object(arr_client, "_check_post_swap_loop_guard", return_value=None),
            patch.object(arr_client, "inspect_and_upsert_video_file", return_value=inspected),
            patch.object(arr_client, "_maybe_enqueue_auto_remux", return_value=77),
            patch.object(arr_client, "trigger_jellyfin_video_refresh") as mock_jf,
        ):
            res = arr_client.handle_radarr_webhook(payload, db_path=self.db_path)
        self.assertEqual(res["auto_remux_job_id"], 77)
        mock_jf.assert_not_called()

    def test_sonarr_direct_play_ready_refreshes_jellyfin_once(self) -> None:
        f = self.tv_dir / "Show" / "Season 01" / "Show S01E01.mkv"
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(b"ok")
        payload = {
            "eventType": "Download",
            "series": {"id": 2, "title": "Show", "path": "/data/TV/Show"},
            "episodes": [{"seasonNumber": 1, "episodeNumber": 1}],
            "episodeFile": {"id": 5, "path": "/data/TV/Show/Season 01/Show S01E01.mkv"},
        }
        self._seed_video(20, "Show S01E01", f, "tv", "DIRECT_PLAY_READY")
        inspected = {
            "video": {"id": 20, "title": "Show S01E01", "file_path": f.as_posix(), "origin_lang": "eng", "origin_confidence": 1.0, "is_foreign_film": False, "roku_status": "DIRECT_PLAY_READY"},
            "plan": {"status": "DIRECT_PLAY_READY"},
        }
        with (
            patch.dict(os.environ, self._env()),
            patch.object(arr_client, "_check_post_swap_loop_guard", return_value=None),
            patch.object(arr_client, "inspect_and_upsert_video_file", return_value=inspected),
            patch.object(arr_client, "_maybe_enqueue_auto_remux", return_value=None),
            patch.object(arr_client, "trigger_jellyfin_video_refresh", return_value={"ok": True, "status_code": 204}) as mock_jf,
        ):
            res = arr_client.handle_sonarr_webhook(payload, db_path=self.db_path)
        self.assertTrue(res["ok"])
        mock_jf.assert_called_once_with(scope="tv", db_path=self.db_path)

    def test_sonarr_remux_enqueued_holds_jellyfin_refresh(self) -> None:
        f = self.tv_dir / "Show" / "Season 01" / "Show S01E02.mkv"
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(b"ok")
        payload = {
            "eventType": "Download",
            "series": {"id": 2, "title": "Show", "path": "/data/TV/Show"},
            "episodes": [{"seasonNumber": 1, "episodeNumber": 2}],
            "episodeFile": {"id": 6, "path": "/data/TV/Show/Season 01/Show S01E02.mkv"},
        }
        self._seed_video(21, "Show S01E02", f, "tv", "REMUX_AUDIO_ONLY")
        inspected = {
            "video": {"id": 21, "title": "Show S01E02", "file_path": f.as_posix(), "origin_lang": "eng", "origin_confidence": 1.0, "is_foreign_film": False, "roku_status": "REMUX_AUDIO_ONLY"},
            "plan": {"status": "REMUX_AUDIO_ONLY"},
        }
        with (
            patch.dict(os.environ, self._env()),
            patch.object(arr_client, "_check_post_swap_loop_guard", return_value=None),
            patch.object(arr_client, "inspect_and_upsert_video_file", return_value=inspected),
            patch.object(arr_client, "_maybe_enqueue_auto_remux", return_value=88),
            patch.object(arr_client, "trigger_jellyfin_video_refresh") as mock_jf,
        ):
            res = arr_client.handle_sonarr_webhook(payload, db_path=self.db_path)
        self.assertTrue(res["ok"])
        mock_jf.assert_not_called()
