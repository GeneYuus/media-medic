import asyncio, json, os, sqlite3, tempfile, unittest
from pathlib import Path
from unittest.mock import patch
from backend.webhook_tracker import (
    _format_telegram_job, get_live_webhook_snapshot,
    load_persisted_runtime_settings, save_persisted_runtime_settings,
    webhook_live_event_generator,
)

class TestWebhookTracker(unittest.TestCase):
    def test_runtime_persistence(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "music_curator.db"
            save_persisted_runtime_settings(db, {"arr_auto_remux_on_import": True, "keep_lossless_audio_default": True, "foreign_default_audio": "original"})
            with patch.dict(os.environ, {"ARR_AUTO_REMUX_ON_IMPORT": "false", "KEEP_LOSSLESS_AUDIO_DEFAULT": "false"}):
                load_persisted_runtime_settings(db)
                self.assertEqual(os.environ["ARR_AUTO_REMUX_ON_IMPORT"], "true")
                self.assertEqual(os.environ["KEEP_LOSSLESS_AUDIO_DEFAULT"], "true")

    def test_snapshot_sse_and_telegram_card(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "music_curator.db"
            c = sqlite3.connect(str(db))
            c.execute("CREATE TABLE arr_webhook_events (id INTEGER PRIMARY KEY, source TEXT, event_type TEXT, title TEXT, file_path TEXT, origin_lang TEXT, action_taken TEXT, video_file_id INTEGER, status TEXT, error_message TEXT, received_at TEXT, processed_at TEXT)")
            c.execute("CREATE TABLE video_files (id INTEGER PRIMARY KEY, title TEXT, file_path TEXT, origin_lang TEXT, roku_status TEXT)")
            c.execute("CREATE TABLE video_jobs (id INTEGER PRIMARY KEY, video_file_id INTEGER, job_type TEXT, status TEXT, progress_pct REAL, error_message TEXT, created_at TEXT)")
            c.execute("INSERT INTO video_files VALUES (1, 'The Matrix', '/media/movies/The Matrix.mkv', 'eng', 'REMUX_AUDIO_ONLY')")
            c.execute("INSERT INTO video_jobs VALUES (1, 1, 'remux_audio', 'running', 50.0, NULL, '2026-12-27T04:00:00+00:00')")
            c.execute("INSERT INTO arr_webhook_events VALUES (1, 'radarr', 'Download', 'The Matrix', '/media/movies/The Matrix.mkv', 'eng', 'probed_and_enqueued_job:1', 1, 'processed', NULL, '2026-12-27T04:00:00+00:00', '2026-12-27T04:00:00+00:00')")
            c.commit(); c.close()
            snap = get_live_webhook_snapshot(db_path=db)
            self.assertEqual(snap["summary"]["running"], 1)
            card = _format_telegram_job(snap["active_jobs"][0])
            self.assertIn("The Matrix", card)
            self.assertIn("50.0%", card)
            async def _one():
                async for f in webhook_live_event_generator(db_path=db, once=True): return f
            frame = asyncio.run(_one())
            self.assertIn("event: snapshot", frame)
            self.assertEqual(json.loads(frame.splitlines()[1][6:])["recent_events"][0]["title"], "The Matrix")

if __name__ == "__main__":
    unittest.main()
