import sqlite3
import tempfile
import unittest
from pathlib import Path

from backend.video_auditor import prune_missing_video_files


class PruneMissingVideoFilesTests(unittest.TestCase):
    def _make_db(self, tmp: Path) -> Path:
        db = tmp / "media_medic.db"
        conn = sqlite3.connect(str(db))
        conn.execute("PRAGMA foreign_keys = ON")
        conn.executescript(
            """
            CREATE TABLE video_files (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                path TEXT NOT NULL
            );
            CREATE TABLE video_jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                video_file_id INTEGER NOT NULL REFERENCES video_files(id) ON DELETE CASCADE,
                status TEXT NOT NULL
            );
            """
        )
        conn.commit()
        conn.close()
        return db

    def test_dry_run_and_active_job_guard(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            db = self._make_db(tmp)
            roots = [tmp / "movies"]
            roots[0].mkdir()

            missing_free = roots[0] / "Gone.mkv"
            missing_busy = roots[0] / "Busy.mkv"
            present = roots[0] / "Keep.mkv"
            present.write_bytes(b"ok")

            conn = sqlite3.connect(str(db))
            cur = conn.cursor()
            cur.execute("INSERT INTO video_files (path) VALUES (?)", (str(missing_free),))
            free_id = cur.lastrowid
            cur.execute("INSERT INTO video_files (path) VALUES (?)", (str(missing_busy),))
            busy_id = cur.lastrowid
            cur.execute("INSERT INTO video_files (path) VALUES (?)", (str(present),))
            conn.commit()
            cur.execute(
                "INSERT INTO video_jobs (video_file_id, status) VALUES (?, 'remuxing')",
                (busy_id,),
            )
            conn.commit()

            dry = prune_missing_video_files(db_path=db, allowed_roots=roots, dry_run=True)
            self.assertEqual(dry["pruned"], 1)
            self.assertEqual(dry["skipped_active"], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM video_files").fetchone()[0], 3)

            res = prune_missing_video_files(db_path=db, allowed_roots=roots, dry_run=False)
            self.assertEqual(res["pruned"], 1)
            remaining = [r[0] for r in conn.execute("SELECT id FROM video_files ORDER BY id")]
            self.assertEqual(remaining, [busy_id, 3])
            self.assertNotIn(free_id, remaining)
            conn.close()


if __name__ == "__main__":
    unittest.main()
