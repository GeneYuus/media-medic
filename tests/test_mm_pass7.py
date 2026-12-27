from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from backend.db import db_session, db_write_session, init_db
from backend.music_writer import (
    read_audio_tags_snapshot,
    sanitize_tag_fields,
    unwrap_tag_value,
    write_audio_tags,
)
from backend.rollback import (
    _ATOMIC_LIVE,
    _ATOMIC_LIVE_LOCK,
    _clear_music_live,
    _unwrap_tag_value,
    _update_atomic_live,
    _update_music_live,
    execute_approved_batch,
    get_music_rollback_batch,
    get_unified_live_batch,
    recover_orphaned_batches,
    resume_music_apply_batch,
    rollback_execution_batch,
    rollback_music_batch,
    start_music_apply_job,
)

try:
    from fastapi.testclient import TestClient
    from backend.main import app as fastapi_app
except Exception:  # pragma: no cover - optional in stdlib-only runtime
    TestClient = None  # type: ignore[assignment]
    fastapi_app = None  # type: ignore[assignment]


def _build_minimal_mp3_payload() -> bytes:
    frame = bytes([0xFF, 0xFB, 0x90, 0x00]) + (b"\x00" * 413)
    return frame * 4


def _encode_synchsafe(size: int) -> bytes:
    return bytes(
        [
            (size >> 21) & 0x7F,
            (size >> 14) & 0x7F,
            (size >> 7) & 0x7F,
            size & 0x7F,
        ]
    )


def _make_mp3(
    path: Path,
    *,
    artist: str,
    album_artist: str,
    album: str,
    title: str,
    track_no: int = 1,
    disc_no: int = 1,
    year: int = 2004,
) -> Path:
    frames: list[bytes] = []

    def _add_text(fid: str, val: str) -> None:
        body = b"\x03" + val.encode("utf-8")
        frames.append(fid.encode("ascii") + _encode_synchsafe(len(body)) + b"\x00\x00" + body)

    _add_text("TPE1", artist)
    _add_text("TPE2", album_artist)
    _add_text("TALB", album)
    _add_text("TIT2", title)
    _add_text("TRCK", str(track_no))
    _add_text("TPOS", str(disc_no))
    _add_text("TDRC", str(year))

    body_all = b"".join(frames)
    header = b"ID3" + bytes([4, 0, 0]) + _encode_synchsafe(len(body_all)) + body_all
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(header + _build_minimal_mp3_payload())
    return path


class TestMMPass7PipelineHardening(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.music_root = self.root / "music"
        self.music_root.mkdir(parents=True, exist_ok=True)
        self.db_path = self.root / "media_medic.db"
        init_db(self.db_path)
        _clear_music_live()
        with _ATOMIC_LIVE_LOCK:
            _ATOMIC_LIVE["status"] = "idle"
            _ATOMIC_LIVE["batch_id"] = None
            _ATOMIC_LIVE["processed"] = 0
            _ATOMIC_LIVE["total"] = 0
            _ATOMIC_LIVE["progress_pct"] = 0.0
            _ATOMIC_LIVE["current_file"] = ""

    def tearDown(self) -> None:
        _clear_music_live()
        with _ATOMIC_LIVE_LOCK:
            _ATOMIC_LIVE["status"] = "idle"
            _ATOMIC_LIVE["batch_id"] = None
        self._tmp.cleanup()

    def _seed_dual_track(
        self,
        track_path: Path,
        *,
        artist: str,
        album_artist: str,
        album: str,
        title: str,
        track_no: int = 1,
        disc_no: int = 1,
        year: int = 2004,
    ) -> int:
        st = track_path.stat()
        folder_rel = track_path.parent.relative_to(self.music_root).as_posix()
        track_rel = track_path.relative_to(self.music_root).as_posix()
        with db_write_session(self.db_path) as conn:
            frow = conn.execute(
                "SELECT id FROM music_folders WHERE rel_path = ?",
                (folder_rel,),
            ).fetchone()
            if frow is None:
                fcur = conn.execute(
                    """
                    INSERT INTO music_folders (
                        rel_path, abs_path, folder_name, role, scanned_at
                    ) VALUES (?, ?, ?, 'ALBUM_ROOT', '2026-01-01T00:00:00Z')
                    """,
                    (folder_rel, track_path.parent.as_posix(), track_path.parent.name),
                )
                folder_id = int(fcur.lastrowid)
            else:
                folder_id = int(frow["id"])

            cur = conn.execute(
                """
                INSERT INTO music_tracks (
                    folder_id, path, rel_path, filename, format, artist, album_artist,
                    album, title, track_no, disc_no, year, mtime, file_size, scanned_at
                ) VALUES (?, ?, ?, ?, 'mp3', ?, ?, ?, ?, ?, ?, ?, ?, ?, '2026-01-01T00:00:00Z')
                """,
                (
                    folder_id,
                    track_path.as_posix(),
                    track_rel,
                    track_path.name,
                    artist,
                    album_artist,
                    album,
                    title,
                    track_no,
                    disc_no,
                    year,
                    float(st.st_mtime),
                    int(st.st_size),
                ),
            )
            mt_id = int(cur.lastrowid)
            scan_row = conn.execute("SELECT id FROM scan_runs ORDER BY id DESC LIMIT 1").fetchone()
            if scan_row is None:
                sc = conn.execute(
                    "INSERT INTO scan_runs (started_at, completed_at, status) VALUES ('2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', 'completed')"
                )
                scan_id = int(sc.lastrowid)
            else:
                scan_id = int(scan_row["id"])
            conn.execute(
                """
                INSERT INTO tracks (
                    scan_run_id, path, library_root, folder_path, format,
                    artist, album_artist, album, title, track_no, disc_no, year,
                    mtime, file_size
                ) VALUES (?, ?, 'jellyfin', ?, 'mp3', ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    scan_id,
                    track_path.as_posix(),
                    track_path.parent.as_posix(),
                    artist,
                    album_artist,
                    album,
                    title,
                    track_no,
                    disc_no,
                    year,
                    float(st.st_mtime),
                    int(st.st_size),
                ),
            )
        return mt_id

    def test_1_universal_tag_unwrap_guard(self) -> None:
        nested_str = "{'from': [\"{'from': ['A'], 'to': 'B'}\"], 'to': 'B'}"
        self.assertEqual(_unwrap_tag_value(nested_str), "B")
        self.assertEqual(unwrap_tag_value(nested_str), "B")

        # Deep nesting up to 25 layers (within 30-iteration cap)
        deep: object = "Clean Artist"
        for i in range(25):
            key = ("to", "value", "target")[i % 3]
            deep = {"from": "Old", key: deep}
        self.assertEqual(_unwrap_tag_value(deep), "Clean Artist")

        # Raw dict without target keys and raw lists are rejected (never str()-encoded)
        self.assertIsNone(_unwrap_tag_value({"unexpected": "x"}))
        self.assertIsNone(_unwrap_tag_value(["A", "B"]))
        self.assertIsNone(_unwrap_tag_value("{'from': ['Broken'], 'to': {'nested': 1}}"))

        sanitized = sanitize_tag_fields(
            {
                "album_artist": nested_str,
                "artist": {"from": ["Old"], "to": {"value": "Real Artist"}},
                "album": ["Bad List"],
                "title": {"bad": "dict"},
                "year": {"from": 1999, "to": 2005},
            }
        )
        self.assertEqual(sanitized["album_artist"], "B")
        self.assertEqual(sanitized["artist"], "Real Artist")
        self.assertEqual(sanitized["year"], 2005)
        self.assertNotIn("album", sanitized)
        self.assertNotIn("title", sanitized)

        # Direct write_audio_tags enforces sanitization right before writing
        track = _make_mp3(
            self.music_root / "Artist" / "Album" / "01 - Track.mp3",
            artist="Old Artist",
            album_artist="Old AA",
            album="Good Album",
            title="Track One",
        )
        res = write_audio_tags(
            track,
            {
                "album_artist": nested_str,
                "artist": {"from": ["Old Artist"], "to": "Verified Artist"},
                "album": ["Should Be Ignored"],
            },
        )
        self.assertTrue(res.ok)
        snap = read_audio_tags_snapshot(track)
        self.assertEqual(snap["album_artist"], "B")
        self.assertEqual(snap["artist"], "Verified Artist")
        self.assertEqual(snap["album"], "Good Album")

    def test_2_unified_db_sync_apply_and_rollback(self) -> None:
        track = _make_mp3(
            self.music_root / "Pink Floyd" / "Animals" / "01 - Pigs.mp3",
            artist="Pink Floyd",
            album_artist="Various Artists",
            album="Animals",
            title="Pigs",
            year=1977,
        )
        mt_id = self._seed_dual_track(
            track,
            artist="Pink Floyd",
            album_artist="Various Artists",
            album="Animals",
            title="Pigs",
            year=1977,
        )

        # Apply via music_rollback_batches with a nested diff dict payload
        batch = start_music_apply_job(
            db_path=self.db_path,
            items=[
                {
                    "path": track.as_posix(),
                    "track_id": mt_id,
                    "tags": {
                        "album_artist": "{'from': ['Various Artists'], 'to': 'Pink Floyd'}",
                        "year": {"from": 1977, "to": 1978},
                    },
                }
            ],
            wait=True,
            trigger_jellyfin_refresh_flag=False,
            music_root=self.music_root,
            roots=[("jellyfin", self.music_root)],
        )
        self.assertEqual(batch["status"], "completed")
        self.assertEqual(batch["succeeded_items"], 1)

        with db_session(self.db_path) as conn:
            mt = conn.execute("SELECT album_artist, year FROM music_tracks WHERE path = ?", (track.as_posix(),)).fetchone()
            tr = conn.execute("SELECT album_artist, year FROM tracks WHERE path = ?", (track.as_posix(),)).fetchone()
            self.assertEqual(mt["album_artist"], "Pink Floyd")
            self.assertEqual(tr["album_artist"], "Pink Floyd")
            self.assertEqual(mt["year"], 1978)
            self.assertEqual(tr["year"], 1978)

        # Rollback must restore BOTH tables in the same transaction
        rb = rollback_music_batch(
            batch["batch_id"],
            db_path=self.db_path,
            music_root=self.music_root,
            roots=[("jellyfin", self.music_root)],
        )
        self.assertIsNotNone(rb)
        assert rb is not None
        self.assertEqual(rb["restored_items"], 1)
        with db_session(self.db_path) as conn:
            mt = conn.execute("SELECT album_artist, year FROM music_tracks WHERE path = ?", (track.as_posix(),)).fetchone()
            tr = conn.execute("SELECT album_artist, year FROM tracks WHERE path = ?", (track.as_posix(),)).fetchone()
            self.assertEqual(mt["album_artist"], "Various Artists")
            self.assertEqual(tr["album_artist"], "Various Artists")
            self.assertEqual(mt["year"], 1977)
            self.assertEqual(tr["year"], 1977)

        # Direct transactional dual-table sync verification (covers atomic & music paths in any runtime)
        from backend.rollback import (
            ExecutionBatchRecord as _ExecBatchModel,
            _sync_track_tables,
            get_rollback_art_dir as _get_art_dir,
        )

        with db_write_session(self.db_path) as conn:
            _sync_track_tables(
                conn,
                lookup_path=track.as_posix(),
                new_path=track.as_posix(),
                artist="Pink Floyd",
                album_artist="{'from': ['Various Artists'], 'to': 'Pink Floyd'}",
                album="Animals",
                title="Pigs",
                track_no=1,
                disc_no=1,
                year=1977,
            )
        with db_session(self.db_path) as conn:
            mt = conn.execute("SELECT album_artist FROM music_tracks WHERE path = ?", (track.as_posix(),)).fetchone()
            tr = conn.execute("SELECT album_artist FROM tracks WHERE path = ?", (track.as_posix(),)).fetchone()
            self.assertEqual(mt["album_artist"], "Pink Floyd")
            self.assertEqual(tr["album_artist"], "Pink Floyd")

        # Full execute_approved_batch + rollback_execution_batch roundtrip when pydantic & PIL are installed
        if _ExecBatchModel is not None and _get_art_dir is not None:
            with db_write_session(self.db_path) as conn:
                pcur = conn.execute(
                    """
                    INSERT INTO proposals (
                        kind, entity_key, status, summary, confidence_score,
                        target_album_artist, target_album, target_year,
                        created_at, updated_at
                    ) VALUES (
                        'artist_normalization', 'pink-floyd', 'approved', 'Fix Pink Floyd AA', 99,
                        'Pink Floyd', 'Animals', 1977,
                        '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
                    )
                    """
                )
                pid = int(pcur.lastrowid)
                conn.execute(
                    """
                    INSERT INTO proposal_items (
                        proposal_id, track_id, library_root, current_path, proposed_path,
                        current_artist, proposed_artist, current_album_artist, proposed_album_artist,
                        current_album, proposed_album, current_title, proposed_title,
                        current_year, proposed_year, current_disc_no, proposed_disc_no,
                        current_track_no, proposed_track_no, changed_fields_json
                    ) VALUES (?, ?, 'jellyfin', ?, ?, 'Pink Floyd', 'Pink Floyd', 'Various Artists', ?, 'Animals', 'Animals', 'Pigs', 'Pigs', 1977, 1977, 1, 1, 1, 1, '["album_artist"]')
                    """,
                    (
                        pid,
                        mt_id,
                        track.as_posix(),
                        track.as_posix(),
                        "{'from': ['Various Artists'], 'to': 'Pink Floyd'}",
                    ),
                )

            with db_session(self.db_path) as conn:
                exec_batch = execute_approved_batch(
                    conn,
                    proposal_ids=[pid],
                    optimize_artwork=False,
                    mirror_control4=False,
                    relocate_files=False,
                    roots=[("jellyfin", self.music_root)],
                )
                self.assertEqual(exec_batch.status, "completed")
                mt = conn.execute("SELECT album_artist FROM music_tracks WHERE path = ?", (track.as_posix(),)).fetchone()
                tr = conn.execute("SELECT album_artist FROM tracks WHERE path = ?", (track.as_posix(),)).fetchone()
                self.assertEqual(mt["album_artist"], "Pink Floyd")
                self.assertEqual(tr["album_artist"], "Pink Floyd")

                rb_exec = rollback_execution_batch(
                    conn,
                    exec_batch.id,
                    roots=[("jellyfin", self.music_root)],
                )
                self.assertIsNotNone(rb_exec)
                mt2 = conn.execute("SELECT album_artist FROM music_tracks WHERE path = ?", (track.as_posix(),)).fetchone()
                tr2 = conn.execute("SELECT album_artist FROM tracks WHERE path = ?", (track.as_posix(),)).fetchone()
                self.assertEqual(mt2["album_artist"], "Various Artists")
                self.assertEqual(tr2["album_artist"], "Various Artists")

        # Graceful behavior when `tracks` table does not exist
        with db_write_session(self.db_path) as conn:
            conn.execute("DROP TABLE tracks")
        batch_no_tracks = start_music_apply_job(
            db_path=self.db_path,
            items=[{"path": track.as_posix(), "tags": {"album_artist": "Pink Floyd"}}],
            wait=True,
            trigger_jellyfin_refresh_flag=False,
            music_root=self.music_root,
            roots=[("jellyfin", self.music_root)],
        )
        self.assertEqual(batch_no_tracks["status"], "completed")

    def test_3_orphaned_batch_recovery_both_tables(self) -> None:
        with db_write_session(self.db_path) as conn:
            mcur = conn.execute(
                """
                INSERT INTO music_rollback_batches (
                    status, created_at, started_at, description, job_id,
                    total_items, processed_items, succeeded_items, skipped_items, failed_items
                ) VALUES ('in_progress', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', 'Stuck music', 'job-stuck-1', 40, 12, 12, 0, 0)
                """
            )
            music_bid = int(mcur.lastrowid)
            ecur = conn.execute(
                """
                INSERT INTO execution_batches (
                    status, started_at, total_items, succeeded_items, failed_items
                ) VALUES ('running', '2026-01-01T00:00:00Z', 20, 4, 1)
                """
            )
            exec_bid = int(ecur.lastrowid)

        summary = recover_orphaned_batches(db_path=self.db_path)
        self.assertEqual(summary["music_batches_recovered"], 1)
        self.assertEqual(summary["execution_batches_recovered"], 1)

        with db_session(self.db_path) as conn:
            mrow = conn.execute("SELECT status, error_message, completed_at FROM music_rollback_batches WHERE id = ?", (music_bid,)).fetchone()
            erow = conn.execute("SELECT status, error_message, completed_at FROM execution_batches WHERE id = ?", (exec_bid,)).fetchone()
            self.assertEqual(mrow["status"], "interrupted")
            self.assertEqual(mrow["error_message"], "Interrupted by container restart at 12/40")
            self.assertIsNotNone(mrow["completed_at"])
            self.assertEqual(erow["status"], "interrupted")
            self.assertEqual(erow["error_message"], "Interrupted by container restart at 5/20")
            self.assertIsNotNone(erow["completed_at"])

    def test_4_resume_interrupted_batch_preserves_original_and_skips_completed(self) -> None:
        t1 = _make_mp3(self.music_root / "Band" / "LP" / "01 - One.mp3", artist="Old", album_artist="Old", album="LP", title="One", track_no=1)
        t2 = _make_mp3(self.music_root / "Band" / "LP" / "02 - Two.mp3", artist="Old", album_artist="Old", album="LP", title="Two", track_no=2)
        t3 = _make_mp3(self.music_root / "Band" / "LP" / "03 - Three.mp3", artist="Old", album_artist="Old", album="LP", title="Three", track_no=3)
        for idx, tp in enumerate((t1, t2, t3), 1):
            self._seed_dual_track(tp, artist="Old", album_artist="Old", album="LP", title=f"T{idx}", track_no=idx)

        work_items = [
            {"path": t1.as_posix(), "tags": {"album_artist": "Band"}},
            {"path": t2.as_posix(), "tags": {"album_artist": "Band"}},
            {"path": t3.as_posix(), "tags": {"album_artist": "Band"}},
        ]
        with db_write_session(self.db_path) as conn:
            cur = conn.execute(
                """
                INSERT INTO music_rollback_batches (
                    status, created_at, started_at, description, job_id,
                    relocate_files, total_items, processed_items,
                    succeeded_items, skipped_items, failed_items,
                    trigger_jellyfin_refresh, work_items_json, error_message
                ) VALUES (
                    'interrupted', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z',
                    'Interrupted 3-track batch', 'job-int-1', 0, 3, 2, 1, 1, 0, 0, ?,
                    'Interrupted by container restart at 2/3'
                )
                """,
                (json.dumps(work_items),),
            )
            orig_id = int(cur.lastrowid)
            conn.execute(
                """
                INSERT INTO music_rollback_items (
                    batch_id, original_path, new_path, original_tags_json, applied_tags_json,
                    writer_status, status, executed_at
                ) VALUES (?, ?, ?, '{}', '{}', 'ok', 'completed', '2026-01-01T00:00:00Z')
                """,
                (orig_id, t1.as_posix(), t1.as_posix()),
            )
            conn.execute(
                """
                INSERT INTO music_rollback_items (
                    batch_id, original_path, new_path, original_tags_json, applied_tags_json,
                    writer_status, status, executed_at
                ) VALUES (?, ?, ?, '{}', '{}', 'skipped_appledouble', 'skipped', '2026-01-01T00:00:00Z')
                """,
                (orig_id, t2.as_posix(), t2.as_posix()),
            )

        resumed = resume_music_apply_batch(
            orig_id,
            db_path=self.db_path,
            wait=True,
            music_root=self.music_root,
            roots=[("jellyfin", self.music_root)],
        )
        self.assertIsNotNone(resumed)
        assert resumed is not None
        self.assertNotEqual(resumed["batch_id"], orig_id)
        self.assertEqual(resumed["resumed_from_batch_id"], orig_id)
        self.assertEqual(resumed["total_items"], 1)
        self.assertEqual(resumed["succeeded_items"], 1)
        self.assertEqual(resumed["status"], "completed")

        # Original batch audit history remains intact
        orig_after = get_music_rollback_batch(db_path=self.db_path, batch_id=orig_id)
        assert orig_after is not None
        self.assertEqual(orig_after["status"], "interrupted")
        self.assertEqual(orig_after["total_items"], 3)

        # Only t3 was written by the resumed batch; t1 & t2 remained untouched on disk
        self.assertEqual(read_audio_tags_snapshot(t3)["album_artist"], "Band")
        self.assertEqual(read_audio_tags_snapshot(t1)["album_artist"], "Old")
        self.assertEqual(read_audio_tags_snapshot(t2)["album_artist"], "Old")

        # Resuming a completed batch must raise ValueError
        with self.assertRaises(ValueError):
            resume_music_apply_batch(
                resumed["batch_id"],
                db_path=self.db_path,
                wait=True,
                music_root=self.music_root,
                roots=[("jellyfin", self.music_root)],
            )

    def test_5_unified_live_telemetry_schema(self) -> None:
        # Idle schema
        idle = get_unified_live_batch(db_path=self.db_path)
        self.assertEqual(
            idle,
            {
                "active": False,
                "kind": None,
                "batch_id": None,
                "processed": 0,
                "total": 0,
                "progress_pct": 0.0,
                "current_file": None,
                "status": "idle",
            },
        )

        # Active music_apply schema
        _update_music_live(
            active=True,
            batch_id=77,
            processed=42,
            total=100,
            current_file="01 - Track.flac",
            status="in_progress",
        )
        live_music = get_unified_live_batch(db_path=self.db_path)
        self.assertEqual(
            live_music,
            {
                "active": True,
                "kind": "music_apply",
                "batch_id": 77,
                "processed": 42,
                "total": 100,
                "progress_pct": 42.0,
                "current_file": "01 - Track.flac",
                "status": "in_progress",
            },
        )
        _clear_music_live(77)

        # Active atomic_batch schema
        _update_atomic_live(
            status="running",
            batch_id=88,
            processed=15,
            total=50,
            current_file="Artist/Album/02 - Song.mp3",
        )
        live_atomic = get_unified_live_batch(db_path=self.db_path)
        self.assertEqual(live_atomic["active"], True)
        self.assertEqual(live_atomic["kind"], "atomic_batch")
        self.assertEqual(live_atomic["batch_id"], 88)
        self.assertEqual(live_atomic["processed"], 15)
        self.assertEqual(live_atomic["total"], 50)
        self.assertEqual(live_atomic["progress_pct"], 30.0)
        self.assertEqual(live_atomic["current_file"], "Artist/Album/02 - Song.mp3")
        self.assertEqual(live_atomic["status"], "running")

    @unittest.skipIf(TestClient is None or fastapi_app is None, "FastAPI TestClient not installed")
    def test_6_fastapi_endpoints_and_lifespan_recovery(self) -> None:
        prev_db = os.environ.get("MEDIA_MEDIC_DB_PATH")
        prev_music = os.environ.get("MUSIC_ROOT")
        os.environ["MEDIA_MEDIC_DB_PATH"] = self.db_path.as_posix()
        os.environ["MUSIC_ROOT"] = self.music_root.as_posix()
        try:
            t1 = _make_mp3(self.music_root / "Artist" / "Album" / "01 - A.mp3", artist="Old", album_artist="Old", album="Album", title="A")
            self._seed_dual_track(t1, artist="Old", album_artist="Old", album="Album", title="A")

            with db_write_session(self.db_path) as conn:
                cur = conn.execute(
                    """
                    INSERT INTO music_rollback_batches (
                        status, created_at, started_at, description, job_id,
                        total_items, processed_items, succeeded_items, skipped_items, failed_items,
                        trigger_jellyfin_refresh, work_items_json
                    ) VALUES ('in_progress', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', 'Crash batch', 'job-crash', 1, 0, 0, 0, 0, 0, ?)
                    """,
                    (json.dumps([{"path": t1.as_posix(), "tags": {"album_artist": "Fixed Artist"}}]),),
                )
                stuck_id = int(cur.lastrowid)

            with TestClient(fastapi_app) as client:
                # Lifespan should have marked stuck_id as interrupted
                detail_resp = client.get(f"/api/music/rollback/{stuck_id}")
                self.assertEqual(detail_resp.status_code, 200)
                detail = detail_resp.json()
                self.assertEqual(detail["status"], "interrupted")
                self.assertEqual(detail["error_message"], "Interrupted by container restart at 0/1")

                # /api/batches/live should now be idle
                live_resp = client.get("/api/batches/live")
                self.assertEqual(live_resp.status_code, 200)
                self.assertEqual(live_resp.json()["active"], False)
                self.assertEqual(live_resp.json()["status"], "idle")

                # POST /api/music/rollback/{id}/resume?wait=true resumes cleanly
                resume_resp = client.post(f"/api/music/rollback/{stuck_id}/resume?wait=true")
                self.assertEqual(resume_resp.status_code, 200)
                resumed = resume_resp.json()
                self.assertNotEqual(resumed["batch_id"], stuck_id)
                self.assertEqual(resumed["resumed_from_batch_id"], stuck_id)
                self.assertEqual(resumed["status"], "completed")
                self.assertEqual(resumed["succeeded_items"], 1)
                self.assertEqual(read_audio_tags_snapshot(t1)["album_artist"], "Fixed Artist")
        finally:
            if prev_db is None:
                os.environ.pop("MEDIA_MEDIC_DB_PATH", None)
            else:
                os.environ["MEDIA_MEDIC_DB_PATH"] = prev_db
            if prev_music is None:
                os.environ.pop("MUSIC_ROOT", None)
            else:
                os.environ["MUSIC_ROOT"] = prev_music


if __name__ == "__main__":
    unittest.main()
