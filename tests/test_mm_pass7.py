from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from backend.db import db_session, db_write_session, init_db
from backend.disc_normalizer import plan_cluster_disc_normalization
from backend.music_auditor import (
    dismiss_music_audit_finding,
    list_music_audit_findings,
    run_music_audit,
)
from backend.music_sovereignty import scan_music_sovereignty
from backend.music_writer import (
    UNSUPPORTED_FORMAT_CODE,
    is_writable_audio_format,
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


def _make_minimal_wav(path: Path) -> Path:
    """Create a valid minimal 44-byte RIFF/WAVE PCM header + 16 silent bytes."""
    data_bytes = b"\x00" * 16
    riff_size = 36 + len(data_bytes)
    header = (
        b"RIFF"
        + riff_size.to_bytes(4, "little")
        + b"WAVE"
        + b"fmt "
        + (16).to_bytes(4, "little")
        + (1).to_bytes(2, "little")  # PCM
        + (2).to_bytes(2, "little")  # stereo
        + (44100).to_bytes(4, "little")
        + (44100 * 4).to_bytes(4, "little")
        + (4).to_bytes(2, "little")
        + (16).to_bytes(2, "little")
        + b"data"
        + len(data_bytes).to_bytes(4, "little")
        + data_bytes
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(header)
    return path


def _make_minimal_aiff(path: Path) -> Path:
    """Create a minimal FORM/AIFF header payload."""
    payload = b"FORM" + (16).to_bytes(4, "big") + b"AIFF" + b"SSND" + (4).to_bytes(4, "big") + (b"\x00" * 4)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return path


def _make_minimal_alac(path: Path) -> Path:
    """Create a minimal ISO BMFF stub with .alac extension."""
    payload = b"\x00\x00\x00\x18ftypM4A \x00\x00\x00\x00M4A mp42"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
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

    def test_7_unsupported_formats_excluded_from_batches_and_auditor(self) -> None:
        # Format capability guard treats all non-writable audio formats consistently
        self.assertTrue(is_writable_audio_format("track.flac"))
        self.assertTrue(is_writable_audio_format("track.mp3"))
        self.assertFalse(is_writable_audio_format("track.wav"))
        self.assertFalse(is_writable_audio_format("track.aiff"))
        self.assertFalse(is_writable_audio_format("track.alac"))

        # 1) Unsupported-only album folder (.wav + .aiff + .alac)
        wav_only_dir = self.music_root / "OnlyWav Artist" / "Lossless Master"
        wav_only = _make_minimal_wav(wav_only_dir / "01 - Intro.wav")
        aiff_only = _make_minimal_aiff(wav_only_dir / "02 - Interlude.aiff")
        alac_only = _make_minimal_alac(wav_only_dir / "03 - Outro.alac")

        # Direct tag writer skips all non-writable formats without touching bytes
        for unsupported_file in (wav_only, aiff_only, alac_only):
            before_bytes = unsupported_file.read_bytes()
            wres = write_audio_tags(unsupported_file, {"album_artist": "OnlyWav Artist"})
            self.assertFalse(wres.ok)
            self.assertEqual(wres.status, "skipped_unsupported")
            self.assertEqual(wres.warning_code, UNSUPPORTED_FORMAT_CODE)
            self.assertIsNone(wres.error)
            self.assertEqual(unsupported_file.read_bytes(), before_bytes)

        # 2) Mixed album folder: writable .mp3 with bad album_artist + sibling .wav and .aiff
        mixed_dir = self.music_root / "Radiohead" / "In Rainbows"
        mixed_mp3 = _make_mp3(
            mixed_dir / "01 - 15 Step.mp3",
            artist="Radiohead",
            album_artist="Various Artists",
            album="In Rainbows",
            title="15 Step",
            track_no=1,
            year=2007,
        )
        mixed_wav = _make_minimal_wav(mixed_dir / "02 - Bodysnatchers.wav")
        mixed_aiff = _make_minimal_aiff(mixed_dir / "03 - Nude.aiff")
        mixed_wav_before = mixed_wav.read_bytes()
        mixed_aiff_before = mixed_aiff.read_bytes()

        scan_music_sovereignty(music_root=self.music_root, db_path=self.db_path)
        audit = run_music_audit(db_path=self.db_path)

        # Unsupported-only folder must NOT generate open actionable tag-write findings
        open_findings = list_music_audit_findings(db_path=self.db_path, status="open")["items"]
        for f in open_findings:
            self.assertNotIn("OnlyWav Artist", str(f.get("details", {}).get("folder_rel_path", "")))
            for p in f.get("details", {}).get("affected_paths", []):
                self.assertTrue(is_writable_audio_format(p), f"Non-writable path leaked into finding: {p}")

        # Informational unsupported_format_skips must list all 5 non-writable files
        self.assertGreaterEqual(audit["total_unsupported_format_skips"], 5)
        skipped_paths = {s["path"] for s in audit["unsupported_format_skips"]}
        for p in (wav_only, aiff_only, alac_only, mixed_wav, mixed_aiff):
            self.assertIn(p.as_posix(), skipped_paths)
        for s in audit["unsupported_format_skips"]:
            self.assertEqual(s["reason"], UNSUPPORTED_FORMAT_CODE)

        # Mixed folder finding targets ONLY the .mp3 and carries sibling skips in details
        aa_findings = [f for f in open_findings if f["detector_code"] == "SINGLE_ARTIST_AA_MISMATCH"]
        self.assertEqual(len(aa_findings), 1)
        mixed_finding = aa_findings[0]
        self.assertEqual(mixed_finding["details"]["affected_paths"], [mixed_mp3.as_posix()])
        finding_skip_paths = {s["path"] for s in mixed_finding["details"].get("unsupported_format_skips", [])}
        self.assertEqual(finding_skip_paths, {mixed_wav.as_posix(), mixed_aiff.as_posix()})

        # Applying the mixed finding writes ONLY the .mp3 and logs .wav/.aiff as unsupported_format skips
        batch = start_music_apply_job(
            db_path=self.db_path,
            finding_ids=[mixed_finding["id"]],
            wait=True,
            trigger_jellyfin_refresh_flag=False,
            music_root=self.music_root,
            roots=[("jellyfin", self.music_root)],
        )
        self.assertEqual(batch["status"], "completed")
        self.assertEqual(batch["succeeded_items"], 1)
        self.assertEqual(batch["skipped_items"], 2)
        self.assertEqual(batch["failed_items"], 0)
        self.assertEqual(read_audio_tags_snapshot(mixed_mp3)["album_artist"], "Radiohead")
        self.assertEqual(mixed_wav.read_bytes(), mixed_wav_before)
        self.assertEqual(mixed_aiff.read_bytes(), mixed_aiff_before)

        # Verify work_items_json never queued .wav/.aiff and rollback items recorded informational skips
        with db_session(self.db_path) as conn:
            brow = conn.execute(
                "SELECT work_items_json FROM music_rollback_batches WHERE id = ?",
                (batch["batch_id"],),
            ).fetchone()
            queued = json.loads(brow["work_items_json"] or "[]")
            self.assertEqual([q["path"] for q in queued], [mixed_mp3.as_posix()])

        items_by_path = {it["original_path"]: it for it in batch["items"]}
        self.assertEqual(items_by_path[mixed_mp3.as_posix()]["status"], "completed")
        self.assertEqual(items_by_path[mixed_wav.as_posix()]["status"], "skipped")
        self.assertEqual(items_by_path[mixed_wav.as_posix()]["writer_status"], UNSUPPORTED_FORMAT_CODE)
        self.assertEqual(items_by_path[mixed_aiff.as_posix()]["status"], "skipped")
        self.assertEqual(items_by_path[mixed_aiff.as_posix()]["writer_status"], UNSUPPORTED_FORMAT_CODE)

        # Explicit batch containing ONLY unsupported formats completes cleanly as informational skips
        wav_only_batch = start_music_apply_job(
            db_path=self.db_path,
            items=[
                {"path": wav_only.as_posix(), "tags": {"album_artist": "OnlyWav Artist"}},
                {"path": alac_only.as_posix(), "tags": {"album_artist": "OnlyWav Artist"}},
            ],
            wait=True,
            trigger_jellyfin_refresh_flag=False,
            music_root=self.music_root,
            roots=[("jellyfin", self.music_root)],
        )
        self.assertEqual(wav_only_batch["status"], "completed")
        self.assertEqual(wav_only_batch["succeeded_items"], 0)
        self.assertEqual(wav_only_batch["skipped_items"], 2)
        self.assertEqual(wav_only_batch["failed_items"], 0)
        for it in wav_only_batch["items"]:
            self.assertEqual(it["status"], "skipped")
            self.assertEqual(it["writer_status"], UNSUPPORTED_FORMAT_CODE)

        # Resuming an interrupted batch with legacy .wav entries must filter them out (never re-queue)
        resume_mp3 = _make_mp3(
            self.music_root / "Resume Band" / "Album" / "01 - Track.mp3",
            artist="Resume Band",
            album_artist="Wrong AA",
            album="Album",
            title="Track",
        )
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
                    'Legacy interrupted with wav', 'job-legacy-wav', 0, 2, 0, 0, 0, 0, 0, ?,
                    'Interrupted by container restart at 0/2'
                )
                """,
                (
                    json.dumps(
                        [
                            {"path": wav_only.as_posix(), "tags": {"album_artist": "OnlyWav Artist"}},
                            {"path": resume_mp3.as_posix(), "tags": {"album_artist": "Resume Band"}},
                        ]
                    ),
                ),
            )
            legacy_bid = int(cur.lastrowid)
        resumed = resume_music_apply_batch(
            legacy_bid,
            db_path=self.db_path,
            wait=True,
            music_root=self.music_root,
            roots=[("jellyfin", self.music_root)],
        )
        assert resumed is not None
        self.assertEqual(resumed["total_items"], 1)
        self.assertEqual(resumed["succeeded_items"], 1)
        self.assertEqual(read_audio_tags_snapshot(resume_mp3)["album_artist"], "Resume Band")

        # Disc normalizer skips non-writable files with unsupported_format warning
        disc_plan = plan_cluster_disc_normalization(
            {
                "id": 1,
                "rel_path": "Radiohead/In Rainbows",
                "abs_path": mixed_dir.as_posix(),
                "folder_name": "In Rainbows",
                "role": "ALBUM_ROOT",
                "parsed_artist": "Radiohead",
                "parsed_album": "In Rainbows",
                "parsed_year": 2007,
            },
            [],
            [
                {
                    "id": 1,
                    "folder_id": 1,
                    "path": mixed_mp3.as_posix(),
                    "rel_path": "Radiohead/In Rainbows/01 - 15 Step.mp3",
                    "filename": "01 - 15 Step.mp3",
                    "artist": "Radiohead",
                    "album_artist": "Radiohead",
                    "album": "In Rainbows",
                    "disc_no": None,
                    "track_no": 1,
                    "year": 2007,
                },
                {
                    "id": 2,
                    "folder_id": 1,
                    "path": mixed_wav.as_posix(),
                    "rel_path": "Radiohead/In Rainbows/02 - Bodysnatchers.wav",
                    "filename": "02 - Bodysnatchers.wav",
                    "artist": "Radiohead",
                    "album_artist": None,
                    "album": None,
                    "disc_no": None,
                    "track_no": 2,
                    "year": None,
                },
            ],
        )
        wav_ops = [op for op in disc_plan.track_ops if op.current_path == mixed_wav.as_posix()]
        self.assertEqual(len(wav_ops), 1)
        self.assertEqual(wav_ops[0].changed_fields, ())
        self.assertIn(UNSUPPORTED_FORMAT_CODE, str(wav_ops[0].warning or ""))

        # Proposal generator excludes non-writable tracks when pydantic models are available
        try:
            from backend.proposals import generate_proposals as _gen_proposals
        except ImportError:
            _gen_proposals = None
        if _gen_proposals is not None:
            with db_write_session(self.db_path) as conn:
                sc = conn.execute(
                    "INSERT INTO scan_runs (started_at, completed_at, status) VALUES ('2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', 'completed')"
                )
                sid = int(sc.lastrowid)
                for pth, fmt, aa in (
                    (mixed_mp3, "mp3", "Various Artists"),
                    (mixed_wav, "wav", None),
                    (wav_only, "wav", None),
                ):
                    st = pth.stat()
                    conn.execute(
                        """
                        INSERT INTO tracks (
                            scan_run_id, path, library_root, folder_path, format,
                            artist, album_artist, album, title, track_no, disc_no, year,
                            mtime, file_size
                        ) VALUES (?, ?, 'jellyfin', ?, ?, 'Radiohead', ?, 'In Rainbows', 'Song', 1, 1, 2007, ?, ?)
                        """,
                        (sid, pth.as_posix(), pth.parent.as_posix(), fmt, aa, float(st.st_mtime), int(st.st_size)),
                    )
            with db_session(self.db_path) as conn:
                _gen_proposals(conn, scan_run_id=sid, preserve_reviewed=False)
                p_items = conn.execute("SELECT current_path FROM proposal_items").fetchall()
                for pi in p_items:
                    self.assertTrue(is_writable_audio_format(pi["current_path"]))

    def test_7b_unsupported_only_folder_with_header_errors_never_emits_open_findings(self) -> None:
        """
        Regression test for mutagen-enabled environments where minimal .wav/.aiff/.aif/.alac
        files record a header_error during scanning: unsupported-only folders must NEVER emit
        open findings in detect_music_anomalies() and must only appear in unsupported_format_skips.
        """
        unsupported_dir = self.music_root / "OnlyWav Artist" / "Studio Masters"
        wav_file = _make_minimal_wav(unsupported_dir / "01 - Track.wav")
        aiff_file = _make_minimal_aiff(unsupported_dir / "02 - Track.aiff")
        aif_file = _make_minimal_aiff(unsupported_dir / "03 - Track.aif")
        alac_file = _make_minimal_alac(unsupported_dir / "04 - Track.alac")

        # Also verify a mixed folder where sibling .aiff has a header_error doesn't leak a finding
        mixed_dir = self.music_root / "Clean Artist" / "Clean Album"
        clean_mp3 = _make_mp3(
            mixed_dir / "01 - Song.mp3",
            artist="Clean Artist",
            album_artist="Clean Artist",
            album="Clean Album",
            title="Song",
        )
        mixed_aiff = _make_minimal_aiff(mixed_dir / "02 - Bonus.aiff")

        scan_music_sovereignty(music_root=self.music_root, db_path=self.db_path)

        # Simulate mutagen parser exceptions recorded as header_error on non-writable tracks
        # plus an explicitly seeded .aif track row and AppleDouble sidecar inside the unsupported-only folder.
        with db_write_session(self.db_path) as conn:
            frow = conn.execute(
                "SELECT id FROM music_folders WHERE rel_path = ?",
                ("OnlyWav Artist/Studio Masters",),
            ).fetchone()
            assert frow is not None
            fid = int(frow["id"])
            conn.execute(
                "UPDATE music_folders SET appledouble_files_json = ? WHERE id = ?",
                (json.dumps(["._01 - Track.wav"]), fid),
            )
            st_aif = aif_file.stat()
            conn.execute(
                """
                INSERT OR REPLACE INTO music_tracks (
                    folder_id, cluster_root_rel_path, path, rel_path, filename, format,
                    mtime, file_size, header_error, scanned_at
                ) VALUES (?, ?, ?, ?, ?, 'aif', ?, ?, 'AIFF: missing COMM chunk', '2026-01-01T00:00:00Z')
                """,
                (
                    fid,
                    "OnlyWav Artist/Studio Masters",
                    aif_file.as_posix(),
                    "OnlyWav Artist/Studio Masters/03 - Track.aif",
                    aif_file.name,
                    float(st_aif.st_mtime),
                    int(st_aif.st_size),
                ),
            )
            for pth in (wav_file, aiff_file, alac_file, mixed_aiff):
                conn.execute(
                    "UPDATE music_tracks SET header_error = 'mutagen parse error' WHERE path = ?",
                    (pth.as_posix(),),
                )

        audit = run_music_audit(db_path=self.db_path)
        open_findings = list_music_audit_findings(db_path=self.db_path, status="open")["items"]
        self.assertEqual(open_findings, [])
        self.assertEqual(audit["total_open"], 0)
        self.assertGreaterEqual(audit["total_unsupported_format_skips"], 5)
        skipped_paths = {s["path"] for s in audit["unsupported_format_skips"]}
        for pth in (wav_file, aiff_file, aif_file, alac_file, mixed_aiff):
            self.assertIn(pth.as_posix(), skipped_paths)
        self.assertNotIn(clean_mp3.as_posix(), skipped_paths)

    def test_8_suppress_applied_and_dismissed_findings_across_rescans_until_changed(self) -> None:
        # 1) Dismissed finding target
        boc_dir = self.music_root / "Boards of Canada" / "Geogaddi"
        boc_mp3 = _make_mp3(
            boc_dir / "01 - Ready Lets Go.mp3",
            artist="Boards of Canada",
            album_artist="Various Artists",
            album="Geogaddi",
            title="Ready Lets Go",
            track_no=1,
            year=2002,
        )

        # 2) Applied finding target (cleanly fixed on disk)
        aphex_dir = self.music_root / "Aphex Twin" / "Selected Ambient Works"
        aphex_mp3 = _make_mp3(
            aphex_dir / "01 - Xtal.mp3",
            artist="Aphex Twin",
            album_artist="Wrong Label",
            album="Selected Ambient Works",
            title="Xtal",
            track_no=1,
            year=1992,
        )

        # 3) Applied finding target whose detector STILL matches post-apply (proves suppression
        #    even when the detector emits the same fingerprint on unchanged files)
        daft_dir = self.music_root / "Daft Punk" / "Homework"
        daft_mp3 = _make_mp3(
            daft_dir / "01 - Da Funk.mp3",
            artist="Daft Punk",
            album_artist="Daft Punk",
            album="Totally Different Album Title",
            title="Da Funk",
            track_no=1,
            year=1997,
        )

        # Initial full scan + audit
        scan_music_sovereignty(music_root=self.music_root, db_path=self.db_path)
        audit1 = run_music_audit(db_path=self.db_path)
        self.assertEqual(audit1["total_open"], 3)

        open1 = list_music_audit_findings(db_path=self.db_path, status="open")["items"]
        by_folder = {f["details"]["folder_rel_path"]: f for f in open1}
        boc_f = by_folder["Boards of Canada/Geogaddi"]
        aphex_f = by_folder["Aphex Twin/Selected Ambient Works"]
        daft_f = by_folder["Daft Punk/Homework"]

        # Dismiss Boards of Canada finding
        dismissed = dismiss_music_audit_finding(
            boc_f["id"],
            reason="Intentional label compilation tag",
            db_path=self.db_path,
        )
        self.assertIsNotNone(dismissed)
        assert dismissed is not None
        self.assertEqual(dismissed["status"], "dismissed")

        # Apply Aphex Twin finding (fixes album_artist -> Aphex Twin and marks resolved)
        aphex_batch = start_music_apply_job(
            db_path=self.db_path,
            finding_ids=[aphex_f["id"]],
            wait=True,
            trigger_jellyfin_refresh_flag=False,
            music_root=self.music_root,
            roots=[("jellyfin", self.music_root)],
        )
        self.assertEqual(aphex_batch["status"], "completed")

        # Apply a partial/non-album change for Daft Punk linked to daft_f so its status becomes
        # 'resolved' while album drift still triggers the detector on re-scan
        with db_write_session(self.db_path) as conn:
            conn.execute(
                "UPDATE music_audit_findings SET proposed_diff_json = ? WHERE id = ?",
                (json.dumps({"year": 1997}), daft_f["id"]),
            )
        daft_batch = start_music_apply_job(
            db_path=self.db_path,
            finding_ids=[daft_f["id"]],
            wait=True,
            trigger_jellyfin_refresh_flag=False,
            music_root=self.music_root,
            roots=[("jellyfin", self.music_root)],
        )
        self.assertEqual(daft_batch["status"], "completed")

        # Full re-scan + re-audit (twice) with NO underlying file changes:
        # neither dismissed nor resolved findings may resurface or get wiped by cascade!
        for _ in range(2):
            scan_music_sovereignty(music_root=self.music_root, db_path=self.db_path)
            audit_repeat = run_music_audit(db_path=self.db_path)
            self.assertEqual(audit_repeat["total_open"], 0)
            self.assertEqual(audit_repeat["total_dismissed"], 1)
            self.assertEqual(audit_repeat["total_resolved"], 2)
            self.assertGreaterEqual(audit_repeat["total_suppressed"], 2)

        def _get_finding_by_fp(fp: str) -> dict:
            with db_session(self.db_path) as conn:
                row = conn.execute(
                    "SELECT * FROM music_audit_findings WHERE fingerprint = ?",
                    (fp,),
                ).fetchone()
                self.assertIsNotNone(row)
                return dict(row)

        self.assertEqual(_get_finding_by_fp(boc_f["fingerprint"])["status"], "dismissed")
        self.assertEqual(_get_finding_by_fp(aphex_f["fingerprint"])["status"], "resolved")
        self.assertEqual(_get_finding_by_fp(daft_f["fingerprint"])["status"], "resolved")

        # Signal 1: Embedded tag change resurfaces dismissed finding
        write_audio_tags(boc_mp3, {"album_artist": "Another Wrong VA"})
        scan_music_sovereignty(music_root=self.music_root, db_path=self.db_path)
        audit_tag = run_music_audit(db_path=self.db_path)
        self.assertEqual(audit_tag["total_open"], 1)
        boc_row = _get_finding_by_fp(boc_f["fingerprint"])
        self.assertEqual(boc_row["status"], "open")

        # Signal 2: mtime change alone resurfaces dismissed finding
        dismiss_music_audit_finding(boc_row["id"], reason="Dismiss again", db_path=self.db_path)
        st_before = boc_mp3.stat()
        os.utime(boc_mp3, (st_before.st_atime, st_before.st_mtime + 15.0))
        scan_music_sovereignty(music_root=self.music_root, db_path=self.db_path)
        audit_mtime = run_music_audit(db_path=self.db_path)
        self.assertEqual(audit_mtime["total_open"], 1)
        boc_row = _get_finding_by_fp(boc_f["fingerprint"])
        self.assertEqual(boc_row["status"], "open")

        # Signal 3: file_size change alone (preserving mtime) resurfaces dismissed finding
        dismiss_music_audit_finding(boc_row["id"], reason="Dismiss again", db_path=self.db_path)
        st_size_before = boc_mp3.stat()
        with boc_mp3.open("ab") as fh:
            fh.write(b"\x00" * 128)
        os.utime(boc_mp3, (st_size_before.st_atime, st_size_before.st_mtime))
        scan_music_sovereignty(music_root=self.music_root, db_path=self.db_path)
        audit_size = run_music_audit(db_path=self.db_path)
        self.assertEqual(audit_size["total_open"], 1)
        boc_row = _get_finding_by_fp(boc_f["fingerprint"])
        self.assertEqual(boc_row["status"], "open")

        # Signal 4: file path rename (preserving mtime & size) resurfaces dismissed finding
        dismiss_music_audit_finding(boc_row["id"], reason="Dismiss again", db_path=self.db_path)
        st_path_before = boc_mp3.stat()
        renamed_boc = boc_dir / "01 - Ready Lets Go (Renamed).mp3"
        boc_mp3.rename(renamed_boc)
        os.utime(renamed_boc, (st_path_before.st_atime, st_path_before.st_mtime))
        scan_music_sovereignty(music_root=self.music_root, db_path=self.db_path)
        audit_path = run_music_audit(db_path=self.db_path)
        self.assertEqual(audit_path["total_open"], 1)
        boc_row = _get_finding_by_fp(boc_f["fingerprint"])
        self.assertEqual(boc_row["status"], "open")
        dismiss_music_audit_finding(boc_row["id"], reason="Re-dismiss", db_path=self.db_path)

        # Signal 5: Underlying change on a 'resolved' (applied) finding resurfaces it
        daft_st = daft_mp3.stat()
        os.utime(daft_mp3, (daft_st.st_atime, daft_st.st_mtime + 20.0))
        scan_music_sovereignty(music_root=self.music_root, db_path=self.db_path)
        audit_daft = run_music_audit(db_path=self.db_path)
        self.assertEqual(audit_daft["total_open"], 1)
        self.assertEqual(_get_finding_by_fp(daft_f["fingerprint"])["status"], "open")

        # Signal 6: Rolling back an applied batch clears suppression and re-opens its finding
        rb = rollback_music_batch(
            aphex_batch["batch_id"],
            db_path=self.db_path,
            music_root=self.music_root,
            roots=[("jellyfin", self.music_root)],
        )
        self.assertIsNotNone(rb)
        scan_music_sovereignty(music_root=self.music_root, db_path=self.db_path)
        run_music_audit(db_path=self.db_path)
        aphex_after_rb = _get_finding_by_fp(aphex_f["fingerprint"])
        self.assertEqual(aphex_after_rb["status"], "open")
        self.assertIsNone(aphex_after_rb["suppressed_state_hash"])


if __name__ == "__main__":
    unittest.main()
