from __future__ import annotations

import asyncio
import os
import stat
import tempfile
import time
import unittest
from collections import namedtuple
from pathlib import Path
from typing import Any
from unittest.mock import patch

try:
    from fastapi.testclient import TestClient
    from backend.main import app as fastapi_app
except ImportError:  # pragma: no cover - stdlib-only environment fallback
    TestClient = None  # type: ignore[assignment]
    fastapi_app = None  # type: ignore[assignment]

from backend.config import get_settings
from backend.db import db_session, db_write_session, init_db
from backend.notifications import get_notification_hub
from backend.webhook_tracker import get_event_hub
from backend.staging_fs import (
    GIB,
    AtomicTransferError,
    atomic_cross_volume_move,
    build_part_path,
    check_disk_guard_preflight,
    cleanup_staging_orphans,
    collect_volume_telemetry,
    compute_fast_head_tail_hash,
    get_staging_status,
    is_protected_staging_path,
    wipe_staging_backups,
)
from backend.video_worker import (
    VideoJobWorker,
    get_video_job,
    purge_all_video_backups,
)

_DiskUsage = namedtuple("_DiskUsage", ["total", "used", "free"])


def _make_volume_disk_usage(
    *,
    c_prefix: Path,
    c_free_gb: float,
    c_total_gb: float = 500.0,
    d_free_gb: float = 500.0,
    d_total_gb: float = 4000.0,
):
    c_prefix_str = c_prefix.resolve().as_posix()

    def _fn(path_str: str) -> Any:
        resolved = Path(path_str).resolve().as_posix()
        if resolved == c_prefix_str or resolved.startswith(c_prefix_str + "/"):
            total = int(c_total_gb * GIB)
            free = int(c_free_gb * GIB)
            return _DiskUsage(total=total, used=max(0, total - free), free=free)
        total = int(d_total_gb * GIB)
        free = int(d_free_gb * GIB)
        return _DiskUsage(total=total, used=max(0, total - free), free=free)

    return _fn


class _Pass14BaseTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        self.c_root = self.root / "vol_c"
        self.d_root = self.root / "vol_d"

        self.staging_root = self.c_root / "staging"
        self.remux_work_root = self.c_root / "remux_work"
        self.remux_out_root = self.c_root / "remux_out"
        self.movies_root = self.d_root / "movies"
        self.tv_root = self.d_root / "tv"
        self.music_root = self.d_root / "music"

        for d in (
            self.staging_root,
            self.staging_root / "sabnzbd",
            self.staging_root / "rdtclient",
            self.remux_work_root,
            self.remux_out_root,
            self.movies_root,
            self.tv_root,
            self.music_root,
        ):
            d.mkdir(parents=True, exist_ok=True)

        self.env_patch = patch.dict(
            os.environ,
            {
                "MEDIA_MEDIC_DB_PATH": str(self.db_path),
                "MUSIC_CURATOR_DB_PATH": str(self.db_path),
                "STAGING_ROOT": str(self.staging_root),
                "REMUX_WORK_ROOT": str(self.remux_work_root),
                "REMUX_OUT_ROOT": str(self.remux_out_root),
                "MOVIES_ROOT": str(self.movies_root),
                "TV_ROOT": str(self.tv_root),
                "MUSIC_ROOT": str(self.music_root),
                "ALWAYS_USE_STAGING": "true",
                "C_MIN_FREE_GB": "25",
                "D_MIN_FREE_GB": "50",
                "C_PREFLIGHT_MULTIPLIER": "1.2",
                "STAGING_ORPHAN_HOURS": "24",
            },
            clear=False,
        )
        self.env_patch.start()
        init_db(self.db_path)

    def tearDown(self) -> None:
        # Ensure any read-only test files can be removed cleanly by TemporaryDirectory
        for dirpath, dirnames, filenames in os.walk(self.root, topdown=False):
            for fname in filenames:
                p = Path(dirpath) / fname
                try:
                    if not p.is_symlink():
                        os.chmod(p, stat.S_IRUSR | stat.S_IWUSR)
                except OSError:
                    pass
            for dname in dirnames:
                p = Path(dirpath) / dname
                try:
                    if not p.is_symlink():
                        os.chmod(p, stat.S_IRUSR | stat.S_IWUSR | stat.S_IXUSR)
                except OSError:
                    pass
        self.env_patch.stop()
        self._tmp.cleanup()

    def _insert_video_and_job(
        self,
        *,
        source_path: Path,
        status: str = "queued",
        backup_path: Path | None = None,
        staging_temp_path: Path | None = None,
    ) -> int:
        now = "2026-01-01T00:00:00+00:00"
        size_bytes = source_path.stat().st_size if source_path.exists() else 1024
        with db_write_session(self.db_path) as conn:
            cur_v = conn.execute(
                """
                INSERT INTO video_files (
                    library_type, path, rel_path, file_size,
                    duration_sec, container, video_codec, roku_status, updated_at
                ) VALUES ('movie', ?, ?, ?, 3600.0, 'matroska', 'h264', 'REMUX_AUDIO_ONLY', ?)
                """,
                (
                    source_path.as_posix(),
                    source_path.name,
                    size_bytes,
                    now,
                ),
            )
            video_id = int(cur_v.lastrowid)
            cur_j = conn.execute(
                """
                INSERT INTO video_jobs (
                    video_file_id, job_type, status, stage, source_path,
                    target_output_path, staging_temp_path, backup_path, backup_orig_path,
                    used_staging, progress_pct, plan_json, created_at, updated_at
                ) VALUES (?, 'remux_audio', ?, ?, ?, ?, ?, ?, ?, 1, 0.0, '{}', ?, ?)
                """,
                (
                    video_id,
                    status,
                    status,
                    source_path.as_posix(),
                    source_path.as_posix(),
                    staging_temp_path.as_posix() if staging_temp_path else None,
                    backup_path.as_posix() if backup_path else None,
                    backup_path.as_posix() if backup_path else None,
                    now,
                    now,
                ),
            )
            return int(cur_j.lastrowid)


class TestPass14DiskGuardCircuitBreaker(_Pass14BaseTestCase):
    """Section 14.1: C:/D: disk-space telemetry, circuit breaker, alerts, and auto-resume."""

    def test_volume_telemetry_and_preflight_thresholds(self) -> None:
        cfg = get_settings()

        # 1. Healthy C: (120 GB) and D: (400 GB)
        healthy_fn = _make_volume_disk_usage(
            c_prefix=self.c_root, c_free_gb=120.0, d_free_gb=400.0
        )
        telemetry = collect_volume_telemetry(cfg, disk_usage_fn=healthy_fn)
        self.assertFalse(telemetry["circuit_breaker_tripped"])
        self.assertEqual(telemetry["c"]["status"], "healthy")
        self.assertEqual(telemetry["d"]["status"], "healthy")
        self.assertIn("staging", telemetry["c"]["mounts"])
        self.assertIn("remux_work", telemetry["c"]["mounts"])
        self.assertIn("remux_out", telemetry["c"]["mounts"])
        self.assertIn("movies", telemetry["d"]["mounts"])
        self.assertIn("tv", telemetry["d"]["mounts"])
        self.assertIn("music", telemetry["d"]["mounts"])

        pf_ok = check_disk_guard_preflight(
            source_size_bytes=int(10 * GIB),
            target_path=self.movies_root / "Movie.mkv",
            settings=cfg,
            disk_usage_fn=healthy_fn,
        )
        self.assertTrue(pf_ok["ok"])
        self.assertEqual(pf_ok["status"], "ok")

        # 2. C: below C_MIN_FREE_GB (20 GB < 25 GB)
        low_c_floor_fn = _make_volume_disk_usage(
            c_prefix=self.c_root, c_free_gb=20.0, d_free_gb=400.0
        )
        tel_low_c = collect_volume_telemetry(cfg, disk_usage_fn=low_c_floor_fn)
        self.assertTrue(tel_low_c["circuit_breaker_tripped"])
        self.assertEqual(tel_low_c["c"]["status"], "low_disk")
        pf_c_floor = check_disk_guard_preflight(
            source_size_bytes=int(2 * GIB),
            target_path=self.movies_root / "Movie.mkv",
            settings=cfg,
            disk_usage_fn=low_c_floor_fn,
        )
        self.assertFalse(pf_c_floor["ok"])
        self.assertEqual(pf_c_floor["code"], "LOW_DISK_C_FLOOR")

        # 3. C: above 25 GB floor (30 GB) but below 1.2x of 30 GB source (= 36 GB required)
        low_c_source_fn = _make_volume_disk_usage(
            c_prefix=self.c_root, c_free_gb=30.0, d_free_gb=400.0
        )
        pf_c_fit = check_disk_guard_preflight(
            source_size_bytes=int(30 * GIB),
            target_path=self.movies_root / "Huge4K.mkv",
            settings=cfg,
            disk_usage_fn=low_c_source_fn,
        )
        self.assertFalse(pf_c_fit["ok"])
        self.assertEqual(pf_c_fit["code"], "LOW_DISK_C_SOURCE_FIT")

        # 4. D: below D_MIN_FREE_GB (40 GB < 50 GB)
        low_d_fn = _make_volume_disk_usage(
            c_prefix=self.c_root, c_free_gb=120.0, d_free_gb=40.0
        )
        pf_d = check_disk_guard_preflight(
            source_size_bytes=int(2 * GIB),
            target_path=self.movies_root / "Movie.mkv",
            settings=cfg,
            disk_usage_fn=low_d_fn,
        )
        self.assertFalse(pf_d["ok"])
        self.assertEqual(pf_d["code"], "LOW_DISK_D_FLOOR")

    def test_worker_pauses_job_on_low_disk_alerts_and_auto_resumes_on_recovery(self) -> None:
        movie_file = self.movies_root / "Dune (2021).mkv"
        movie_file.write_bytes(b"fake-mkv-payload" * 1024)
        before_entries = sorted(p.name for p in self.movies_root.iterdir())

        job_id = self._insert_video_and_job(source_path=movie_file, status="queued")
        worker = VideoJobWorker()

        sse_events: list[dict[str, Any]] = []
        notif_events: list[Any] = []

        orig_publish = get_event_hub().publish
        orig_enqueue = get_notification_hub().enqueue

        def _capture_sse(event_type: str, payload: dict[str, Any]) -> Any:
            sse_events.append({"type": event_type, **payload})
            return orig_publish(event_type, payload)

        def _capture_notif(event: Any) -> Any:
            notif_events.append(event)
            return orig_enqueue(event)

        low_c_fn = _make_volume_disk_usage(
            c_prefix=self.c_root, c_free_gb=12.0, d_free_gb=250.0
        )

        with patch.object(get_event_hub(), "publish", side_effect=_capture_sse), patch.object(
            get_notification_hub(), "enqueue", side_effect=_capture_notif
        ):
            asyncio.run(
                worker.process_job(job_id, db_path=self.db_path, disk_usage_fn=low_c_fn)
            )

        job = get_video_job(job_id, db_path=self.db_path)
        self.assertIsNotNone(job)
        self.assertEqual(job["status"], "paused_low_disk")
        self.assertEqual(job["stage"], "paused_low_disk")
        self.assertIn("Disk-Guard", job["error_message"] or "")
        self.assertTrue(job["can_cancel"])

        # Zero partial files written into /media/movies
        after_entries = sorted(p.name for p in self.movies_root.iterdir())
        self.assertEqual(after_entries, before_entries)

        # SSE disk_guard alert + NotificationHub/Telegram alert emitted once
        disk_guard_sse = [e for e in sse_events if e.get("type") == "disk_guard"]
        self.assertEqual(len(disk_guard_sse), 1)
        self.assertEqual(disk_guard_sse[0]["event"], "paused_low_disk")
        self.assertEqual(disk_guard_sse[0]["code"], "LOW_DISK_C_FLOOR")
        self.assertEqual(len(notif_events), 1)
        self.assertEqual(notif_events[0].stage, "paused_low_disk")

        # While still low on disk, reconcile keeps it paused without re-alerting
        resumed_still_low = worker.reconcile_paused_low_disk_jobs(
            self.db_path, disk_usage_fn=low_c_fn
        )
        self.assertEqual(resumed_still_low, [])
        self.assertEqual(get_video_job(job_id, db_path=self.db_path)["status"], "paused_low_disk")

        # Once C: recovers above floor, reconcile auto-resumes back to queued
        recovered_fn = _make_volume_disk_usage(
            c_prefix=self.c_root, c_free_gb=95.0, d_free_gb=250.0
        )
        with patch.object(get_event_hub(), "publish", side_effect=_capture_sse):
            resumed_ids = worker.reconcile_paused_low_disk_jobs(
                self.db_path, disk_usage_fn=recovered_fn
            )
        self.assertEqual(resumed_ids, [job_id])
        resumed_job = get_video_job(job_id, db_path=self.db_path)
        self.assertEqual(resumed_job["status"], "queued")
        self.assertEqual(resumed_job["stage"], "queued")
        self.assertIsNone(resumed_job["error_message"])
        self.assertTrue(
            any(
                e.get("type") == "disk_guard" and e.get("event") == "resumed_disk_recovered"
                for e in sse_events
            )
        )

    def test_paused_low_disk_job_can_be_cancelled(self) -> None:
        movie_file = self.movies_root / "Arrival (2016).mkv"
        movie_file.write_bytes(b"video-data" * 512)
        job_id = self._insert_video_and_job(source_path=movie_file, status="paused_low_disk")
        worker = VideoJobWorker()
        cancelled = asyncio.run(worker.cancel_job(job_id, db_path=self.db_path))
        self.assertEqual(cancelled["status"], "cancelled")
        self.assertFalse(cancelled["can_cancel"])


class TestPass14AtomicCrossVolumeMove(_Pass14BaseTestCase):
    """Section 14.2: Atomic `.mm.part` cross-volume handoff, verification, and error cleanup."""

    def test_happy_path_small_and_large_files_with_head_tail_hash(self) -> None:
        # 2.5 MiB file exercises the > 2 * HEAD_TAIL_HASH_CHUNK_BYTES branch
        payload = (b"HEAD-BLOCK" * 120_000) + (b"MID" * 100_000) + (b"TAIL-BLOCK" * 120_000)
        src = self.remux_out_root / "Andor.S02E01.mkv"
        dst = self.tv_root / "Andor" / "Season 02" / "Andor.S02E01.mkv"
        src.write_bytes(payload)
        expected_hash = compute_fast_head_tail_hash(src)

        result = atomic_cross_volume_move(
            src,
            dst,
            allowed_src_roots=[self.c_root],
            allowed_dst_roots=[self.d_root],
            copy_chunk_bytes=256 * 1024,
        )

        self.assertTrue(result["ok"])
        self.assertTrue(result["source_removed"])
        self.assertEqual(result["size_bytes"], len(payload))
        self.assertEqual(result["head_tail_sha256"], expected_hash)
        self.assertFalse(src.exists())
        self.assertTrue(dst.is_file())
        self.assertEqual(dst.read_bytes(), payload)
        self.assertFalse(build_part_path(dst).exists())

    def test_interrupted_copy_cleans_part_and_preserves_source(self) -> None:
        payload = b"0123456789abcdef" * 8192
        src = self.staging_root / "work" / "interrupted.mkv"
        src.parent.mkdir(parents=True, exist_ok=True)
        src.write_bytes(payload)
        dst = self.movies_root / "Interrupted.mkv"
        part = build_part_path(dst)

        calls = {"n": 0}

        def _cancel_midway() -> bool:
            calls["n"] += 1
            return calls["n"] >= 2

        with self.assertRaises(InterruptedError):
            atomic_cross_volume_move(
                src,
                dst,
                copy_chunk_bytes=4096,
                cancel_check=_cancel_midway,
            )

        self.assertTrue(src.is_file())
        self.assertEqual(src.read_bytes(), payload)
        self.assertFalse(part.exists())
        self.assertFalse(dst.exists())

    def test_io_error_size_mismatch_and_hash_mismatch_clean_part_and_keep_source(self) -> None:
        payload = b"A" * 65536
        src = self.remux_out_root / "corrupt_test.mkv"
        dst = self.movies_root / "CorruptTest.mkv"
        part = build_part_path(dst)
        src.write_bytes(payload)

        # 1. Simulated mid-stream I/O error
        def _raise_io(_part: Path) -> None:
            raise OSError("Simulated disk I/O error")

        with self.assertRaises(OSError):
            atomic_cross_volume_move(src, dst, after_copy_hook=_raise_io)
        self.assertTrue(src.is_file())
        self.assertFalse(part.exists())
        self.assertFalse(dst.exists())

        # 2. Truncated .mm.part triggers PART_SIZE_MISMATCH
        def _truncate(p: Path) -> None:
            p.write_bytes(payload[:-128])

        with self.assertRaises(AtomicTransferError) as ctx_size:
            atomic_cross_volume_move(src, dst, after_copy_hook=_truncate)
        self.assertEqual(ctx_size.exception.error_code, "PART_SIZE_MISMATCH")
        self.assertTrue(src.is_file())
        self.assertFalse(part.exists())
        self.assertFalse(dst.exists())

        # 3. Same-length bit flip triggers PART_HASH_MISMATCH
        def _flip_byte(p: Path) -> None:
            mutated = bytearray(p.read_bytes())
            mutated[10] ^= 0xFF
            p.write_bytes(bytes(mutated))

        with self.assertRaises(AtomicTransferError) as ctx_hash:
            atomic_cross_volume_move(src, dst, after_copy_hook=_flip_byte)
        self.assertEqual(ctx_hash.exception.error_code, "PART_HASH_MISMATCH")
        self.assertTrue(src.is_file())
        self.assertFalse(part.exists())
        self.assertFalse(dst.exists())

    def test_symlink_refusal_and_path_confinement(self) -> None:
        real_src = self.staging_root / "real.mkv"
        real_src.write_bytes(b"real-video")
        sym_src = self.staging_root / "link.mkv"
        sym_src.symlink_to(real_src)

        with self.assertRaises(PermissionError):
            atomic_cross_volume_move(sym_src, self.movies_root / "out.mkv")

        # Destination outside allowed_dst_roots is rejected
        outside_dst = self.root / "escape.mkv"
        with self.assertRaises(PermissionError):
            atomic_cross_volume_move(
                real_src,
                outside_dst,
                allowed_src_roots=[self.c_root],
                allowed_dst_roots=[self.d_root],
            )
        self.assertTrue(real_src.is_file())
        self.assertFalse(outside_dst.exists())


class TestPass14WipeStagingAndOrphanSweeper(_Pass14BaseTestCase):
    """Section 14.3: Wipe All Staging Backups fix, Staging Explorer, and Orphan Sweeper."""

    def test_wipe_staging_recursively_clears_leftovers_and_preserves_protected_and_active(self) -> None:
        # Protected downloader mounts (MUST remain untouched)
        sab_nested = self.staging_root / "sabnzbd" / "incomplete" / "Show.S01E01.rar"
        sab_nested.parent.mkdir(parents=True, exist_ok=True)
        sab_nested.write_bytes(b"sab-active-download" * 100)

        rdt_nested = self.staging_root / "rdtclient" / "movies" / "Film.mkv"
        rdt_nested.parent.mkdir(parents=True, exist_ok=True)
        rdt_nested.write_bytes(b"rdt-active-download" * 100)

        # Leftover staging artifacts that MUST be wiped
        nested_backup = self.staging_root / "backups" / "99" / "deep" / "old.mkv.bak"
        nested_backup.parent.mkdir(parents=True, exist_ok=True)
        nested_backup.write_bytes(b"backup-bytes" * 200)

        hidden_part = self.staging_root / "work" / ".hidden_leftover.mm.part"
        hidden_part.parent.mkdir(parents=True, exist_ok=True)
        hidden_part.write_bytes(b"partial" * 100)

        readonly_file = self.staging_root / "loose_readonly.bak"
        readonly_file.write_bytes(b"readonly" * 50)
        os.chmod(readonly_file, stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)

        # Remux-work leftover (preserved by default, wiped only when include_remux_work=True)
        remux_leftover = self.remux_work_root / "orphan_dir" / "stale_remux.mkv.mm.part"
        remux_leftover.parent.mkdir(parents=True, exist_ok=True)
        remux_leftover.write_bytes(b"remux-scratch" * 100)

        # Active job file (running) -> MUST be skipped and preserved
        active_movie = self.movies_root / "Active.mkv"
        active_movie.write_bytes(b"movie")
        active_temp = self.staging_root / "work" / "active_job_temp.mkv"
        active_temp.write_bytes(b"active-temp" * 100)
        active_backup = self.staging_root / "backups" / "active_dir" / "active_orig.mkv"
        active_backup.parent.mkdir(parents=True, exist_ok=True)
        active_backup.write_bytes(b"active-backup" * 100)
        self._insert_video_and_job(
            source_path=active_movie,
            status="running",
            backup_path=active_backup,
            staging_temp_path=active_temp,
        )

        # Completed job pointing to nested_backup -> DB backup_path should be cleared on wipe
        done_movie = self.movies_root / "Done.mkv"
        done_movie.write_bytes(b"done-movie")
        done_job_id = self._insert_video_and_job(
            source_path=done_movie,
            status="completed",
            backup_path=nested_backup,
        )

        # 1. Default wipe (include_remux_work=False)
        report = purge_all_video_backups(db_path=self.db_path, include_remux_work=False)
        self.assertTrue(report["ok"])
        self.assertEqual(report["errors"], [])
        self.assertEqual(report["deleted_files"], 3)
        self.assertEqual(report["purged_count"], 3)
        self.assertGreaterEqual(report["deleted_dirs"], 2)
        self.assertGreater(report["freed_bytes"], 0)
        self.assertEqual(report["reclaimed_bytes"], report["freed_bytes"])
        self.assertEqual(len(report["skipped_active"]), 2)

        # Leftovers gone
        self.assertFalse(nested_backup.exists())
        self.assertFalse(hidden_part.exists())
        self.assertFalse(readonly_file.exists())

        # Protected downloader mounts & active job files intact
        self.assertTrue(sab_nested.is_file())
        self.assertTrue(rdt_nested.is_file())
        self.assertTrue(active_temp.is_file())
        self.assertTrue(active_backup.is_file())
        self.assertTrue(is_protected_staging_path(sab_nested, self.staging_root))
        self.assertTrue(is_protected_staging_path(rdt_nested, self.staging_root))

        # /remux-work untouched when opt-in is False
        self.assertTrue(remux_leftover.is_file())

        # Completed job backup_path cleared in DB
        with db_session(self.db_path) as conn:
            row = conn.execute(
                "SELECT backup_path, backup_deleted_at FROM video_jobs WHERE id = ?",
                (done_job_id,),
            ).fetchone()
            self.assertIsNone(row["backup_path"])
            self.assertIsNotNone(row["backup_deleted_at"])

        # 2. Opt-in wipe with include_remux_work=True clears /remux-work leftovers too
        report2 = wipe_staging_backups(db_path=self.db_path, include_remux_work=True)
        self.assertTrue(report2["ok"])
        self.assertTrue(report2["include_remux_work"])
        self.assertEqual(report2["deleted_files"], 1)
        self.assertFalse(remux_leftover.exists())
        # Protected dirs STILL intact
        self.assertTrue(sab_nested.is_file())
        self.assertTrue(rdt_nested.is_file())

    def test_staging_status_and_orphan_sweeper_dry_run_vs_live(self) -> None:
        sab_file = self.staging_root / "sabnzbd" / "old_sab.rar"
        sab_file.write_bytes(b"s" * 500)
        rdt_file = self.staging_root / "rdtclient" / "old_rdt.mkv"
        rdt_file.write_bytes(b"r" * 600)

        old_orphan = self.staging_root / "backups" / "old_job" / "stale.bak"
        old_orphan.parent.mkdir(parents=True, exist_ok=True)
        old_orphan.write_bytes(b"o" * 4096)

        old_remux_orphan = self.remux_work_root / "old_remux" / "partial.mm.part"
        old_remux_orphan.parent.mkdir(parents=True, exist_ok=True)
        old_remux_orphan.write_bytes(b"m" * 2048)

        fresh_file = self.staging_root / "backups" / "fresh_job" / "recent.bak"
        fresh_file.parent.mkdir(parents=True, exist_ok=True)
        fresh_file.write_bytes(b"f" * 1024)

        # Active job file that is old in mtime -> MUST still be protected!
        paused_movie = self.movies_root / "Paused.mkv"
        paused_movie.write_bytes(b"p" * 100)
        old_active_temp = self.staging_root / "work" / "paused_temp.mkv"
        old_active_temp.parent.mkdir(parents=True, exist_ok=True)
        old_active_temp.write_bytes(b"a" * 1500)
        self._insert_video_and_job(
            source_path=paused_movie,
            status="paused_low_disk",
            staging_temp_path=old_active_temp,
        )

        # Backdate old files to 48 hours ago (threshold is 24 hours)
        old_ts = time.time() - (48 * 3600)
        for p in (sab_file, rdt_file, old_orphan, old_remux_orphan, old_active_temp):
            os.utime(p, (old_ts, old_ts))

        # Verify GET /api/staging/status metrics
        status = get_staging_status(
            db_path=self.db_path,
            disk_usage_fn=_make_volume_disk_usage(
                c_prefix=self.c_root, c_free_gb=110.0, d_free_gb=450.0
            ),
        )
        self.assertEqual(status["paused_low_disk_jobs"], 1)
        dirs_by_key = {d["key"]: d for d in status["directories"]}
        self.assertEqual(dirs_by_key["sabnzbd"]["file_count"], 1)
        self.assertTrue(dirs_by_key["sabnzbd"]["protected"])
        self.assertEqual(dirs_by_key["rdtclient"]["file_count"], 1)
        self.assertTrue(dirs_by_key["rdtclient"]["protected"])
        # Staging root excludes sabnzbd + rdtclient (has old_orphan + fresh_file + old_active_temp = 3)
        self.assertEqual(dirs_by_key["staging"]["file_count"], 3)
        self.assertEqual(dirs_by_key["remux_work"]["file_count"], 1)
        self.assertGreaterEqual(dirs_by_key["staging"]["oldest_file_age_hours"], 47.0)

        # 1. Dry-run orphan sweep
        dry = cleanup_staging_orphans(dry_run=True, db_path=self.db_path)
        self.assertTrue(dry["ok"])
        self.assertTrue(dry["dry_run"])
        self.assertEqual(dry["candidate_files"], 2)
        self.assertEqual(dry["reclaimable_bytes"], 4096 + 2048)
        self.assertEqual(dry["deleted_files"], 0)
        self.assertEqual(len(dry["skipped_active"]), 1)
        self.assertTrue(old_orphan.is_file())
        self.assertTrue(old_remux_orphan.is_file())

        # 2. Live orphan sweep deletes only old non-active orphans
        live = cleanup_staging_orphans(dry_run=False, db_path=self.db_path)
        self.assertTrue(live["ok"])
        self.assertFalse(live["dry_run"])
        self.assertEqual(live["deleted_files"], 2)
        self.assertEqual(live["freed_bytes"], 4096 + 2048)
        self.assertGreaterEqual(live["deleted_dirs"], 2)
        self.assertEqual(len(live["skipped_active"]), 1)

        self.assertFalse(old_orphan.exists())
        self.assertFalse(old_remux_orphan.exists())
        self.assertTrue(fresh_file.is_file())
        self.assertTrue(old_active_temp.is_file())
        self.assertTrue(sab_file.is_file())
        self.assertTrue(rdt_file.is_file())


@unittest.skipIf(TestClient is None or fastapi_app is None, "FastAPI TestClient not installed")
class TestPass14FastApiStagingRoutes(_Pass14BaseTestCase):
    """Verify FastAPI HTTP endpoints /api/staging/status, /api/staging/cleanup, and /api/video/backups/purge."""

    def test_staging_status_cleanup_and_purge_endpoints(self) -> None:
        sab_keep = self.staging_root / "sabnzbd" / "keep.nzb"
        sab_keep.write_bytes(b"keep-sab")
        old_file = self.staging_root / "backups" / "job7" / "old.bak"
        old_file.parent.mkdir(parents=True, exist_ok=True)
        old_file.write_bytes(b"x" * 2048)
        old_ts = time.time() - (72 * 3600)
        os.utime(old_file, (old_ts, old_ts))

        remux_file = self.remux_work_root / "scratch" / "temp.mm.part"
        remux_file.parent.mkdir(parents=True, exist_ok=True)
        remux_file.write_bytes(b"y" * 1024)

        client = TestClient(fastapi_app)

        res_status = client.get("/api/staging/status")
        self.assertEqual(res_status.status_code, 200)
        data = res_status.json()
        self.assertIn("volumes", data)
        self.assertIn("c", data["volumes"])
        self.assertIn("d", data["volumes"])
        self.assertEqual(len(data["directories"]), 5)

        res_dry = client.post("/api/staging/cleanup?dry_run=true&orphan_hours=24")
        self.assertEqual(res_dry.status_code, 200)
        dry_body = res_dry.json()
        self.assertTrue(dry_body["dry_run"])
        self.assertEqual(dry_body["candidate_files"], 1)
        self.assertTrue(old_file.is_file())

        res_live = client.post("/api/staging/cleanup?dry_run=false&orphan_hours=24")
        self.assertEqual(res_live.status_code, 200)
        live_body = res_live.json()
        self.assertFalse(live_body["dry_run"])
        self.assertEqual(live_body["deleted_files"], 1)
        self.assertFalse(old_file.exists())
        self.assertTrue(sab_keep.is_file())

        res_purge = client.delete("/api/video/backups/purge?include_remux_work=true")
        self.assertEqual(res_purge.status_code, 200)
        purge_body = res_purge.json()
        self.assertTrue(purge_body["ok"])
        self.assertTrue(purge_body["include_remux_work"])
        self.assertEqual(purge_body["deleted_files"], 1)
        self.assertFalse(remux_file.exists())
        self.assertTrue(sab_keep.is_file())


if __name__ == "__main__":
    unittest.main()
