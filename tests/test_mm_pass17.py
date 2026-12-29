"""
MM Pass 17 — End-to-End C: Staging & RemuxWork Pipeline Audit Unit & Integration Tests.

Covers:
  - 17.1: Canonical C: SSD staging topology config, startup/on-demand directory verification,
          and symlink/realpath-safe `is_under_staging()` confinement.
  - 17.2: `video_worker.py` per-job `/remux-work/<job_id>` lifecycle, guaranteed 0-byte cleanup
          after verified atomic swap, failure cleanup (`KEEP_FAILED_REMUX_WORK=false` vs `true`),
          strict rollback preservation on destination verification failure, and startup orphan scan.
  - 17.3: Upgraded "Wipe All Staging Backups" (`include_remux_work=true` default, opt-in
          `include_remux_out`, strict preservation of `/staging/sabnzbd/{incomplete,complete}`,
          `/staging/rdtclient`, `/staging/.mm-ssh-bridge`, and active jobs, plus per-root JSON breakdown).
  - 17.4: Pipeline Doctor alignment with 10-step detection order (`onRename=False` on Media Medic
          webhooks, Jellyfin Gatekeeper audit + opt-in fix flag, Prowlarr & Bazarr checks with secret
          scrubbing, and `staging_topology` check group flagging `/data/Downloads` & stale remote path
          mappings).
"""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
import unittest
from collections import namedtuple
from pathlib import Path
from typing import Any, Callable, Optional
from unittest.mock import patch

from fastapi.testclient import TestClient

from backend.config import get_settings
from backend.db import db_session, db_write_session, init_db
from backend.staging_fs import (
    get_staging_status,
    is_staging_download_path,
    is_under_staging,
    register_active_remux_work_dir,
    scan_remux_work_orphans,
    unregister_active_remux_work_dir,
    verify_staging_topology,
    wipe_staging_backups,
)
from backend.video_auditor import inspect_and_upsert_video_file
from backend.video_worker import (
    VerificationError,
    VideoJobWorker,
    enqueue_video_jobs,
    purge_all_video_backups,
)

_DiskUsage = namedtuple("_DiskUsage", ["total", "used", "free"])
GIB = 1024**3


class _MockResponse:
    def __init__(self, status_code: int, payload: Any = None) -> None:
        self.status_code = status_code
        self._payload = payload if payload is not None else {}
        self.text = json.dumps(self._payload) if isinstance(self._payload, (dict, list)) else str(self._payload)

    def json(self) -> Any:
        return self._payload


class _SyncMockHttpClient:
    def __init__(self, handler: Callable[[str, str, dict[str, Any]], _MockResponse]) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    def request(self, method: str, url: str, **kwargs: Any) -> _MockResponse:
        call = {"method": method.upper(), "url": url, **kwargs}
        self.calls.append(call)
        return self._handler(method.upper(), url, call)


def _sample_truehd_ffprobe(duration_sec: float = 120.0) -> dict[str, Any]:
    return {
        "format": {
            "format_name": "matroska,webm",
            "duration": str(duration_sec),
            "size": "409600",
        },
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "hevc",
                "width": 3840,
                "height": 2160,
                "disposition": {"default": 1},
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "truehd",
                "channels": 8,
                "channel_layout": "7.1",
                "tags": {"language": "eng", "title": "English TrueHD 7.1"},
                "disposition": {"default": 1},
            },
        ],
    }


def _sample_verified_output_ffprobe(duration_sec: float = 120.0) -> dict[str, Any]:
    return {
        "format": {
            "format_name": "matroska,webm",
            "duration": str(duration_sec),
            "size": "380000",
        },
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "hevc",
                "width": 3840,
                "height": 2160,
                "disposition": {"default": 1},
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "ac3",
                "channels": 6,
                "channel_layout": "5.1",
                "tags": {"language": "eng", "title": "English AC3 5.1 (Roku Compat)"},
                "disposition": {"default": 1},
            },
            {
                "index": 2,
                "codec_type": "audio",
                "codec_name": "truehd",
                "channels": 8,
                "channel_layout": "7.1",
                "tags": {"language": "eng", "title": "English TrueHD 7.1"},
                "disposition": {"default": 0},
            },
        ],
    }


class TestPass17Section1CanonicalTopology(unittest.TestCase):
    """Section 17.1: Canonical C: staging config, dir verification, and symlink-safe confinement."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.staging = self.root / "staging"
        self.remux_work = self.root / "remux-work"
        self.remux_out = self.root / "remux-out"
        self.movies = self.root / "media" / "movies"
        self.tv = self.root / "media" / "tv"
        self.music = self.root / "media" / "music"
        for p in (self.staging, self.remux_work, self.remux_out, self.movies, self.tv, self.music):
            p.mkdir(parents=True, exist_ok=True)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _env(self, **overrides: str) -> dict[str, str]:
        env = {
            "STAGING_ROOT": str(self.staging),
            "SABNZBD_INCOMPLETE_DIR": str(self.staging / "sabnzbd" / "incomplete"),
            "SABNZBD_COMPLETE_DIR": str(self.staging / "sabnzbd" / "complete"),
            "RDTCLIENT_STAGING_DIR": str(self.staging / "rdtclient"),
            "REMUX_WORK_ROOT": str(self.remux_work),
            "REMUX_OUT_ROOT": str(self.remux_out),
            "MOVIES_ROOT": str(self.movies),
            "TV_ROOT": str(self.tv),
            "MUSIC_ROOT": str(self.music),
            "JELLYFIN_MUSIC_ROOT": str(self.music),
            "ALWAYS_USE_STAGING": "true",
            "KEEP_FAILED_REMUX_WORK": "false",
            "STAGING_AUTO_SWEEP_ON_STARTUP": "false",
        }
        env.update(overrides)
        return env

    def test_verify_staging_topology_creates_canonical_subdirs_and_reports_ok(self) -> None:
        with patch.dict(os.environ, self._env(), clear=False):
            cfg = get_settings()
            self.assertTrue(cfg.always_use_staging)
            self.assertFalse(cfg.keep_failed_remux_work)
            self.assertFalse(cfg.staging_auto_sweep_on_startup)

            report = verify_staging_topology(cfg, create_dirs=True)
            self.assertTrue(report["ok"])
            self.assertTrue(all(d["error"] is None and d["under_staging"] for d in report["downloader_dirs"].values()))
            self.assertTrue((self.staging / "sabnzbd" / "incomplete").is_dir())
            self.assertTrue((self.staging / "sabnzbd" / "complete").is_dir())
            self.assertTrue((self.staging / "rdtclient").is_dir())

    def test_is_under_staging_accepts_hot_roots_and_blocks_media_and_symlink_escape(self) -> None:
        with patch.dict(os.environ, self._env(), clear=False):
            cfg = get_settings()

            self.assertTrue(is_under_staging(self.staging / "backups" / "12", settings=cfg))
            self.assertTrue(is_under_staging(self.remux_work / "42" / "out.mkv", settings=cfg))
            self.assertFalse(is_under_staging(self.remux_out / "file.mkv", settings=cfg))
            self.assertTrue(is_under_staging(self.remux_out / "file.mkv", settings=cfg, include_remux_out=True))

            # Media roots MUST be rejected
            self.assertFalse(is_under_staging(self.movies / "Film (2024)" / "Film.mkv", settings=cfg))
            self.assertFalse(is_under_staging(self.tv / "Show" / "S01E01.mkv", settings=cfg))
            self.assertFalse(is_under_staging(self.music / "Artist" / "Track.flac", settings=cfg))

            # Symlink inside /remux-work pointing into /media/movies MUST be rejected
            escape_link = self.remux_work / "escape_to_movies"
            escape_link.symlink_to(self.movies)
            self.assertFalse(is_under_staging(escape_link, settings=cfg))
            self.assertFalse(is_under_staging(escape_link / "Film.mkv", settings=cfg))

            # Downloader staging path helper returns (is_canonical, drift_reason)
            ok_sab, reason_sab = is_staging_download_path(
                (self.staging / "sabnzbd" / "complete" / "Show.S01E01.mkv").as_posix(),
                settings=cfg,
            )
            self.assertTrue(ok_sab)
            self.assertIsNone(reason_sab)

            ok_rdt, reason_rdt = is_staging_download_path(
                (self.staging / "rdtclient" / "Movie.2024.mkv").as_posix(),
                settings=cfg,
            )
            self.assertTrue(ok_rdt)
            self.assertIsNone(reason_rdt)

            ok_drift1, reason_drift1 = is_staging_download_path("/data/Downloads/Movie.2024.mkv", settings=cfg)
            self.assertFalse(ok_drift1)
            self.assertIn("/data/downloads", (reason_drift1 or "").lower())

            ok_drift2, reason_drift2 = is_staging_download_path("/data/downloads/Show.mkv", settings=cfg)
            self.assertFalse(ok_drift2)
            self.assertIn("/data/downloads", (reason_drift2 or "").lower())


class TestPass17Section2RemuxWorkCleanupAndOrphans(unittest.TestCase):
    """Section 17.2: Guaranteed /remux-work/<job_id> cleanup on success/failure, rollback guard, startup scan."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        self.staging = self.root / "staging"
        self.remux_work = self.root / "remux-work"
        self.remux_out = self.root / "remux-out"
        self.movies = self.root / "media" / "movies"
        self.tv = self.root / "media" / "tv"
        self.music = self.root / "media" / "music"
        for p in (self.staging, self.remux_work, self.remux_out, self.movies, self.tv, self.music):
            p.mkdir(parents=True, exist_ok=True)
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _env(self, **overrides: str) -> dict[str, str]:
        env = {
            "MEDIA_MEDIC_DB_PATH": str(self.db_path),
            "STAGING_ROOT": str(self.staging),
            "SABNZBD_INCOMPLETE_DIR": str(self.staging / "sabnzbd" / "incomplete"),
            "SABNZBD_COMPLETE_DIR": str(self.staging / "sabnzbd" / "complete"),
            "RDTCLIENT_STAGING_DIR": str(self.staging / "rdtclient"),
            "REMUX_WORK_ROOT": str(self.remux_work),
            "REMUX_OUT_ROOT": str(self.remux_out),
            "MOVIES_ROOT": str(self.movies),
            "TV_ROOT": str(self.tv),
            "MUSIC_ROOT": str(self.music),
            "JELLYFIN_MUSIC_ROOT": str(self.music),
            "ALWAYS_USE_STAGING": "true",
            "C_MIN_FREE_GB": "1",
            "D_MIN_FREE_GB": "1",
            "KEEP_FAILED_REMUX_WORK": "false",
            "STAGING_AUTO_SWEEP_ON_STARTUP": "false",
        }
        env.update(overrides)
        return env

    def _seed_movie(self, name: str = "Test Film (2024).mkv") -> tuple[int, Path]:
        movie_dir = self.movies / "Test Film (2024)"
        movie_dir.mkdir(parents=True, exist_ok=True)
        movie_file = movie_dir / name
        # Non-zero deterministic payload so 12-slice nonzero integrity gate passes
        movie_file.write_bytes(b"\x1a\x45\xdf\xa3" * 25_000)

        with patch.dict(os.environ, self._env(), clear=False):
            cfg = get_settings()
            row = inspect_and_upsert_video_file(
                movie_file,
                library_type="movie",
                library_root=self.movies,
                db_path=self.db_path,
                settings=cfg,
                probe_fn=lambda _p: _sample_truehd_ffprobe(),
                force_reprobe=True,
            )
        video = row["video"]
        vid_id = int(video["id"] if isinstance(video, dict) else video.id)
        return vid_id, movie_file

    def _dir_total_bytes(self, root: Path) -> int:
        if not root.exists():
            return 0
        total = 0
        for p in root.rglob("*"):
            if p.is_file():
                total += int(p.stat().st_size)
        return total

    def test_remux_job_uses_remux_work_and_leaves_zero_bytes_after_verified_swap(self) -> None:
        vid_id, movie_file = self._seed_movie()
        ok_usage = lambda _p: _DiskUsage(500 * GIB, 100 * GIB, 400 * GIB)

        with patch.dict(os.environ, self._env(), clear=False):
            cfg = get_settings()
            enq = enqueue_video_jobs(
                [vid_id],
                db_path=self.db_path,
                settings=cfg,
                notify_worker=False,
            )
            self.assertEqual(enq["enqueued"], 1)
            job = enq["jobs"][0]
            job_id = int(job["id"])
            expected_work_dir = (self.remux_work / str(job_id)).as_posix()
            self.assertEqual(job["remux_work_dir"], expected_work_dir)
            self.assertTrue(str(job["staging_temp_path"]).startswith(expected_work_dir))

            worker = VideoJobWorker()
            observed_work_dir_existed = {"flag": False}

            async def fake_ffmpeg(self_w, *, job_id: int, cmd, duration_sec, db_path):
                out_path = Path(cmd[-1])
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_bytes(b"\x1a\x45\xdf\xa3" * 24_000)
                # Also drop a sidecar temp artifact inside /remux-work/<job_id>
                (out_path.parent / "pass1.tmp").write_bytes(b"sidecar-temp-data" * 100)
                observed_work_dir_existed["flag"] = out_path.parent.is_dir()
                return 0, ""

            def fake_probe(p: Path) -> dict[str, Any]:
                if p.resolve() == movie_file.resolve() and not observed_work_dir_existed["flag"]:
                    return _sample_truehd_ffprobe()
                return _sample_verified_output_ffprobe()

            with (
                patch.object(VideoJobWorker, "_run_ffmpeg_subprocess", new=fake_ffmpeg),
                patch("backend.video_worker.get_auto_wipe_backup_pref", return_value=False),
            ):
                done_job = asyncio.run(
                    worker.process_job(
                        job_id,
                        db_path=self.db_path,
                        settings=cfg,
                        probe_fn=fake_probe,
                        disk_usage_fn=ok_usage,
                    )
                )

            self.assertTrue(observed_work_dir_existed["flag"])
            self.assertEqual(done_job["status"], "completed")
            self.assertTrue(done_job["double_verified"])
            # CRITICAL Pass 17.2 guarantee: /remux-work/<job_id> is gone and 0 bytes remain in /remux-work
            self.assertFalse((self.remux_work / str(job_id)).exists())
            self.assertEqual(self._dir_total_bytes(self.remux_work), 0)

    def test_failed_remux_respects_keep_failed_remux_work_and_never_deletes_when_rollback_needed(self) -> None:
        vid_id, movie_file = self._seed_movie("Failure Test (2024).mkv")
        ok_usage = lambda _p: _DiskUsage(500 * GIB, 100 * GIB, 400 * GIB)

        # Case 1: Non-recoverable FFmpeg failure with KEEP_FAILED_REMUX_WORK=false -> cleaned to 0 bytes
        with patch.dict(os.environ, self._env(KEEP_FAILED_REMUX_WORK="false"), clear=False):
            cfg = get_settings()
            job1_id = int(
                enqueue_video_jobs([vid_id], db_path=self.db_path, settings=cfg, notify_worker=False)["jobs"][0]["id"]
            )
            worker = VideoJobWorker()

            async def failing_ffmpeg(self_w, *, job_id: int, cmd, duration_sec, db_path):
                out_path = Path(cmd[-1])
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_bytes(b"partial-output" * 200)
                return 1, "Simulated mux error"

            with patch.object(VideoJobWorker, "_run_ffmpeg_subprocess", new=failing_ffmpeg):
                res1 = asyncio.run(
                    worker.process_job(
                        job1_id,
                        db_path=self.db_path,
                        settings=cfg,
                        probe_fn=lambda _p: _sample_truehd_ffprobe(),
                        disk_usage_fn=ok_usage,
                    )
                )
            self.assertEqual(res1["status"], "failed")
            self.assertFalse((self.remux_work / str(job1_id)).exists())
            self.assertEqual(self._dir_total_bytes(self.remux_work), 0)
            self.assertTrue(movie_file.is_file())

        # Case 2: Non-recoverable FFmpeg failure with KEEP_FAILED_REMUX_WORK=true -> preserved
        with patch.dict(os.environ, self._env(KEEP_FAILED_REMUX_WORK="true"), clear=False):
            cfg = get_settings()
            job2_id = int(
                enqueue_video_jobs([vid_id], db_path=self.db_path, settings=cfg, notify_worker=False)["jobs"][0]["id"]
            )
            worker = VideoJobWorker()
            with patch.object(VideoJobWorker, "_run_ffmpeg_subprocess", new=failing_ffmpeg):
                res2 = asyncio.run(
                    worker.process_job(
                        job2_id,
                        db_path=self.db_path,
                        settings=cfg,
                        probe_fn=lambda _p: _sample_truehd_ffprobe(),
                        disk_usage_fn=ok_usage,
                    )
                )
            self.assertEqual(res2["status"], "failed")
            self.assertTrue((self.remux_work / str(job2_id)).is_dir())
            self.assertGreater(self._dir_total_bytes(self.remux_work / str(job2_id)), 0)

        # Case 3: Destination verification failure with rollback_needed=True -> NEVER deleted even with KEEP_FAILED_REMUX_WORK=false
        with patch.dict(os.environ, self._env(KEEP_FAILED_REMUX_WORK="false"), clear=False):
            cfg = get_settings()
            job3_id = int(
                enqueue_video_jobs([vid_id], db_path=self.db_path, settings=cfg, notify_worker=False)["jobs"][0]["id"]
            )
            worker = VideoJobWorker()

            async def ok_ffmpeg(self_w, *, job_id: int, cmd, duration_sec, db_path):
                out_path = Path(cmd[-1])
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_bytes(b"\x1a\x45\xdf\xa3" * 24_000)
                return 0, ""

            def swap_fails_rollback_needed(**_kwargs):
                raise VerificationError(
                    "Simulated destination verification failure with pending rollback",
                    code="POST_COPY_ZERO_FILL",
                    rollback_needed=True,
                )

            with (
                patch.object(VideoJobWorker, "_run_ffmpeg_subprocess", new=ok_ffmpeg),
                patch("backend.video_worker.safe_cross_drive_swap", side_effect=swap_fails_rollback_needed),
            ):
                res3 = asyncio.run(
                    worker.process_job(
                        job3_id,
                        db_path=self.db_path,
                        settings=cfg,
                        probe_fn=lambda _p: _sample_verified_output_ffprobe(),
                        disk_usage_fn=ok_usage,
                    )
                )
            self.assertEqual(res3["status"], "failed")
            self.assertTrue((self.remux_work / str(job3_id)).is_dir())
            self.assertGreater(self._dir_total_bytes(self.remux_work / str(job3_id)), 0)

    def test_startup_orphan_scan_reports_by_default_and_sweeps_old_only_when_opted_in(self) -> None:
        old_orphan = self.remux_work / "abandoned_999"
        old_orphan.mkdir(parents=True, exist_ok=True)
        old_file = old_orphan / "stale.mkv"
        old_file.write_bytes(b"X" * 8192)
        old_ts = time.time() - (48 * 3600)
        os.utime(old_file, (old_ts, old_ts))
        os.utime(old_orphan, (old_ts, old_ts))

        fresh_orphan = self.remux_work / "recent_888"
        fresh_orphan.mkdir(parents=True, exist_ok=True)
        (fresh_orphan / "recent.mkv").write_bytes(b"Y" * 4096)

        active_dir = self.remux_work / "active_777"
        active_dir.mkdir(parents=True, exist_ok=True)
        (active_dir / "active.mkv").write_bytes(b"Z" * 4096)
        register_active_remux_work_dir(777, active_dir)

        try:
            with patch.dict(os.environ, self._env(), clear=False):
                cfg = get_settings()

                # Report-only default scan
                scan = scan_remux_work_orphans(
                    db_path=self.db_path,
                    settings=cfg,
                    auto_sweep=False,
                    record_as_startup=True,
                )
                self.assertEqual(scan["orphan_count"], 2)
                self.assertEqual(scan["orphan_bytes"], 8192 + 4096)
                self.assertEqual(scan["swept_count"], 0)
                self.assertTrue(old_orphan.is_dir())
                self.assertTrue(fresh_orphan.is_dir())
                self.assertTrue(active_dir.is_dir())

                # Surfaced immediately in get_staging_status()
                status = get_staging_status(db_path=self.db_path, settings=cfg)
                self.assertEqual(status["orphaned_remux_work_count"], 2)
                self.assertEqual(status["orphaned_remux_work_bytes"], 8192 + 4096)
                self.assertIsNotNone(status["startup_orphan_scan"])

                # Opt-in auto-sweep removes only >24h orphan, preserves fresh & active
                sweep = scan_remux_work_orphans(
                    db_path=self.db_path,
                    settings=cfg,
                    auto_sweep=True,
                    orphan_hours=24.0,
                    record_as_startup=True,
                )
                self.assertEqual(sweep["swept_count"], 1)
                self.assertEqual(sweep["swept_bytes"], 8192)
                self.assertFalse(old_orphan.exists())
                self.assertTrue(fresh_orphan.is_dir())
                self.assertTrue(active_dir.is_dir())
        finally:
            unregister_active_remux_work_dir(777)


class TestPass17Section3WipeAllStagingBackups(unittest.TestCase):
    """Section 17.3: Upgraded Wipe All Staging Backups defaults, protections, and per-root JSON breakdown."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        self.staging = self.root / "staging"
        self.remux_work = self.root / "remux-work"
        self.remux_out = self.root / "remux-out"
        self.movies = self.root / "media" / "movies"
        self.tv = self.root / "media" / "tv"
        self.music = self.root / "media" / "music"
        for p in (self.staging, self.remux_work, self.remux_out, self.movies, self.tv, self.music):
            p.mkdir(parents=True, exist_ok=True)
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _env(self) -> dict[str, str]:
        return {
            "MEDIA_MEDIC_DB_PATH": str(self.db_path),
            "STAGING_ROOT": str(self.staging),
            "SABNZBD_INCOMPLETE_DIR": str(self.staging / "sabnzbd" / "incomplete"),
            "SABNZBD_COMPLETE_DIR": str(self.staging / "sabnzbd" / "complete"),
            "RDTCLIENT_STAGING_DIR": str(self.staging / "rdtclient"),
            "REMUX_WORK_ROOT": str(self.remux_work),
            "REMUX_OUT_ROOT": str(self.remux_out),
            "MOVIES_ROOT": str(self.movies),
            "TV_ROOT": str(self.tv),
            "MUSIC_ROOT": str(self.music),
            "JELLYFIN_MUSIC_ROOT": str(self.music),
            "ALWAYS_USE_STAGING": "true",
        }

    def test_wipe_defaults_include_remux_work_preserves_protected_mounts_and_active_jobs(self) -> None:
        # Protected downloader mounts + SSH bridge
        sab_inc = self.staging / "sabnzbd" / "incomplete" / "downloading.nzb.part"
        sab_cmp = self.staging / "sabnzbd" / "complete" / "Show.S01E01.mkv"
        rdt_file = self.staging / "rdtclient" / "Movie.2024.mkv"
        ssh_file = self.staging / ".mm-ssh-bridge" / "heartbeat.json"
        for f, data in (
            (sab_inc, b"SAB-INC" * 100),
            (sab_cmp, b"SAB-CMP" * 100),
            (rdt_file, b"RDT-FILE" * 100),
            (ssh_file, b'{"ok": true}'),
        ):
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_bytes(data)

        # Stray staging leftovers (MUST be wiped)
        backup_file = self.staging / "backups" / "10" / "Old.orig.mkv"
        backup_file.parent.mkdir(parents=True, exist_ok=True)
        backup_file.write_bytes(b"B" * 3000)
        stray_root = self.staging / "leftover.mm.part"
        stray_root.write_bytes(b"P" * 1000)

        # Abandoned /remux-work folder (MUST be wiped by default)
        abandoned_work = self.remux_work / "501" / "501.roku.mkv"
        abandoned_work.parent.mkdir(parents=True, exist_ok=True)
        abandoned_work.write_bytes(b"W" * 5000)

        # Active /remux-work folder tracked in worker memory (MUST be skipped)
        active_work_dir = self.remux_work / "502"
        active_work_file = active_work_dir / "502.roku.mkv"
        active_work_dir.mkdir(parents=True, exist_ok=True)
        active_work_file.write_bytes(b"A" * 2000)
        register_active_remux_work_dir(502, active_work_dir)

        # /remux-out file (MUST be preserved by default; wiped only with include_remux_out=True)
        remux_out_file = self.remux_out / "ready.mkv"
        remux_out_file.write_bytes(b"O" * 4000)

        try:
            with patch.dict(os.environ, self._env(), clear=False):
                cfg = get_settings()

                # Default wipe: clears /staging leftovers + abandoned /remux-work, preserves protected + active + /remux-out
                report = wipe_staging_backups(db_path=self.db_path, settings=cfg)
                self.assertTrue(report["ok"])
                self.assertTrue(report["include_remux_work"])
                self.assertFalse(report["include_remux_out"])
                self.assertEqual(report["staging"]["freed_bytes"], 4000)
                self.assertEqual(report["remux_work"]["freed_bytes"], 5000)
                self.assertEqual(report["remux_out"]["freed_bytes"], 0)
                self.assertEqual(report["total_freed_bytes"], 9000)
                self.assertEqual(report["freed_bytes"], 9000)
                self.assertGreaterEqual(len(report["remux_work"]["skipped_active"]), 1)

                # Verify filesystem state
                self.assertFalse(backup_file.exists())
                self.assertFalse(stray_root.exists())
                self.assertFalse(abandoned_work.parent.exists())
                self.assertTrue(active_work_file.is_file())
                self.assertTrue(remux_out_file.is_file())
                self.assertTrue(sab_inc.is_file())
                self.assertTrue(sab_cmp.is_file())
                self.assertTrue(rdt_file.is_file())
                self.assertTrue(ssh_file.is_file())

                # Opt-in include_remux_out=True via FastAPI endpoint
                from backend.main import app

                client = TestClient(app)
                resp = client.delete("/api/video/backups/purge?include_remux_out=true")
                self.assertEqual(resp.status_code, 200)
                body = resp.json()
                self.assertTrue(body["include_remux_out"])
                self.assertEqual(body["remux_out"]["freed_bytes"], 4000)
                self.assertEqual(body["total_freed_bytes"], 4000)
                self.assertFalse(remux_out_file.exists())
                # Protected mounts still untouched
                self.assertTrue(sab_inc.is_file())
                self.assertTrue(sab_cmp.is_file())
                self.assertTrue(rdt_file.is_file())
        finally:
            unregister_active_remux_work_dir(502)


class TestPass17Section4PipelineDoctor10StepAndStagingTopology(unittest.TestCase):
    """Section 17.4: Doctor 10-step alignment, onRename=False, Jellyfin Gatekeeper, Prowlarr/Bazarr, staging_topology."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        init_db(self.db_path)

        self.mounts = {
            "staging": self.root / "staging",
            "remux_work": self.root / "remux-work",
            "remux_out": self.root / "remux-out",
            "movies": self.root / "media" / "movies",
            "tv": self.root / "media" / "tv",
            "music": self.root / "media" / "music",
            "jellyfin_music": self.root / "media" / "music",
        }
        for p in self.mounts.values():
            p.mkdir(parents=True, exist_ok=True)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _env(self, **overrides: str) -> dict[str, str]:
        env = {
            "MEDIA_MEDIC_DB_PATH": str(self.db_path),
            "PUBLIC_MEDIA_MEDIC_URL": "http://media-medic:3090",
            "PROWLARR_URL": "http://prowlarr:9696",
            "PROWLARR_API_KEY": "prowlarr-secret-111",
            "SONARR_URL": "http://sonarr:8989",
            "SONARR_API_KEY": "sonarr-secret-222",
            "RADARR_URL": "http://radarr:7878",
            "RADARR_API_KEY": "radarr-secret-333",
            "JELLYFIN_URL": "http://jellyfin:8096",
            "JELLYFIN_API_KEY": "jellyfin-secret-444",
            "BAZARR_URL": "http://bazarr:6767",
            "BAZARR_API_KEY": "bazarr-secret-555",
            "MM_WEBHOOK_SECRET": "mm-secret-666",
            "ARR_WEBHOOK_SECRET": "",
            "ALWAYS_USE_STAGING": "true",
            "C_MIN_FREE_GB": "25",
            "STAGING_ROOT": str(self.mounts["staging"]),
            "SABNZBD_INCOMPLETE_DIR": str(self.mounts["staging"] / "sabnzbd" / "incomplete"),
            "SABNZBD_COMPLETE_DIR": str(self.mounts["staging"] / "sabnzbd" / "complete"),
            "RDTCLIENT_STAGING_DIR": str(self.mounts["staging"] / "rdtclient"),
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
    def _mm_hook(service: str, *, on_rename: bool = False, secret: str = "mm-secret-666") -> dict[str, Any]:
        h: dict[str, Any] = {
            "id": 10 if service == "sonarr" else 20,
            "name": "Media Medic",
            "implementation": "Webhook",
            "implementationName": "Webhook",
            "configContract": "WebhookSettings",
            "onDownload": True,
            "onUpgrade": True,
            "onRename": on_rename,
            "fields": [
                {"name": "url", "value": f"http://media-medic:3090/api/webhooks/{service}"},
                {"name": "method", "value": 1},
                {"name": "headers", "value": [{"key": "X-Media-Medic-Secret", "value": secret}]},
            ],
            "tags": [],
        }
        if service == "sonarr":
            h["onImportComplete"] = True
        return h

    def test_doctor_passes_clean_10_step_stack_and_canonical_staging_paths(self) -> None:
        from backend.arr_client import record_webhook_source_health
        from backend.pipeline_doctor import run_pipeline_doctor

        record_webhook_source_health(self.db_path, source="sabnzbd", event_type="download_completed")
        record_webhook_source_health(self.db_path, source="rdtclient", event_type="download_completed")

        # Insert clean canonical /staging/* download paths
        now = "2026-12-29T12:00:00+00:00"
        with db_write_session(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO pipeline_traces (
                    trace_key, title, media_type, current_stage, canonical_stage,
                    source_client, download_path, started_at, updated_at
                )
                VALUES ('trace-clean-1', ?, 'tv', 'complete', 'complete', 'sabnzbd', ?, ?, ?)
                """,
                ("Show S01E01", "/staging/sabnzbd/complete/Show.S01E01.mkv", now, now),
            )
            conn.execute(
                """
                INSERT INTO pipeline_traces (
                    trace_key, title, media_type, current_stage, canonical_stage,
                    source_client, download_path, started_at, updated_at
                )
                VALUES ('trace-clean-2', ?, 'movie', 'complete', 'complete', 'rdtclient', ?, ?, ?)
                """,
                ("Movie 2024", "/staging/rdtclient/Movie.2024.mkv", now, now),
            )

        jf_ok = {
            "id": 99,
            "name": "Jellyfin",
            "implementation": "MediaBrowser",
            "onDownload": False,
            "onUpgrade": False,
            "onRename": True,
            "fields": [],
        }

        def handler(method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
            if url == "http://prowlarr:9696/api/v1/system/status":
                return _MockResponse(200, {"version": "1.28.0"})
            if url == "http://sonarr:8989/api/v3/system/status":
                return _MockResponse(200, {"version": "4.0.9"})
            if url == "http://radarr:7878/api/v3/system/status":
                return _MockResponse(200, {"version": "5.14.0"})
            if url == "http://sonarr:8989/api/v3/notification":
                return _MockResponse(200, [self._mm_hook("sonarr", on_rename=False), jf_ok])
            if url == "http://radarr:7878/api/v3/notification":
                return _MockResponse(200, [self._mm_hook("radarr", on_rename=False), jf_ok])
            if url.endswith("/api/v3/remotepathmapping"):
                return _MockResponse(
                    200,
                    [{"id": 1, "host": "rdtclient", "remotePath": "/staging/rdtclient", "localPath": "/staging/rdtclient"}],
                )
            if url == "http://jellyfin:8096/System/Info":
                return _MockResponse(200, {"ServerName": "HomeJF", "Version": "10.10.3"})
            if url == "http://bazarr:6767/api/system/status":
                return _MockResponse(200, {"data": {"bazarr_version": "1.5.1"}})
            return _MockResponse(404, {})

        with patch.dict(os.environ, self._env(), clear=False):
            report = run_pipeline_doctor(
                settings=get_settings(),
                db_path=self.db_path,
                http_client=_SyncMockHttpClient(handler),
                disk_usage_fn=lambda _p: _DiskUsage(500 * GIB, 200 * GIB, 300 * GIB),
            )

        self.assertTrue(report["ok"])
        self.assertEqual(report["status"], "pass")
        self.assertEqual(report["summary"]["fail"], 0)
        self.assertEqual(report["summary"]["warn"], 0)
        self.assertEqual(report["services"]["prowlarr"]["status"], "pass")
        self.assertEqual(report["services"]["bazarr"]["status"], "pass")
        self.assertEqual(report["jellyfin_gatekeeper"]["sonarr"]["status"], "pass")
        self.assertEqual(report["jellyfin_gatekeeper"]["radarr"]["status"], "pass")
        self.assertEqual(report["staging_topology"]["status"], "pass")

        # Zero secret leakage across all configured services including Prowlarr & Bazarr
        dumped = json.dumps(report)
        for secret in (
            "prowlarr-secret-111",
            "sonarr-secret-222",
            "radarr-secret-333",
            "jellyfin-secret-444",
            "bazarr-secret-555",
            "mm-secret-666",
        ):
            self.assertNotIn(secret, dumped)

    def test_doctor_detects_onrename_drift_gatekeeper_drift_downloads_drift_stale_mappings_and_orphans(self) -> None:
        from backend.pipeline_doctor import run_pipeline_doctor, sync_arr_webhooks

        # Insert drifted /data/Downloads and /data/downloads completion paths
        now = "2026-12-29T12:00:00+00:00"
        with db_write_session(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO pipeline_traces (
                    trace_key, title, media_type, current_stage, canonical_stage,
                    source_client, download_path, started_at, updated_at
                )
                VALUES ('trace-drift-1', ?, 'movie', 'downloaded', 'downloaded', 'sabnzbd', ?, ?, ?)
                """,
                ("Drifted Movie", "/data/Downloads/complete/Drifted.Movie.mkv", now, now),
            )
            conn.execute(
                """
                INSERT INTO download_bridge_seen (client_type, external_id, title, download_path, first_seen_at, updated_at)
                VALUES ('rdtclient', 'ext-1', 'Drifted Show', '/data/downloads/Drifted.Show.mkv', ?, ?)
                """,
                (now, now),
            )

        # Create orphaned /remux-work file (we patch ORPHANED_STAGING_WARN_BYTES to 1024 B in test)
        orphan_dir = self.mounts["remux_work"] / "orphaned_55"
        orphan_dir.mkdir(parents=True, exist_ok=True)
        (orphan_dir / "leftover.mkv").write_bytes(b"O" * 4096)

        state: dict[str, list[dict[str, Any]]] = {
            "sonarr": [
                self._mm_hook("sonarr", on_rename=True),  # Drift: onRename MUST be False
                {
                    "id": 91,
                    "name": "Jellyfin",
                    "implementation": "MediaBrowser",
                    "onDownload": True,  # Drift: Gatekeeper violation!
                    "onUpgrade": True,
                    "onRename": False,
                    "fields": [],
                },
            ],
            "radarr": [
                self._mm_hook("radarr", on_rename=True),  # Drift: onRename MUST be False
                {
                    "id": 92,
                    "name": "Jellyfin",
                    "implementation": "MediaBrowser",
                    "onDownload": False,
                    "onUpgrade": False,
                    "onRename": True,
                    "fields": [],
                },
            ],
        }

        def handler(method: str, url: str, call: dict[str, Any]) -> _MockResponse:
            if url == "http://prowlarr:9696/api/v1/system/status":
                return _MockResponse(200, {"version": "1.28.0"})
            if url == "http://bazarr:6767/api/system/status":
                return _MockResponse(401, {"error": "unauthorized"})
            if url == "http://jellyfin:8096/System/Info":
                return _MockResponse(200, {"ServerName": "HomeJF", "Version": "10.10.3"})
            svc = "sonarr" if "sonarr:8989" in url else "radarr"
            if method == "GET" and url.endswith("/api/v3/system/status"):
                return _MockResponse(200, {"version": "4.0.9"})
            if method == "GET" and url.endswith("/api/v3/notification"):
                return _MockResponse(200, json.loads(json.dumps(state[svc])))
            if method == "GET" and url.endswith("/api/v3/remotepathmapping"):
                if svc == "radarr":
                    return _MockResponse(
                        200,
                        [
                            {
                                "id": 5,
                                "host": "rdtclient",
                                "remotePath": r"D:\Jellymedia\Downloads",
                                "localPath": "/data/Downloads",
                            }
                        ],
                    )
                return _MockResponse(200, [])
            if method == "PUT" and "/api/v3/notification/" in url:
                target_id = int(url.rsplit("/", 1)[-1])
                body = json.loads(json.dumps(call["json"]))
                body["id"] = target_id
                state[svc] = [body if n.get("id") == target_id else n for n in state[svc]]
                return _MockResponse(200, body)
            if method == "POST" and url.endswith("/api/v3/notification/test"):
                return _MockResponse(200, {})
            return _MockResponse(404, {})

        with (
            patch.dict(os.environ, self._env(ALWAYS_USE_STAGING="false"), clear=False),
            patch("backend.pipeline_doctor.ORPHANED_STAGING_WARN_BYTES", 1024),
        ):
            report = run_pipeline_doctor(
                settings=get_settings(),
                db_path=self.db_path,
                http_client=_SyncMockHttpClient(handler),
                disk_usage_fn=lambda _p: _DiskUsage(500 * GIB, 490 * GIB, 10 * GIB),
            )

            checks = {c["id"]: c for c in report["checks"]}
            self.assertEqual(checks["webhook_parity_sonarr"]["status"], "fail")
            self.assertIn("onRename", checks["webhook_parity_sonarr"]["details"]["forbidden_triggers_enabled"])
            self.assertEqual(checks["webhook_parity_radarr"]["status"], "fail")
            self.assertEqual(checks["jellyfin_gatekeeper_sonarr"]["status"], "fail")
            self.assertEqual(checks["jellyfin_gatekeeper_radarr"]["status"], "pass")
            self.assertEqual(checks["bazarr"]["status"], "fail")
            self.assertEqual(checks["staging_topology_always_use"]["status"], "fail")
            self.assertEqual(checks["staging_topology_mounts_space"]["status"], "warn")
            self.assertEqual(checks["staging_topology_orphaned_space"]["status"], "warn")
            self.assertEqual(
                checks["staging_topology_orphaned_space"]["details"]["action"],
                "wipe_staging_and_remux_work",
            )
            self.assertEqual(checks["staging_topology_downloader_paths"]["status"], "warn")
            self.assertEqual(checks["staging_topology_downloader_paths"]["details"]["drifted_count"], 2)
            self.assertEqual(checks["staging_topology_arr_remote_path_mappings"]["status"], "warn")
            self.assertEqual(
                checks["staging_topology_arr_remote_path_mappings"]["details"]["stale_count"], 1
            )

            # Default sync fixes onRename -> False on Media Medic webhooks, leaves Jellyfin untouched
            sync_default = sync_arr_webhooks(
                dry_run=False,
                fix_jellyfin_gatekeeper=False,
                settings=get_settings(),
                http_client=_SyncMockHttpClient(handler),
            )
            self.assertTrue(sync_default["ok"])
            self.assertFalse(state["sonarr"][0]["onRename"])
            self.assertFalse(state["radarr"][0]["onRename"])
            self.assertTrue(state["sonarr"][1]["onDownload"])  # Still untouched by default!

            # Opt-in fix_jellyfin_gatekeeper=True repairs Sonarr Jellyfin Connect
            sync_gk = sync_arr_webhooks(
                dry_run=False,
                fix_jellyfin_gatekeeper=True,
                settings=get_settings(),
                http_client=_SyncMockHttpClient(handler),
            )
            self.assertTrue(sync_gk["ok"])
            self.assertEqual(len(sync_gk["services"]["sonarr"]["gatekeeper_fixes"]), 1)
            self.assertFalse(state["sonarr"][1]["onDownload"])
            self.assertFalse(state["sonarr"][1]["onUpgrade"])
            self.assertTrue(state["sonarr"][1]["onRename"])


if __name__ == "__main__":
    unittest.main()
