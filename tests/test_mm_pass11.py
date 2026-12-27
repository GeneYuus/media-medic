from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

try:
    import httpx
except ImportError:  # pragma: no cover
    httpx = None  # type: ignore[assignment]

try:
    from fastapi.testclient import TestClient
    from backend.main import app as fastapi_app
except ImportError:  # pragma: no cover
    TestClient = None  # type: ignore[assignment]
    fastapi_app = None  # type: ignore[assignment]

from backend import arr_client, video_worker
from backend.config import get_settings, redact_settings_for_api
from backend.db import db_session, init_db
from backend.download_bridge import (
    DownloadBridgeService,
    generate_portable_hook_script,
    resolve_target_arrs,
)
from backend.pipeline_tracer import (
    get_pipeline_trace_detail,
    list_pipeline_traces,
    normalize_release_signature,
    register_pipeline_trace_listener,
    unregister_pipeline_trace_listener,
)


class _SimpleResponse:
    def __init__(
        self,
        status_code: int,
        *,
        json_data: Any = None,
        text: str = "",
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self._json = json_data
        self.text = text if text else (json.dumps(json_data) if json_data is not None else "")
        self.headers = dict(headers or {})
        self.cookies: dict[str, str] = {}
        set_cookie = self.headers.get("Set-Cookie") or self.headers.get("set-cookie")
        if set_cookie and "=" in set_cookie:
            first = set_cookie.split(";", 1)[0].strip()
            k, v = first.split("=", 1)
            self.cookies[k.strip()] = v.strip()

    def json(self) -> Any:
        if self._json is not None:
            return self._json
        return json.loads(self.text) if self.text else {}


class _MockSabClient:
    def __init__(self, expected_key: str = "sab-secret-key-42") -> None:
        self.expected_key = expected_key
        self.queue_slots: list[dict[str, Any]] = []
        self.history_slots: list[dict[str, Any]] = []
        self.calls: list[dict[str, Any]] = []
        self.raise_error: Exception | None = None

    async def request(self, method: str, url: str, **kwargs: Any) -> _SimpleResponse:
        self.calls.append({"method": method, "url": url, "kwargs": kwargs})
        if self.raise_error is not None:
            raise self.raise_error
        parsed = urlparse(url)
        qs = parse_qs(parsed.query)
        apikey = (qs.get("apikey") or [""])[0]
        mode = (qs.get("mode") or [""])[0]
        if apikey != self.expected_key:
            return _SimpleResponse(200, json_data={"status": False, "error": "API Key Incorrect"})
        if mode == "queue":
            return _SimpleResponse(
                200,
                json_data={"queue": {"paused": False, "speed": "45.2 M", "slots": list(self.queue_slots)}},
            )
        if mode == "history":
            return _SimpleResponse(
                200,
                json_data={"history": {"slots": list(self.history_slots)}},
            )
        return _SimpleResponse(404, json_data={"status": False, "error": "Unknown mode"})


class _MockQbitClient:
    def __init__(
        self,
        *,
        require_auth: bool = True,
        expected_user: str = "admin",
        expected_pass: str = "qbit-pass-99",
    ) -> None:
        self.require_auth = require_auth
        self.expected_user = expected_user
        self.expected_pass = expected_pass
        self.valid_sid = "sid_initial_001"
        self.login_count = 0
        self.torrents: list[dict[str, Any]] = []
        self.calls: list[dict[str, Any]] = []

    def rotate_session(self, new_sid: str = "sid_rotated_002") -> None:
        self.valid_sid = new_sid

    async def request(self, method: str, url: str, **kwargs: Any) -> _SimpleResponse:
        headers = {str(k).lower(): str(v) for k, v in (kwargs.get("headers") or {}).items()}
        self.calls.append({"method": method, "url": url, "headers": headers, "data": kwargs.get("data")})
        parsed = urlparse(url)

        if parsed.path == "/api/v2/auth/login" and method.upper() == "POST":
            data = kwargs.get("data") or {}
            if self.require_auth and (
                data.get("username") != self.expected_user or data.get("password") != self.expected_pass
            ):
                return _SimpleResponse(200, text="Fails.")
            self.login_count += 1
            return _SimpleResponse(
                200,
                text="Ok.",
                headers={"Set-Cookie": f"SID={self.valid_sid}; HttpOnly; Path=/"},
            )

        if parsed.path == "/api/v2/torrents/info" and method.upper() == "GET":
            if self.require_auth:
                cookie = headers.get("cookie", "")
                if f"SID={self.valid_sid}" not in cookie:
                    return _SimpleResponse(403, text="Forbidden")
            return _SimpleResponse(200, json_data=list(self.torrents))

        return _SimpleResponse(404, text="Not Found")


class _MockArrClient:
    def __init__(self) -> None:
        self.commands: list[dict[str, Any]] = []

    async def request(self, method: str, url: str, **kwargs: Any) -> _SimpleResponse:
        self.commands.append(
            {
                "method": method,
                "url": url,
                "headers": dict(kwargs.get("headers") or {}),
                "json": kwargs.get("json"),
            }
        )
        return _SimpleResponse(201, json_data={"id": len(self.commands), "status": "queued"})

    # Sync interface compatibility for trigger_radarr_rescan / trigger_sonarr_rescan
    def post(self, url: str, headers: dict[str, str] | None = None, json: Any = None) -> _SimpleResponse:
        self.commands.append(
            {
                "method": "POST",
                "url": url,
                "headers": dict(headers or {}),
                "json": json,
            }
        )
        return _SimpleResponse(201, json_data={"id": len(self.commands), "status": "queued"})


class _MockJellyfinSyncClient:
    def __init__(self, status_code: int = 204) -> None:
        self.status_code = status_code
        self.calls: list[dict[str, Any]] = []

    def get(self, url: str, headers: dict[str, str] | None = None) -> _SimpleResponse:
        self.calls.append({"method": "GET", "url": url, "headers": dict(headers or {})})
        return _SimpleResponse(
            200,
            json_data=[
                {"Name": "Movies", "CollectionType": "movies", "ItemId": "jf-movies-lib-01"},
                {"Name": "TV", "CollectionType": "tvshows", "ItemId": "jf-tv-lib-01"},
            ],
        )

    def post(
        self,
        url: str,
        headers: dict[str, str] | None = None,
        params: dict[str, str] | None = None,
    ) -> _SimpleResponse:
        self.calls.append(
            {"method": "POST", "url": url, "headers": dict(headers or {}), "params": dict(params or {})}
        )
        return _SimpleResponse(self.status_code, text="")

    def close(self) -> None:
        pass


def _probe_direct_play_ready(duration: float = 120.0) -> dict[str, Any]:
    return {
        "format": {
            "format_name": "matroska,webm",
            "duration": str(duration),
            "bit_rate": "8000000",
        },
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "hevc",
                "profile": "Main 10",
                "pix_fmt": "yuv420p10le",
                "width": 3840,
                "height": 2160,
                "level": 150,
                "disposition": {"default": 1},
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "eac3",
                "channels": 6,
                "channel_layout": "5.1(side)",
                "bit_rate": "640000",
                "tags": {"language": "eng", "title": "English 5.1"},
                "disposition": {"default": 1},
            },
            {
                "index": 2,
                "codec_type": "audio",
                "codec_name": "aac",
                "channels": 2,
                "channel_layout": "stereo",
                "bit_rate": "256000",
                "tags": {"language": "eng", "title": "English Stereo"},
                "disposition": {"default": 0},
            },
        ],
    }


def _probe_remux_audio_only(duration: float = 120.0) -> dict[str, Any]:
    return {
        "format": {
            "format_name": "matroska,webm",
            "duration": str(duration),
            "bit_rate": "24000000",
        },
        "streams": [
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "hevc",
                "profile": "Main 10",
                "pix_fmt": "yuv420p10le",
                "width": 3840,
                "height": 2160,
                "level": 150,
                "disposition": {"default": 1},
            },
            {
                "index": 1,
                "codec_type": "audio",
                "codec_name": "truehd",
                "channels": 8,
                "channel_layout": "7.1",
                "bit_rate": "4500000",
                "tags": {"language": "eng", "title": "English TrueHD 7.1"},
                "disposition": {"default": 1},
            },
        ],
    }


def _make_nonzero_media_bytes(size: int = 256 * 1024) -> bytes:
    pattern = bytes((i % 251) + 1 for i in range(4096))
    return (pattern * ((size // len(pattern)) + 1))[:size]


class TestMMPass11DownloadBridgeAndTracer(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        self.movies_dir = self.root / "movies"
        self.tv_dir = self.root / "tv"
        self.staging_dir = self.root / "staging"
        self.movies_dir.mkdir(parents=True, exist_ok=True)
        self.tv_dir.mkdir(parents=True, exist_ok=True)
        self.staging_dir.mkdir(parents=True, exist_ok=True)
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _base_env(self, **extra: str) -> dict[str, str]:
        env = {
            "MEDIA_MEDIC_DB_PATH": self.db_path.as_posix(),
            "MOVIES_ROOT": self.movies_dir.as_posix(),
            "TV_ROOT": self.tv_dir.as_posix(),
            "STAGING_ROOT": self.staging_dir.as_posix(),
            "ARR_PATH_MAPS": f"/data/Movies={self.movies_dir.as_posix()},/data/TV={self.tv_dir.as_posix()}",
            "SONARR_URL": "http://sonarr.test:8989",
            "SONARR_API_KEY": "sonarr-test-key-1111",
            "RADARR_URL": "http://radarr.test:7878",
            "RADARR_API_KEY": "radarr-test-key-2222",
            "JELLYFIN_URL": "http://jellyfin.test:8096",
            "JELLYFIN_API_KEY": "jellyfin-test-key-3333",
            "SABNZBD_URL": "http://sabnzbd.test:8080",
            "SABNZBD_API_KEY": "sab-secret-key-42",
            "QBIT_URL": "",
            "QBIT_USERNAME": "",
            "QBIT_PASSWORD": "",
            "PUBLIC_MEDIA_MEDIC_URL": "http://media-medic.local:3090",
            "ARR_WEBHOOK_SECRET": "",
            "DOWNLOAD_BRIDGE_SETTLE_DELAY_SECONDS": "0",
            "DOWNLOAD_BRIDGE_COALESCE_WINDOW_SECONDS": "5",
        }
        env.update(extra)
        return env

    # ------------------------------------------------------------------
    # 1. Migration idempotency & helper unit checks
    # ------------------------------------------------------------------
    def test_migration_012_idempotent_and_tables_exist(self) -> None:
        init_db(self.db_path)
        init_db(self.db_path)
        with db_session(self.db_path) as conn:
            tables = {
                row["name"]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            migrations = {
                int(row["version"])
                for row in conn.execute("SELECT version FROM schema_migrations").fetchall()
            }
        self.assertIn("download_bridge_seen", tables)
        self.assertIn("pipeline_traces", tables)
        self.assertIn(12, migrations)

        self.assertEqual(resolve_target_arrs("tv"), ("sonarr",))
        self.assertEqual(resolve_target_arrs("sonarr"), ("sonarr",))
        self.assertEqual(resolve_target_arrs("movies"), ("radarr",))
        self.assertEqual(resolve_target_arrs("radarr"), ("radarr",))
        self.assertEqual(resolve_target_arrs("unknown"), ("sonarr", "radarr"))
        self.assertEqual(resolve_target_arrs(""), ("sonarr", "radarr"))

        sig = normalize_release_signature("Severance.S02E03.2160p.ATVP.WEB-DL.DDP5.1.H.265-NTb")
        self.assertEqual(sig["episode_token"], "s02e03")
        self.assertIn("severance", sig["core_tokens"])

    # ------------------------------------------------------------------
    # 2. SABnzbd queue -> history completion triggers right *Arr once
    # ------------------------------------------------------------------
    def test_sabnzbd_queue_to_history_triggers_arr_refresh_once(self) -> None:
        sab = _MockSabClient(expected_key="sab-secret-key-42")
        arr = _MockArrClient()
        bridge = DownloadBridgeService()

        # Poll 1: item actively downloading in SABnzbd queue (category=tv -> Sonarr)
        sab.queue_slots = [
            {
                "nzo_id": "SABnzbd_nzo_tv001",
                "filename": "Severance.S02E01.2160p.WEB-DL.DDP5.1.H265-GRP",
                "cat": "tv",
                "status": "Downloading",
                "percentage": "48",
                "mb": "4200",
                "timeleft": "0:01:12",
            }
        ]
        with patch.dict(os.environ, self._base_env(), clear=False):
            snap1 = asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    sab_client=sab,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )

        self.assertEqual(snap1["active_count"], 1)
        self.assertEqual(snap1["next_poll_seconds"], 5.0)
        self.assertEqual(len(arr.commands), 0)

        traces_after_q = list_pipeline_traces(db_path=self.db_path)
        self.assertEqual(traces_after_q["total"], 1)
        self.assertEqual(traces_after_q["items"][0]["current_stage"], "downloading")
        self.assertEqual(traces_after_q["items"][0]["progress_pct"], 48.0)

        # Poll 2: item completes and appears in history
        sab.queue_slots = []
        sab.history_slots = [
            {
                "nzo_id": "SABnzbd_nzo_tv001",
                "name": "Severance.S02E01.2160p.WEB-DL.DDP5.1.H265-GRP",
                "category": "tv",
                "status": "Completed",
                "bytes": 4_400_000_000,
            }
        ]
        with patch.dict(os.environ, self._base_env(), clear=False):
            snap2 = asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    sab_client=sab,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )

        self.assertEqual(snap2["active_count"], 0)
        self.assertEqual(snap2["next_poll_seconds"], 30.0)
        self.assertEqual(len(arr.commands), 1)
        self.assertEqual(arr.commands[0]["url"], "http://sonarr.test:8989/api/v3/command")
        self.assertEqual(arr.commands[0]["json"], {"name": "RefreshMonitoredDownloads"})

        # Poll 3: same completed history item must be strictly deduplicated (0 new commands)
        with patch.dict(os.environ, self._base_env(), clear=False):
            snap3 = asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    sab_client=sab,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )

        self.assertEqual(snap3["newly_completed_count"], 0)
        self.assertEqual(len(arr.commands), 1)

        traces = list_pipeline_traces(db_path=self.db_path)
        self.assertEqual(traces["total"], 1)
        self.assertEqual(traces["items"][0]["current_stage"], "arr_refresh_triggered")
        stage_names = [s["stage"] for s in traces["items"][0]["stages"]]
        self.assertEqual(stage_names, ["downloading", "downloaded", "arr_refresh_triggered"])

    def test_first_poll_coalesces_multi_episode_pack_refresh(self) -> None:
        sab = _MockSabClient(expected_key="sab-secret-key-42")
        arr = _MockArrClient()
        bridge = DownloadBridgeService()
        sab.history_slots = [
            {
                "nzo_id": "nzo_pack_1",
                "name": "Andor.S02E01.1080p.WEB-DL",
                "category": "sonarr",
                "status": "Completed",
            },
            {
                "nzo_id": "nzo_pack_2",
                "name": "Andor.S02E02.1080p.WEB-DL",
                "category": "sonarr",
                "status": "Completed",
            },
        ]
        with patch.dict(os.environ, self._base_env(), clear=False):
            snap = asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    sab_client=sab,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )
        self.assertEqual(snap["newly_completed_count"], 2)
        # Single coalesced command to Sonarr for both episodes
        self.assertEqual(len(arr.commands), 1)
        self.assertEqual(arr.commands[0]["url"], "http://sonarr.test:8989/api/v3/command")

        # Subsequent poll fires zero commands
        with patch.dict(os.environ, self._base_env(), clear=False):
            asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    sab_client=sab,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )
        self.assertEqual(len(arr.commands), 1)

    # ------------------------------------------------------------------
    # 3. RDT-Client / qBittorrent cookie auth + 403 re-login + completion
    # ------------------------------------------------------------------
    def test_qbit_cookie_auth_403_relogin_and_single_arr_dispatch(self) -> None:
        qbit = _MockQbitClient(
            require_auth=True,
            expected_user="rdtadmin",
            expected_pass="rdtsecret99",
        )
        arr = _MockArrClient()
        bridge = DownloadBridgeService()

        env = self._base_env(
            SABNZBD_URL="",
            SABNZBD_API_KEY="",
            QBIT_URL="http://rdtclient.test:6500",
            QBIT_USERNAME="rdtadmin",
            QBIT_PASSWORD="rdtsecret99",
            QBIT_FLAVOR="rdtclient",
        )

        # Poll 1: active torrent (login #1 succeeds)
        qbit.torrents = [
            {
                "hash": "AABBCCDD11223344",
                "name": "Arrival.2016.2160p.UHD.BluRay.Remux",
                "category": "movies",
                "state": "downloading",
                "progress": 0.62,
                "size": 18_000_000_000,
                "eta": 95,
            }
        ]
        with patch.dict(os.environ, env, clear=False):
            snap1 = asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    qbit_client=qbit,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )
        self.assertEqual(qbit.login_count, 1)
        self.assertEqual(snap1["active_count"], 1)
        self.assertEqual(snap1["next_poll_seconds"], 5.0)
        self.assertEqual(len(arr.commands), 0)

        # Rotate SID to force a 403 on next /api/v2/torrents/info, and complete torrent
        qbit.rotate_session("sid_fresh_after_403")
        qbit.torrents = [
            {
                "hash": "AABBCCDD11223344",
                "name": "Arrival.2016.2160p.UHD.BluRay.Remux",
                "category": "movies",
                "state": "stalledUP",
                "progress": 1.0,
                "size": 18_000_000_000,
                "eta": 0,
            }
        ]
        with patch.dict(os.environ, env, clear=False):
            snap2 = asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    qbit_client=qbit,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )

        # Re-logged in cleanly after 403 and triggered Radarr exactly once
        self.assertEqual(qbit.login_count, 2)
        self.assertEqual(snap2["connectors"]["qbit"]["status"], "connected")
        self.assertEqual(len(arr.commands), 1)
        self.assertEqual(arr.commands[0]["url"], "http://radarr.test:7878/api/v3/command")
        self.assertEqual(arr.commands[0]["json"], {"name": "RefreshMonitoredDownloads"})

        # Poll 3: still completed -> zero duplicate commands
        with patch.dict(os.environ, env, clear=False):
            asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    qbit_client=qbit,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )
        self.assertEqual(len(arr.commands), 1)

    def test_rdtclient_without_auth_works_cleanly(self) -> None:
        qbit = _MockQbitClient(require_auth=False)
        arr = _MockArrClient()
        bridge = DownloadBridgeService()
        qbit.torrents = [
            {
                "hash": "DEADBEEF01",
                "name": "Blade.Runner.2049.2017.2160p.WEB-DL",
                "category": "radarr",
                "state": "pausedUP",
                "progress": 1.0,
            }
        ]
        env = self._base_env(
            SABNZBD_URL="",
            SABNZBD_API_KEY="",
            QBIT_URL="http://rdtclient.test:6500",
            QBIT_USERNAME="",
            QBIT_PASSWORD="",
            QBIT_FLAVOR="rdtclient",
        )
        with patch.dict(os.environ, env, clear=False):
            snap = asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    qbit_client=qbit,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )
        self.assertEqual(qbit.login_count, 0)
        self.assertEqual(snap["connectors"]["qbit"]["status"], "connected")
        self.assertEqual(len(arr.commands), 1)

    # ------------------------------------------------------------------
    # 4. End-to-end correlated trace (Path A — DIRECT_PLAY_READY)
    # ------------------------------------------------------------------
    def test_end_to_end_correlated_trace_direct_play_ready(self) -> None:
        sab = _MockSabClient(expected_key="sab-secret-key-42")
        arr = _MockArrClient()
        bridge = DownloadBridgeService()

        # Step 1: Active download in SABnzbd
        sab.queue_slots = [
            {
                "nzo_id": "nzo_dune2",
                "filename": "Dune.Part.Two.2024.2160p.WEB-DL.DDP5.1.Atmos.H.265-GRP",
                "cat": "movies",
                "status": "Downloading",
                "percentage": "55",
            }
        ]
        env = self._base_env(ARR_AUTO_REMUX_ON_IMPORT="true")
        with patch.dict(os.environ, env, clear=False):
            asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    sab_client=sab,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )

        # Step 2: Download completes -> RefreshMonitoredDownloads sent to Radarr
        sab.queue_slots = []
        sab.history_slots = [
            {
                "nzo_id": "nzo_dune2",
                "name": "Dune.Part.Two.2024.2160p.WEB-DL.DDP5.1.Atmos.H.265-GRP",
                "category": "movies",
                "status": "Completed",
            }
        ]
        with patch.dict(os.environ, env, clear=False):
            asyncio.run(
                bridge.poll_once(
                    db_path=self.db_path,
                    settings=get_settings(),
                    sab_client=sab,
                    arr_client=arr,
                    settle_delay_seconds=0.0,
                )
            )

        # Step 3: Radarr imports file (no downloadId passed, proving title correlation!)
        movie_file = self.movies_dir / "Dune Part Two (2024)" / "Dune Part Two (2024).mkv"
        movie_file.parent.mkdir(parents=True, exist_ok=True)
        movie_file.write_bytes(_make_nonzero_media_bytes())

        radarr_payload = {
            "eventType": "Download",
            "movie": {
                "id": 42,
                "title": "Dune: Part Two",
                "year": 2024,
                "tmdbId": 693134,
                "originalLanguage": {"name": "English"},
            },
            "movieFile": {
                "path": "/data/Movies/Dune Part Two (2024)/Dune Part Two (2024).mkv",
            },
        }
        with (
            patch.dict(os.environ, env, clear=False),
            patch.object(
                arr_client,
                "trigger_jellyfin_video_refresh",
                return_value={"ok": True, "status_code": 204, "service": "jellyfin"},
            ) as mock_jf,
        ):
            webhook_res = arr_client.handle_radarr_webhook(
                radarr_payload,
                db_path=self.db_path,
                settings=get_settings(),
                probe_fn=lambda _p: _probe_direct_play_ready(),
            )

        self.assertTrue(webhook_res["ok"])
        self.assertIsNone(webhook_res["auto_remux_job_id"])
        mock_jf.assert_called_once_with(scope="movies", db_path=self.db_path)

        # Verify SINGLE correlated trace spanning download -> ready
        listed = list_pipeline_traces(db_path=self.db_path)
        self.assertEqual(listed["total"], 1)
        trace = listed["items"][0]
        self.assertEqual(trace["id"], webhook_res["trace_id"])
        self.assertEqual(trace["source_client"], "sabnzbd")
        self.assertEqual(trace["external_download_id"], "nzo_dune2")
        self.assertEqual(trace["arr_source"], "radarr")
        self.assertIsNone(trace["remux_job_id"])
        self.assertEqual(trace["roku_status"], "DIRECT_PLAY_READY")
        self.assertEqual(trace["current_stage"], "ready")
        self.assertEqual(trace["status"], "ready")
        self.assertTrue(trace["jellyfin_refreshed"])
        self.assertEqual(trace["jellyfin_status_code"], 204)
        self.assertEqual(trace["progress_pct"], 100.0)

        stage_names = [s["stage"] for s in trace["stages"]]
        self.assertEqual(
            stage_names,
            [
                "downloading",
                "downloaded",
                "arr_refresh_triggered",
                "imported",
                "probing",
                "jellyfin_refreshing",
                "ready",
            ],
        )

        detail = get_pipeline_trace_detail(trace["id"], db_path=self.db_path)
        self.assertIsNotNone(detail)
        assert detail is not None
        self.assertIsNotNone(detail["download_client"])
        self.assertIsNotNone(detail["arr_event"])
        self.assertIsNotNone(detail["video_file"])
        self.assertIsNone(detail["remux_job"])

    # ------------------------------------------------------------------
    # 5. End-to-end correlated trace (Path B — REMUX_AUDIO_ONLY + Gatekeeper)
    # ------------------------------------------------------------------
    def test_end_to_end_correlated_trace_remux_holds_jellyfin_until_post_swap(self) -> None:
        qbit = _MockQbitClient(require_auth=False)
        arr = _MockArrClient()
        jf_client = _MockJellyfinSyncClient(status_code=204)
        bridge = DownloadBridgeService()

        observed_events: list[dict[str, Any]] = []
        listener = lambda ev: observed_events.append(dict(ev))
        register_pipeline_trace_listener(listener)

        try:
            env = self._base_env(
                SABNZBD_URL="",
                SABNZBD_API_KEY="",
                QBIT_URL="http://rdtclient.test:6500",
                QBIT_FLAVOR="rdtclient",
                ARR_AUTO_REMUX_ON_IMPORT="true",
            )

            # Step 1: Downloading -> Completed in RDT-Client
            qbit.torrents = [
                {
                    "hash": "998877665544",
                    "name": "Oppenheimer.2023.2160p.UHD.BluRay.TrueHD.7.1.HEVC-GRP",
                    "category": "movies",
                    "state": "downloading",
                    "progress": 0.4,
                }
            ]
            with patch.dict(os.environ, env, clear=False):
                asyncio.run(
                    bridge.poll_once(
                        db_path=self.db_path,
                        settings=get_settings(),
                        qbit_client=qbit,
                        arr_client=arr,
                        settle_delay_seconds=0.0,
                    )
                )

            qbit.torrents[0]["state"] = "uploading"
            qbit.torrents[0]["progress"] = 1.0
            with patch.dict(os.environ, env, clear=False):
                asyncio.run(
                    bridge.poll_once(
                        db_path=self.db_path,
                        settings=get_settings(),
                        qbit_client=qbit,
                        arr_client=arr,
                        settle_delay_seconds=0.0,
                    )
                )

            # Step 2: Radarr imports TrueHD 7.1 file -> REMUX_AUDIO_ONLY auto-enqueued, Jellyfin HELD
            movie_file = self.movies_dir / "Oppenheimer (2023)" / "Oppenheimer (2023).mkv"
            movie_file.parent.mkdir(parents=True, exist_ok=True)
            movie_file.write_bytes(_make_nonzero_media_bytes(256 * 1024))

            radarr_payload = {
                "eventType": "Download",
                "movie": {
                    "id": 99,
                    "title": "Oppenheimer",
                    "year": 2023,
                    "tmdbId": 872585,
                    "originalLanguage": {"name": "English"},
                },
                "movieFile": {
                    "path": "/data/Movies/Oppenheimer (2023)/Oppenheimer (2023).mkv",
                },
            }
            with (
                patch.dict(os.environ, env, clear=False),
                patch.object(arr_client, "trigger_jellyfin_video_refresh") as mock_intake_jf,
            ):
                webhook_res = arr_client.handle_radarr_webhook(
                    radarr_payload,
                    db_path=self.db_path,
                    settings=get_settings(),
                    probe_fn=lambda _p: _probe_remux_audio_only(120.0),
                )

            self.assertTrue(webhook_res["ok"])
            self.assertIsNotNone(webhook_res["auto_remux_job_id"])
            # Gatekeeper invariant: intake MUST NOT refresh Jellyfin when remux is queued
            mock_intake_jf.assert_not_called()

            job_id = int(webhook_res["auto_remux_job_id"])
            trace_mid = get_pipeline_trace_detail(webhook_res["trace_id"], db_path=self.db_path)
            self.assertIsNotNone(trace_mid)
            assert trace_mid is not None
            self.assertEqual(trace_mid["current_stage"], "remux_queued")
            self.assertEqual(trace_mid["status"], "active")
            self.assertFalse(trace_mid["jellyfin_refreshed"])
            self.assertEqual(trace_mid["remux_job_id"], job_id)

            # Step 3: Execute VideoJobWorker.process_job with mocked FFmpeg producing clean Roku MKV
            worker = video_worker.VideoJobWorker()

            async def _fake_ffmpeg(
                *,
                job_id: int,
                cmd: Any,
                duration_sec: float | None,
                db_path: Path,
            ) -> tuple[int, str]:
                out_path = Path(cmd[-1])
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_bytes(_make_nonzero_media_bytes(220 * 1024))
                # Emit a live remux progress update
                from backend.pipeline_tracer import record_remux_stage

                record_remux_stage(
                    remux_job_id=job_id,
                    stage="remuxing",
                    progress_pct=55.0,
                    jellyfin_refreshed=False,
                    detail="FFmpeg 55.0% (14.2x)",
                    db_path=db_path,
                )
                return 0, ""

            def _post_remux_probe(path: Path) -> dict[str, Any]:
                # Output files (work/tmp/swapped) are Roku-clean 2-stream AC3 5.1 + AAC 2.0
                return _probe_direct_play_ready(120.0)

            with (
                patch.dict(os.environ, env, clear=False),
                patch.object(worker, "_run_ffmpeg_subprocess", side_effect=_fake_ffmpeg),
            ):
                job_done = asyncio.run(
                    worker.process_job(
                        job_id,
                        db_path=self.db_path,
                        settings=get_settings(),
                        probe_fn=_post_remux_probe,
                        jellyfin_client=jf_client,
                        arr_http_client=arr,
                    )
                )

            self.assertEqual(job_done["status"], "completed")
            self.assertTrue(job_done["jellyfin_notified"])

            # Verify intermediate stages strictly held jellyfin_refreshed=False
            intermediate_events = [
                ev
                for ev in observed_events
                if ev.get("current_stage") in {"imported", "probing", "remux_queued", "remuxing", "swapping"}
            ]
            self.assertTrue(len(intermediate_events) >= 4)
            for ev in intermediate_events:
                self.assertFalse(
                    ev["jellyfin_refreshed"],
                    f"Gatekeeper violated: jellyfin_refreshed flipped True early at stage {ev['current_stage']}",
                )

            # Verify SINGLE unified trace now finished at `ready` with `jellyfin_refreshed=True`
            listed = list_pipeline_traces(db_path=self.db_path)
            self.assertEqual(listed["total"], 1)
            final_trace = get_pipeline_trace_detail(webhook_res["trace_id"], db_path=self.db_path)
            assert final_trace is not None
            self.assertEqual(final_trace["current_stage"], "ready")
            self.assertEqual(final_trace["status"], "ready")
            self.assertTrue(final_trace["jellyfin_refreshed"])
            self.assertEqual(final_trace["jellyfin_status_code"], 204)
            self.assertEqual(final_trace["progress_pct"], 100.0)
            self.assertEqual(final_trace["remux_job_id"], job_id)
            self.assertIsNotNone(final_trace["remux_job"])

            stage_names = [s["stage"] for s in final_trace["stages"]]
            self.assertEqual(
                stage_names,
                [
                    "downloading",
                    "downloaded",
                    "arr_refresh_triggered",
                    "imported",
                    "probing",
                    "remux_queued",
                    "remuxing",
                    "swapping",
                    "jellyfin_refreshing",
                    "ready",
                ],
            )
        finally:
            unregister_pipeline_trace_listener(listener)

    # ------------------------------------------------------------------
    # 6. POST /api/pipeline/download-complete secret check + dispatch
    # ------------------------------------------------------------------
    def test_download_complete_webhook_secret_validation_and_dispatch(self) -> None:
        arr = _MockArrClient()
        bridge = DownloadBridgeService()
        env = self._base_env(ARR_WEBHOOK_SECRET="top-secret-hook-9876")

        with patch.dict(os.environ, env, clear=False):
            cfg = get_settings()
            # Missing / wrong secret must raise PermissionError
            with self.assertRaises(PermissionError):
                arr_client.verify_webhook_secret({}, settings=cfg)
            with self.assertRaises(PermissionError):
                arr_client.verify_webhook_secret({"X-MM-Webhook-Secret": "wrong"}, settings=cfg)
            # Valid secret passes
            self.assertTrue(
                arr_client.verify_webhook_secret({"X-MM-Webhook-Secret": "top-secret-hook-9876"}, settings=cfg)
            )

            res1 = asyncio.run(
                bridge.handle_download_complete_webhook(
                    client_type="sabnzbd",
                    external_id="nzo_hook_55",
                    title="The.Bear.S03E01.2160p.WEB-DL",
                    category="tv",
                    db_path=self.db_path,
                    settings=cfg,
                    arr_client=arr,
                )
            )
            # Duplicate webhook call for same external_id is deduplicated
            res2 = asyncio.run(
                bridge.handle_download_complete_webhook(
                    client_type="sabnzbd",
                    external_id="nzo_hook_55",
                    title="The.Bear.S03E01.2160p.WEB-DL",
                    category="tv",
                    db_path=self.db_path,
                    settings=cfg,
                    arr_client=arr,
                )
            )

        self.assertTrue(res1["ok"])
        self.assertFalse(res1["already_dispatched"])
        self.assertTrue(res2["already_dispatched"])
        self.assertEqual(len(arr.commands), 1)
        self.assertEqual(arr.commands[0]["url"], "http://sonarr.test:8989/api/v3/command")

    # ------------------------------------------------------------------
    # 7. Portable hook script generator — valid syntax & zero embedded secrets
    # ------------------------------------------------------------------
    def test_portable_hook_scripts_are_valid_and_contain_zero_secrets(self) -> None:
        secret_canaries = {
            "SONARR_API_KEY": "CANARY-SONARR-KEY-AAAA",
            "RADARR_API_KEY": "CANARY-RADARR-KEY-BBBB",
            "SABNZBD_API_KEY": "CANARY-SAB-KEY-CCCC",
            "QBIT_PASSWORD": "CANARY-QBIT-PASS-DDDD",
            "ARR_WEBHOOK_SECRET": "CANARY-HOOK-SECRET-EEEE",
            "JELLYFIN_API_KEY": "CANARY-JF-KEY-FFFF",
            "PUBLIC_MEDIA_MEDIC_URL": "http://media-medic.local:3090",
        }
        with patch.dict(os.environ, self._base_env(**secret_canaries), clear=False):
            cfg = get_settings()
            sab_bundle = generate_portable_hook_script("sabnzbd", settings=cfg)
            rdt_bundle = generate_portable_hook_script("rdtclient", settings=cfg)

            with self.assertRaises(ValueError):
                generate_portable_hook_script("invalid_client", settings=cfg)

        # Verify SABnzbd script compiles as valid Python 3
        compile(sab_bundle["script"], sab_bundle["filename"], "exec")
        self.assertEqual(sab_bundle["target_url"], "http://media-medic.local:3090/api/pipeline/download-complete")
        self.assertEqual(sab_bundle["secret_env_var"], "MM_WEBHOOK_SECRET")
        self.assertFalse(sab_bundle["contains_secrets"])
        self.assertIn("MM_WEBHOOK_SECRET", sab_bundle["script"])
        self.assertIn("/api/pipeline/download-complete", sab_bundle["script"])

        # Verify RDT-Client script is valid POSIX sh header & env secret lookup
        self.assertTrue(rdt_bundle["script"].startswith("#!/bin/sh\n"))
        self.assertEqual(rdt_bundle["target_url"], "http://media-medic.local:3090/api/pipeline/download-complete")
        self.assertFalse(rdt_bundle["contains_secrets"])
        self.assertIn("${MM_WEBHOOK_SECRET:-}", rdt_bundle["script"])
        self.assertIn("/api/pipeline/download-complete", rdt_bundle["script"])

        # Zero secret leakage in either generated script or bundle JSON
        combined = json.dumps(sab_bundle) + json.dumps(rdt_bundle)
        for key, canary in secret_canaries.items():
            if key == "PUBLIC_MEDIA_MEDIC_URL":
                continue
            self.assertNotIn(canary, combined, f"Secret {key} leaked into portable hook script!")

    # ------------------------------------------------------------------
    # 8. Unconfigured & unreachable connectors degrade cleanly + API redaction
    # ------------------------------------------------------------------
    def test_unconfigured_and_unreachable_connectors_never_crash_and_redact_secrets(self) -> None:
        bridge = DownloadBridgeService()
        env_unconf = self._base_env(
            SABNZBD_URL="",
            SABNZBD_API_KEY="",
            QBIT_URL="",
            QBIT_USERNAME="",
            QBIT_PASSWORD="",
        )
        with patch.dict(os.environ, env_unconf, clear=False):
            snap = asyncio.run(
                bridge.get_live_downloads_snapshot(
                    db_path=self.db_path,
                    settings=get_settings(),
                )
            )
            redacted = redact_settings_for_api(get_settings())
        self.assertEqual(snap["connectors"]["sabnzbd"]["status"], "unconfigured")
        self.assertEqual(snap["connectors"]["qbit"]["status"], "unconfigured")
        self.assertEqual(snap["active_count"], 0)
        self.assertIn("download_bridge_enabled", redacted)
        self.assertFalse(redacted["download_bridge_enabled"])

        # Unreachable SABnzbd redacts API key from error text
        failing_sab = _MockSabClient(expected_key="sab-secret-key-42")
        failing_sab.raise_error = RuntimeError("Connection refused for apikey=sab-secret-key-42")
        with patch.dict(os.environ, self._base_env(), clear=False):
            err_snap = asyncio.run(
                bridge.get_live_downloads_snapshot(
                    db_path=self.db_path,
                    settings=get_settings(),
                    sab_client=failing_sab,
                )
            )
        self.assertEqual(err_snap["connectors"]["sabnzbd"]["status"], "unreachable")
        self.assertNotIn("sab-secret-key-42", err_snap["connectors"]["sabnzbd"]["error"] or "")

    # ------------------------------------------------------------------
    # 9. FastAPI REST routes integration (runs when FastAPI + httpx installed)
    # ------------------------------------------------------------------
    @unittest.skipIf(
        TestClient is None or fastapi_app is None or httpx is None,
        "fastapi/httpx TestClient not installed in stdlib-only test runner",
    )
    def test_fastapi_pipeline_routes_end_to_end(self) -> None:  # pragma: no cover
        env = self._base_env(
            SABNZBD_URL="",
            SABNZBD_API_KEY="",
            QBIT_URL="",
            ARR_WEBHOOK_SECRET="route-secret-1234",
        )
        with patch.dict(os.environ, env, clear=False):
            with TestClient(fastapi_app) as client:
                # 1. Hook script endpoints
                r_sab = client.get("/api/pipeline/hook-scripts/sabnzbd")
                self.assertEqual(r_sab.status_code, 200)
                self.assertFalse(r_sab.json()["contains_secrets"])
                self.assertNotIn("route-secret-1234", r_sab.text)

                r_bad = client.get("/api/pipeline/hook-scripts/transmission")
                self.assertEqual(r_bad.status_code, 400)

                # 2. Live downloads snapshot
                r_dl = client.get("/api/pipeline/downloads")
                self.assertEqual(r_dl.status_code, 200)
                self.assertEqual(r_dl.json()["connectors"]["sabnzbd"]["status"], "unconfigured")

                # 3. Download-complete auth rejection & success
                r_unauth = client.post(
                    "/api/pipeline/download-complete",
                    json={"client": "sabnzbd", "external_id": "nzo_1", "title": "Test", "category": "tv"},
                )
                self.assertEqual(r_unauth.status_code, 401)

                with patch("backend.download_bridge._dispatch_arr_refresh_command", return_value={"ok": True, "service": "sonarr"}):
                    r_ok = client.post(
                        "/api/pipeline/download-complete",
                        headers={"X-MM-Webhook-Secret": "route-secret-1234"},
                        json={"client": "sabnzbd", "external_id": "nzo_1", "title": "Test S01E01", "category": "tv"},
                    )
                self.assertEqual(r_ok.status_code, 200)
                trace_id = r_ok.json()["trace_id"]

                # 4. Traces list & detail
                r_list = client.get("/api/pipeline/traces?active_only=true")
                self.assertEqual(r_list.status_code, 200)
                self.assertGreaterEqual(r_list.json()["total"], 1)

                r_detail = client.get(f"/api/pipeline/traces/{trace_id}")
                self.assertEqual(r_detail.status_code, 200)
                self.assertEqual(r_detail.json()["id"], trace_id)

                r_missing = client.get("/api/pipeline/traces/999999")
                self.assertEqual(r_missing.status_code, 404)


if __name__ == "__main__":
    unittest.main()
