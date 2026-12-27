from __future__ import annotations

import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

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

from backend.config import (
    DEFAULT_ARR_PATH_MAPS,
    get_settings,
    mask_secret,
    parse_arr_path_maps,
    redact_settings_for_api,
)
from backend.db import db_session, init_db
from backend.stack_provisioner import (
    CANONICAL_SONARR_SEASON_FORMAT,
    audit_stack_health,
    list_stack_provision_history,
    provision_stack,
    test_arr_path_mapping,
)
from backend.webhook_tracker import (
    apply_runtime_settings_patch,
    load_persisted_runtime_settings,
)


class _FakeResponse:
    def __init__(
        self,
        status_code: int = 200,
        *,
        json_data: Any = None,
        text: str = "",
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self._json_data = json_data
        self.text = text if text else (json.dumps(json_data) if json_data is not None else "")
        self.content = self.text.encode("utf-8")
        self.headers = headers or {}

    def json(self) -> Any:
        if self._json_data is not None:
            return self._json_data
        return json.loads(self.text) if self.text else {}


class _MockStackClient:
    """In-memory mock HTTP transport for zero-network Pass 9 tests."""

    def __init__(self, handler) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        params: dict[str, Any] | None = None,
        json: Any = None,
        data: dict[str, Any] | None = None,
    ) -> _FakeResponse:
        call = {
            "method": method.upper(),
            "url": url,
            "headers": dict(headers or {}),
            "params": dict(params or {}),
            "json": json,
            "data": dict(data or {}),
        }
        self.calls.append(call)
        return self._handler(call)


class TestPass9PortableConfigAndStackProvisioner(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.movies_dir = self.root / "movies"
        self.tv_dir = self.root / "tv"
        self.music_dir = self.root / "music"
        self.staging_dir = self.root / "staging"
        for d in (self.movies_dir, self.tv_dir, self.music_dir, self.staging_dir):
            d.mkdir(parents=True, exist_ok=True)
        self.db_path = self.root / "media_medic.db"
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _base_env(self, **overrides: str) -> dict[str, str]:
        env = {
            "MEDIA_MEDIC_DB_PATH": self.db_path.as_posix(),
            "MOVIES_ROOT": self.movies_dir.as_posix(),
            "TV_ROOT": self.tv_dir.as_posix(),
            "MUSIC_ROOT": self.music_dir.as_posix(),
            "STAGING_ROOT": self.staging_dir.as_posix(),
            "ARR_PATH_MAPS": f"/data/Movies={self.movies_dir.as_posix()},/data/TV={self.tv_dir.as_posix()}",
            "PUBLIC_MEDIA_MEDIC_URL": "http://media-medic:3090",
            "JELLYFIN_URL": "",
            "JELLYFIN_API_KEY": "",
            "RADARR_URL": "",
            "RADARR_API_KEY": "",
            "SONARR_URL": "",
            "SONARR_API_KEY": "",
            "PROWLARR_URL": "",
            "PROWLARR_API_KEY": "",
            "SABNZBD_URL": "",
            "SABNZBD_API_KEY": "",
            "QBIT_URL": "",
            "QBIT_USERNAME": "",
            "QBIT_PASSWORD": "",
            "QBIT_FLAVOR": "auto",
            "ARR_WEBHOOK_SECRET": "",
            "TELEGRAM_BOT_TOKEN": "",
            "TELEGRAM_CHAT_ID": "",
            "MM_STATUS_WEBHOOK_URL": "",
        }
        env.update(overrides)
        return env

    # 1. Secret redaction & persistent runtime settings
    def test_1_secret_redaction_and_runtime_persistence(self) -> None:
        secrets = {
            "JELLYFIN_API_KEY": "jf-super-secret-key-991a",
            "RADARR_API_KEY": "radarr-secret-token-772b",
            "SONARR_API_KEY": "sonarr-secret-token-883c",
            "PROWLARR_API_KEY": "prowlarr-secret-token-444d",
            "SABNZBD_API_KEY": "sabnzbd-secret-token-555e",
            "QBIT_PASSWORD": "qbit-secret-password-666f",
            "ARR_WEBHOOK_SECRET": "mm-webhook-shared-1122",
            "TELEGRAM_BOT_TOKEN": "123456789:TEST_TOKEN_DO_NOT_LEAK_XYZ",
            "TELEGRAM_CHAT_ID": "987654321",
            "MM_STATUS_WEBHOOK_URL": "https://hooks.example.test/webhooks/secretpath9988",
        }
        env = self._base_env(
            JELLYFIN_URL="http://jellyfin:8096",
            RADARR_URL="http://radarr:7878",
            SONARR_URL="http://sonarr:8989",
            PROWLARR_URL="http://prowlarr:9696",
            SABNZBD_URL="http://sabnzbd:8080",
            QBIT_URL="http://rdtclient:6500",
            QBIT_USERNAME="admin",
            QBIT_FLAVOR="rdtclient",
            **secrets,
        )
        with patch.dict(os.environ, env, clear=False):
            redacted = redact_settings_for_api(get_settings())
            serialized = json.dumps(redacted)
            for name, raw_val in secrets.items():
                if name == "TELEGRAM_CHAT_ID":
                    continue
                self.assertNotIn(raw_val, serialized, f"Plaintext {name} leaked in redacted settings!")

            self.assertTrue(redacted["jellyfin_api_key_configured"])
            self.assertEqual(redacted["jellyfin_api_key_hint"], "****991a")
            self.assertTrue(redacted["prowlarr_api_key_configured"])
            self.assertEqual(redacted["prowlarr_api_key_hint"], "****444d")
            self.assertTrue(redacted["sabnzbd_api_key_configured"])
            self.assertTrue(redacted["qbit_password_configured"])
            self.assertEqual(redacted["qbit_password_hint"], "****666f")
            self.assertTrue(redacted["arr_webhook_secret_configured"])
            self.assertTrue(redacted["telegram_configured"])
            self.assertTrue(redacted["status_webhook_url_configured"])
            self.assertEqual(mask_secret("abc"), "****")
            self.assertIsNone(mask_secret("   "))

            # Persist connector updates via runtime_settings.json & reload
            apply_runtime_settings_patch(
                self.db_path,
                {
                    "prowlarr_url": "http://prowlarr.local:9696/",
                    "prowlarr_api_key": "persisted-prowlarr-key-abcd",
                    "qbit_flavor": "qbittorrent",
                    "public_media_medic_url": "http://mediamedic.internal:3090/",
                    "arr_path_maps": "/custom/films=/media/movies",
                },
            )
            os.environ["PROWLARR_URL"] = ""
            os.environ["PROWLARR_API_KEY"] = ""
            os.environ["ARR_PATH_MAPS"] = ""
            load_persisted_runtime_settings(self.db_path)

            reloaded = get_settings()
            self.assertEqual(reloaded.prowlarr_url, "http://prowlarr.local:9696")
            self.assertEqual(reloaded.prowlarr_api_key, "persisted-prowlarr-key-abcd")
            self.assertEqual(reloaded.qbit_flavor, "qbittorrent")
            self.assertEqual(reloaded.public_media_medic_url, "http://mediamedic.internal:3090")

            # Custom ARR_PATH_MAPS merges cleanly with DEFAULT_ARR_PATH_MAPS
            merged_sources = {src for src, _ in reloaded.arr_path_maps}
            self.assertIn("/custom/films", merged_sources)
            for default_src, _ in parse_arr_path_maps(DEFAULT_ARR_PATH_MAPS):
                self.assertIn(default_src, merged_sources)

    # 2. Unconfigured services return status="unconfigured" gracefully
    def test_2_unconfigured_services_return_gracefully(self) -> None:
        with patch.dict(os.environ, self._base_env(), clear=False):
            audit = audit_stack_health(settings=get_settings(), db_path=self.db_path)

        self.assertTrue(audit["ok"])
        self.assertEqual(audit["overall_status"], "unconfigured")
        self.assertTrue(audit["gatekeeper_compliant"])
        for svc_key in ("jellyfin", "sonarr", "radarr", "prowlarr", "sabnzbd", "qbit"):
            self.assertEqual(audit["services"][svc_key]["status"], "unconfigured")
            self.assertFalse(audit["services"][svc_key]["configured"])

    # 3. Gatekeeper violation detection, Sonarr season naming & rootfolder path maps
    def test_3_gatekeeper_violation_and_full_stack_audit(self) -> None:
        env = self._base_env(
            JELLYFIN_URL="http://jellyfin:8096",
            JELLYFIN_API_KEY="jf-key-12345678",
            SONARR_URL="http://sonarr:8989",
            SONARR_API_KEY="sonarr-key-12345678",
            RADARR_URL="http://radarr:7878",
            RADARR_API_KEY="radarr-key-12345678",
            PROWLARR_URL="http://prowlarr:9696",
            PROWLARR_API_KEY="prowlarr-key-12345678",
            SABNZBD_URL="http://sabnzbd:8080",
            SABNZBD_API_KEY="sab-key-12345678",
            QBIT_URL="http://rdtclient:6500",
            QBIT_USERNAME="rdtuser",
            QBIT_PASSWORD="rdtpassword99",
        )

        def handler(call: dict[str, Any]) -> _FakeResponse:
            url = call["url"]
            if url == "http://jellyfin:8096/System/Info":
                self.assertEqual(
                    call["headers"].get("Authorization"),
                    'MediaBrowser Token="jf-key-12345678"',
                )
                return _FakeResponse(200, json_data={"Version": "10.10.3", "ServerName": "TestJF"})
            if url == "http://jellyfin:8096/Library/VirtualFolders":
                return _FakeResponse(
                    200,
                    json_data=[
                        {"Name": "Movies", "CollectionType": "movies", "ItemId": "lib-movies", "Locations": ["/media/movies"]},
                        {"Name": "TV Shows", "CollectionType": "tvshows", "ItemId": "lib-tv", "Locations": ["/media/tv"]},
                    ],
                )
            if url == "http://sonarr:8989/api/v3/system/status":
                return _FakeResponse(200, json_data={"version": "4.0.9"})
            if url == "http://sonarr:8989/api/v3/notification":
                return _FakeResponse(
                    200,
                    json_data=[
                        {
                            "id": 10,
                            "name": "Jellyfin",
                            "implementation": "MediaBrowser",
                            "onDownload": True,
                            "onUpgrade": True,
                            "onRename": True,
                            "fields": [{"name": "apiKey", "value": "remote-jf-secret-xyz"}],
                        }
                    ],
                )
            if url == "http://sonarr:8989/api/v3/config/naming":
                return _FakeResponse(200, json_data={"id": 1, "seasonFolderFormat": "Season {season}"})
            if url == "http://sonarr:8989/api/v3/rootfolder":
                return _FakeResponse(200, json_data=[{"id": 1, "path": "/data/TV"}])
            if url == "http://radarr:7878/api/v3/system/status":
                return _FakeResponse(200, json_data={"version": "5.14.0"})
            if url == "http://radarr:7878/api/v3/notification":
                return _FakeResponse(
                    200,
                    json_data=[
                        {
                            "id": 20,
                            "name": "Media Medic",
                            "implementation": "Webhook",
                            "onDownload": True,
                            "onUpgrade": True,
                            "onRename": False,
                            "fields": [{"name": "url", "value": "http://media-medic:3090/api/webhooks/radarr"}],
                        },
                        {
                            "id": 21,
                            "name": "Jellyfin",
                            "implementation": "MediaBrowser",
                            "onDownload": False,
                            "onUpgrade": False,
                            "onRename": True,
                            "fields": [],
                        },
                    ],
                )
            if url == "http://radarr:7878/api/v3/rootfolder":
                return _FakeResponse(200, json_data=[{"id": 1, "path": "/data/Movies"}])
            if url == "http://prowlarr:9696/api/v1/system/status":
                return _FakeResponse(200, json_data={"version": "1.25.0"})
            if url == "http://prowlarr:9696/api/v1/indexer":
                return _FakeResponse(
                    200,
                    json_data=[
                        {"id": 1, "name": "IndexerA", "enable": True},
                        {"id": 2, "name": "IndexerB", "enable": False},
                    ],
                )
            if url == "http://sabnzbd:8080/api":
                if call["params"].get("mode") == "version":
                    return _FakeResponse(200, json_data={"version": "4.3.3"})
                if call["params"].get("mode") == "queue":
                    return _FakeResponse(200, json_data={"queue": {"slots": [{"nzo_id": "1"}]}})
            if url == "http://rdtclient:6500/api/v2/auth/login":
                return _FakeResponse(200, text="Ok.", headers={"Set-Cookie": "SID=abc123; Path=/"})
            if url == "http://rdtclient:6500/api/v2/app/version":
                return _FakeResponse(200, text="v4.6.5")
            return _FakeResponse(404)

        mock_client = _MockStackClient(handler)
        with patch.dict(os.environ, env, clear=False):
            audit = audit_stack_health(
                settings=get_settings(),
                db_path=self.db_path,
                http_client=mock_client,
            )

        self.assertFalse(audit["gatekeeper_compliant"])
        self.assertEqual(audit["overall_status"], "drift_detected")
        self.assertEqual(len(audit["gatekeeper_violations"]), 1)
        self.assertEqual(audit["gatekeeper_violations"][0]["code"], "GATEKEEPER_VIOLATION")
        self.assertEqual(audit["gatekeeper_violations"][0]["service"], "sonarr")

        # Verify Jellyfin virtual folders discovered
        jf = audit["services"]["jellyfin"]
        self.assertEqual(jf["status"], "connected")
        self.assertEqual(jf["virtual_folders"]["movies"]["item_id"], "lib-movies")
        self.assertEqual(jf["virtual_folders"]["tv"]["item_id"], "lib-tv")

        # Verify Sonarr root folder PATH_MAP_OK + unpadded season warning
        sonarr = audit["services"]["sonarr"]
        self.assertEqual(sonarr["root_folders"][0]["status"], "PATH_MAP_OK")
        self.assertFalse(sonarr["naming"]["zero_padded"])

        # Verify Prowlarr, SABnzbd, qBit summaries
        self.assertEqual(audit["services"]["prowlarr"]["indexers_enabled"], 1)
        self.assertEqual(audit["services"]["prowlarr"]["indexers_disabled"], 1)
        self.assertEqual(audit["services"]["sabnzbd"]["queue_slots"], 1)
        self.assertEqual(audit["services"]["qbit"]["version"], "v4.6.5")

        # Ensure zero raw secrets appear in audit output
        audit_text = json.dumps(audit)
        for secret in (
            "jf-key-12345678",
            "sonarr-key-12345678",
            "radarr-key-12345678",
            "prowlarr-key-12345678",
            "sab-key-12345678",
            "rdtpassword99",
            "remote-jf-secret-xyz",
        ):
            self.assertNotIn(secret, audit_text)

    # 4. Provision dry_run=True (zero mutations) & dry_run=False (idempotent apply + SQLite log)
    def test_4_provision_dry_run_and_apply_idempotent(self) -> None:
        env = self._base_env(
            SONARR_URL="http://sonarr:8989",
            SONARR_API_KEY="sonarr-key-12345678",
            RADARR_URL="http://radarr:7878",
            RADARR_API_KEY="radarr-key-12345678",
            ARR_WEBHOOK_SECRET="shared-secret-9999",
            PUBLIC_MEDIA_MEDIC_URL="http://media-medic:3090",
        )

        # Mutable fake remote state for Sonarr & Radarr
        state: dict[str, Any] = {
            "sonarr_notifications": [
                {
                    "id": 10,
                    "name": "Jellyfin",
                    "implementation": "MediaBrowser",
                    "onDownload": True,
                    "onUpgrade": True,
                    "onRename": True,
                    "onSeriesDelete": True,
                    "tags": [7],
                    "fields": [{"name": "apiKey", "value": "remote-jf-secret-do-not-log"}],
                }
            ],
            "sonarr_naming": {"id": 1, "seasonFolderFormat": "Season {season}"},
            "radarr_notifications": [
                {
                    "id": 20,
                    "name": "Jellyfin",
                    "implementation": "MediaBrowser",
                    "onDownload": True,
                    "onUpgrade": False,
                    "onRename": True,
                    "onMovieFileDelete": True,
                    "fields": [{"name": "host", "value": "jellyfin"}],
                }
            ],
        }

        def handler(call: dict[str, Any]) -> _FakeResponse:
            m = call["method"]
            url = call["url"]
            if url == "http://sonarr:8989/api/v3/notification" and m == "GET":
                return _FakeResponse(200, json_data=state["sonarr_notifications"])
            if url == "http://sonarr:8989/api/v3/notification" and m == "POST":
                created = dict(call["json"])
                created["id"] = 101
                state["sonarr_notifications"].append(created)
                return _FakeResponse(201, json_data=created)
            if url.startswith("http://sonarr:8989/api/v3/notification/") and m == "PUT":
                nid = int(url.rsplit("/", 1)[-1])
                state["sonarr_notifications"] = [
                    call["json"] if n["id"] == nid else n for n in state["sonarr_notifications"]
                ]
                return _FakeResponse(202, json_data=call["json"])
            if url == "http://sonarr:8989/api/v3/config/naming" and m == "GET":
                return _FakeResponse(200, json_data=state["sonarr_naming"])
            if url.startswith("http://sonarr:8989/api/v3/config/naming") and m == "PUT":
                state["sonarr_naming"] = dict(call["json"])
                return _FakeResponse(202, json_data=state["sonarr_naming"])
            if url == "http://radarr:7878/api/v3/notification" and m == "GET":
                return _FakeResponse(200, json_data=state["radarr_notifications"])
            if url == "http://radarr:7878/api/v3/notification" and m == "POST":
                created = dict(call["json"])
                created["id"] = 201
                state["radarr_notifications"].append(created)
                return _FakeResponse(201, json_data=created)
            if url.startswith("http://radarr:7878/api/v3/notification/") and m == "PUT":
                nid = int(url.rsplit("/", 1)[-1])
                state["radarr_notifications"] = [
                    call["json"] if n["id"] == nid else n for n in state["radarr_notifications"]
                ]
                return _FakeResponse(202, json_data=call["json"])
            return _FakeResponse(404)

        with patch.dict(os.environ, env, clear=False):
            # Step A: dry_run=True performs ZERO POST/PUT requests
            dry_client = _MockStackClient(handler)
            dry_res = provision_stack(
                settings=get_settings(),
                db_path=self.db_path,
                dry_run=True,
                enforce_gatekeeper=True,
                enforce_webhooks=True,
                normalize_sonarr_seasons=True,
                http_client=dry_client,
            )
            mutating_calls = [c for c in dry_client.calls if c["method"] in {"POST", "PUT", "DELETE", "PATCH"}]
            self.assertEqual(len(mutating_calls), 0, "dry_run=True must perform ZERO mutating HTTP requests")
            self.assertEqual(dry_res["status"], "dry_run")
            self.assertEqual(dry_res["applied_count"], 0)
            self.assertEqual(dry_res["planned_count"], 5)  # 2 webhooks + 2 gatekeepers + 1 season format

            # Step B: dry_run=False applies all planned changes and logs to stack_provision_events
            apply_client = _MockStackClient(handler)
            apply_res = provision_stack(
                settings=get_settings(),
                db_path=self.db_path,
                dry_run=False,
                enforce_gatekeeper=True,
                enforce_webhooks=True,
                normalize_sonarr_seasons=True,
                actor="unit-test",
                http_client=apply_client,
            )
            self.assertTrue(apply_res["ok"])
            self.assertEqual(apply_res["status"], "applied")
            self.assertEqual(apply_res["applied_count"], 5)

            # Verify Jellyfin Connect preserved onRename=True & extra fields while disabling onDownload/onUpgrade
            sonarr_mb = [n for n in state["sonarr_notifications"] if n["implementation"] == "MediaBrowser"][0]
            self.assertFalse(sonarr_mb["onDownload"])
            self.assertFalse(sonarr_mb["onUpgrade"])
            self.assertTrue(sonarr_mb["onRename"])
            self.assertTrue(sonarr_mb["onSeriesDelete"])
            self.assertEqual(sonarr_mb["tags"], [7])

            radarr_mb = [n for n in state["radarr_notifications"] if n["implementation"] == "MediaBrowser"][0]
            self.assertFalse(radarr_mb["onDownload"])
            self.assertFalse(radarr_mb["onUpgrade"])
            self.assertTrue(radarr_mb["onRename"])
            self.assertTrue(radarr_mb["onMovieFileDelete"])

            # Verify Media Medic webhooks created with secret header
            sonarr_hook = [n for n in state["sonarr_notifications"] if n["implementation"] == "Webhook"][0]
            self.assertTrue(sonarr_hook["onDownload"])
            self.assertTrue(sonarr_hook["onUpgrade"])
            self.assertFalse(sonarr_hook["onRename"])
            self.assertEqual(state["sonarr_naming"]["seasonFolderFormat"], CANONICAL_SONARR_SEASON_FORMAT)

            # Step C: Second apply run is completely idempotent (zero mutations)
            idemp_client = _MockStackClient(handler)
            idemp_res = provision_stack(
                settings=get_settings(),
                db_path=self.db_path,
                dry_run=False,
                enforce_gatekeeper=True,
                enforce_webhooks=True,
                normalize_sonarr_seasons=True,
                http_client=idemp_client,
            )
            self.assertEqual(idemp_res["status"], "no_changes")
            self.assertEqual(idemp_res["applied_count"], 0)
            self.assertEqual(
                len([c for c in idemp_client.calls if c["method"] in {"POST", "PUT"}]),
                0,
            )

        # Verify SQLite stack_provision_events logged all 3 runs without secrets
        history = list_stack_provision_history(db_path=self.db_path, limit=10)
        self.assertEqual(history["total"], 3)
        history_json = json.dumps(history)
        self.assertNotIn("shared-secret-9999", history_json)
        self.assertNotIn("remote-jf-secret-do-not-log", history_json)
        self.assertNotIn("sonarr-key-12345678", history_json)

    # 5. Path-map testing accepts valid paths & rejects traversal / symlink escapes
    def test_5_path_map_tester_confinement_and_rejection(self) -> None:
        show_dir = self.tv_dir / "Sample Show" / "Season 01"
        show_dir.mkdir(parents=True, exist_ok=True)
        ep_file = show_dir / "Sample.Show.S01E01.mkv"
        ep_file.write_bytes(b"test")

        outside_dir = self.root / "outside"
        outside_dir.mkdir(parents=True, exist_ok=True)
        symlink_escape = self.tv_dir / "escape_link"
        try:
            symlink_escape.symlink_to(outside_dir, target_is_directory=True)
            can_symlink = True
        except OSError:
            can_symlink = False

        with patch.dict(os.environ, self._base_env(), clear=False):
            ok_res = test_arr_path_mapping(
                "/data/TV/Sample Show/Season 01/Sample.Show.S01E01.mkv",
                settings=get_settings(),
            )
            self.assertTrue(ok_res["ok"])
            self.assertEqual(ok_res["status"], "PATH_MAP_OK")
            self.assertEqual(ok_res["library_type"], "tv")
            self.assertTrue(ok_res["confined"])
            self.assertTrue(ok_res["exists"])
            self.assertTrue(ok_res["writable"])

            # Path traversal must raise ValueError
            with self.assertRaises(ValueError):
                test_arr_path_mapping("/data/TV/../../etc/passwd", settings=get_settings())

            with self.assertRaises(ValueError):
                test_arr_path_mapping("/etc/passwd", library_type="tv", settings=get_settings())

            if can_symlink:
                with self.assertRaises(ValueError):
                    test_arr_path_mapping(
                        "/data/TV/escape_link/secret.mkv",
                        library_type="tv",
                        settings=get_settings(),
                    )

    # 6. Jellyfin audit sends MediaBrowser Token header and handles HTTP 401 cleanly
    def test_6_jellyfin_mediabrowser_auth_and_401_handling(self) -> None:
        env = self._base_env(
            JELLYFIN_URL="http://jellyfin:8096",
            JELLYFIN_API_KEY="bad-jf-token-0000",
        )
        seen_headers: list[dict[str, str]] = []

        def handler(call: dict[str, Any]) -> _FakeResponse:
            seen_headers.append(call["headers"])
            return _FakeResponse(401, text="Unauthorized")

        with patch.dict(os.environ, env, clear=False):
            audit = audit_stack_health(
                settings=get_settings(),
                db_path=self.db_path,
                http_client=_MockStackClient(handler),
            )

        self.assertEqual(len(seen_headers), 1)
        self.assertEqual(
            seen_headers[0].get("Authorization"),
            'MediaBrowser Token="bad-jf-token-0000"',
        )
        jf = audit["services"]["jellyfin"]
        self.assertEqual(jf["status"], "unauthorized")
        self.assertEqual(jf["http_status"], 401)
        self.assertFalse(jf["reachable"])
        self.assertNotIn("bad-jf-token-0000", json.dumps(audit))

    # 7. FastAPI endpoints (/api/settings/runtime, /api/stack/*)
    @unittest.skipIf(TestClient is None or fastapi_app is None, "FastAPI TestClient not installed")
    def test_7_fastapi_stack_routes(self) -> None:
        env = self._base_env(
            SONARR_URL="http://sonarr:8989",
            SONARR_API_KEY="api-route-secret-1234",
        )
        with patch.dict(os.environ, env, clear=False):
            client = TestClient(fastapi_app)

            # GET /api/settings/runtime redacts secret
            r_get = client.get("/api/settings/runtime")
            self.assertEqual(r_get.status_code, 200)
            self.assertTrue(r_get.json()["sonarr_api_key_configured"])
            self.assertEqual(r_get.json()["sonarr_api_key_hint"], "****1234")
            self.assertNotIn("api-route-secret-1234", r_get.text)

            # PATCH /api/settings/runtime rejects invalid URL with HTTP 400
            r_bad_patch = client.patch(
                "/api/settings/runtime",
                json={"prowlarr_url": "ftp://invalid-scheme"},
            )
            self.assertEqual(r_bad_patch.status_code, 400)

            # POST /api/stack/path-maps/test accepts valid path & rejects traversal with HTTP 400
            r_ok_map = client.post(
                "/api/stack/path-maps/test",
                json={"path": "/data/Movies/Inception (2010)/Inception.mkv"},
            )
            self.assertEqual(r_ok_map.status_code, 200)
            self.assertEqual(r_ok_map.json()["status"], "PATH_MAP_OK")

            r_bad_map = client.post(
                "/api/stack/path-maps/test",
                json={"path": "/data/Movies/../../../etc/passwd"},
            )
            self.assertEqual(r_bad_map.status_code, 400)

            # GET /api/stack/history returns 200
            r_hist = client.get("/api/stack/history")
            self.assertEqual(r_hist.status_code, 200)
            self.assertIn("items", r_hist.json())

            # GET /api/stack/audit & /api/stack/status work with mocked audit
            with patch("backend.main.audit_stack_health", return_value={"ok": True, "overall_status": "unconfigured", "services": {}}):
                r_audit = client.get("/api/stack/audit")
                self.assertEqual(r_audit.status_code, 200)
                r_status = client.get("/api/stack/status")
                self.assertEqual(r_status.status_code, 200)

    # 8. Portable deployment templates contain zero secrets, private IPs, or personal host paths
    def test_8_portable_templates_hygiene(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        env_example = repo_root / ".env.example"
        compose_example = repo_root / "docker-compose.example.yml"
        self.assertTrue(env_example.is_file(), ".env.example must exist")
        self.assertTrue(compose_example.is_file(), "docker-compose.example.yml must exist")

        forbidden_patterns = (
            re.compile(r"[A-Za-z]:\\"),
            re.compile(r"\b[A-Za-z]:/"),
            re.compile(r"\b192\.168\.\d+\.\d+\b"),
            re.compile(r"\b100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d+\.\d+\b"),
            re.compile(r"\b\d{8,10}:AA[A-Za-z0-9_-]{30,}\b"),
        )
        for path in (env_example, compose_example):
            content = path.read_text(encoding="utf-8")
            for pat in forbidden_patterns:
                self.assertIsNone(
                    pat.search(content),
                    f"Forbidden host path / private IP / secret pattern found in {path.name}: {pat.pattern}",
                )

        compose_text = compose_example.read_text(encoding="utf-8")
        self.assertIn("media_net", compose_text)
        self.assertIn("full-stack", compose_text)
        for svc in ("media-medic:", "jellyfin:", "sonarr:", "radarr:", "prowlarr:", "sabnzbd:", "rdtclient:"):
            self.assertIn(svc, compose_text)


if __name__ == "__main__":
    unittest.main()
