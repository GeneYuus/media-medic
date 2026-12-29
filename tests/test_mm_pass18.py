"""
MM Pass 18 — Are.na / loc.al Design Parity, Complete De-Fluentification & Doctor Checks.

Covers:
  - 18.1: Deletion of legacy Fluent files (`fluent.css`, `motion.css`, `FluentNavShell.tsx`,
          `FluentControls.tsx`) and presence of flat monochrome `ArenaShell.tsx`, `TopBar.tsx`,
          `ArenaControls.tsx`, and `arena.css` with 4 palettes (`light`, `dark`, `dawn`, `dusk`)
          and <=520px 5-slot mobile bar.
  - 18.2: Zero `fluent-*`, `--fluent-*`, `--mc-*`, or legacy `Fluent*` references across `src/`;
          `--font-areal` + `tabular-nums` enforcement; stationary opacity-only `motion/react`
          variants in `src/lib/motion.ts`; and 10-step service detection flow + Bazarr subtitles
          + live swap telemetry in `PipelineLiveView.tsx`.
  - 18.3: Read-only `GET /api/doctor` extended checks for Bazarr (`BAZARR_URL`/`BAZARR_API_KEY`
          + `/api/system/status`), Prowlarr reachability (`/api/v1/system/status`), Media Medic
          Arr webhook parity (`onRename=False`), and Jellyfin Connect (`onDownload=False`,
          `onUpgrade=False`), with strict secret scrubbing and read-only HTTP guarantees.
"""
from __future__ import annotations

import json
import os
import re
import tempfile
import unittest
from collections import namedtuple
from pathlib import Path
from typing import Any, Callable
from unittest.mock import patch

from fastapi.testclient import TestClient

from backend.config import get_settings
from backend.db import init_db
from backend.pipeline_doctor import run_pipeline_doctor

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC_ROOT = REPO_ROOT / "src"

_DiskUsage = namedtuple("_DiskUsage", ["total", "used", "free"])
GIB = 1024**3


class _MockResponse:
    def __init__(self, status_code: int, payload: Any = None) -> None:
        self.status_code = status_code
        self._payload = payload if payload is not None else {}
        self.text = (
            json.dumps(self._payload)
            if isinstance(self._payload, (dict, list))
            else str(self._payload)
        )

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


def _iter_src_files() -> list[Path]:
    return sorted(
        p
        for p in SRC_ROOT.rglob("*")
        if p.is_file() and p.suffix in {".ts", ".tsx", ".css"}
    )


class TestPass18Section1And2DesignParity(unittest.TestCase):
    """Sections 18.1 & 18.2: De-Fluentification, Are.na tokens, 4 themes, mobile bar, motion."""

    def test_legacy_fluent_files_are_deleted(self) -> None:
        deleted_paths = [
            SRC_ROOT / "styles" / "fluent.css",
            SRC_ROOT / "styles" / "motion.css",
            SRC_ROOT / "components" / "FluentNavShell.tsx",
            SRC_ROOT / "components" / "FluentControls.tsx",
        ]
        for path in deleted_paths:
            self.assertFalse(path.exists(), f"Legacy Fluent file must be deleted: {path}")

    def test_zero_fluent_or_legacy_mc_references_in_src(self) -> None:
        forbidden = re.compile(
            r"fluent-|--fluent-|--mc-|FluentNavShell|FluentControls|"
            r"FluentCheckbox|FluentStatusBadge|FluentToggleSwitch|"
            r"FluentExpander|FluentSegmentedControl|FluentProgressBar"
        )
        offenders: list[str] = []
        for file_path in _iter_src_files():
            text = file_path.read_text(encoding="utf-8", errors="ignore")
            for lineno, line in enumerate(text.splitlines(), start=1):
                if forbidden.search(line):
                    rel = file_path.relative_to(REPO_ROOT).as_posix()
                    offenders.append(f"{rel}:{lineno}: {line.strip()}")

        self.assertEqual(
            offenders,
            [],
            "Found forbidden Fluent or legacy --mc- references in src/:\n"
            + "\n".join(offenders[:20]),
        )

    def test_arena_css_defines_four_palettes_tokens_typography_and_mobile_bar(self) -> None:
        arena_css = (SRC_ROOT / "styles" / "arena.css").read_text(encoding="utf-8")
        index_css = (SRC_ROOT / "index.css").read_text(encoding="utf-8")

        self.assertIn("./styles/arena.css", index_css)
        self.assertNotIn("fluent.css", index_css)
        self.assertNotIn("motion.css", index_css)

        # @aredotna/tokens + 4 palettes
        self.assertIn("@aredotna/tokens", arena_css)
        for theme in ("light", "dark", "dawn", "dusk"):
            self.assertIn(theme, arena_css, f"Missing theme palette token block for '{theme}'")

        # Font stack, tabular-nums, and <=520px mobile bar rule
        self.assertIn("--font-areal", arena_css)
        self.assertIn("tabular-nums", arena_css)
        self.assertRegex(arena_css, r"@media\s*\(\s*max-width:\s*520px\s*\)")

    def test_theme_hook_persists_four_palettes_under_mm_theme(self) -> None:
        theme_hook = (SRC_ROOT / "hooks" / "use-theme.ts").read_text(encoding="utf-8")
        self.assertIn("mm-theme", theme_hook)
        for theme in ("light", "dark", "dawn", "dusk"):
            self.assertIn(f"'{theme}'", theme_hook)

    def test_arena_controls_and_shell_export_required_primitives_and_five_tabs(self) -> None:
        controls = (SRC_ROOT / "components" / "ArenaControls.tsx").read_text(encoding="utf-8")
        for symbol in (
            "ArenaButton",
            "ArenaInput",
            "ArenaSelect",
            "ArenaSwitch",
            "ArenaCard",
            "ArenaBadge",
            "ArenaDisclosure",
        ):
            self.assertRegex(
                controls,
                rf"export\s+(?:const|function)\s+{symbol}\b",
                f"ArenaControls.tsx missing exported {symbol}",
            )

        shell = (SRC_ROOT / "components" / "ArenaShell.tsx").read_text(encoding="utf-8")
        topbar = (SRC_ROOT / "components" / "TopBar.tsx").read_text(encoding="utf-8")
        combined = shell + "\n" + topbar
        for tab_id in ("pipeline", "video", "music", "doctor", "settings"):
            self.assertIn(f"'{tab_id}'", combined, f"Missing primary 5-slot tab '{tab_id}'")
        self.assertIn("media-medic", combined)

    def test_motion_variants_are_stationary_opacity_only(self) -> None:
        motion_ts = (SRC_ROOT / "lib" / "motion.ts").read_text(encoding="utf-8")
        for variant in (
            "glassToastVariants",
            "settingsPanelVariants",
            "glassModalVariants",
            "viewCrossfadeVariants",
        ):
            self.assertIn(variant, motion_ts, f"src/lib/motion.ts missing {variant}")

        # Must remain stationary opacity-only (no spatial x/y/scale displacement keys)
        self.assertIsNone(
            re.search(r"\b(?:x|y|scale|translateX|translateY)\s*:", motion_ts),
            "src/lib/motion.ts must contain stationary opacity-only transitions without x/y/scale.",
        )

    def test_pipeline_live_view_surfaces_ten_step_flow_swap_and_bazarr(self) -> None:
        live_view = (
            SRC_ROOT / "components" / "pipeline" / "PipelineLiveView.tsx"
        ).read_text(encoding="utf-8")
        self.assertIn("Bazarr", live_view)
        self.assertIn("Prowlarr", live_view)
        self.assertRegex(live_view, r"arena-tabular|tabular-nums")
        self.assertRegex(live_view, r"(?i)swap|backup|write")


class TestPass18Section3DoctorExtendedChecks(unittest.TestCase):
    """Section 18.3: Read-only GET /api/doctor checks for Bazarr, Prowlarr, and Arr parity."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "media_medic.db"
        self.mounts = {
            "staging": self.root / "staging",
            "remux_work": self.root / "remux-work",
            "remux_out": self.root / "remux-out",
            "movies": self.root / "media" / "movies",
            "tv": self.root / "media" / "tv",
            "music": self.root / "media" / "music",
            "jellyfin_music": self.root / "media" / "music",
        }
        for p in set(self.mounts.values()):
            p.mkdir(parents=True, exist_ok=True)
        init_db(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _env(self, **overrides: str) -> dict[str, str]:
        env = {
            "MEDIA_MEDIC_DB_PATH": str(self.db_path),
            "MEDIA_MEDIC_INTERNAL_URL": "http://media-medic:3090",
            "PROWLARR_URL": "http://prowlarr:9696",
            "PROWLARR_API_KEY": "prowlarr-secret-p18",
            "SONARR_URL": "http://sonarr:8989",
            "SONARR_API_KEY": "sonarr-secret-p18",
            "RADARR_URL": "http://radarr:7878",
            "RADARR_API_KEY": "radarr-secret-p18",
            "JELLYFIN_URL": "http://jellyfin:8096",
            "JELLYFIN_API_KEY": "jellyfin-secret-p18",
            "BAZARR_URL": "http://bazarr:6767",
            "BAZARR_API_KEY": "bazarr-secret-p18",
            "MM_WEBHOOK_SECRET": "mm-secret-p18",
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
    def _mm_hook(service: str, *, on_rename: bool = False, secret: str = "mm-secret-p18") -> dict[str, Any]:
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

    def test_doctor_checks_bazarr_prowlarr_headers_and_is_strictly_read_only(self) -> None:
        from backend.arr_client import record_webhook_source_health

        record_webhook_source_health(self.db_path, source="sabnzbd", event_type="download_completed")
        record_webhook_source_health(self.db_path, source="rdtclient", event_type="download_completed")

        jf_ok = {
            "id": 99,
            "name": "Jellyfin",
            "implementation": "MediaBrowser",
            "onDownload": False,
            "onUpgrade": False,
            "onRename": True,
            "fields": [],
        }

        def handler(method: str, url: str, call: dict[str, Any]) -> _MockResponse:
            headers = call.get("headers") or {}
            if url == "http://prowlarr:9696/api/v1/system/status":
                self.assertEqual(headers.get("X-Api-Key"), "prowlarr-secret-p18")
                return _MockResponse(200, {"version": "1.30.0"})
            if url == "http://bazarr:6767/api/system/status":
                self.assertEqual(headers.get("X-API-KEY"), "bazarr-secret-p18")
                return _MockResponse(200, {"data": {"bazarr_version": "1.5.2"}})
            if url == "http://sonarr:8989/api/v3/system/status":
                return _MockResponse(200, {"version": "4.0.10"})
            if url == "http://radarr:7878/api/v3/system/status":
                return _MockResponse(200, {"version": "5.15.0"})
            if url == "http://sonarr:8989/api/v3/notification":
                return _MockResponse(200, [self._mm_hook("sonarr", on_rename=False), jf_ok])
            if url == "http://radarr:7878/api/v3/notification":
                return _MockResponse(200, [self._mm_hook("radarr", on_rename=False), jf_ok])
            if url.endswith("/api/v3/remotepathmapping"):
                return _MockResponse(200, [])
            if url == "http://jellyfin:8096/System/Info":
                return _MockResponse(200, {"ServerName": "HomeJF", "Version": "10.10.5"})
            return _MockResponse(404, {})

        client = _SyncMockHttpClient(handler)
        with patch.dict(os.environ, self._env(), clear=False):
            report = run_pipeline_doctor(
                settings=get_settings(),
                db_path=self.db_path,
                http_client=client,
                disk_usage_fn=lambda _p: _DiskUsage(500 * GIB, 150 * GIB, 350 * GIB),
            )

        # Strictly read-only: GET requests only
        self.assertTrue(len(client.calls) >= 6)
        self.assertTrue(all(c["method"] == "GET" for c in client.calls))

        self.assertTrue(report["ok"])
        self.assertEqual(report["status"], "pass")
        self.assertEqual(report["services"]["prowlarr"]["status"], "pass")
        self.assertEqual(report["services"]["prowlarr"]["version"], "1.30.0")
        self.assertEqual(report["services"]["bazarr"]["status"], "pass")
        self.assertEqual(report["services"]["bazarr"]["version"], "1.5.2")
        self.assertEqual(report["jellyfin_gatekeeper"]["sonarr"]["status"], "pass")
        self.assertEqual(report["jellyfin_gatekeeper"]["radarr"]["status"], "pass")

        # Secret scrubbing across all service API keys
        serialized = json.dumps(report)
        for secret in (
            "prowlarr-secret-p18",
            "sonarr-secret-p18",
            "radarr-secret-p18",
            "jellyfin-secret-p18",
            "bazarr-secret-p18",
            "mm-secret-p18",
        ):
            self.assertNotIn(secret, serialized)

    def test_doctor_flags_bazarr_unconfigured_partial_unreachable_and_arr_parity_violations(self) -> None:
        # 1) Unconfigured Bazarr & Prowlarr remain optional passes; Radarr onRename=True & Jellyfin onUpgrade=True fail
        def handler(_method: str, url: str, _call: dict[str, Any]) -> _MockResponse:
            if url == "http://sonarr:8989/api/v3/system/status":
                return _MockResponse(200, {"version": "4.0.10"})
            if url == "http://radarr:7878/api/v3/system/status":
                return _MockResponse(200, {"version": "5.15.0"})
            if url == "http://sonarr:8989/api/v3/notification":
                return _MockResponse(
                    200,
                    [
                        self._mm_hook("sonarr", on_rename=False),
                        {
                            "id": 91,
                            "name": "Jellyfin",
                            "implementation": "MediaBrowser",
                            "onDownload": False,
                            "onUpgrade": True,  # Forbidden!
                            "onRename": True,
                            "fields": [],
                        },
                    ],
                )
            if url == "http://radarr:7878/api/v3/notification":
                return _MockResponse(
                    200,
                    [
                        self._mm_hook("radarr", on_rename=True),  # Forbidden!
                        {
                            "id": 92,
                            "name": "Jellyfin",
                            "implementation": "MediaBrowser",
                            "onDownload": True,  # Forbidden!
                            "onUpgrade": False,
                            "onRename": True,
                            "fields": [],
                        },
                    ],
                )
            if url.endswith("/api/v3/remotepathmapping"):
                return _MockResponse(200, [])
            if url == "http://jellyfin:8096/System/Info":
                return _MockResponse(200, {"ServerName": "HomeJF", "Version": "10.10.5"})
            if url == "http://prowlarr:9696/api/v1/system/status":
                raise ConnectionError("prowlarr offline secret=prowlarr-secret-p18")
            return _MockResponse(404, {})

        with patch.dict(
            os.environ,
            self._env(BAZARR_URL="", BAZARR_API_KEY=""),
            clear=False,
        ):
            report = run_pipeline_doctor(
                settings=get_settings(),
                db_path=self.db_path,
                http_client=_SyncMockHttpClient(handler),
                disk_usage_fn=lambda _p: _DiskUsage(500 * GIB, 150 * GIB, 350 * GIB),
            )

        checks = {c["id"]: c for c in report["checks"]}
        self.assertEqual(checks["bazarr"]["status"], "pass")
        self.assertFalse(checks["bazarr"]["details"]["configured"])
        self.assertEqual(checks["prowlarr"]["status"], "fail")
        self.assertNotIn("prowlarr-secret-p18", json.dumps(report))
        self.assertEqual(checks["webhook_parity_radarr"]["status"], "fail")
        self.assertIn("onRename", checks["webhook_parity_radarr"]["details"]["forbidden_triggers_enabled"])
        self.assertEqual(checks["webhook_parity_sonarr"]["status"], "pass")
        self.assertEqual(checks["jellyfin_gatekeeper_sonarr"]["status"], "fail")
        self.assertEqual(checks["jellyfin_gatekeeper_radarr"]["status"], "fail")

        # 2) Partially configured Bazarr (URL without API key) returns warn
        with patch.dict(
            os.environ,
            self._env(BAZARR_URL="http://bazarr:6767", BAZARR_API_KEY=""),
            clear=False,
        ):
            partial = run_pipeline_doctor(
                settings=get_settings(),
                db_path=self.db_path,
                http_client=_SyncMockHttpClient(handler),
                disk_usage_fn=lambda _p: _DiskUsage(500 * GIB, 150 * GIB, 350 * GIB),
            )
        partial_checks = {c["id"]: c for c in partial["checks"]}
        self.assertEqual(partial_checks["bazarr"]["status"], "warn")

    def test_get_api_doctor_http_route_returns_expected_contract(self) -> None:
        from backend.main import app

        stub_report = {
            "ok": True,
            "status": "pass",
            "checked_at": "2026-12-29T12:00:00+00:00",
            "summary": {"pass": 10, "warn": 0, "fail": 0, "total": 10},
            "checks": [
                {"id": "prowlarr", "status": "pass"},
                {"id": "bazarr", "status": "pass"},
                {"id": "webhook_parity_sonarr", "status": "pass"},
                {"id": "webhook_parity_radarr", "status": "pass"},
                {"id": "jellyfin_gatekeeper_sonarr", "status": "pass"},
                {"id": "jellyfin_gatekeeper_radarr", "status": "pass"},
            ],
            "services": {
                "prowlarr": {"configured": True, "reachable": True, "status": "pass", "version": "1.30.0"},
                "bazarr": {"configured": True, "reachable": True, "status": "pass", "version": "1.5.2"},
            },
        }
        with patch("backend.main.run_pipeline_doctor", return_value=stub_report):
            client = TestClient(app)
            resp = client.get("/api/doctor")
            self.assertEqual(resp.status_code, 200)
            data = resp.json()
            self.assertTrue(data["ok"])
            self.assertEqual(data["services"]["bazarr"]["status"], "pass")
            self.assertEqual(data["services"]["prowlarr"]["status"], "pass")


if __name__ == "__main__":
    unittest.main()
