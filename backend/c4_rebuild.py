from __future__ import annotations

import datetime
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import traceback
import zipfile
from pathlib import Path
from typing import Any, Callable, Optional

SRC_C4P = Path(os.environ.get("C4_SOURCE_C4P", "/control4/Sincavage_Greenville.c4p"))
OUT_C4P = Path(os.environ.get("C4_OUTPUT_C4P", "/control4/MM_Clean_Music.c4p"))
WORK_DB = Path(os.environ.get("C4_WORK_DB", "/staging/c4_rebuild_mm.db"))
LAST_BUILD_PATH = Path(os.environ.get("C4_LAST_BUILD_JSON", "/data/c4_last_build.json"))
DEFAULT_MEDIA_MEDIC_DB = Path(os.environ.get("MEDIA_MEDIC_DB", "/data/media_medic.db"))
BUILDER_SCRIPT = Path(__file__).resolve().parent / "build_c4_mm.py"


class C4PreflightError(RuntimeError):
    """Raised when synchronous Control4 rebuild pre-flight validation fails."""

    def __init__(self, detail: str, *, status_code: int = 400) -> None:
        super().__init__(detail)
        self.detail = detail
        self.status_code = status_code


_LOCK = threading.Lock()
_STATE: dict[str, Any] = {
    "status": "idle",
    "stage": "idle",
    "progress_pct": 0.0,
    "message": "Idle",
    "albums": None,
    "songs": None,
    "art_kept": None,
    "covers": None,
    "dups": None,
    "size_mb": None,
    "output_path": str(OUT_C4P),
    "started_at": None,
    "completed_at": None,
    "error": None,
}

_STATS_RE = re.compile(
    r"ALBUMS=(\d+)\s*\|\s*SONGS=(\d+)\s*\|\s*ART_KEPT=(\d+)\s*\|\s*DUPS=(\d+)"
)


def _now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def _normalize_build_record(raw: dict[str, Any]) -> dict[str, Any]:
    art_kept = raw.get("art_kept")
    if art_kept is None and raw.get("covers") is not None:
        art_kept = raw.get("covers")
    status = str(raw.get("status") or "idle")
    stage = str(raw.get("stage") or status)
    if status == "completed":
        progress_pct = 100.0
    elif status == "failed":
        progress_pct = 0.0
    else:
        try:
            progress_pct = float(raw.get("progress_pct") or 0.0)
        except (TypeError, ValueError):
            progress_pct = 0.0

    albums = raw.get("albums")
    songs = raw.get("songs")
    dups = raw.get("dups")
    size_mb = raw.get("size_mb")
    error = raw.get("error")
    message = raw.get("message")
    if not message:
        if status == "completed" and albums is not None and songs is not None:
            message = (
                f"{albums} albums, {songs} songs, {art_kept or 0} art kept, "
                f"{dups or 0} dups ({size_mb or 0} MB)"
            )
        elif status == "completed":
            message = f"Built {OUT_C4P.name} ({size_mb} MB)" if size_mb is not None else "Completed"
        elif status == "failed":
            message = str(error or "Control4 rebuild failed")
        else:
            message = "Idle"

    return {
        "status": status,
        "stage": stage,
        "progress_pct": progress_pct,
        "message": str(message),
        "albums": albums,
        "songs": songs,
        "art_kept": art_kept,
        "covers": art_kept,
        "dups": dups,
        "size_mb": size_mb,
        "output_path": str(raw.get("output_path") or OUT_C4P),
        "started_at": raw.get("started_at"),
        "completed_at": raw.get("completed_at"),
        "error": error,
    }


def _load_last_build_from_disk() -> Optional[dict[str, Any]]:
    try:
        if not LAST_BUILD_PATH.is_file():
            return None
        raw = json.loads(LAST_BUILD_PATH.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        return _normalize_build_record(raw)
    except Exception as exc:
        print(
            f"[c4_rebuild] failed to load {LAST_BUILD_PATH}: {exc}",
            file=sys.stderr,
            flush=True,
        )
        return None


def _persist_last_build(snapshot: dict[str, Any]) -> None:
    payload = {
        "completed_at": snapshot.get("completed_at"),
        "started_at": snapshot.get("started_at"),
        "albums": snapshot.get("albums"),
        "songs": snapshot.get("songs"),
        "art_kept": snapshot.get("art_kept"),
        "covers": snapshot.get("art_kept"),
        "dups": snapshot.get("dups"),
        "size_mb": snapshot.get("size_mb"),
        "output_path": snapshot.get("output_path") or str(OUT_C4P),
        "status": snapshot.get("status"),
        "stage": snapshot.get("stage"),
        "message": snapshot.get("message"),
        "error": snapshot.get("error"),
    }
    try:
        LAST_BUILD_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = LAST_BUILD_PATH.with_suffix(".json.tmp")
        tmp_path.write_text(
            json.dumps(payload, indent=2, sort_keys=False) + "\n",
            encoding="utf-8",
        )
        os.replace(tmp_path, LAST_BUILD_PATH)
    except Exception as exc:
        print(
            f"[c4_rebuild] failed to persist {LAST_BUILD_PATH}: {exc}",
            file=sys.stderr,
            flush=True,
        )


def _hydrate_state_if_idle() -> None:
    if _STATE["status"] != "idle":
        return
    persisted = _load_last_build_from_disk()
    if persisted is not None and persisted.get("status") in {"completed", "failed"}:
        _STATE.update(persisted)


# Hydrate persisted last-build summary at module import so restarts keep metrics immediately.
with _LOCK:
    _hydrate_state_if_idle()


def _set_state(**kwargs: Any) -> dict[str, Any]:
    with _LOCK:
        _STATE.update(kwargs)
        return dict(_STATE)


def get_c4_rebuild_status() -> dict[str, Any]:
    with _LOCK:
        if _STATE["status"] == "idle":
            _hydrate_state_if_idle()
        return dict(_STATE)


def run_c4_preflight(db_path: Optional[Path] = None) -> None:
    """
    Verify all required paths and permissions before extraction begins:
      1. /control4/Sincavage_Greenville.c4p exists and is readable.
      2. /control4 is writable for atomic replacement of /control4/MM_Clean_Music.c4p.
      3. /data/media_medic.db exists and is readable.
    """
    # 1. Source Control4 project archive
    if not SRC_C4P.is_file():
        raise C4PreflightError(
            f"Source Control4 project not found: {SRC_C4P}",
            status_code=400,
        )
    try:
        with open(SRC_C4P, "rb") as src_check:
            src_check.read(4)
    except OSError as exc:
        raise C4PreflightError(
            f"Source Control4 project is not readable ({SRC_C4P}): {exc}",
            status_code=400,
        ) from exc

    # 2. Target Control4 directory writability for atomic .c4p replacement
    out_dir = OUT_C4P.parent
    if not out_dir.exists() or not out_dir.is_dir():
        raise C4PreflightError(
            f"Control4 output directory is not mounted or missing: {out_dir}",
            status_code=503,
        )
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=str(out_dir),
            prefix=".mm_c4_write_probe_",
            delete=True,
        ) as probe:
            probe.write(b"ok")
            probe.flush()
    except OSError as exc:
        raise C4PreflightError(
            f"Control4 output directory is not writable for atomic replacement ({out_dir}): {exc}",
            status_code=503,
        ) from exc

    # 3. Media Medic SQLite database readability
    target_db = Path(db_path) if db_path is not None else DEFAULT_MEDIA_MEDIC_DB
    if not target_db.is_file():
        raise C4PreflightError(
            f"Media Medic database not found: {target_db}",
            status_code=400,
        )
    try:
        with open(target_db, "rb") as db_check:
            db_check.read(16)
    except OSError as exc:
        raise C4PreflightError(
            f"Media Medic database is not readable ({target_db}): {exc}",
            status_code=400,
        ) from exc


def _run_rebuild(
    on_complete: Optional[Callable[[], None]] = None,
    db_path: Optional[Path] = None,
) -> None:
    try:
        WORK_DB.parent.mkdir(parents=True, exist_ok=True)
        _set_state(
            status="running",
            stage="extracting",
            progress_pct=12.0,
            message="Extracting mm.db from Sincavage_Greenville.c4p...",
            error=None,
        )

        with zipfile.ZipFile(SRC_C4P, "r") as zin:
            with zin.open("mm.db") as src_f, open(WORK_DB, "wb") as dst_f:
                while True:
                    chunk = src_f.read(1024 * 1024)
                    if not chunk:
                        break
                    dst_f.write(chunk)

        _set_state(
            stage="building",
            progress_pct=38.0,
            message="Rebuilding clean Control4 music database from Media Medic...",
        )

        child_env = os.environ.copy()
        if db_path is not None:
            child_env["MEDIA_MEDIC_DB"] = str(db_path)
            child_env["MUSIC_CURATOR_DB"] = str(db_path)

        proc = subprocess.run(
            [sys.executable, "-u", str(BUILDER_SCRIPT)],
            capture_output=True,
            text=True,
            check=False,
            env=child_env,
        )
        output_text = (proc.stdout or "") + "\n" + (proc.stderr or "")
        if proc.returncode != 0:
            raise RuntimeError(
                f"build_c4_mm.py failed (exit {proc.returncode}): {output_text.strip()[-400:]}"
            )

        albums = songs = art_kept = dups = None
        m = _STATS_RE.search(output_text)
        if m:
            albums, songs, art_kept, dups = (int(m.group(i)) for i in range(1, 5))

        _set_state(
            stage="packaging",
            progress_pct=65.0,
            albums=albums,
            songs=songs,
            art_kept=art_kept,
            covers=art_kept,
            dups=dups,
            message="Packaging MM_Clean_Music.c4p...",
        )

        tmp_out = OUT_C4P.with_suffix(".c4p.tmp")
        if tmp_out.exists():
            tmp_out.unlink()

        with zipfile.ZipFile(SRC_C4P, "r") as zin, zipfile.ZipFile(
            tmp_out, "w", compression=zipfile.ZIP_DEFLATED
        ) as zout:
            infos = zin.infolist()
            total = max(1, len(infos))
            for idx, info in enumerate(infos, 1):
                if info.filename == "mm.db":
                    zout.write(WORK_DB, arcname="mm.db")
                else:
                    with zin.open(info, "r") as s_in:
                        zout.writestr(info, s_in.read())
                if idx == total or idx % 5 == 0:
                    pct = 65.0 + (idx / total) * 32.0
                    _set_state(progress_pct=round(pct, 1))

        os.replace(tmp_out, OUT_C4P)
        size_mb = round(OUT_C4P.stat().st_size / (1024 * 1024), 2)

        # Execute on_complete() (mark_control4_scanned) BEFORE marking status="completed"
        # so immediate frontend sync-status fetches always observe a clean Control4 state.
        if on_complete is not None:
            try:
                on_complete()
            except Exception as cb_exc:
                print(
                    f"[c4_rebuild] on_complete callback error: {cb_exc}",
                    file=sys.stderr,
                    flush=True,
                )
                traceback.print_exc(file=sys.stderr)

        summary = (
            f"Built {OUT_C4P.name} ({size_mb} MB)"
            if albums is None
            else (
                f"{albums} albums, {songs} songs, {art_kept} art kept, "
                f"{dups} dups ({size_mb} MB)"
            )
        )
        completed_at = _now_iso()
        with _LOCK:
            candidate = dict(_STATE)
            candidate.update(
                {
                    "status": "completed",
                    "stage": "completed",
                    "progress_pct": 100.0,
                    "albums": albums,
                    "songs": songs,
                    "art_kept": art_kept,
                    "covers": art_kept,
                    "dups": dups,
                    "size_mb": size_mb,
                    "output_path": str(OUT_C4P),
                    "message": summary,
                    "completed_at": completed_at,
                    "error": None,
                }
            )
        _persist_last_build(candidate)
        _set_state(**candidate)
    except Exception as exc:
        failed_at = _now_iso()
        failed_snapshot = _set_state(
            status="failed",
            stage="failed",
            progress_pct=0.0,
            message=str(exc),
            error=str(exc),
            output_path=str(OUT_C4P),
            completed_at=failed_at,
        )
        _persist_last_build(failed_snapshot)


def start_c4_rebuild(
    on_complete: Optional[Callable[[], None]] = None,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    with _LOCK:
        if _STATE["status"] == "running":
            return dict(_STATE)

    # Synchronous pre-flight check: immediately raises C4PreflightError (400/503)
    # and persists the error summary to /data/c4_last_build.json.
    try:
        run_c4_preflight(db_path=db_path)
    except C4PreflightError as exc:
        now = _now_iso()
        failed_snapshot = _set_state(
            status="failed",
            stage="failed",
            progress_pct=0.0,
            message=exc.detail,
            error=exc.detail,
            output_path=str(OUT_C4P),
            started_at=now,
            completed_at=now,
        )
        _persist_last_build(failed_snapshot)
        raise

    with _LOCK:
        if _STATE["status"] == "running":
            return dict(_STATE)
        _STATE.update(
            {
                "status": "running",
                "stage": "extracting",
                "progress_pct": 5.0,
                "message": "Starting Control4 Music DB rebuild...",
                "albums": None,
                "songs": None,
                "art_kept": None,
                "covers": None,
                "dups": None,
                "size_mb": None,
                "output_path": str(OUT_C4P),
                "started_at": _now_iso(),
                "completed_at": None,
                "error": None,
            }
        )
        snapshot = dict(_STATE)

    thread = threading.Thread(
        target=_run_rebuild,
        kwargs={"on_complete": on_complete, "db_path": db_path},
        daemon=True,
    )
    thread.start()
    return snapshot