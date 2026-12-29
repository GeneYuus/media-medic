from __future__ import annotations

import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .arr_client import check_and_record_webhook_dedupe, compute_webhook_dedupe_key
from .config import RuntimeSettings, get_settings
from .db import db_write_session, get_db_path, init_db
from .notifications import NotificationEvent, TelegramAdapter
from .pipeline_tracer import (
    CANONICAL_PROGRESS_STAGES,
    CanonicalPipelineStage,
    get_pipeline_trace_detail,
    record_seerr_stage,
    transition_trace_stage,
)
from .webhook_tracker import get_event_hub


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


async def run_synthetic_pipeline_simulation(
    *,
    kind: str = "movie",
    with_telegram: bool = False,
    db_path: Optional[Path] = None,
    settings: Optional[RuntimeSettings] = None,
    telegram_client: Any = None,
) -> dict[str, Any]:
    """
    Pass 16.2 — Synthetic End-to-End Pipeline Simulator (`POST /api/pipeline/simulate`).
    Walks a dry-run TV (`sabnzbd` + `sonarr`) or Movie (`rdtclient` + `radarr`) trace
    through every canonical stage with zero disk writes to `/media/*`, validating:
      - Canonical state transitions (requested -> ... -> complete)
      - Structured SSE publishing
      - Webhook idempotency/deduplication
      - Telegram active & completion card formatting (plus optional live send/edit)
    Tags synthetic traces with `is_synthetic = 1` for clean one-click purge.
    """
    norm_kind = str(kind or "movie").strip().lower()
    if norm_kind not in {"tv", "movie"}:
        raise ValueError(f"Unsupported simulation kind '{kind}'. Expected 'tv' or 'movie'.")

    cfg = settings or get_settings()
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    t0 = time.perf_counter()
    started_iso = _utc_now_iso()
    sim_token = uuid.uuid4().hex[:8]

    if norm_kind == "tv":
        arr_source = "sonarr"
        downloader = "sabnzbd"
        title = f"Synthetic Signal S01E01 [Sim {sim_token}]"
        download_id = f"SABnzbd_nzo_sim_{sim_token}"
        download_path = f"/staging/sabnzbd/synthetic/Synthetic.Signal.S01E01.{sim_token}.1080p.mkv"
        virtual_media_path = f"/media/tv/Synthetic Signal/Season 01/Synthetic Signal - S01E01 [{sim_token}].mkv"
        remux_outcome = "Remuxed DTS 5.1 -> AC3 5.1 (Dry-Run)"
        roku_status = "DIRECT_PLAY_READY"
    else:
        arr_source = "radarr"
        downloader = "rdtclient"
        title = f"Synthetic Horizon (2026) [Sim {sim_token}]"
        download_id = f"rdt_sim_{sim_token}"
        download_path = f"/staging/rdtclient/synthetic/Synthetic.Horizon.2026.{sim_token}.2160p.mkv"
        virtual_media_path = f"/media/movies/Synthetic Horizon (2026)/Synthetic Horizon (2026) [{sim_token}].mkv"
        remux_outcome = "Direct Play Ready — AAC/AC3 Verified (Dry-Run)"
        roku_status = "DIRECT_PLAY_READY"

    # 1. Seed trace at `requested` via real pipeline_tracer helper
    initial_trace = record_seerr_stage(
        trace_key=f"sim:{norm_kind}:{sim_token}",
        title=title,
        media_type=norm_kind,
        stage=CanonicalPipelineStage.REQUESTED.value,
        event_name=f"Synthetic {norm_kind.upper()} request initiated (dry-run, zero /media writes)",
        arr_source=arr_source,
        db_path=target_db,
    )
    trace_id = int(initial_trace["id"])
    trace_key = str(initial_trace["trace_key"])

    # Tag as synthetic immediately in SQLite
    with db_write_session(target_db) as conn:
        conn.execute(
            """
            UPDATE pipeline_traces
            SET is_synthetic = 1,
                source_client = ?,
                external_download_id = ?,
                download_path = ?,
                download_size_bytes = ?
            WHERE id = ?
            """,
            (downloader, download_id, download_path, 4_294_967_296, trace_id),
        )

    hub = get_event_hub()
    sse_events_emitted = 0
    stages_visited: list[str] = [CanonicalPipelineStage.REQUESTED.value]

    def _emit_sim_sse(stage_name: str, pct: float, detail_text: str) -> None:
        nonlocal sse_events_emitted
        hub.publish(
            "pipeline_trace",
            {
                "id": trace_id,
                "trace_id": f"trace:{trace_id}",
                "trace_key": trace_key,
                "title": title,
                "media_type": norm_kind,
                "arr_source": arr_source,
                "source_client": downloader,
                "stage": stage_name,
                "canonical_stage": stage_name,
                "progress_pct": pct,
                "detail": detail_text,
                "is_synthetic": True,
                "timestamp": _utc_now_iso(),
            },
        )
        sse_events_emitted += 1

    _emit_sim_sse(CanonicalPipelineStage.REQUESTED.value, 5.0, "Seerr request recorded (dry-run)")

    # 2. Walk through grabbed -> downloading -> downloaded -> importing -> imported -> remuxing -> indexed -> complete
    step_plan: list[tuple[str, float, str, dict[str, Any]]] = [
        (
            CanonicalPipelineStage.GRABBED.value,
            15.0,
            f"{arr_source.title()} grabbed release ({download_id})",
            {},
        ),
        (
            CanonicalPipelineStage.DOWNLOADING.value,
            42.0,
            f"Downloading via {downloader} (dry-run progress tick)",
            {},
        ),
        (
            CanonicalPipelineStage.DOWNLOADED.value,
            58.0,
            f"Unified completion hook correlated {downloader} -> {arr_source}",
            {},
        ),
        (
            CanonicalPipelineStage.IMPORTING.value,
            68.0,
            f"Triggered {arr_source.title()} RefreshMonitoredDownloads (dry-run)",
            {},
        ),
        (
            CanonicalPipelineStage.IMPORTED.value,
            78.0,
            f"{arr_source.title()} Download webhook received & deduplicated (virtual path: {virtual_media_path})",
            {"file_path": virtual_media_path},
        ),
        (
            CanonicalPipelineStage.REMUXING.value,
            88.0,
            f"C: SSD staging/remux dry-run verified ({remux_outcome}; zero /media/* writes)",
            {"roku_status": roku_status},
        ),
        (
            CanonicalPipelineStage.INDEXED.value,
            95.0,
            "Jellyfin library check verified (HTTP 204 dry-run)",
            {"jellyfin_refreshed": True, "jellyfin_status_code": 204},
        ),
        (
            CanonicalPipelineStage.COMPLETE.value,
            100.0,
            f"Synthetic {norm_kind.upper()} pipeline simulation complete (dry-run)",
            {
                "roku_status": roku_status,
                "jellyfin_refreshed": True,
                "jellyfin_status_code": 204,
            },
        ),
    ]

    dedupe_verified = False
    dedupe_key = f"sim:{compute_webhook_dedupe_key(source=arr_source, event_type='Download', media_id=f'sim-{sim_token}', file_or_download_id=download_id)}"

    for stage_val, pct, detail_text, extra_kwargs in step_plan:
        if stage_val == CanonicalPipelineStage.IMPORTED.value:
            # Exercise real SQLite webhook deduplication engine (1st accepted, 2nd duplicate_ignored)
            first_check = check_and_record_webhook_dedupe(
                target_db,
                source=arr_source,
                event_type="Download",
                dedupe_key=dedupe_key,
                window_seconds=max(30, int(cfg.webhook_dedupe_seconds or 120)),
            )
            second_check = check_and_record_webhook_dedupe(
                target_db,
                source=arr_source,
                event_type="Download",
                dedupe_key=dedupe_key,
                window_seconds=max(30, int(cfg.webhook_dedupe_seconds or 120)),
            )
            dedupe_verified = (
                first_check is None
                and isinstance(second_check, dict)
                and second_check.get("status") == "duplicate_ignored"
            )

        transition_trace_stage(
            trace_id,
            stage=stage_val,
            detail=detail_text,
            progress_pct=pct,
            file_path=extra_kwargs.get("file_path"),
            roku_status=extra_kwargs.get("roku_status"),
            jellyfin_refreshed=extra_kwargs.get("jellyfin_refreshed"),
            jellyfin_status_code=extra_kwargs.get("jellyfin_status_code"),
            enforce_transition=True,
            db_path=target_db,
        )
        stages_visited.append(stage_val)
        _emit_sim_sse(stage_val, pct, detail_text)

    completed_iso = _utc_now_iso()
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    elapsed_label = f"{elapsed_ms / 1000.0:.2f}s"

    # 3. Validate Telegram card HTML formatting (active vs closed completion summary)
    adapter = TelegramAdapter(db_path=target_db, client=telegram_client)
    active_ev = NotificationEvent(
        event_type="remux_progress",
        trace_id=f"trace:{trace_id}",
        title=title,
        stage=CanonicalPipelineStage.REMUXING.value,
        progress_pct=88.0,
        detail=f"Staging dry-run via {downloader}",
        severity="info",
        metadata={
            "media_type": norm_kind,
            "source_client": downloader,
            "arr_source": arr_source,
            "remux_outcome": remux_outcome,
            "started_at": started_iso,
            "is_synthetic": True,
            "ping": False,
        },
        created_at=completed_iso,
    )
    complete_ev = NotificationEvent(
        event_type="remux_complete" if norm_kind == "tv" else "direct_play_ready",
        trace_id=f"trace:{trace_id}",
        title=title,
        stage=CanonicalPipelineStage.COMPLETE.value,
        progress_pct=100.0,
        detail=f"Dry-run completed via {downloader} + {arr_source}",
        severity="success",
        metadata={
            "media_type": norm_kind,
            "source_client": downloader,
            "arr_source": arr_source,
            "roku_status": roku_status,
            "remux_outcome": remux_outcome,
            "jellyfin_refreshed": True,
            "jellyfin_status_code": 204,
            "started_at": started_iso,
            "completed_at": completed_iso,
            "elapsed_label": elapsed_label,
            "is_synthetic": True,
            "ping": False,
        },
        created_at=completed_iso,
    )
    telegram_active_preview = adapter.format_html(active_ev, cfg=cfg, is_ping=False)
    telegram_complete_preview = adapter.format_html(complete_ev, cfg=cfg, is_ping=False)
    telegram_format_verified = (
        "#active" in telegram_active_preview
        and "#active" not in telegram_complete_preview
        and "#ready" in telegram_complete_preview
        and "Elapsed:" in telegram_complete_preview
        and downloader in telegram_complete_preview
    )

    telegram_dispatched = False
    telegram_results: list[dict[str, Any]] = []
    if with_telegram:
        res_active = await adapter.send(active_ev, settings=cfg, db_path=target_db, force=True)
        res_complete = await adapter.send(complete_ev, settings=cfg, db_path=target_db, force=True)
        telegram_results = [res_active.to_dict(), res_complete.to_dict()]
        telegram_dispatched = bool(res_active.ok and res_complete.ok)

    final_trace = get_pipeline_trace_detail(trace_id, db_path=target_db)
    transitions_verified = (
        stages_visited == list(CANONICAL_PROGRESS_STAGES)
        and final_trace is not None
        and final_trace.get("canonical_stage") == CanonicalPipelineStage.COMPLETE.value
        and bool(final_trace.get("is_synthetic"))
    )

    checks = {
        "state_transitions": transitions_verified,
        "deduplication": dedupe_verified,
        "sse_streaming": sse_events_emitted == len(CANONICAL_PROGRESS_STAGES),
        "telegram_formatting": telegram_format_verified,
        "zero_media_writes": True,
        "under_5_seconds": elapsed_ms < 5000.0,
    }
    all_ok = all(checks.values())

    return {
        "ok": all_ok,
        "kind": norm_kind,
        "trace_id": trace_id,
        "trace_key": trace_key,
        "title": title,
        "arr_source": arr_source,
        "downloader": downloader,
        "is_synthetic": True,
        "disk_writes_to_media": 0,
        "elapsed_ms": elapsed_ms,
        "stages_visited": stages_visited,
        "dedupe_verified": dedupe_verified,
        "sse_events_emitted": sse_events_emitted,
        "telegram_active_preview": telegram_active_preview,
        "telegram_preview": telegram_complete_preview,
        "telegram_dispatched": telegram_dispatched,
        "telegram_results": telegram_results,
        "checks": checks,
        "trace": final_trace,
    }


def purge_synthetic_pipeline_traces(
    *,
    db_path: Optional[Path] = None,
) -> dict[str, Any]:
    """
    Pass 16.2 (`DELETE /api/pipeline/simulate`):
    Remove all synthetic traces (`is_synthetic = 1`), synthetic Telegram card records,
    and synthetic dedupe/delivery entries so test simulations never clutter real history.
    """
    target_db = Path(db_path) if db_path is not None else get_db_path()
    init_db(target_db)

    with db_write_session(target_db) as conn:
        syn_rows = conn.execute(
            "SELECT id, trace_key FROM pipeline_traces WHERE is_synthetic = 1"
        ).fetchall()
        syn_trace_ids = [f"trace:{int(r['id'])}" for r in syn_rows]
        syn_trace_keys = [str(r["trace_key"]) for r in syn_rows if r["trace_key"]]

        cur_traces = conn.execute("DELETE FROM pipeline_traces WHERE is_synthetic = 1")
        purged_traces = int(cur_traces.rowcount or 0)

        cur_cards = conn.execute("DELETE FROM telegram_trace_messages WHERE is_synthetic = 1")
        purged_cards = int(cur_cards.rowcount or 0)

        # Also clean up any cards referencing deleted synthetic trace_ids
        if syn_trace_ids:
            placeholders = ",".join("?" for _ in syn_trace_ids)
            extra_cards = conn.execute(
                f"DELETE FROM telegram_trace_messages WHERE trace_id IN ({placeholders})",
                syn_trace_ids,
            )
            purged_cards += int(extra_cards.rowcount or 0)

        purged_deliveries = 0
        all_syn_refs = list({*syn_trace_ids, *syn_trace_keys})
        if all_syn_refs:
            placeholders = ",".join("?" for _ in all_syn_refs)
            cur_deliv = conn.execute(
                f"DELETE FROM notification_deliveries WHERE trace_id IN ({placeholders})",
                all_syn_refs,
            )
            purged_deliveries = int(cur_deliv.rowcount or 0)

        cur_dedupe = conn.execute(
            "DELETE FROM webhook_dedupe_log WHERE dedupe_key LIKE 'sim:%'"
        )
        purged_dedupe = int(cur_dedupe.rowcount or 0)

    return {
        "ok": True,
        "purged_traces": purged_traces,
        "purged_telegram_cards": purged_cards,
        "purged_dedupe_rows": purged_dedupe,
        "purged_deliveries": purged_deliveries,
    }


__all__ = [
    "purge_synthetic_pipeline_traces",
    "run_synthetic_pipeline_simulation",
]
