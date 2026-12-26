"""
MM Pass 10 — Automated Backend Regression Suite.

Covers core safety invariants introduced across Passes 7–9:
  1. `_unwrap_tag_value()` tag serialization guard (single/nested/JSON/plain/int/malformed)
  2. `batch_approve_proposals()` with `min_confidence=0` approving all pending candidates
  3. Startup orphaned `in_progress` batch recovery (`status -> 'interrupted'`)
  4. `check_file_nonzero_slices()` intact vs. zero-tailed/sparse corrupt file detection
  5. `get_auto_wipe_backup_pref()` / `set_auto_wipe_backup_pref()` persistence round-trip
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from backend import video_worker  # noqa: E402
from backend.db import db_session, init_db  # noqa: E402
from backend.music_writer import unwrap_tag_value  # noqa: E402
from backend.proposals import batch_approve_proposals  # noqa: E402
from backend.rollback import _unwrap_tag_value, recover_orphaned_batches  # noqa: E402
from backend.video_auditor import check_file_nonzero_slices  # noqa: E402


# ---------------------------------------------------------------------------
# 1. _unwrap_tag_value() — Tag Serialization Guard
# ---------------------------------------------------------------------------


class TestUnwrapTagValue:
    def test_alias_identity(self):
        assert _unwrap_tag_value is unwrap_tag_value

    def test_single_diff_dict_variants(self):
        assert _unwrap_tag_value({"from": "Pink Floydd", "to": "Pink Floyd"}) == "Pink Floyd"
        assert _unwrap_tag_value({"value": "Dark Side of the Moon"}) == "Dark Side of the Moon"
        assert _unwrap_tag_value({"target": "1973"}) == "1973"

    def test_deeply_nested_stringified_python_dicts(self):
        nested_2 = "{'from': 'Old', 'to': \"{'from': 'Mid', 'to': 'Canonical Artist'}\"}"
        assert _unwrap_tag_value(nested_2) == "Canonical Artist"

        deep = "Clean Album Title"
        for step in range(6):
            deep = repr({"from": f"Dirty {step}", "to": deep})
        assert _unwrap_tag_value(deep) == "Clean Album Title"

    def test_json_dict_strings_and_mixed_nesting(self):
        json_single = json.dumps({"from": "AC/DC (Live)", "to": "AC/DC"})
        assert _unwrap_tag_value(json_single) == "AC/DC"

        inner_json = json.dumps({"from": "Stage 1", "to": "Miles Davis"})
        mixed_nested = repr({"from": "Stage 0", "to": inner_json})
        assert _unwrap_tag_value(mixed_nested) == "Miles Davis"

    def test_plain_strings_and_integers(self):
        assert _unwrap_tag_value("Daft Punk") == "Daft Punk"
        assert _unwrap_tag_value("Discovery (2001)") == "Discovery (2001)"
        assert _unwrap_tag_value("") == ""
        assert _unwrap_tag_value(1997) == 1997
        assert _unwrap_tag_value(1) == 1
        assert _unwrap_tag_value(0) == 0
        assert _unwrap_tag_value(None) is None

    def test_malformed_dicts_and_non_scalar_values_rejected(self):
        # Raw dict without to/value/target must return None (never stringified)
        assert _unwrap_tag_value({"artist": "Tool", "album": "Lateralus"}) is None
        assert _unwrap_tag_value({}) is None
        # Lists/tuples/sets must return None
        assert _unwrap_tag_value(["Track A", "Track B"]) is None
        # Broken / unparseable diff-dict string must return None
        assert _unwrap_tag_value("{'from': 'Bad', 'to': [unclosed}") is None
        assert _unwrap_tag_value('{"from": "A", "to": ???}') is None
        # Dict whose `to` points to another malformed dict must return None
        assert _unwrap_tag_value({"from": "A", "to": {"unexpected": "payload"}}) is None


# ---------------------------------------------------------------------------
# 2. batch_approve_proposals() with min_confidence=0
# ---------------------------------------------------------------------------


def _seed_proposal(
    conn,
    *,
    kind: str,
    entity_key: str,
    status: str,
    summary: str,
    confidence_score: float,
    batch_eligible: int,
    target_album_artist: str = "Radiohead",
    source_variants: list[str] | None = None,
) -> int:
    now = "2026-01-01T00:00:00Z"
    meta = json.dumps({"source_variants": source_variants or ["radiohead"]})
    cur = conn.execute(
        """
        INSERT INTO proposals (
            kind, entity_key, status, summary, confidence_score,
            provenance_chips_json, target_album_artist, target_album,
            target_year, batch_eligible, metadata_json, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, '[]', ?, 'OK Computer', 1997, ?, ?, ?, ?)
        """,
        (
            kind,
            entity_key,
            status,
            summary,
            confidence_score,
            target_album_artist,
            batch_eligible,
            meta,
            now,
            now,
        ),
    )
    return int(cur.lastrowid)


def test_batch_approve_proposals_min_confidence_zero_approves_all_pending(tmp_path: Path):
    db_path = tmp_path / "media_medic.db"
    init_db(db_path)

    with db_session(db_path) as conn:
        p_high = _seed_proposal(
            conn,
            kind="artist_normalization",
            entity_key="art:1",
            status="pending",
            summary="Normalize radiohead -> Radiohead",
            confidence_score=98.0,
            batch_eligible=1,
            source_variants=["radiohead"],
        )
        p_mid = _seed_proposal(
            conn,
            kind="album_consolidation",
            entity_key="alb:2",
            status="pending",
            summary="Consolidate OK Computer discs",
            confidence_score=74.0,
            batch_eligible=0,
        )
        p_low = _seed_proposal(
            conn,
            kind="artist_normalization",
            entity_key="art:3",
            status="pending",
            summary="Merge low-confidence spelling variant",
            confidence_score=15.0,
            batch_eligible=0,
            target_album_artist="Björk",
            source_variants=["Bjork"],
        )
        p_skipped = _seed_proposal(
            conn,
            kind="artist_normalization",
            entity_key="art:4",
            status="skipped",
            summary="Already skipped proposal",
            confidence_score=99.0,
            batch_eligible=1,
        )

        # Confirm strict default (min_confidence=95) leaves non-eligible/low-confidence pending
        strict_res = batch_approve_proposals(conn, min_confidence=95.0)
        assert strict_res.approved_ids == [p_high]
        assert strict_res.approved_count == 1
        assert strict_res.skipped_ineligible_count == 2
        assert strict_res.counts.pending == 2
        assert strict_res.counts.approved == 1

        # Confirm min_confidence=0 approves ALL remaining pending candidates regardless of score/flag
        all_res = batch_approve_proposals(conn, min_confidence=0)
        assert set(all_res.approved_ids) == {p_mid, p_low}
        assert all_res.approved_count == 2
        assert all_res.skipped_ineligible_count == 0
        assert all_res.counts.pending == 0
        assert all_res.counts.approved == 3
        assert all_res.counts.skipped == 1

        # Skipped row must remain untouched
        skipped_status = conn.execute(
            "SELECT status FROM proposals WHERE id = ?", (p_skipped,)
        ).fetchone()["status"]
        assert skipped_status == "skipped"


# ---------------------------------------------------------------------------
# 3. Startup Orphaned `in_progress` Batch Recovery
# ---------------------------------------------------------------------------


def test_startup_recover_orphaned_in_progress_batches(tmp_path: Path):
    db_path = tmp_path / "media_medic.db"
    init_db(db_path)

    now = "2026-01-01T00:00:00Z"
    with db_session(db_path) as conn:
        cur1 = conn.execute(
            """
            INSERT INTO music_rollback_batches (
                status, started_at, total_items, processed_items, succeeded_items, failed_items
            ) VALUES ('in_progress', ?, 20, 7, 7, 0)
            """,
            (now,),
        )
        orphaned_music_id = int(cur1.lastrowid)

        cur2 = conn.execute(
            """
            INSERT INTO music_rollback_batches (
                status, started_at, completed_at, total_items, processed_items, succeeded_items, failed_items
            ) VALUES ('completed', ?, ?, 10, 10, 10, 0)
            """,
            (now, now),
        )
        completed_music_id = int(cur2.lastrowid)

        cur3 = conn.execute(
            """
            INSERT INTO execution_batches (
                status, started_at, total_items, succeeded_items, failed_items
            ) VALUES ('in_progress', ?, 12, 4, 1)
            """,
            (now,),
        )
        orphaned_exec_id = int(cur3.lastrowid)

    report = recover_orphaned_batches(db_path=db_path)
    assert report["music_batches_recovered"] == 1
    assert report["execution_batches_recovered"] == 1
    assert report["total_recovered"] == 2

    with db_session(db_path) as conn:
        m_orphan = conn.execute(
            "SELECT status, completed_at, error_message FROM music_rollback_batches WHERE id = ?",
            (orphaned_music_id,),
        ).fetchone()
        assert m_orphan["status"] == "interrupted"
        assert m_orphan["completed_at"] is not None
        assert "7/20" in (m_orphan["error_message"] or "")

        m_done = conn.execute(
            "SELECT status FROM music_rollback_batches WHERE id = ?",
            (completed_music_id,),
        ).fetchone()
        assert m_done["status"] == "completed"

        e_orphan = conn.execute(
            "SELECT status, completed_at, error_message FROM execution_batches WHERE id = ?",
            (orphaned_exec_id,),
        ).fetchone()
        assert e_orphan["status"] == "interrupted"
        assert e_orphan["completed_at"] is not None
        assert "5/12" in (e_orphan["error_message"] or "")


# ---------------------------------------------------------------------------
# 4. check_file_nonzero_slices() — Intact vs. Zero-Tailed / Sparse Corrupt Files
# ---------------------------------------------------------------------------


class TestCheckFileNonzeroSlices:
    def test_intact_binary_file_returns_true(self, tmp_path: Path):
        intact = tmp_path / "intact_movie.mkv"
        # 256 KB of deterministic non-zero payload
        pattern = bytes(range(1, 256))  # strictly non-zero bytes
        intact.write_bytes(pattern * ((256 * 1024) // len(pattern) + 1))

        ok, bad_offset = check_file_nonzero_slices(intact)
        assert ok is True
        assert bad_offset is None

    def test_small_intact_file_returns_true(self, tmp_path: Path):
        small = tmp_path / "small.mkv"
        small.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x42" * 512)

        ok, bad_offset = check_file_nonzero_slices(small)
        assert ok is True
        assert bad_offset is None

    def test_zero_tailed_corrupt_file_returns_false_with_offset(self, tmp_path: Path):
        corrupt = tmp_path / "zero_tailed.mkv"
        # Valid non-zero header in first 25%, followed by 75% zero-fill corruption
        header = b"\x55\xaa" * (32 * 1024)  # 64 KB non-zero
        zero_tail = b"\x00" * (192 * 1024)  # 192 KB zero-filled tail
        corrupt.write_bytes(header + zero_tail)

        ok, bad_offset = check_file_nonzero_slices(corrupt)
        assert ok is False
        assert isinstance(bad_offset, int)
        assert bad_offset >= len(header)

    def test_sparse_zero_hole_in_middle_returns_false_with_offset(self, tmp_path: Path):
        sparse = tmp_path / "sparse_hole.mkv"
        # 512 KB file with a 128 KB zeroed hole across the middle (40%..65%)
        chunk_ok = b"\xab" * (192 * 1024)
        chunk_zero = b"\x00" * (128 * 1024)
        sparse.write_bytes(chunk_ok + chunk_zero + chunk_ok)

        ok, bad_offset = check_file_nonzero_slices(sparse)
        assert ok is False
        assert isinstance(bad_offset, int)
        assert len(chunk_ok) <= bad_offset < len(chunk_ok) + len(chunk_zero)

    def test_empty_and_missing_files_return_false_zero(self, tmp_path: Path):
        empty = tmp_path / "empty.mkv"
        empty.write_bytes(b"")
        assert check_file_nonzero_slices(empty) == (False, 0)
        assert check_file_nonzero_slices(tmp_path / "does_not_exist.mkv") == (False, 0)


# ---------------------------------------------------------------------------
# 5. get_auto_wipe_backup_pref() / set_auto_wipe_backup_pref() Round-Trip
# ---------------------------------------------------------------------------


def test_auto_wipe_backup_pref_persistence_round_trip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    prefs_file = tmp_path / "video_swap_prefs.json"
    monkeypatch.setattr(video_worker, "VIDEO_SWAP_PREFS_PATH", prefs_file)

    # Default before file creation must be safe opt-in False
    assert video_worker.get_auto_wipe_backup_pref() is False

    # Enable and verify on-disk persistence + read-back
    res_true = video_worker.set_auto_wipe_backup_pref(True)
    assert res_true["auto_wipe_swap_backups"] is True
    assert res_true["auto_wipe_backup_after_swap"] is True
    assert prefs_file.is_file()
    persisted = json.loads(prefs_file.read_text(encoding="utf-8"))
    assert persisted["auto_wipe_swap_backups"] is True
    assert video_worker.get_auto_wipe_backup_pref() is True

    # Disable and verify round-trip back to False
    res_false = video_worker.set_auto_wipe_backup_pref(False)
    assert res_false["auto_wipe_swap_backups"] is False
    assert video_worker.get_auto_wipe_backup_pref() is False

    # Malformed JSON must fail closed (False) rather than raising
    prefs_file.write_text("{not-valid-json", encoding="utf-8")
    assert video_worker.get_auto_wipe_backup_pref() is False
