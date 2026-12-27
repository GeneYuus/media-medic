from __future__ import annotations

import json
import struct
import tempfile
import unittest
from pathlib import Path
from typing import Optional

from backend.db import db_session, db_write_session, init_db
from backend.folder_classifier import FolderRole
from backend.music_auditor import (
    compute_finding_state_hash_for_row,
    dismiss_music_audit_finding,
    has_effective_tag_diff,
    is_artist_extension_of_album_artist,
    is_audio_or_audio_appledouble,
    is_catalog_or_date_in_aa,
    is_tag_writable_finding,
    list_music_audit_findings,
    run_music_audit,
)
from backend.music_sovereignty import scan_music_sovereignty
from backend.music_writer import write_audio_tags
from backend.rollback import (
    _resolve_music_apply_work_items_detailed,
    create_music_apply_batch,
    start_music_apply_job,
)


def _make_minimal_mp3(path: Path) -> None:
    """Create a tiny valid MP3 frame payload (MPEG1 Layer3 128kbps 44.1kHz) on disk."""
    path.parent.mkdir(parents=True, exist_ok=True)
    # Minimal valid MPEG1 Layer III frame (417 bytes at 128kbps/44.1kHz) repeated twice
    frame = b"\xff\xfb\x90\x00" + (b"\x00" * 413)
    path.write_bytes(frame * 2)


def _make_minimal_flac(path: Path) -> None:
    """Create a tiny structurally valid FLAC file with a STREAMINFO block."""
    path.parent.mkdir(parents=True, exist_ok=True)
    streaminfo = bytearray(34)
    struct.pack_into(">HH", streaminfo, 0, 4096, 4096)
    # 44100 Hz, 2 channels, 16 bps
    sr_ch_bps = (44100 << 44) | (1 << 41) | (15 << 36)
    streaminfo[10:18] = sr_ch_bps.to_bytes(8, "big")
    hdr = bytes([0x80, 0x00, 0x00, 34])
    path.write_bytes(b"fLaC" + hdr + bytes(streaminfo))


def _seed_folder(
    conn,
    *,
    rel_path: str,
    abs_path: str,
    role: str = FolderRole.ALBUM_ROOT.value,
    parent_rel_path: Optional[str] = None,
    cluster_root_rel_path: Optional[str] = None,
    parsed_artist: Optional[str] = None,
    parsed_album: Optional[str] = None,
    parsed_year: Optional[int] = None,
    catalog_id: Optional[str] = None,
    appledouble_files: Optional[list[str]] = None,
) -> int:
    folder_name = Path(rel_path).name if rel_path != "." else "music"
    cur = conn.execute(
        """
        INSERT INTO music_folders (
            rel_path, abs_path, parent_rel_path, folder_name, role,
            cluster_root_rel_path, parsed_artist, parsed_album, parsed_year,
            catalog_id, appledouble_files_json, scanned_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '2026-01-01T00:00:00Z')
        """,
        (
            rel_path,
            abs_path,
            parent_rel_path,
            folder_name,
            role,
            cluster_root_rel_path or rel_path,
            parsed_artist,
            parsed_album,
            parsed_year,
            catalog_id,
            json.dumps(appledouble_files or []),
        ),
    )
    return int(cur.lastrowid)


def _seed_track(
    conn,
    *,
    folder_id: int,
    cluster_root_rel_path: str,
    rel_path: str,
    abs_path: str,
    artist: Optional[str] = None,
    album_artist: Optional[str] = None,
    album: Optional[str] = None,
    title: Optional[str] = None,
    track_no: Optional[int] = 1,
    disc_no: Optional[int] = 1,
    year: Optional[int] = None,
    bitrate: Optional[int] = 320000,
    header_error: Optional[str] = None,
) -> int:
    fname = Path(abs_path).name
    ext = Path(abs_path).suffix.lstrip(".").lower() or "flac"
    cur = conn.execute(
        """
        INSERT INTO music_tracks (
            folder_id, cluster_root_rel_path, path, rel_path, filename, format,
            artist, album_artist, album, title, track_no, disc_no, year,
            bitrate, header_error, mtime, file_size, scanned_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1700000000.0, 4096, '2026-01-01T00:00:00Z')
        """,
        (
            folder_id,
            cluster_root_rel_path,
            abs_path,
            rel_path,
            fname,
            ext,
            artist,
            album_artist,
            album,
            title,
            track_no,
            disc_no,
            year,
            bitrate,
            header_error,
        ),
    )
    return int(cur.lastrowid)


class TestAuditorRecurringBugFixes(unittest.TestCase):
    # ------------------------------------------------------------------
    # Fix 1: is_catalog_or_date_in_aa() tautology & universal no-op guard
    # ------------------------------------------------------------------
    def test_hyphenated_artists_not_flagged_as_catalog_or_date(self) -> None:
        clean_names = [
            ("TQ - 1", "Urban Anthology"),
            ("Evans - LaFaro - Motian", "Sunday at the Village Vanguard"),
            ("Bruno Walter - Columbia Symphony Orchestra", "Beethoven Symphony No. 6"),
            ("John Coltrane - Johnny Hartman", "John Coltrane and Johnny Hartman"),
        ]
        for aa, album in clean_names:
            flagged, reason = is_catalog_or_date_in_aa(aa, album=album, parsed_album=album)
            self.assertFalse(
                flagged,
                msg=f"Legitimate hyphenated artist '{aa}' was falsely flagged: {reason}",
            )

        polluted_cases = [
            ("Santana - Abraxas - DVD-A", "Abraxas"),
            ("Miles Davis - Kind of Blue", "Kind of Blue"),
            ("Nu Moon \u2013 Dark Matter", "Dark Matter"),
            ("(GLR035) - Artemis", "Elysian Fields"),
            ("GLR019 - PFM", "One & Only"),
            ("2021-05-12 - Live Set", "Live Set"),
            ("Artist - 1973 - Live in Tokyo", "Live in Tokyo"),
            ("Pink Floyd - Wish You Were Here [FLAC]", "Wish You Were Here"),
        ]
        for aa, album in polluted_cases:
            flagged, _reason = is_catalog_or_date_in_aa(aa, album=album, parsed_album=album)
            self.assertTrue(
                flagged,
                msg=f"Polluted album_artist '{aa}' (album='{album}') should have been flagged",
            )

    def test_hyphenated_ensembles_and_universal_noop_guard_in_audit(self) -> None:
        self.assertFalse(
            has_effective_tag_diff(
                {
                    "album_artist": {"from": ["TQ - 1"], "to": "TQ - 1"},
                    "album": {"from": "Album", "to": "Album"},
                }
            )
        )
        self.assertTrue(
            has_effective_tag_diff(
                {
                    "album_artist": {"from": ["(missing)"], "to": "TQ - 1"},
                }
            )
        )
        self.assertTrue(
            has_effective_tag_diff(
                {
                    "album_artist": {"from": ["Old Artist"], "to": "New Artist"},
                    "album": {"from": "Same Album", "to": "Same Album"},
                }
            )
        )

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "noop_guard.db"
            root = Path(tmp) / "music"
            init_db(db_path)

            with db_write_session(db_path) as conn:
                # Legitimate hyphenated artists/ensembles must emit ZERO findings
                for rel_p, art, alb in [
                    ("TQ - 1/First Album", "TQ - 1", "First Album"),
                    ("Evans - LaFaro - Motian/Waltz for Debby", "Evans - LaFaro - Motian", "Waltz for Debby"),
                    (
                        "Bruno Walter - Columbia Symphony Orchestra/Mahler Symphony No. 9",
                        "Bruno Walter - Columbia Symphony Orchestra",
                        "Mahler Symphony No. 9",
                    ),
                ]:
                    fid = _seed_folder(
                        conn,
                        rel_path=rel_p,
                        abs_path=(root / rel_p).as_posix(),
                        parent_rel_path=art,
                        parsed_artist=art,
                        parsed_album=alb,
                    )
                    _seed_track(
                        conn,
                        folder_id=fid,
                        cluster_root_rel_path=rel_p,
                        rel_path=f"{rel_p}/01 Track.flac",
                        abs_path=(root / rel_p / "01 Track.flac").as_posix(),
                        artist=art,
                        album_artist=art,
                        album=alb,
                        title="Track",
                    )

                # Universal no-op guard test: even if AA looks polluted (e.g. contains year/format),
                # if proposed_aa == current AA and proposed_album == current album, NO finding is emitted!
                rel_noop = "Studio 1973 - 24-96/Session"
                fid_noop = _seed_folder(
                    conn,
                    rel_path=rel_noop,
                    abs_path=(root / rel_noop).as_posix(),
                    parent_rel_path="Studio 1973 - 24-96",
                    parsed_artist="Studio 1973 - 24-96",
                    parsed_album="Session",
                )
                _seed_track(
                    conn,
                    folder_id=fid_noop,
                    cluster_root_rel_path=rel_noop,
                    rel_path=f"{rel_noop}/01 Take.flac",
                    abs_path=(root / rel_noop / "01 Take.flac").as_posix(),
                    artist="Studio 1973 - 24-96",
                    album_artist="Studio 1973 - 24-96",
                    album="Session",
                    title="Take",
                )

            summary = run_music_audit(db_path=db_path)
            self.assertEqual(summary["total_open"], 0)
            self.assertEqual(summary["by_code"]["CATALOG_OR_DATE_IN_AA"], 0)

    # ------------------------------------------------------------------
    # Fix 2: SINGLE_ARTIST_AA_MISMATCH guest/ensemble suffix preservation
    # ------------------------------------------------------------------
    def test_single_artist_aa_mismatch_preserves_guest_and_ensemble_extensions(self) -> None:
        valid_extensions = [
            ("Bob Dylan", "Bob Dylan feat. Johnny Cash"),
            ("Herbie Hancock", "Herbie Hancock featuring Wayne Shorter"),
            ("Miles Davis", "Miles Davis ft. John Coltrane"),
            ("Chick Corea", "Chick Corea with Gary Burton"),
            ("Thelonious Monk", "Thelonious Monk & Company"),
            ("Thelonious Monk", "Thelonious Monk & Co."),
            ("Bill Evans", "Bill Evans Trio"),
            ("Miles Davis", "Miles Davis Quintet"),
            ("Dave Brubeck", "Dave Brubeck Quartet"),
            ("Duke Ellington", "Duke Ellington Big Band"),
            ("Bruno Walter", "Bruno Walter Symphony Orchestra"),
        ]
        for aa, track_artist in valid_extensions:
            self.assertTrue(
                is_artist_extension_of_album_artist(aa, track_artist),
                msg=f"Expected '{track_artist}' to be recognized as extension of '{aa}'",
            )

        invalid_pairs = [
            ("DJ DB", "PFM"),
            ("Source Direct", "MAKOTO"),
            ("Various Artists", "The Police"),
            ("Odyssey", "Blame"),
            ("Bill", "Billy Joel"),
        ]
        for aa, track_artist in invalid_pairs:
            self.assertFalse(
                is_artist_extension_of_album_artist(aa, track_artist),
                msg=f"Expected '{track_artist}' NOT to be treated as extension of '{aa}'",
            )

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "guest_ensemble.db"
            root = Path(tmp) / "music"
            init_db(db_path)

            with db_write_session(db_path) as conn:
                # Should produce ZERO findings
                for idx, (aa, art) in enumerate(valid_extensions, start=1):
                    rel_p = f"{aa}/Album {idx}"
                    fid = _seed_folder(
                        conn,
                        rel_path=rel_p,
                        abs_path=(root / rel_p).as_posix(),
                        parent_rel_path=aa,
                        parsed_artist=aa,
                        parsed_album=f"Album {idx}",
                    )
                    _seed_track(
                        conn,
                        folder_id=fid,
                        cluster_root_rel_path=rel_p,
                        rel_path=f"{rel_p}/01 Song.flac",
                        abs_path=(root / rel_p / "01 Song.flac").as_posix(),
                        artist=art,
                        album_artist=aa,
                        album=f"Album {idx}",
                        title="Song",
                    )

                # Genuine mismatch MUST still trigger SINGLE_ARTIST_AA_MISMATCH
                rel_bad = "PFM/One & Only"
                fid_bad = _seed_folder(
                    conn,
                    rel_path=rel_bad,
                    abs_path=(root / rel_bad).as_posix(),
                    parent_rel_path="PFM",
                    parsed_artist="PFM",
                    parsed_album="One & Only",
                )
                _seed_track(
                    conn,
                    folder_id=fid_bad,
                    cluster_root_rel_path=rel_bad,
                    rel_path=f"{rel_bad}/01 One & Only.flac",
                    abs_path=(root / rel_bad / "01 One & Only.flac").as_posix(),
                    artist="PFM",
                    album_artist="DJ DB",
                    album="One & Only",
                    title="One & Only",
                )

            summary = run_music_audit(db_path=db_path)
            self.assertEqual(summary["by_code"]["SINGLE_ARTIST_AA_MISMATCH"], 1)
            open_items = list_music_audit_findings(
                db_path=db_path, code="SINGLE_ARTIST_AA_MISMATCH", status="open"
            )["items"]
            self.assertEqual(len(open_items), 1)
            self.assertEqual(open_items[0]["folder_rel_path"], rel_bad)
            self.assertEqual(open_items[0]["proposed_diff"]["album_artist"]["to"], "PFM")

    # ------------------------------------------------------------------
    # Fix 3: Ignore DAW/project sidecars (.ptx/.wfm) & exclude non-tag-writable
    #        findings from auto-apply tag batches
    # ------------------------------------------------------------------
    def test_daw_sidecars_ignored_and_non_writable_excluded_from_apply_batches(self) -> None:
        self.assertFalse(is_audio_or_audio_appledouble("Session.ptx"))
        self.assertFalse(is_audio_or_audio_appledouble("._Session.ptx"))
        self.assertFalse(is_audio_or_audio_appledouble("Waveform.wfm"))
        self.assertFalse(is_audio_or_audio_appledouble("._Waveform.wfm"))
        self.assertFalse(is_audio_or_audio_appledouble("._cover.jpg"))
        self.assertTrue(is_audio_or_audio_appledouble("._01 Track.mp3"))
        self.assertTrue(is_audio_or_audio_appledouble("01 Track.flac"))

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "sidecars_and_batches.db"
            root = Path(tmp) / "music"
            init_db(db_path)

            # Create a real writable FLAC file for the one tag-writable finding
            fix_dir = root / "PFM" / "Western"
            fix_file = fix_dir / "01 Western.flac"
            _make_minimal_flac(fix_file)
            write_audio_tags(
                fix_file,
                {
                    "artist": "PFM",
                    "album_artist": "DJ DB",
                    "album": "Western",
                    "title": "Western",
                },
            )

            daw_dir = root / "Producer" / "Studio Project"
            daw_dir.mkdir(parents=True, exist_ok=True)
            ptx_file = daw_dir / "Mix.ptx"
            wfm_file = daw_dir / "Mix.wfm"
            corrupt_mp3 = daw_dir / "02 Corrupt.mp3"
            ptx_file.write_bytes(b"protools-session-bytes")
            wfm_file.write_bytes(b"waveform-cache-bytes")
            corrupt_mp3.write_bytes(b"not-a-valid-mp3-header-at-all")

            with db_write_session(db_path) as conn:
                # Folder with DAW AppleDouble sidecars + audio AppleDouble + DAW track rows + corrupt mp3
                rel_daw = "Producer/Studio Project"
                fid_daw = _seed_folder(
                    conn,
                    rel_path=rel_daw,
                    abs_path=daw_dir.as_posix(),
                    parent_rel_path="Producer",
                    parsed_artist="Producer",
                    parsed_album="Studio Project",
                    appledouble_files=["._Mix.ptx", "._Mix.wfm", "._01 Real.mp3"],
                )
                _seed_track(
                    conn,
                    folder_id=fid_daw,
                    cluster_root_rel_path=rel_daw,
                    rel_path=f"{rel_daw}/Mix.ptx",
                    abs_path=ptx_file.as_posix(),
                    bitrate=None,
                    header_error="Unreadable DAW project file",
                )
                _seed_track(
                    conn,
                    folder_id=fid_daw,
                    cluster_root_rel_path=rel_daw,
                    rel_path=f"{rel_daw}/Mix.wfm",
                    abs_path=wfm_file.as_posix(),
                    bitrate=None,
                    header_error="Unreadable waveform cache",
                )
                _seed_track(
                    conn,
                    folder_id=fid_daw,
                    cluster_root_rel_path=rel_daw,
                    rel_path=f"{rel_daw}/._Mix.ptx",
                    abs_path=(daw_dir / "._Mix.ptx").as_posix(),
                    bitrate=None,
                )
                _seed_track(
                    conn,
                    folder_id=fid_daw,
                    cluster_root_rel_path=rel_daw,
                    rel_path=f"{rel_daw}/02 Corrupt.mp3",
                    abs_path=corrupt_mp3.as_posix(),
                    bitrate=None,
                    header_error="can't sync to MPEG frame",
                )

                # Tag-writable SINGLE_ARTIST_AA_MISMATCH folder
                rel_fix = "PFM/Western"
                fid_fix = _seed_folder(
                    conn,
                    rel_path=rel_fix,
                    abs_path=fix_dir.as_posix(),
                    parent_rel_path="PFM",
                    parsed_artist="PFM",
                    parsed_album="Western",
                )
                _seed_track(
                    conn,
                    folder_id=fid_fix,
                    cluster_root_rel_path=rel_fix,
                    rel_path=f"{rel_fix}/01 Western.flac",
                    abs_path=fix_file.as_posix(),
                    artist="PFM",
                    album_artist="DJ DB",
                    album="Western",
                    title="Western",
                )

                # Non-tag-writable CROSS_FOLDER_ALBUM_SPLIT (relocate_files=False)
                for parent, rel_p, aa in [
                    ("Various Artists", "Various Artists/Split Compilation (disc 1)", "Various Artists"),
                    ("Solo Act", "Solo Act/Split Compilation", "Solo Act"),
                ]:
                    f_sp = _seed_folder(
                        conn,
                        rel_path=rel_p,
                        abs_path=(root / rel_p).as_posix(),
                        parent_rel_path=parent,
                        parsed_artist=parent,
                        parsed_album="Split Compilation",
                    )
                    _seed_track(
                        conn,
                        folder_id=f_sp,
                        cluster_root_rel_path=rel_p,
                        rel_path=f"{rel_p}/01 Track.flac",
                        abs_path=(root / rel_p / "01 Track.flac").as_posix(),
                        artist=aa if aa != "Various Artists" else "Guest A",
                        album_artist=aa,
                        album="Split Compilation",
                        title="Track",
                    )

            run_music_audit(db_path=db_path)
            all_open = list_music_audit_findings(db_path=db_path, status="open", page_size=100)["items"]

            # Verify .ptx / .wfm sidecars are completely ignored, while ._01 Real.mp3 & 02 Corrupt.mp3 are caught
            ad_items = [f for f in all_open if f["detector_code"] == "APPLEDOUBLE_OR_CORRUPT"]
            ad_filenames = {f["details"].get("filename") for f in ad_items}
            self.assertIn("._01 Real.mp3", ad_filenames)
            self.assertIn("02 Corrupt.mp3", ad_filenames)
            self.assertNotIn("._Mix.ptx", ad_filenames)
            self.assertNotIn("._Mix.wfm", ad_filenames)
            self.assertNotIn("Mix.ptx", ad_filenames)
            self.assertNotIn("Mix.wfm", ad_filenames)

            cross_items = [f for f in all_open if f["detector_code"] == "CROSS_FOLDER_ALBUM_SPLIT"]
            writable_items = [
                f
                for f in all_open
                if f["detector_code"] == "SINGLE_ARTIST_AA_MISMATCH"
                and f["folder_rel_path"] == rel_fix
            ]
            self.assertEqual(len(cross_items), 1)
            self.assertEqual(len(writable_items), 1)

            # Verify tag_writable metadata flags
            for f in ad_items:
                self.assertFalse(f["tag_writable"])
                self.assertFalse(
                    is_tag_writable_finding(f["detector_code"], f["proposed_diff"], relocate_files=False)
                )
            self.assertFalse(cross_items[0]["tag_writable"])
            self.assertFalse(
                is_tag_writable_finding(
                    cross_items[0]["detector_code"],
                    cross_items[0]["proposed_diff"],
                    relocate_files=False,
                )
            )
            self.assertTrue(writable_items[0]["tag_writable"])

            non_writable_ids = [f["id"] for f in ad_items] + [cross_items[0]["id"]]

            # Attempting to build a batch with ONLY non-tag-writable findings must resolve 0 items and raise ValueError
            with db_session(db_path) as conn:
                work, skips, resolved_fids, _ = _resolve_music_apply_work_items_detailed(
                    conn, finding_ids=non_writable_ids, relocate_files=False
                )
                self.assertEqual(work, [])
                self.assertEqual(skips, [])
                self.assertEqual(resolved_fids, [])

            with self.assertRaises(ValueError):
                create_music_apply_batch(
                    db_path=db_path,
                    finding_ids=non_writable_ids,
                    relocate_files=False,
                    music_root=root,
                    roots=[("music", root)],
                )

            # Applying a MIXED list must execute ONLY the tag-writable finding and leave non-writable ones open
            mixed_ids = [writable_items[0]["id"], *non_writable_ids]
            batch_result = start_music_apply_job(
                db_path=db_path,
                finding_ids=mixed_ids,
                relocate_files=False,
                trigger_jellyfin_refresh_flag=False,
                wait=True,
                music_root=root,
                roots=[("music", root)],
            )
            self.assertEqual(batch_result["status"], "completed")
            self.assertEqual(batch_result["succeeded_items"], 1)
            self.assertEqual(batch_result["finding_ids"], [writable_items[0]["id"]])

            with db_session(db_path) as conn:
                for nid in non_writable_ids:
                    row = conn.execute(
                        "SELECT status FROM music_audit_findings WHERE id = ?", (nid,)
                    ).fetchone()
                    self.assertEqual(row["status"], "open")
                wrow = conn.execute(
                    "SELECT status FROM music_audit_findings WHERE id = ?",
                    (writable_items[0]["id"],),
                ).fetchone()
                self.assertEqual(wrow["status"], "resolved")

    # ------------------------------------------------------------------
    # Fix 4: Full sovereignty rescan preserves dismissed/resolved rows
    #        in-place (same IDs, non-null folder_id/track_id, fingerprint suppression)
    # ------------------------------------------------------------------
    def test_sovereignty_rescan_preserves_dismissed_and_resolved_findings_without_orphaning(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "rescan_preserve.db"
            music_root = Path(tmp) / "music"

            # 1) Folder with AppleDouble audio sidecar + disguised M4A-as-MP3 (track-level finding)
            suspect_dir = music_root / "Suspect Artist" / "Broken Release"
            suspect_dir.mkdir(parents=True)
            (suspect_dir / "._ghost.mp3").write_bytes(b"appledouble")
            (suspect_dir / "01 Disguised.mp3").write_bytes(
                b"\x00\x00\x00\x18ftypM4A \x00\x00\x00\x00M4A isom"
            )

            # 2) Two folders triggering CROSS_FOLDER_ALBUM_SPLIT (multi-folder details without folder_rel_path)
            va_split = music_root / "Various Artists" / "Connectivity! (disc 1)"
            solo_split = music_root / "Mahogany" / "Connectivity!"
            f1 = va_split / "01 Intro.flac"
            f2 = solo_split / "01 Outro.flac"
            _make_minimal_flac(f1)
            _make_minimal_flac(f2)
            write_audio_tags(
                f1,
                {
                    "artist": "Guest Artist",
                    "album_artist": "Various Artists",
                    "album": "Connectivity!",
                    "title": "Intro",
                },
            )
            write_audio_tags(
                f2,
                {
                    "artist": "Mahogany",
                    "album_artist": "Mahogany",
                    "album": "Connectivity!",
                    "title": "Outro",
                },
            )

            # 3) Single-artist folder triggering SINGLE_ARTIST_AA_MISMATCH (to test 'resolved' preservation)
            solo_dir = music_root / "PFM" / "Mysteries"
            f3 = solo_dir / "01 Mysteries.mp3"
            _make_minimal_mp3(f3)
            write_audio_tags(
                f3,
                {
                    "artist": "PFM",
                    "album_artist": "Wrong Label Mate",
                    "album": "Mysteries",
                    "title": "Mysteries",
                },
            )

            init_db(db_path)
            scan_music_sovereignty(music_root=music_root, db_path=db_path)
            run_music_audit(db_path=db_path)

            initial_open = list_music_audit_findings(
                db_path=db_path, status="open", page_size=100
            )["items"]

            ad_finding = next(
                f
                for f in initial_open
                if f["detector_code"] == "APPLEDOUBLE_OR_CORRUPT"
                and f["details"].get("filename") == "._ghost.mp3"
            )
            corrupt_finding = next(
                f
                for f in initial_open
                if f["detector_code"] == "APPLEDOUBLE_OR_CORRUPT"
                and f["details"].get("filename") == "01 Disguised.mp3"
            )
            cross_finding = next(
                f for f in initial_open if f["detector_code"] == "CROSS_FOLDER_ALBUM_SPLIT"
            )
            aa_finding = next(
                f
                for f in initial_open
                if f["detector_code"] == "SINGLE_ARTIST_AA_MISMATCH"
                and f["folder_rel_path"] == "PFM/Mysteries"
            )

            # Dismiss three different finding shapes (folder-level, track-level, multi-folder)
            dismiss_music_audit_finding(
                ad_finding["id"], reason="Keep resource fork", db_path=db_path
            )
            dismiss_music_audit_finding(
                corrupt_finding["id"], reason="Known archived rip", db_path=db_path
            )
            dismiss_music_audit_finding(
                cross_finding["id"], reason="Intentional split editions", db_path=db_path
            )

            # Mark aa_finding as resolved with its state hash pinned
            with db_write_session(db_path) as conn:
                row_aa = conn.execute(
                    "SELECT * FROM music_audit_findings WHERE id = ?",
                    (aa_finding["id"],),
                ).fetchone()
                pinned_hash = (
                    compute_finding_state_hash_for_row(conn, row_aa)
                    or row_aa["state_hash"]
                )
                conn.execute(
                    """
                    UPDATE music_audit_findings
                    SET status = 'resolved',
                        resolved_at = '2026-01-02T00:00:00Z',
                        state_hash = ?,
                        suppressed_state_hash = ?
                    WHERE id = ?
                    """,
                    (pinned_hash, pinned_hash, aa_finding["id"]),
                )

            expected_ids = {
                ad_finding["id"]: ("dismissed", ad_finding["fingerprint"], False),
                corrupt_finding["id"]: ("dismissed", corrupt_finding["fingerprint"], True),
                cross_finding["id"]: ("dismissed", cross_finding["fingerprint"], False),
                aa_finding["id"]: ("resolved", aa_finding["fingerprint"], False),
            }

            # Perform TWO full sovereignty rescans (each runs DELETE FROM music_tracks + music_folders)
            for _ in range(2):
                scan_music_sovereignty(music_root=music_root, db_path=db_path)

                # Immediately after rescan (before re-audit), verify ZERO rows were deleted or orphaned
                with db_session(db_path) as conn:
                    valid_folder_ids = {
                        int(r["id"])
                        for r in conn.execute("SELECT id FROM music_folders").fetchall()
                    }
                    valid_track_ids = {
                        int(r["id"])
                        for r in conn.execute("SELECT id FROM music_tracks").fetchall()
                    }
                    for fid, (exp_status, exp_fp, expect_track_link) in expected_ids.items():
                        row = conn.execute(
                            "SELECT * FROM music_audit_findings WHERE id = ?",
                            (fid,),
                        ).fetchone()
                        self.assertIsNotNone(
                            row,
                            msg=f"Finding id={fid} ({exp_status}) was deleted during sovereignty rescan!",
                        )
                        self.assertEqual(row["status"], exp_status)
                        self.assertEqual(row["fingerprint"], exp_fp)
                        self.assertIsNotNone(
                            row["folder_id"],
                            msg=f"Finding id={fid} was orphaned (folder_id IS NULL) after rescan!",
                        )
                        self.assertIn(int(row["folder_id"]), valid_folder_ids)
                        if expect_track_link:
                            self.assertIsNotNone(
                                row["track_id"],
                                msg=f"Track finding id={fid} lost track_id after rescan!",
                            )
                            self.assertIn(int(row["track_id"]), valid_track_ids)

                # Re-run auditor and confirm fingerprint suppression stays 100% intact
                audit_after = run_music_audit(db_path=db_path)
                self.assertEqual(audit_after["total_dismissed"], 3)
                self.assertEqual(audit_after["total_resolved"], 1)
                self.assertGreaterEqual(audit_after["total_suppressed"], 4)
                open_after = list_music_audit_findings(
                    db_path=db_path, status="open", page_size=100
                )["items"]
                open_fps = {f["fingerprint"] for f in open_after}
                for _fid, (_st, fp, _tl) in expected_ids.items():
                    self.assertNotIn(
                        fp,
                        open_fps,
                        msg=f"Suppressed fingerprint {fp} resurfaced after full rescan!",
                    )


if __name__ == "__main__":
    unittest.main()
