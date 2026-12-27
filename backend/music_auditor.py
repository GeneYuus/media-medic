from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, Literal, Optional, Sequence

try:
    import mutagen  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - fallback for stdlib-only test environments
    mutagen = None  # type: ignore[assignment]

from .db import chunk_ids, db_session, db_write_session, init_db
from .disc_normalizer import FLAT_DISC_TRACK_RE, resolve_unified_year
from .folder_classifier import AUDIO_EXTENSIONS, FolderRole, is_box_set_marker
from .folder_parser import parse_folder_metadata
from .music_writer import (
    UNSUPPORTED_FORMAT_CODE,
    is_writable_audio_format,
    make_unsupported_format_skip,
    unwrap_tag_value,
)

DetectorCode = Literal[
    "SINGLE_ARTIST_AA_MISMATCH",
    "SPLIT_SINGLE_MISATTRIBUTION",
    "CATALOG_OR_DATE_IN_AA",
    "MULTI_ARTIST_NON_VA_SPLIT",
    "SHATTERED_BOX_SET",
    "CROSS_FOLDER_ALBUM_SPLIT",
    "APPLEDOUBLE_OR_CORRUPT",
    "FOLDER_VS_TAG_DRIFT",
]

SeverityLevel = Literal["HIGH", "MEDIUM", "LOW"]
FindingStatus = Literal["open", "dismissed", "resolved"]

ALL_DETECTOR_CODES: tuple[DetectorCode, ...] = (
    "SINGLE_ARTIST_AA_MISMATCH",
    "SPLIT_SINGLE_MISATTRIBUTION",
    "CATALOG_OR_DATE_IN_AA",
    "MULTI_ARTIST_NON_VA_SPLIT",
    "SHATTERED_BOX_SET",
    "CROSS_FOLDER_ALBUM_SPLIT",
    "APPLEDOUBLE_OR_CORRUPT",
    "FOLDER_VS_TAG_DRIFT",
)

ALL_SEVERITIES: tuple[SeverityLevel, ...] = ("HIGH", "MEDIUM", "LOW")

STALE_MUSICBRAINZ_TAGS: tuple[str, ...] = (
    "MUSICBRAINZ_ALBUMID",
    "MUSICBRAINZ_ALBUMARTISTID",
)

_VA_ALIASES: frozenset[str] = frozenset(
    {"various artists", "various", "va", "v a", "compilation", "compilations"}
)
_ALNUM_STRIP_RE = re.compile(r"[^a-z0-9]+")
_UNICODE_NORM_TRANS = str.maketrans(
    {
        "\u2018": "'",
        "\u2019": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u2013": "-",
        "\u2014": "-",
        "\u2212": "-",
    }
)
_GUEST_PRIMARY_SPLIT_RE = re.compile(
    r"\s+(?:feat\.?|ft\.?|featuring|with|vs\.?|x)\s+|\s*[,;]\s*(?:feat\.?|ft\.?|featuring)\s+",
    re.IGNORECASE,
)
_JOINT_COLLAB_SPLIT_RE = re.compile(
    r"\s+(?:&|and|\+|x|vs\.?|with|/)\s+|\s*,\s*",
    re.IGNORECASE,
)
_CATALOG_PREFIX_PAREN_RE = re.compile(r"^\(\s*[A-Z]{2,8}\s*\d+[A-Z0-9]*\s*\)", re.IGNORECASE)
_CATALOG_PREFIX_BRACKET_RE = re.compile(r"^\[\s*[A-Z]{2,8}\s*\d+[A-Z0-9]*\s*\]", re.IGNORECASE)
_CATALOG_BARE_PREFIX_RE = re.compile(r"^(?:HDTT\d+|[A-Z]{2,6}\d{2,5}[A-Z]?)\s*(?:[-–—]|$)", re.IGNORECASE)
_CATALOG_SEGMENT_RE = re.compile(
    r"^[\(\[]?\s*(?:HDTT\d+|[A-Z]{2,8}\s*[-]?\s*\d{2,5}[A-Z]?)\s*[\)\]]?$",
    re.IGNORECASE,
)
_DATE_PREFIX_RE = re.compile(r"^\d{4}[.\-]\d{2}(?:[.\-]\d{2})?")
_DATE_OR_YEAR_SEGMENT_RE = re.compile(
    r"^[\(\[]?\s*(?:19|20)\d{2}(?:[.\-]\d{2}(?:[.\-]\d{2})?)?\s*[\)\]]?$"
)
_AA_FORMAT_SUFFIX_RE = re.compile(
    r"(?:\b(?:DVD-A|SACD|SA-CD|FLAC|VINYL|HDTracks|Remastered|24-\d+|16-\d+|MP3)\b|[\[\(](?:FLAC|VINYL|WEB|CD|SACD|DVD-A)[^\]\)]*[\]\)])",
    re.IGNORECASE,
)
_GUEST_EXTENSION_TAIL_RE = re.compile(
    r"^(?:[,;]\s*)?(?:[\(\[]\s*)?(?:(?:feat\.?|featuring|ft\.?|with|vs\.?|x|and)(?:\s+|$)|(?:w/|&|\+)\s*\S)",
    re.IGNORECASE,
)
_ENSEMBLE_EXTENSION_TAIL_RE = re.compile(
    r"^(?:[,;:\-]\s*)?(?:(?:the|his|her|their|its|all[- ]star|symphony|philharmonic|chamber|jazz|string|big|studio|festival|concert|new|electric|acoustic)\s+)*"
    r"(?:trio|quartet|quintet|sextet|septet|octet|nonet|decet|ensemble|orchestra|philharmonic|symphony|band|group|project|collective|choir|chorus|singers|players|strings|horns|brass|all[- ]?stars?|experience|company|co\.?|friends|family|syndicate|revue|combo|consort|academy|gang|crew|brothers|sisters)\b",
    re.IGNORECASE,
)
_DISC_MARKER_STRIP_RE = re.compile(
    r"\s*[\(\[]?\s*(?:disc|cd|disk|vol\.?|volume|side|plate)\s*(?:\d+|[A-Z])\s*[\)\]]?\s*$",
    re.IGNORECASE,
)
_TRAILING_YEAR_STRIP_RE = re.compile(r"\s*[\(\[]\s*(?:19|20)\d{2}\s*[\)\]]\s*$")
_PRESERVED_SHORT_ACRONYMS: frozenset[str] = frozenset(
    {"DJ", "MC", "PFM", "LTJ", "MF", "NWA", "UK", "US", "VA", "NYC", "LA", "II", "III", "IV", "DB"}
)
_AUDIO_MEDIA_EXTENSIONS: frozenset[str] = AUDIO_EXTENSIONS | {".aif"}
NON_WRITABLE_DIFF_ACTIONS: frozenset[str] = frozenset(
    {"safe_cleanup_confirmation", "manual_inspection"}
)
_TAG_DIFF_FIELDS: tuple[str, ...] = (
    "artist",
    "album_artist",
    "album",
    "title",
    "track_no",
    "disc_no",
    "disc_total",
    "year",
)
_TAG_DIFF_CANDIDATE_KEYS: dict[str, tuple[str, ...]] = {
    "artist": ("artist", "proposed_artist"),
    "album_artist": ("album_artist", "proposed_album_artist", "target_album_artist"),
    "album": ("album", "proposed_album", "target_album"),
    "title": ("title", "proposed_title"),
    "track_no": ("track_no", "proposed_track_no"),
    "disc_no": ("disc_no", "proposed_disc_no"),
    "disc_total": ("disc_total", "proposed_disc_total"),
    "year": ("year", "proposed_year", "target_year"),
}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_artist_alnum(name: Optional[str]) -> str:
    """
    Alphanumeric-only normalization for artist equality checks.
    Ignores punctuation/case/spacing differences (e.g. 'Q Project' == 'Q.-Project').
    """
    if not name:
        return ""
    folded = name.translate(_UNICODE_NORM_TRANS).strip().lower()
    return _ALNUM_STRIP_RE.sub("", folded)


def normalize_album_alnum(album: Optional[str]) -> str:
    """Normalize album title for comparison, ignoring disc markers, trailing years, and punctuation."""
    if not album:
        return ""
    work = album.translate(_UNICODE_NORM_TRANS).strip()
    work = strip_disc_suffix(work)
    work = _TRAILING_YEAR_STRIP_RE.sub("", work).strip()
    return _ALNUM_STRIP_RE.sub("", work.lower())


def strip_disc_suffix(album: Optional[str]) -> str:
    # MM_QUIRK_PATCH_V1
    if not album:
        return ""
    work = album.translate(_UNICODE_NORM_TRANS).strip()
    work = re.sub(r"(?:[-_ ]+CD[-_ ]+FLAC[-_ ]+\d{4}.*|[_ ]+flac|\s*\[flac\])$", "", work, flags=re.I).strip()
    work = re.sub(r"\s+(?:CD|Disc)\s*\d+\b.*$", "", work, flags=re.I).strip()
    return _DISC_MARKER_STRIP_RE.sub("", work).strip(" -_")


def is_various_artists(name: Optional[str]) -> bool:
    if not name:
        return False
    cleaned = _ALNUM_STRIP_RE.sub(" ", name.translate(_UNICODE_NORM_TRANS).lower()).strip()
    return cleaned in _VA_ALIASES


def normalize_display_artist(name: str) -> str:
    """
    Smart title-casing for ALL-CAPS artist names like 'MAKOTO' -> 'Makoto',
    while preserving legitimate acronyms ('PFM', 'DJ DB', 'LTJ Bukem') and mixed-case names.
    """
    cleaned = re.sub(r"\s+", " ", name.strip())
    if not cleaned:
        return cleaned
    alpha_only = re.sub(r"[^A-Za-z]", "", cleaned)
    if not alpha_only or not alpha_only.isupper():
        return cleaned
    if len(alpha_only) <= 3:
        return cleaned

    tokens = cleaned.split(" ")
    out_tokens: list[str] = []
    for tok in tokens:
        tok_alpha = re.sub(r"[^A-Za-z]", "", tok)
        if not tok_alpha:
            out_tokens.append(tok)
        elif tok_alpha in _PRESERVED_SHORT_ACRONYMS or len(tok_alpha) <= 2:
            out_tokens.append(tok.upper())
        elif len(tok_alpha) == 3 and len(tokens) == 1:
            out_tokens.append(tok.upper())
        else:
            out_tokens.append(tok.capitalize())
    return " ".join(out_tokens)


def is_audio_or_audio_appledouble(filename_or_path: Optional[str]) -> bool:
    """
    Return True only for recognized audio files or macOS AppleDouble (`._*`) sidecars
    whose underlying filename has a recognized audio extension. Non-audio DAW/project
    sidecars such as `.ptx` or `.wfm` (and their `._*` forks) return False.
    """
    if not filename_or_path:
        return False
    name = Path(str(filename_or_path)).name
    if not name:
        return False
    underlying = name[2:] if name.startswith("._") else name
    ext = Path(underlying).suffix.lower()
    return bool(ext and ext in _AUDIO_MEDIA_EXTENSIONS)


def _segment_matches_album_title(
    tail_segments: Sequence[str],
    album_candidates: Sequence[Optional[str]],
) -> bool:
    norm_albums = [
        na
        for alb in album_candidates
        if alb and (na := normalize_album_alnum(alb)) and len(na) >= 3
    ]
    if not norm_albums or not tail_segments:
        return False

    probes = list(tail_segments)
    if len(tail_segments) >= 2:
        probes.append(" - ".join(tail_segments))

    for seg in probes:
        seg_norm = normalize_album_alnum(seg)
        if not seg_norm or len(seg_norm) < 3:
            continue
        for alb_norm in norm_albums:
            if seg_norm == alb_norm:
                return True
            if len(alb_norm) >= 4 and alb_norm in seg_norm:
                return True
    return False


def is_catalog_or_date_in_aa(
    album_artist: Optional[str],
    *,
    album: Optional[str] = None,
    parsed_album: Optional[str] = None,
) -> tuple[bool, Optional[str]]:
    """
    Detect polluted album_artist tags matching catalog prefixes, date prefixes,
    rip/format strings, or folder-style `" - "`/`–`/`—` splits when paired with
    a rip/format suffix, catalog/date segment, or trailing album-title duplication.

    Legitimate hyphenated artist/ensemble names (e.g. "TQ - 1",
    "Evans - LaFaro - Motian", "Bruno Walter - Columbia Symphony Orchestra")
    are never flagged.
    """
    if not album_artist or not album_artist.strip():
        return False, None
    raw = album_artist.strip()
    if _CATALOG_PREFIX_PAREN_RE.match(raw):
        return True, "Catalog prefix in parentheses inside album_artist"
    if _CATALOG_PREFIX_BRACKET_RE.match(raw):
        return True, "Catalog prefix in brackets inside album_artist"
    if _CATALOG_BARE_PREFIX_RE.match(raw):
        return True, "Catalog identifier prefix inside album_artist"
    if _DATE_PREFIX_RE.match(raw):
        return True, "Release date prefix inside album_artist"
    if _AA_FORMAT_SUFFIX_RE.search(raw):
        return True, "Media format/rip suffix inside album_artist"

    has_spaced_hyphen = " - " in raw
    has_typographic_dash = ("\u2013" in raw) or ("\u2014" in raw)
    if has_spaced_hyphen or has_typographic_dash:
        parts = [
            p.strip()
            for p in re.split(r"\s+-\s+|\s*[\u2013\u2014]\s*", raw)
            if p.strip()
        ]
        if len(parts) >= 2:
            for seg in parts:
                if (
                    _CATALOG_PREFIX_PAREN_RE.match(seg)
                    or _CATALOG_PREFIX_BRACKET_RE.match(seg)
                    or _CATALOG_BARE_PREFIX_RE.match(seg)
                    or _CATALOG_SEGMENT_RE.match(seg)
                ):
                    return True, "Catalog identifier inside hyphenated album_artist"
                if _DATE_PREFIX_RE.match(seg) or _DATE_OR_YEAR_SEGMENT_RE.match(seg):
                    return True, "Release date/year inside hyphenated album_artist"
            if _segment_matches_album_title(parts[1:], (album, parsed_album)):
                return True, "Trailing album-title duplication inside album_artist"
            if has_typographic_dash and not (album or parsed_album):
                return True, "Folder-style en-dash/em-dash title suffix inside album_artist"

    return False, None


def is_artist_extension_of_album_artist(
    album_artist: Optional[str],
    track_artist: Optional[str],
) -> bool:
    """
    Return True when a clean, non-VA `album_artist` is merely extended on the track
    `artist` with a guest connector (`feat.`, `featuring`, `ft.`, `with`, `& Company`,
    etc.) or an ensemble suffix (`Trio`, `Quartet`, `Orchestra`, `Band`, etc.).
    """
    if not album_artist or not track_artist:
        return False
    aa_clean = album_artist.translate(_UNICODE_NORM_TRANS).strip()
    art_clean = track_artist.translate(_UNICODE_NORM_TRANS).strip()
    if not aa_clean or not art_clean or is_various_artists(aa_clean):
        return False
    if normalize_artist_alnum(aa_clean) == normalize_artist_alnum(art_clean):
        return True

    aa_tokens = [tok for tok in re.split(r"[^a-z0-9]+", aa_clean.lower()) if tok]
    if not aa_tokens:
        return False

    prefix_re = re.compile(
        r"^\s*" + r"[^a-z0-9]*".join(re.escape(tok) for tok in aa_tokens) + r"(?=$|[^a-z0-9])",
        re.IGNORECASE,
    )
    match = prefix_re.match(art_clean)
    if not match:
        return False

    tail = art_clean[match.end() :].strip()
    if not tail:
        return True
    if _GUEST_EXTENSION_TAIL_RE.match(tail):
        return True
    if _ENSEMBLE_EXTENSION_TAIL_RE.match(tail):
        return True
    return False


def _is_diff_entry_effective(entry: Any) -> bool:
    """Return True if a single proposed_diff field entry represents an actual value change."""
    if isinstance(entry, dict) and ("from" in entry or "to" in entry):
        raw_from = entry.get("from")
        raw_to = entry.get("to")
        clean_to = unwrap_tag_value(raw_to)
        if clean_to is None:
            return False
        to_norm = str(clean_to).strip()
        if not to_norm:
            return False

        if isinstance(raw_from, list):
            from_vals = {
                str(v).strip()
                for v in raw_from
                if v is not None and str(v).strip()
            }
            if not from_vals or "(missing)" in from_vals:
                return True
            if len(from_vals) > 1:
                return True
            return next(iter(from_vals)) != to_norm

        if raw_from is None:
            return True
        from_norm = str(raw_from).strip()
        if not from_norm or from_norm == "(missing)":
            return True
        return from_norm != to_norm

    clean_scalar = unwrap_tag_value(entry)
    return clean_scalar is not None and bool(str(clean_scalar).strip())


def has_effective_tag_diff(proposed_diff: Optional[dict[str, Any]]) -> bool:
    """Return True iff proposed_diff contains at least one non-no-op tag mutation."""
    if not isinstance(proposed_diff, dict) or not proposed_diff:
        return False
    for candidates in _TAG_DIFF_CANDIDATE_KEYS.values():
        for key in candidates:
            if key in proposed_diff and proposed_diff[key] is not None:
                if _is_diff_entry_effective(proposed_diff[key]):
                    return True
                break
    return False


def is_tag_writable_finding(
    detector_code: Optional[str],
    proposed_diff: Optional[dict[str, Any]],
    *,
    relocate_files: bool = False,
) -> bool:
    """
    Canonical eligibility guard determining whether a finding may enter an auto-apply
    tag-write batch. Strictly excludes `safe_cleanup_confirmation`, `manual_inspection`,
    `APPLEDOUBLE_OR_CORRUPT`, `CROSS_FOLDER_ALBUM_SPLIT` when `relocate_files=False`,
    and any finding without an effective writable tag diff.
    """
    diff = proposed_diff if isinstance(proposed_diff, dict) else {}
    action = str(diff.get("action") or "").strip().lower()
    if action in NON_WRITABLE_DIFF_ACTIONS:
        return False

    code = str(detector_code or "").strip().upper()
    if code == "APPLEDOUBLE_OR_CORRUPT":
        return False
    if code == "CROSS_FOLDER_ALBUM_SPLIT" and not relocate_files:
        return False

    return has_effective_tag_diff(diff)


def split_slash_tracks(album_title: Optional[str]) -> list[str]:
    """Split a slash-delimited split-single album string while protecting band names like AC/DC."""
    if not album_title or "/" not in album_title:
        return []
    cleaned = album_title.strip()
    if re.fullmatch(r"ac\s*/\s*dc", cleaned, re.IGNORECASE):
        return []
    # Split on slash surrounded by spaces OR slash separating multi-char words (not 24/96)
    parts = [p.strip() for p in re.split(r"\s+/\s+|(?<=[A-Za-z0-9])\s*/\s*(?=[A-Za-z])", cleaned) if p.strip()]
    return parts


def is_joint_collaboration(album_artist: Optional[str], distinct_artists: Sequence[str]) -> bool:
    """
    Attribution Policy Matrix Rule 3:
    Preserve joint album_artist when it genuinely covers all credited artists
    (e.g. 'Bukem & The Peshay' covering tracks by 'Bukem' & 'The Peshay')
    or when all tracks share one primary artist with guest features.
    """
    if not album_artist or not album_artist.strip() or not distinct_artists:
        return False
    aa_alnum = normalize_artist_alnum(album_artist)
    if not aa_alnum or is_various_artists(album_artist):
        return False

    # Case A: Solo album with guest credits ('Artist' + 'Artist feat. Guest') where AA == primary artist
    primary_keys = {
        normalize_artist_alnum(_GUEST_PRIMARY_SPLIT_RE.split(a, maxsplit=1)[0])
        for a in distinct_artists
        if a and a.strip()
    }
    if len(primary_keys) == 1 and aa_alnum in primary_keys:
        return True

    # Case B: Joint collaboration where AA explicitly names every distinct track artist
    artist_alnums = [normalize_artist_alnum(a) for a in distinct_artists if normalize_artist_alnum(a)]
    if len(artist_alnums) >= 2 and all(a in aa_alnum for a in artist_alnums):
        return True

    # Case C: Every track artist is itself a joint token matching AA tokens
    aa_tokens = {
        normalize_artist_alnum(tok)
        for tok in _JOINT_COLLAB_SPLIT_RE.split(album_artist)
        if normalize_artist_alnum(tok)
    }
    if len(aa_tokens) >= 2:
        all_covered = True
        for raw_artist in distinct_artists:
            parts = [
                normalize_artist_alnum(p)
                for p in _JOINT_COLLAB_SPLIT_RE.split(raw_artist)
                if normalize_artist_alnum(p)
            ]
            if not parts or not all(p in aa_tokens for p in parts):
                all_covered = False
                break
        if all_covered:
            return True

    return False


def compute_finding_fingerprint(detector_code: DetectorCode, scope_key: str) -> str:
    payload = f"{detector_code}|{scope_key.strip().lower()}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


def compute_tracks_state_hash(
    tracks: Sequence[dict[str, Any]],
    *,
    extra_context: Optional[dict[str, Any]] = None,
) -> str:
    """
    Deterministic SHA-256 hash over a finding's underlying tracks capturing embedded tags,
    file paths, file size, and mtime so applied/dismissed findings stay suppressed across
    re-scans unless underlying tags or files actually change.
    """
    normalized_tracks: list[dict[str, Any]] = []
    for t in tracks:
        path_str = str(t.get("path") or "")
        rel_str = str(t.get("rel_path") or (Path(path_str).name if path_str else ""))
        fmt = str(t.get("format") or Path(path_str).suffix.lower().lstrip(".")).lower()
        raw_mtime = t.get("mtime")
        try:
            mtime_val = round(float(raw_mtime), 6) if raw_mtime is not None else 0.0
        except (TypeError, ValueError):
            mtime_val = 0.0
        raw_size = t.get("file_size")
        try:
            size_val = int(raw_size) if raw_size is not None else 0
        except (TypeError, ValueError):
            size_val = 0
        normalized_tracks.append(
            {
                "path": path_str,
                "rel_path": rel_str,
                "format": fmt,
                "artist": t.get("artist"),
                "album_artist": t.get("album_artist"),
                "album": t.get("album"),
                "title": t.get("title"),
                "track_no": t.get("track_no"),
                "disc_no": t.get("disc_no"),
                "year": t.get("year"),
                "header_error": t.get("header_error"),
                "file_size": size_val,
                "mtime": mtime_val,
            }
        )
    normalized_tracks.sort(key=lambda r: (r["rel_path"], r["path"]))
    payload = json.dumps(
        {"tracks": normalized_tracks, "extra": extra_context or {}},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


def _load_scope_tracks_map(
    conn: sqlite3.Connection,
) -> tuple[dict[str, list[dict[str, Any]]], dict[int, dict[str, Any]]]:
    folder_rows = [
        dict(r)
        for r in conn.execute("SELECT * FROM music_folders ORDER BY rel_path ASC").fetchall()
    ]
    track_rows = [
        dict(r)
        for r in conn.execute("SELECT * FROM music_tracks ORDER BY rel_path ASC").fetchall()
    ]
    folders_by_id: dict[int, dict[str, Any]] = {int(f["id"]): f for f in folder_rows}
    folders_by_rel: dict[str, dict[str, Any]] = {str(f["rel_path"]): f for f in folder_rows}
    tracks_by_scope: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for track in track_rows:
        fname = str(track.get("filename") or Path(str(track.get("path") or "")).name)
        if fname.startswith("._"):
            continue
        fid = int(track["folder_id"])
        folder = folders_by_id.get(fid)
        c_root = track.get("cluster_root_rel_path")
        if c_root and str(c_root) in folders_by_rel:
            scope_rel = str(c_root)
        elif folder is not None:
            scope_rel = str(folder["rel_path"])
        else:
            continue
        tracks_by_scope[scope_rel].append(track)

    return tracks_by_scope, folders_by_id


def compute_finding_state_hash_for_row(
    conn: sqlite3.Connection,
    row: sqlite3.Row | dict[str, Any],
) -> Optional[str]:
    """Recompute the current state hash for a persisted music_audit_findings row."""
    keys = set(row.keys())
    details: dict[str, Any] = {}
    if "details_json" in keys and row["details_json"]:
        try:
            parsed = json.loads(row["details_json"])
            if isinstance(parsed, dict):
                details = parsed
        except (ValueError, TypeError):
            details = {}

    if details.get("kind") == "appledouble" and row["track_id"] is None:
        return compute_tracks_state_hash(
            [],
            extra_context={
                "kind": "appledouble",
                "rel_path": details.get("rel_path"),
                "abs_path": details.get("abs_path"),
            },
        )

    if row["track_id"] is not None:
        tr = conn.execute(
            "SELECT * FROM music_tracks WHERE id = ?",
            (int(row["track_id"]),),
        ).fetchone()
        if tr is not None:
            return compute_tracks_state_hash([dict(tr)])

    tracks_by_scope, folders_by_id = _load_scope_tracks_map(conn)

    multi_scopes = details.get("scattered_folders") or details.get("folders")
    if isinstance(multi_scopes, list) and multi_scopes:
        combined: list[dict[str, Any]] = []
        for s_rel in multi_scopes:
            combined.extend(tracks_by_scope.get(str(s_rel), []))
        if combined:
            return compute_tracks_state_hash(combined)

    scope_rel: Optional[str] = None
    if details.get("folder_rel_path"):
        scope_rel = str(details["folder_rel_path"])
    elif row["folder_id"] is not None:
        f_obj = folders_by_id.get(int(row["folder_id"]))
        if f_obj is not None:
            scope_rel = str(f_obj.get("cluster_root_rel_path") or f_obj["rel_path"])

    if scope_rel and scope_rel in tracks_by_scope:
        return compute_tracks_state_hash(tracks_by_scope[scope_rel])

    return row["state_hash"] if "state_hash" in keys else None


def collect_unsupported_format_skips(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """
    Enumerate all indexed non-writable audio files (e.g. .wav, .aiff, .alac) as
    informational unsupported_format skips so they are surfaced cleanly without
    being queued into actionable tag-write batches.
    """
    rows = conn.execute(
        "SELECT id, path, rel_path, filename, format FROM music_tracks ORDER BY rel_path ASC"
    ).fetchall()
    skips: list[dict[str, Any]] = []
    for r in rows:
        fname = str(r["filename"] or Path(str(r["path"] or "")).name)
        if fname.startswith("._"):
            continue
        path_str = str(r["path"] or "")
        if not is_writable_audio_format(path_str):
            entry = make_unsupported_format_skip(path_str, track_id=int(r["id"]))
            entry["rel_path"] = str(r["rel_path"] or fname)
            skips.append(entry)
    return skips


def probe_audio_header(file_path: Path) -> Optional[str]:
    """
    Targeted header probe strictly for suspect files (never called across healthy library).
    Detects M4A-as-MP3 magic bytes and mutagen MPEG/container open failures.
    """
    path_obj = Path(file_path)
    if not path_obj.exists() or not path_obj.is_file():
        return None
    ext = path_obj.suffix.lower()
    try:
        with path_obj.open("rb") as fh:
            magic = fh.read(16)
    except OSError as exc:
        return f"Unable to read file header: {exc}"

    if ext == ".mp3" and len(magic) >= 8 and magic[4:8] == b"ftyp":
        return "M4A-as-MP3: ISO BMFF 'ftyp' container header inside .mp3 file"

    if mutagen is None:
        # Pure-Python magic-byte fallback when mutagen is not installed
        if ext == ".mp3":
            has_id3 = magic.startswith(b"ID3")
            has_sync = len(magic) >= 2 and magic[0] == 0xFF and (magic[1] & 0xE0) == 0xE0
            if not (has_id3 or has_sync):
                return "can't sync to MPEG frame or unreadable audio container"
        elif ext == ".flac" and not magic.startswith(b"fLaC"):
            return "Corrupt FLAC header: missing fLaC signature"
        elif ext == ".m4a" and not (len(magic) >= 8 and magic[4:8] == b"ftyp"):
            return "Corrupt M4A header: missing ftyp box"
        return None

    try:
        audio = mutagen.File(str(path_obj), easy=False)
    except Exception as exc:
        return str(exc) or exc.__class__.__name__

    if audio is None:
        return "can't sync to MPEG frame or unreadable audio container"
    if ext == ".mp3" and audio.__class__.__name__ == "MP4":
        return "M4A-as-MP3: MP4/M4A stream disguised with .mp3 extension"
    return None


@dataclass
class MusicAuditFinding:
    fingerprint: str
    detector_code: DetectorCode
    severity: SeverityLevel
    summary: str
    folder_id: Optional[int] = None
    track_id: Optional[int] = None
    details: dict[str, Any] = field(default_factory=dict)
    proposed_diff: dict[str, Any] = field(default_factory=dict)
    state_hash: Optional[str] = None


def _modal_value(values: Sequence[Optional[str]]) -> Optional[str]:
    cleaned = [str(v).strip() for v in values if v and str(v).strip()]
    if not cleaned:
        return None
    counts = Counter(cleaned)
    return sorted(counts.items(), key=lambda kv: (-kv[1], kv[0].lower()))[0][0]


def _pick_solo_title_from_split(
    slash_parts: Sequence[str],
    track_titles: Sequence[Optional[str]],
    parsed_album: Optional[str],
) -> str:
    """When trimming a split-single album title, match owned track title(s) against slash segments."""
    norm_titles = {normalize_artist_alnum(t) for t in track_titles if t and t.strip()}
    matched_segments = [
        seg for seg in slash_parts if normalize_artist_alnum(seg) in norm_titles
    ]
    if matched_segments:
        return " / ".join(matched_segments)
    if parsed_album and "/" not in parsed_album:
        return parsed_album
    return slash_parts[0] if slash_parts else (parsed_album or "")


def _is_suspect_track_for_probe(track: dict[str, Any]) -> bool:
    """
    Probe only suspect writable tracks with missing metadata or recorded header errors
    so full-library audits stay strictly < 1s and non-writable formats (.wav/.aiff/.aif/.alac)
    are not falsely flagged as corrupt containers.
    """
    path_str = str(track.get("path") or track.get("filename") or "")
    if not is_writable_audio_format(path_str):
        return False
    if track.get("header_error"):
        return True
    bitrate = track.get("bitrate")
    has_any_tag = any(
        bool((track.get(k) or "").strip())
        for k in ("artist", "album_artist", "album", "title")
    )
    return bitrate is None and not has_any_tag


def _build_folder_meta_fallback(folder: dict[str, Any]) -> tuple[Optional[str], Optional[str], Optional[int], Optional[str]]:
    p_artist = folder.get("parsed_artist")
    p_album = folder.get("parsed_album")
    p_year = folder.get("parsed_year")
    p_cat = folder.get("catalog_id")
    if p_artist or p_album or p_cat:
        return p_artist, p_album, p_year, p_cat
    try:
        role = FolderRole(str(folder.get("role") or FolderRole.ALBUM_ROOT.value))
    except ValueError:
        role = FolderRole.ALBUM_ROOT
    meta = parse_folder_metadata(Path(str(folder.get("rel_path") or ".")), role)
    return meta.artist, meta.album, meta.year, meta.catalog_id


def _artist_stem_key(name: Optional[str]) -> str:
    """Normalize sibling artist names like 'Bill Evans' and 'Bill Evans Trio' to a shared stem."""
    if not name:
        return ""
    cleaned = name.translate(_UNICODE_NORM_TRANS).lower().strip()
    cleaned = re.sub(
        r"\b(?:trio|quartet|quintet|sextet|septet|octet|ensemble|orchestra|band|group|project|collective)\b",
        "",
        cleaned,
    )
    return _ALNUM_STRIP_RE.sub("", cleaned)


def detect_music_anomalies(
    conn: sqlite3.Connection,
    *,
    probe_suspect_headers: bool = True,
) -> list[MusicAuditFinding]:
    """
    Pure-SQLite Music Anomaly Auditor executing all 8 required detectors over
    music_folders + music_tracks (with suspect-only disk header probes).
    """
    folder_rows = [
        dict(r)
        for r in conn.execute("SELECT * FROM music_folders ORDER BY rel_path ASC").fetchall()
    ]
    track_rows = [
        dict(r)
        for r in conn.execute("SELECT * FROM music_tracks ORDER BY rel_path ASC").fetchall()
    ]

    folders_by_id: dict[int, dict[str, Any]] = {int(f["id"]): f for f in folder_rows}
    folders_by_rel: dict[str, dict[str, Any]] = {str(f["rel_path"]): f for f in folder_rows}

    # Group tracks by cluster root (falling back to their direct folder rel_path)
    tracks_by_scope: dict[str, list[dict[str, Any]]] = defaultdict(list)
    scope_folder_map: dict[str, dict[str, Any]] = {}
    appledouble_track_rows: list[dict[str, Any]] = []

    for track in track_rows:
        fname = str(track.get("filename") or Path(str(track.get("path") or "")).name)
        if fname.startswith("._"):
            appledouble_track_rows.append(track)
            continue

        fid = int(track["folder_id"])
        folder = folders_by_id.get(fid)
        c_root = track.get("cluster_root_rel_path")
        if c_root and str(c_root) in folders_by_rel:
            scope_rel = str(c_root)
            scope_folder = folders_by_rel[scope_rel]
        elif folder is not None:
            scope_rel = str(folder["rel_path"])
            scope_folder = folder
        else:
            continue

        tracks_by_scope[scope_rel].append(track)
        scope_folder_map[scope_rel] = scope_folder

    # Identify folders/scopes containing exclusively non-writable audio formats
    # (.wav, .aiff, .aif, .alac) so they never emit open findings in any detector
    # and are surfaced only via unsupported_format_skips.
    unsupported_only_scopes: set[str] = set()
    unsupported_only_folder_ids: set[int] = set()
    for scope_rel, scope_tracks in tracks_by_scope.items():
        if scope_tracks and not any(
            is_writable_audio_format(str(t.get("path") or t.get("filename") or ""))
            for t in scope_tracks
        ):
            unsupported_only_scopes.add(scope_rel)
            scope_folder = scope_folder_map.get(scope_rel)
            if scope_folder is not None:
                unsupported_only_folder_ids.add(int(scope_folder["id"]))
            for t in scope_tracks:
                if t.get("folder_id") is not None:
                    unsupported_only_folder_ids.add(int(t["folder_id"]))

    findings: list[MusicAuditFinding] = []
    seen_fingerprints: set[str] = set()

    _NON_TAG_WRITE_DETECTORS = frozenset(
        {"APPLEDOUBLE_OR_CORRUPT", "CROSS_FOLDER_ALBUM_SPLIT"}
    )

    def add_finding(finding: MusicAuditFinding) -> None:
        # Universal no-op guard: never emit a tag-write finding whose proposed_diff
        # introduces zero actual tag changes (every field from == to or empty target).
        if finding.detector_code not in _NON_TAG_WRITE_DETECTORS:
            if not has_effective_tag_diff(finding.proposed_diff):
                return
        if finding.fingerprint not in seen_fingerprints:
            seen_fingerprints.add(finding.fingerprint)
            findings.append(finding)

    # ------------------------------------------------------------------
    # Per-cluster / per-folder detectors (1, 2, 3, 4, 8)
    # ------------------------------------------------------------------
    for scope_rel, tracks in sorted(tracks_by_scope.items()):
        folder = scope_folder_map[scope_rel]
        folder_id = int(folder["id"])
        folder_role = str(folder.get("role") or FolderRole.ALBUM_ROOT.value)
        if folder_role == FolderRole.DUMP_OR_SINGLES_CONTAINER.value:
            # Dump containers hold intentionally loose tracks; still check corrupt/AppleDouble below
            continue

        parsed_artist, parsed_album, parsed_year, catalog_id = _build_folder_meta_fallback(folder)
        scope_state_hash = compute_tracks_state_hash(tracks)

        writable_tracks = [
            t
            for t in tracks
            if is_writable_audio_format(str(t.get("path") or t.get("filename") or ""))
        ]
        unsupported_tracks = [
            t
            for t in tracks
            if not is_writable_audio_format(str(t.get("path") or t.get("filename") or ""))
        ]
        if not writable_tracks:
            # Folder contains only non-writable formats (.wav/.aiff/.alac); exclude from
            # actionable tag-write findings and surface via unsupported_format skips instead.
            continue

        unsupported_skips = [
            make_unsupported_format_skip(
                str(t["path"]),
                track_id=int(t["id"]) if t.get("id") is not None else None,
            )
            for t in unsupported_tracks
        ]
        writable_track_ids = [
            int(t["id"]) for t in writable_tracks if t.get("id") is not None
        ]
        extra_skip_details: dict[str, Any] = (
            {
                "unsupported_format_skips": unsupported_skips,
                "skipped_unsupported_count": len(unsupported_skips),
            }
            if unsupported_skips
            else {}
        )
        extra_skip_diff: dict[str, Any] = (
            {
                "track_ids": writable_track_ids,
                "unsupported_format_skips": unsupported_skips,
            }
            if unsupported_skips
            else {}
        )

        raw_artists = [str(t["artist"]).strip() for t in writable_tracks if t.get("artist") and str(t["artist"]).strip()]
        artist_by_alnum: dict[str, list[str]] = defaultdict(list)
        for a in raw_artists:
            key = normalize_artist_alnum(a)
            if key:
                artist_by_alnum[key].append(a)

        distinct_artist_alnums = list(artist_by_alnum.keys())
        distinct_artist_displays = [
            _modal_value(names) or names[0] for names in artist_by_alnum.values()
        ]

        raw_aas = [str(t["album_artist"]).strip() for t in writable_tracks if t.get("album_artist") and str(t["album_artist"]).strip()]
        distinct_aa_displays = sorted(set(raw_aas))
        missing_aa_count = sum(1 for t in writable_tracks if not (t.get("album_artist") or "").strip())
        modal_album = _modal_value([t.get("album") for t in writable_tracks])
        track_paths = [str(t["path"]) for t in writable_tracks]

        # Detector 3: CATALOG_OR_DATE_IN_AA (HIGH)
        polluted_aas: list[tuple[str, str]] = []
        for aa in distinct_aa_displays:
            is_polluted, reason = is_catalog_or_date_in_aa(
                aa, album=modal_album, parsed_album=parsed_album
            )
            if is_polluted and reason:
                polluted_aas.append((aa, reason))

        if polluted_aas:
            if len(distinct_artist_alnums) == 1:
                proposed_aa = normalize_display_artist(distinct_artist_displays[0])
            elif parsed_artist and not is_various_artists(parsed_artist):
                proposed_aa = normalize_display_artist(parsed_artist)
            elif len(distinct_artist_alnums) >= 2:
                proposed_aa = "Various Artists"
            elif parsed_artist:
                proposed_aa = normalize_display_artist(parsed_artist)
            else:
                proposed_aa = distinct_artist_displays[0] if distinct_artist_displays else ""

            proposed_album_clean = parsed_album or modal_album
            add_finding(
                MusicAuditFinding(
                    fingerprint=compute_finding_fingerprint("CATALOG_OR_DATE_IN_AA", scope_rel),
                    detector_code="CATALOG_OR_DATE_IN_AA",
                    severity="HIGH",
                    folder_id=folder_id,
                    summary=(
                        f"Polluted album_artist '{polluted_aas[0][0]}' in '{scope_rel}' "
                        f"({polluted_aas[0][1]})"
                    ),
                    details={
                        "folder_rel_path": scope_rel,
                        "catalog_id": catalog_id,
                        "current_album_artists": distinct_aa_displays,
                        "distinct_artists": distinct_artist_displays,
                        "polluted_reasons": [r for _, r in polluted_aas],
                        "track_count": len(writable_tracks),
                        "affected_paths": track_paths,
                        **extra_skip_details,
                    },
                    proposed_diff={
                        "album_artist": {
                            "from": distinct_aa_displays,
                            "to": proposed_aa or None,
                        },
                        "album": {
                            "from": modal_album,
                            "to": proposed_album_clean,
                        },
                        "strip_tags": list(STALE_MUSICBRAINZ_TAGS),
                        "attribution_policy": (
                            "solo_artist"
                            if len(distinct_artist_alnums) == 1
                            else "various_artists"
                        ),
                        **extra_skip_diff,
                    },
                    state_hash=scope_state_hash,
                )
            )

        # Single-artist folder detectors: Detector 1 (SINGLE_ARTIST_AA_MISMATCH) & Detector 2 (SPLIT_SINGLE_MISATTRIBUTION)
        if len(distinct_artist_alnums) == 1:
            sole_key = distinct_artist_alnums[0]
            sole_raw = distinct_artist_displays[0]
            sole_clean = normalize_display_artist(sole_raw)

            # Check if every track's album_artist matches sole artist via alphanumeric normalization
            # (ignoring punctuation/case-only diffs like 'Q Project' vs 'Q.-Project')
            # OR is a clean base artist extended by a guest connector / ensemble suffix on the track artist.
            mismatched_aas: list[str] = []
            for aa in distinct_aa_displays:
                if is_various_artists(aa):
                    mismatched_aas.append(aa)
                elif normalize_artist_alnum(aa) != sole_key and not is_artist_extension_of_album_artist(
                    aa, sole_raw
                ):
                    mismatched_aas.append(aa)

            has_aa_mismatch = missing_aa_count > 0 or len(mismatched_aas) > 0
            # Avoid duplicating CATALOG_OR_DATE_IN_AA when the ONLY bad AA is already flagged as catalog/date
            non_polluted_mismatches = [
                aa
                for aa in mismatched_aas
                if not is_catalog_or_date_in_aa(
                    aa, album=modal_album, parsed_album=parsed_album
                )[0]
            ]

            if missing_aa_count > 0 or non_polluted_mismatches:
                current_aa_label = (
                    ", ".join(non_polluted_mismatches)
                    if non_polluted_mismatches
                    else "(missing)"
                )
                add_finding(
                    MusicAuditFinding(
                        fingerprint=compute_finding_fingerprint("SINGLE_ARTIST_AA_MISMATCH", scope_rel),
                        detector_code="SINGLE_ARTIST_AA_MISMATCH",
                        severity="HIGH",
                        folder_id=folder_id,
                        summary=(
                            f"Solo-artist folder '{scope_rel}' ({sole_clean}) has mismatched "
                            f"album_artist '{current_aa_label}'"
                        ),
                        details={
                            "folder_rel_path": scope_rel,
                            "sole_artist": sole_raw,
                            "proposed_album_artist": sole_clean,
                            "current_album_artists": distinct_aa_displays or ["(missing)"],
                            "missing_aa_count": missing_aa_count,
                            "current_album": modal_album,
                            "catalog_id": catalog_id,
                            "track_count": len(writable_tracks),
                            "affected_paths": track_paths,
                            **extra_skip_details,
                        },
                        proposed_diff={
                            "album_artist": {
                                "from": distinct_aa_displays or ["(missing)"],
                                "to": sole_clean,
                            },
                            "strip_tags": list(STALE_MUSICBRAINZ_TAGS),
                            "attribution_policy": "solo_artist",
                            **extra_skip_diff,
                        },
                        state_hash=scope_state_hash,
                    )
                )

            # Detector 2: SPLIT_SINGLE_MISATTRIBUTION (HIGH)
            slash_parts_album = split_slash_tracks(modal_album)
            slash_parts_folder = split_slash_tracks(parsed_album)
            effective_slash_parts = (
                slash_parts_album if len(slash_parts_album) >= len(slash_parts_folder) else slash_parts_folder
            )
            has_split_slash_title = len(effective_slash_parts) >= 3
            has_catalog_split_mismatch = bool(
                catalog_id
                and has_aa_mismatch
                and (len(effective_slash_parts) >= 2 or len(writable_tracks) <= 4)
                and not polluted_aas
            )

            if has_split_slash_title or has_catalog_split_mismatch:
                trimmed_album = (
                    _pick_solo_title_from_split(
                        effective_slash_parts,
                        [t.get("title") for t in writable_tracks],
                        parsed_album,
                    )
                    if effective_slash_parts
                    else (parsed_album or modal_album)
                )
                add_finding(
                    MusicAuditFinding(
                        fingerprint=compute_finding_fingerprint("SPLIT_SINGLE_MISATTRIBUTION", scope_rel),
                        detector_code="SPLIT_SINGLE_MISATTRIBUTION",
                        severity="HIGH",
                        folder_id=folder_id,
                        summary=(
                            f"Split-single misattribution in '{scope_rel}': single owned artist "
                            f"'{sole_clean}' under '{modal_album or parsed_album or scope_rel}'"
                        ),
                        details={
                            "folder_rel_path": scope_rel,
                            "sole_artist": sole_raw,
                            "current_album_artists": distinct_aa_displays or ["(missing)"],
                            "current_album": modal_album,
                            "slash_segments": effective_slash_parts,
                            "catalog_id": catalog_id,
                            "track_count": len(writable_tracks),
                            "affected_paths": track_paths,
                            **extra_skip_details,
                        },
                        proposed_diff={
                            "album_artist": {
                                "from": distinct_aa_displays or ["(missing)"],
                                "to": sole_clean,
                            },
                            "album": {
                                "from": modal_album,
                                "to": trimmed_album,
                            },
                            "strip_tags": list(STALE_MUSICBRAINZ_TAGS),
                            "attribution_policy": "solo_partial_split",
                            **extra_skip_diff,
                        },
                        state_hash=scope_state_hash,
                    )
                )

        # Detector 4: MULTI_ARTIST_NON_VA_SPLIT (DISABLED - always defer to folder artist)
        elif False and len(distinct_artist_alnums) >= 2:
            # Check if every track already has Various Artists OR a valid joint collaboration
            all_va = (
                missing_aa_count == 0
                and len(distinct_aa_displays) >= 1
                and all(is_various_artists(aa) for aa in distinct_aa_displays)
            )
            all_joint = (
                missing_aa_count == 0
                and len(distinct_aa_displays) == 1
                and is_joint_collaboration(distinct_aa_displays[0], distinct_artist_displays)
            )
            if not all_va and not all_joint:
                add_finding(
                    MusicAuditFinding(
                        fingerprint=compute_finding_fingerprint("MULTI_ARTIST_NON_VA_SPLIT", scope_rel),
                        detector_code="MULTI_ARTIST_NON_VA_SPLIT",
                        severity="MEDIUM",
                        folder_id=folder_id,
                        summary=(
                            f"Multi-artist split/compilation '{scope_rel}' ({len(distinct_artist_alnums)} artists) "
                            f"is not tagged 'Various Artists'"
                        ),
                        details={
                            "folder_rel_path": scope_rel,
                            "distinct_artists": distinct_artist_displays,
                            "current_album_artists": distinct_aa_displays or ["(missing)"],
                            "track_count": len(writable_tracks),
                            "affected_paths": track_paths,
                            **extra_skip_details,
                        },
                        proposed_diff={
                            "album_artist": {
                                "from": distinct_aa_displays or ["(missing)"],
                                "to": "Various Artists",
                            },
                            "preserve_track_artists": True,
                            "strip_tags": list(STALE_MUSICBRAINZ_TAGS),
                            "attribution_policy": "multi_artist_various_artists",
                            **extra_skip_diff,
                        },
                        state_hash=scope_state_hash,
                    )
                )

        # Detector 8: FOLDER_VS_TAG_DRIFT (MEDIUM)
        if parsed_album and modal_album:
            norm_folder_alb = normalize_album_alnum(parsed_album)
            norm_tag_alb = normalize_album_alnum(modal_album)
            if norm_folder_alb and norm_tag_alb and norm_folder_alb != norm_tag_alb:
                # Ignore clean containment (e.g. deluxe subtitle) and split-single slash list (already caught)
                is_contained = norm_folder_alb in norm_tag_alb or norm_tag_alb in norm_folder_alb
                ratio = SequenceMatcher(None, norm_folder_alb, norm_tag_alb).ratio()
                if not is_contained and ratio < 0.72:
                    unified_year, _, _ = resolve_unified_year(
                        parsed_year, [t.get("year") for t in writable_tracks]
                    )
                    add_finding(
                        MusicAuditFinding(
                            fingerprint=compute_finding_fingerprint("FOLDER_VS_TAG_DRIFT", scope_rel),
                            detector_code="FOLDER_VS_TAG_DRIFT",
                            severity="MEDIUM",
                            folder_id=folder_id,
                            summary=(
                                f"Folder album '{parsed_album}' drifts materially from embedded "
                                f"tag '{modal_album}' in '{scope_rel}'"
                            ),
                            details={
                                "folder_rel_path": scope_rel,
                                "parsed_album": parsed_album,
                                "embedded_album": modal_album,
                                "similarity": round(ratio, 3),
                                "parsed_year": parsed_year,
                                "track_count": len(writable_tracks),
                                "affected_paths": track_paths,
                                **extra_skip_details,
                            },
                            proposed_diff={
                                "album": {
                                    "from": modal_album,
                                    "to": parsed_album,
                                },
                                **(
                                    {
                                        "year": {
                                            "from": sorted(
                                                {int(t["year"]) for t in writable_tracks if t.get("year")}
                                            ),
                                            "to": unified_year,
                                        }
                                    }
                                    if unified_year is not None
                                    else {}
                                ),
                                "strip_tags": list(STALE_MUSICBRAINZ_TAGS),
                                **extra_skip_diff,
                            },
                            state_hash=scope_state_hash,
                        )
                    )

    # ------------------------------------------------------------------
    # Detector 5: SHATTERED_BOX_SET (HIGH)
    # ------------------------------------------------------------------
    shattered_folder_sets: list[set[str]] = []
    # Group scopes by normalized base album title (stripping Disc N / CD N suffixes)
    scopes_by_base_album: dict[str, list[str]] = defaultdict(list)
    scope_disc_info: dict[str, set[int]] = {}
    scope_has_flat_prefix: dict[str, bool] = {}

    for scope_rel, tracks in tracks_by_scope.items():
        if scope_rel in unsupported_only_scopes:
            continue
        folder = scope_folder_map[scope_rel]
        if str(folder.get("role")) == FolderRole.DUMP_OR_SINGLES_CONTAINER.value:
            continue
        _, parsed_album, _, _ = _build_folder_meta_fallback(folder)
        modal_album = _modal_value([t.get("album") for t in tracks])
        base_label = strip_disc_suffix(parsed_album or modal_album)
        base_key = normalize_album_alnum(base_label)
        if base_key:
            scopes_by_base_album[base_key].append(scope_rel)

        discs: set[int] = set()
        has_prefix = False
        for t in tracks:
            fname = str(t.get("filename") or Path(str(t.get("path") or "")).name)
            m = FLAT_DISC_TRACK_RE.match(fname)
            if m:
                has_prefix = True
                d = int(m.group(1))
                if d > 0:
                    discs.add(d)
            if t.get("disc_no") is not None and int(t["disc_no"]) > 0:
                discs.add(int(t["disc_no"]))
        if folder.get("disc_no") is not None and int(folder["disc_no"]) > 0:
            discs.add(int(folder["disc_no"]))
        scope_disc_info[scope_rel] = discs
        scope_has_flat_prefix[scope_rel] = has_prefix

    for base_key, rels in sorted(scopes_by_base_album.items()):
        unique_rels = sorted(set(rels))
        if len(unique_rels) < 2:
            continue

        # Must span >= 2 distinct parent folders (sibling artist folders)
        parents = {
            str(scope_folder_map[r].get("parent_rel_path") or ".")
            for r in unique_rels
        }
        if len(parents) < 2:
            continue

        all_discs = set().union(*(scope_disc_info[r] for r in unique_rels))
        has_sequential_discs = len(all_discs) >= 2 and any(
            scope_has_flat_prefix[r] or len(scope_disc_info[r]) >= 1 for r in unique_rels
        )
        parent_stems = {_artist_stem_key(Path(p).name) for p in parents if p != "."}
        shares_artist_stem = len(parent_stems) == 1 and "" not in parent_stems
        sample_folder = scope_folder_map[unique_rels[0]]
        sample_title = strip_disc_suffix(
            sample_folder.get("parsed_album")
            or _modal_value([t.get("album") for t in tracks_by_scope[unique_rels[0]]])
            or ""
        )
        has_box_marker = is_box_set_marker(sample_title)

        if has_sequential_discs or has_box_marker or shares_artist_stem:
            shattered_folder_sets.append(set(unique_rels))
            combined_tracks = [t for r in unique_rels for t in tracks_by_scope[r]]
            writable_combined = [
                t
                for t in combined_tracks
                if is_writable_audio_format(str(t.get("path") or t.get("filename") or ""))
            ]
            if not writable_combined:
                continue
            unsupported_combined = [
                make_unsupported_format_skip(
                    str(t["path"]),
                    track_id=int(t["id"]) if t.get("id") is not None else None,
                )
                for t in combined_tracks
                if not is_writable_audio_format(str(t.get("path") or t.get("filename") or ""))
            ]
            parent_names = sorted({Path(p).name for p in parents if p != "."})
            primary_artist = (
                min(parent_names, key=lambda n: (len(n), n.lower()))
                if shares_artist_stem and parent_names
                else "Various Artists"
            )
            target_root = f"{primary_artist}/{sample_title}" if sample_title else unique_rels[0]

            add_finding(
                MusicAuditFinding(
                    fingerprint=compute_finding_fingerprint(
                        "SHATTERED_BOX_SET", "::".join(unique_rels)
                    ),
                    detector_code="SHATTERED_BOX_SET",
                    severity="HIGH",
                    folder_id=int(sample_folder["id"]),
                    summary=(
                        f"Box set '{sample_title or base_key}' is shattered across "
                        f"{len(unique_rels)} sibling artist folders ({', '.join(parent_names[:3])})"
                    ),
                    details={
                        "box_set_title": sample_title or base_key,
                        "scattered_folders": unique_rels,
                        "sibling_parents": parent_names,
                        "discs_detected": sorted(all_discs),
                        "total_tracks": len(writable_combined),
                        **(
                            {
                                "unsupported_format_skips": unsupported_combined,
                                "skipped_unsupported_count": len(unsupported_combined),
                            }
                            if unsupported_combined
                            else {}
                        ),
                    },
                    proposed_diff={
                        "consolidate_to_box_set_root": target_root,
                        "relocate_files": False,
                        "opt_in_move_required": True,
                        "album": sample_title or base_key,
                        "album_artist": primary_artist,
                        "disc_total": max(all_discs) if all_discs else len(unique_rels),
                        "strip_tags": list(STALE_MUSICBRAINZ_TAGS),
                        **(
                            {
                                "track_ids": [
                                    int(t["id"])
                                    for t in writable_combined
                                    if t.get("id") is not None
                                ],
                                "unsupported_format_skips": unsupported_combined,
                            }
                            if unsupported_combined
                            else {}
                        ),
                    },
                    state_hash=compute_tracks_state_hash(combined_tracks),
                )
            )

    # ------------------------------------------------------------------
    # Detector 6: CROSS_FOLDER_ALBUM_SPLIT (MEDIUM)
    # ------------------------------------------------------------------
    # Check both exact (album_artist, base_album) duplicates across folders
    # AND shared base_album across folders when one is Various Artists (e.g. Connectivity! disc 1 + Mahogany/Connectivity!)
    by_aa_album: dict[tuple[str, str], list[str]] = defaultdict(list)
    by_base_album_all: dict[str, list[str]] = defaultdict(list)

    for scope_rel, tracks in tracks_by_scope.items():
        if scope_rel in unsupported_only_scopes:
            continue
        folder = scope_folder_map[scope_rel]
        if str(folder.get("role")) == FolderRole.DUMP_OR_SINGLES_CONTAINER.value:
            continue
        modal_album = _modal_value([t.get("album") for t in tracks]) or folder.get("parsed_album")
        base_alb_key = normalize_album_alnum(modal_album)
        if not base_alb_key:
            continue
        by_base_album_all[base_alb_key].append(scope_rel)

        modal_aa = _modal_value([t.get("album_artist") for t in tracks]) or folder.get("parsed_artist")
        aa_key = normalize_artist_alnum(modal_aa)
        if aa_key:
            by_aa_album[(aa_key, base_alb_key)].append(scope_rel)

    cross_folder_groups: list[tuple[str, list[str]]] = []
    seen_cross_keys: set[tuple[str, ...]] = set()

    for (_aa_key, base_alb_key), rels in sorted(by_aa_album.items()):
        uniq = tuple(sorted(set(rels)))
        if len(uniq) >= 2 and uniq not in seen_cross_keys:
            if not any(set(uniq).issubset(s) for s in shattered_folder_sets):
                seen_cross_keys.add(uniq)
                cross_folder_groups.append((base_alb_key, list(uniq)))

    for base_alb_key, rels in sorted(by_base_album_all.items()):
        uniq = tuple(sorted(set(rels)))
        if len(uniq) < 2 or uniq in seen_cross_keys:
            continue
        if any(set(uniq).issubset(s) for s in shattered_folder_sets):
            continue
        # Trigger when at least one folder is under Various Artists or carries an explicit disc marker
        has_va_or_disc_split = any(
            is_various_artists(scope_folder_map[r].get("parsed_artist"))
            or is_various_artists(Path(str(scope_folder_map[r].get("parent_rel_path") or "")).name)
            or bool(_DISC_MARKER_STRIP_RE.search(str(scope_folder_map[r].get("folder_name") or "")))
            for r in uniq
        )
        if has_va_or_disc_split:
            seen_cross_keys.add(uniq)
            cross_folder_groups.append((base_alb_key, list(uniq)))

    for base_alb_key, uniq_rels in cross_folder_groups:
        first_folder = scope_folder_map[uniq_rels[0]]
        combined_cross = [t for r in uniq_rels for t in tracks_by_scope[r]]
        writable_cross = [
            t
            for t in combined_cross
            if is_writable_audio_format(str(t.get("path") or t.get("filename") or ""))
        ]
        if not writable_cross:
            continue
        display_alb = (
            _modal_value([t.get("album") for t in tracks_by_scope[uniq_rels[0]]])
            or first_folder.get("parsed_album")
            or base_alb_key
        )
        add_finding(
            MusicAuditFinding(
                fingerprint=compute_finding_fingerprint(
                    "CROSS_FOLDER_ALBUM_SPLIT", "::".join(uniq_rels)
                ),
                detector_code="CROSS_FOLDER_ALBUM_SPLIT",
                severity="MEDIUM",
                folder_id=int(first_folder["id"]),
                summary=(
                    f"Album '{display_alb}' is split across {len(uniq_rels)} folders "
                    f"({', '.join(uniq_rels[:3])})"
                ),
                details={
                    "album": display_alb,
                    "folders": uniq_rels,
                    "track_counts": {r: len(tracks_by_scope[r]) for r in uniq_rels},
                },
                proposed_diff={
                    "options": ["merge_folders_opt_in", "disambiguate_album_title"],
                    "relocate_files": False,
                    "folders": uniq_rels,
                },
                state_hash=compute_tracks_state_hash(combined_cross),
            )
        )

    # ------------------------------------------------------------------
    # Detector 7: APPLEDOUBLE_OR_CORRUPT (LOW)
    # ------------------------------------------------------------------
    # 7a. AppleDouble ._* files recorded on music_folders
    for folder in folder_rows:
        folder_id = int(folder["id"])
        rel_path = str(folder["rel_path"])
        if folder_id in unsupported_only_folder_ids or rel_path in unsupported_only_scopes:
            continue
        raw_json = folder.get("appledouble_files_json") or "[]"
        try:
            ad_names = json.loads(raw_json) if isinstance(raw_json, str) else list(raw_json)
        except json.JSONDecodeError:
            ad_names = []

        for fname in sorted(set(str(n) for n in ad_names if str(n).startswith("._"))):
            if not is_audio_or_audio_appledouble(fname):
                continue
            full_rel = fname if rel_path == "." else f"{rel_path}/{fname}"
            abs_file = (Path(str(folder["abs_path"])) / fname).as_posix()
            add_finding(
                MusicAuditFinding(
                    fingerprint=compute_finding_fingerprint("APPLEDOUBLE_OR_CORRUPT", full_rel),
                    detector_code="APPLEDOUBLE_OR_CORRUPT",
                    severity="LOW",
                    folder_id=folder_id,
                    summary=f"macOS AppleDouble resource fork '{fname}' in '{rel_path}'",
                    details={
                        "kind": "appledouble",
                        "filename": fname,
                        "rel_path": full_rel,
                        "abs_path": abs_file,
                        "folder_rel_path": rel_path,
                    },
                    proposed_diff={
                        "action": "safe_cleanup_confirmation",
                        "auto_delete": False,
                        "target_path": abs_file,
                    },
                    state_hash=compute_tracks_state_hash(
                        [],
                        extra_context={
                            "kind": "appledouble",
                            "rel_path": full_rel,
                            "abs_path": abs_file,
                        },
                    ),
                )
            )

    # 7b. Any ._* entries directly present in music_tracks (e.g. fixture imports)
    for track in appledouble_track_rows:
        if int(track["folder_id"]) in unsupported_only_folder_ids:
            continue
        fname = str(track.get("filename") or Path(str(track.get("path") or "")).name)
        if not is_audio_or_audio_appledouble(fname):
            continue
        rel_file = str(track.get("rel_path") or fname)
        f_obj = folders_by_id.get(int(track["folder_id"]))
        add_finding(
            MusicAuditFinding(
                fingerprint=compute_finding_fingerprint("APPLEDOUBLE_OR_CORRUPT", rel_file),
                detector_code="APPLEDOUBLE_OR_CORRUPT",
                severity="LOW",
                folder_id=int(track["folder_id"]),
                track_id=int(track["id"]),
                summary=f"macOS AppleDouble resource fork '{fname}' indexed at '{rel_file}'",
                details={
                    "kind": "appledouble",
                    "filename": fname,
                    "rel_path": rel_file,
                    "abs_path": str(track["path"]),
                    **({"folder_rel_path": str(f_obj["rel_path"])} if f_obj else {}),
                },
                proposed_diff={
                    "action": "safe_cleanup_confirmation",
                    "auto_delete": False,
                    "target_path": str(track["path"]),
                },
                state_hash=compute_tracks_state_hash([track]),
            )
        )

    # 7c. Corrupt audio / M4A-as-MP3 via recorded header_error or targeted suspect-only probe
    for track in track_rows:
        fname = str(track.get("filename") or Path(str(track.get("path") or "")).name)
        if fname.startswith("._"):
            continue
        if not is_audio_or_audio_appledouble(fname):
            continue
        path_str = str(track.get("path") or fname)
        if not is_writable_audio_format(path_str):
            continue
        if int(track["folder_id"]) in unsupported_only_folder_ids:
            continue
        err = track.get("header_error")
        if not err and probe_suspect_headers and _is_suspect_track_for_probe(track):
            err = probe_audio_header(Path(str(track["path"])))
        if err:
            rel_file = str(track.get("rel_path") or fname)
            is_m4a_mp3 = "m4a-as-mp3" in str(err).lower() or "ftyp" in str(err).lower()
            f_obj = folders_by_id.get(int(track["folder_id"]))
            add_finding(
                MusicAuditFinding(
                    fingerprint=compute_finding_fingerprint("APPLEDOUBLE_OR_CORRUPT", f"corrupt::{rel_file}"),
                    detector_code="APPLEDOUBLE_OR_CORRUPT",
                    severity="LOW",
                    folder_id=int(track["folder_id"]),
                    track_id=int(track["id"]),
                    summary=(
                        f"{'Disguised M4A-as-MP3' if is_m4a_mp3 else 'Corrupt audio header'} "
                        f"in '{fname}': {err}"
                    ),
                    details={
                        "kind": "m4a_as_mp3" if is_m4a_mp3 else "corrupt_audio",
                        "filename": fname,
                        "rel_path": rel_file,
                        "abs_path": str(track["path"]),
                        "header_error": str(err),
                        **({"folder_rel_path": str(f_obj["rel_path"])} if f_obj else {}),
                    },
                    proposed_diff={
                        "action": "manual_inspection",
                        "auto_delete": False,
                        "target_path": str(track["path"]),
                    },
                    state_hash=compute_tracks_state_hash([track]),
                )
            )

    return findings


def run_music_audit(
    *,
    db_path: Optional[Path] = None,
    probe_suspect_headers: bool = True,
) -> dict[str, Any]:
    """
    Execute all 8 Music Anomaly Auditor detectors in SQLite, persist findings into
    music_audit_findings while suppressing previously applied (`resolved`) or
    `dismissed` fingerprints across re-scans unless underlying tags/files changed,
    and report non-writable audio files as `unsupported_format` informational skips.
    """
    t0 = time.perf_counter()
    init_db(db_path)
    audited_at = _utc_now_iso()

    with db_session(db_path) as read_conn:
        detected = detect_music_anomalies(
            read_conn, probe_suspect_headers=probe_suspect_headers
        )
        unsupported_skips = collect_unsupported_format_skips(read_conn)

    detected_by_fp = {f.fingerprint: f for f in detected}
    suppressed_count = 0

    with db_write_session(db_path) as conn:
        existing_rows = conn.execute(
            """
            SELECT id, fingerprint, status, state_hash, suppressed_state_hash
            FROM music_audit_findings
            WHERE fingerprint IS NOT NULL
            """
        ).fetchall()
        existing_by_fp = {str(r["fingerprint"]): dict(r) for r in existing_rows}

        # Delete stale OPEN findings that were resolved since the last run (chunked <= 400 IDs)
        stale_open_ids = [
            int(r["id"])
            for fp, r in existing_by_fp.items()
            if str(r["status"]).lower() == "open" and fp not in detected_by_fp
        ]
        for id_batch in chunk_ids(stale_open_ids):
            placeholders = ",".join("?" for _ in id_batch)
            conn.execute(
                f"DELETE FROM music_audit_findings WHERE id IN ({placeholders})",
                id_batch,
            )

        # Upsert active findings, preserving dismissed & resolved suppression unless
        # underlying tags, paths, file sizes, or mtimes changed.
        for fp, finding in detected_by_fp.items():
            existing = existing_by_fp.get(fp)
            if existing is not None:
                existing_status = str(existing["status"]).lower()
                if existing_status in ("dismissed", "resolved"):
                    baseline_hash = (
                        existing.get("suppressed_state_hash")
                        or existing.get("state_hash")
                    )
                    underlying_changed = bool(
                        finding.state_hash
                        and baseline_hash
                        and finding.state_hash != baseline_hash
                    )
                    if not underlying_changed:
                        suppressed_count += 1
                        conn.execute(
                            """
                            UPDATE music_audit_findings
                            SET folder_id = ?, track_id = ?, finding_type = ?, detector_code = ?,
                                severity = ?, summary = ?, details_json = ?, proposed_diff_json = ?,
                                state_hash = COALESCE(?, state_hash),
                                suppressed_state_hash = COALESCE(suppressed_state_hash, ?)
                            WHERE id = ?
                            """,
                            (
                                finding.folder_id,
                                finding.track_id,
                                finding.detector_code,
                                finding.detector_code,
                                finding.severity,
                                finding.summary,
                                json.dumps(finding.details),
                                json.dumps(finding.proposed_diff),
                                finding.state_hash,
                                finding.state_hash,
                                int(existing["id"]),
                            ),
                        )
                    else:
                        # Underlying tags/files changed: resurface finding cleanly
                        conn.execute(
                            """
                            UPDATE music_audit_findings
                            SET folder_id = ?, track_id = ?, finding_type = ?, detector_code = ?,
                                severity = ?, summary = ?, details_json = ?, proposed_diff_json = ?,
                                status = 'open',
                                resolved_at = NULL,
                                dismissed_reason = NULL,
                                dismissed_at = NULL,
                                state_hash = ?,
                                suppressed_state_hash = NULL
                            WHERE id = ?
                            """,
                            (
                                finding.folder_id,
                                finding.track_id,
                                finding.detector_code,
                                finding.detector_code,
                                finding.severity,
                                finding.summary,
                                json.dumps(finding.details),
                                json.dumps(finding.proposed_diff),
                                finding.state_hash,
                                int(existing["id"]),
                            ),
                        )
                else:
                    conn.execute(
                        """
                        UPDATE music_audit_findings
                        SET folder_id = ?, track_id = ?, finding_type = ?, detector_code = ?,
                            severity = ?, summary = ?, details_json = ?, proposed_diff_json = ?,
                            status = 'open', state_hash = ?
                        WHERE id = ?
                        """,
                        (
                            finding.folder_id,
                            finding.track_id,
                            finding.detector_code,
                            finding.detector_code,
                            finding.severity,
                            finding.summary,
                            json.dumps(finding.details),
                            json.dumps(finding.proposed_diff),
                            finding.state_hash,
                            int(existing["id"]),
                        ),
                    )
            else:
                conn.execute(
                    """
                    INSERT INTO music_audit_findings (
                        folder_id, track_id, fingerprint, finding_type, detector_code,
                        severity, summary, details_json, proposed_diff_json, status,
                        created_at, state_hash
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?, ?)
                    """,
                    (
                        finding.folder_id,
                        finding.track_id,
                        finding.fingerprint,
                        finding.detector_code,
                        finding.detector_code,
                        finding.severity,
                        finding.summary,
                        json.dumps(finding.details),
                        json.dumps(finding.proposed_diff),
                        audited_at,
                        finding.state_hash,
                    ),
                )

        # Compute fresh summary counts
        summary_rows = conn.execute(
            """
            SELECT COALESCE(detector_code, finding_type) AS code, severity, status, COUNT(*) AS cnt
            FROM music_audit_findings
            GROUP BY code, severity, status
            """
        ).fetchall()

    by_code: dict[str, int] = {code: 0 for code in ALL_DETECTOR_CODES}
    by_severity: dict[str, int] = {sev: 0 for sev in ALL_SEVERITIES}
    total_open = 0
    total_dismissed = 0
    total_resolved = 0

    for r in summary_rows:
        cnt = int(r["cnt"])
        st = str(r["status"]).lower()
        code = str(r["code"])
        sev = str(r["severity"]).upper()
        if st == "open":
            total_open += cnt
            by_code[code] = by_code.get(code, 0) + cnt
            by_severity[sev] = by_severity.get(sev, 0) + cnt
        elif st == "dismissed":
            total_dismissed += cnt
        elif st == "resolved":
            total_resolved += cnt

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return {
        "status": "completed",
        "audited_at": audited_at,
        "elapsed_ms": elapsed_ms,
        "total_open": total_open,
        "total_dismissed": total_dismissed,
        "total_resolved": total_resolved,
        "total_suppressed": suppressed_count,
        "total_detected": len(detected),
        "total_unsupported_format_skips": len(unsupported_skips),
        "unsupported_format_skips": unsupported_skips,
        "by_code": by_code,
        "by_severity": by_severity,
    }


def _serialize_finding_row(row: sqlite3.Row) -> dict[str, Any]:
    try:
        details = json.loads(row["details_json"] or "{}")
    except json.JSONDecodeError:
        details = {}
    try:
        proposed_diff = json.loads(row["proposed_diff_json"] or "{}")
    except json.JSONDecodeError:
        proposed_diff = {}

    code = str(row["detector_code"] or row["finding_type"])
    return {
        "id": int(row["id"]),
        "fingerprint": row["fingerprint"],
        "folder_id": row["folder_id"],
        "track_id": row["track_id"],
        "folder_rel_path": row["folder_rel_path"] or details.get("folder_rel_path"),
        "detector_code": code,
        "severity": str(row["severity"]).upper(),
        "status": str(row["status"]).lower(),
        "summary": str(row["summary"]),
        "details": details,
        "proposed_diff": proposed_diff,
        "tag_writable": is_tag_writable_finding(code, proposed_diff, relocate_files=False),
        "created_at": str(row["created_at"]),
        "resolved_at": row["resolved_at"],
        "dismissed_reason": row["dismissed_reason"],
        "dismissed_at": row["dismissed_at"],
    }


def list_music_audit_findings(
    *,
    db_path: Optional[Path] = None,
    code: Optional[str] = None,
    severity: Optional[str] = None,
    status: str = "open",
    q: str = "",
    page: int = 1,
    page_size: int = 50,
) -> dict[str, Any]:
    """Return paginated MusicAuditFinding records with summary counts by code, severity, and status."""
    init_db(db_path)

    norm_status = (status or "open").strip().lower()
    if norm_status not in ("open", "dismissed", "resolved", "all"):
        raise ValueError(f"Invalid status filter: {status}")

    norm_code: Optional[str] = None
    if code and code.strip() and code.strip().upper() != "ALL":
        candidate = code.strip().upper()
        if candidate not in ALL_DETECTOR_CODES:
            raise ValueError(f"Invalid detector code filter: {code}")
        norm_code = candidate

    norm_severity: Optional[str] = None
    if severity and severity.strip() and severity.strip().upper() != "ALL":
        candidate_sev = severity.strip().upper()
        if candidate_sev not in ALL_SEVERITIES:
            raise ValueError(f"Invalid severity filter: {severity}")
        norm_severity = candidate_sev

    safe_page = max(1, int(page))
    safe_page_size = max(1, min(int(page_size), 200))
    offset = (safe_page - 1) * safe_page_size

    where_clauses: list[str] = []
    params: list[Any] = []

    if norm_status != "all":
        where_clauses.append("f.status = ?")
        params.append(norm_status)
    if norm_code is not None:
        where_clauses.append("COALESCE(f.detector_code, f.finding_type) = ?")
        params.append(norm_code)
    if norm_severity is not None:
        where_clauses.append("UPPER(f.severity) = ?")
        params.append(norm_severity)

    q_clean = (q or "").strip().lower()
    if q_clean:
        like_pat = f"%{q_clean}%"
        where_clauses.append(
            "(LOWER(f.summary) LIKE ? OR LOWER(f.details_json) LIKE ? OR LOWER(COALESCE(mf.rel_path, '')) LIKE ?)"
        )
        params.extend([like_pat, like_pat, like_pat])

    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

    with db_session(db_path) as conn:
        total = int(
            conn.execute(
                f"""
                SELECT COUNT(*)
                FROM music_audit_findings f
                LEFT JOIN music_folders mf ON mf.id = f.folder_id
                {where_sql}
                """,
                params,
            ).fetchone()[0]
        )

        rows = conn.execute(
            f"""
            SELECT f.*, mf.rel_path AS folder_rel_path
            FROM music_audit_findings f
            LEFT JOIN music_folders mf ON mf.id = f.folder_id
            {where_sql}
            ORDER BY
                CASE UPPER(f.severity)
                    WHEN 'HIGH' THEN 0
                    WHEN 'MEDIUM' THEN 1
                    ELSE 2
                END ASC,
                COALESCE(f.detector_code, f.finding_type) ASC,
                f.id ASC
            LIMIT ? OFFSET ?
            """,
            [*params, safe_page_size, offset],
        ).fetchall()

        count_rows = conn.execute(
            """
            SELECT COALESCE(detector_code, finding_type) AS code, UPPER(severity) AS severity,
                   LOWER(status) AS status, COUNT(*) AS cnt
            FROM music_audit_findings
            GROUP BY code, severity, status
            """
        ).fetchall()

    by_code: dict[str, int] = {c: 0 for c in ALL_DETECTOR_CODES}
    by_severity: dict[str, int] = {s: 0 for s in ALL_SEVERITIES}
    by_status: dict[str, int] = {"open": 0, "dismissed": 0, "resolved": 0}

    for r in count_rows:
        cnt = int(r["cnt"])
        st = str(r["status"])
        c = str(r["code"])
        s = str(r["severity"])
        by_status[st] = by_status.get(st, 0) + cnt
        if norm_status == "all" or st == norm_status:
            by_code[c] = by_code.get(c, 0) + cnt
            by_severity[s] = by_severity.get(s, 0) + cnt

    return {
        "items": [_serialize_finding_row(r) for r in rows],
        "total": total,
        "page": safe_page,
        "page_size": safe_page_size,
        "total_pages": max(1, (total + safe_page_size - 1) // safe_page_size),
        "filters": {
            "code": norm_code or "ALL",
            "severity": norm_severity or "ALL",
            "status": norm_status,
            "q": q,
        },
        "counts": {
            "by_code": by_code,
            "by_severity": by_severity,
            "by_status": by_status,
        },
    }


def dismiss_music_audit_finding(
    finding_id: int,
    *,
    reason: Optional[str] = None,
    db_path: Optional[Path] = None,
) -> Optional[dict[str, Any]]:
    """Mark a finding as dismissed so legitimate exceptions do not resurface on re-audit unless underlying files/tags change."""
    init_db(db_path)
    now = _utc_now_iso()
    clean_reason = reason.strip()[:300] if reason and reason.strip() else None

    with db_write_session(db_path) as conn:
        existing = conn.execute(
            "SELECT * FROM music_audit_findings WHERE id = ?",
            (int(finding_id),),
        ).fetchone()
        if existing is None:
            return None

        cur_hash = compute_finding_state_hash_for_row(conn, existing) or existing["state_hash"]
        conn.execute(
            """
            UPDATE music_audit_findings
            SET status = 'dismissed',
                dismissed_reason = COALESCE(?, dismissed_reason),
                dismissed_at = ?,
                resolved_at = ?,
                state_hash = COALESCE(?, state_hash),
                suppressed_state_hash = COALESCE(?, suppressed_state_hash, state_hash)
            WHERE id = ?
            """,
            (clean_reason, now, now, cur_hash, cur_hash, int(finding_id)),
        )
        updated = conn.execute(
            """
            SELECT f.*, mf.rel_path AS folder_rel_path
            FROM music_audit_findings f
            LEFT JOIN music_folders mf ON mf.id = f.folder_id
            WHERE f.id = ?
            """,
            (int(finding_id),),
        ).fetchone()

    return _serialize_finding_row(updated) if updated else None


def reopen_music_audit_finding(
    finding_id: int,
    *,
    db_path: Optional[Path] = None,
) -> Optional[dict[str, Any]]:
    """Restore a previously dismissed or resolved finding back to open status."""
    init_db(db_path)
    with db_write_session(db_path) as conn:
        existing = conn.execute(
            "SELECT id FROM music_audit_findings WHERE id = ?",
            (int(finding_id),),
        ).fetchone()
        if existing is None:
            return None

        conn.execute(
            """
            UPDATE music_audit_findings
            SET status = 'open',
                dismissed_reason = NULL,
                dismissed_at = NULL,
                resolved_at = NULL,
                suppressed_state_hash = NULL
            WHERE id = ?
            """,
            (int(finding_id),),
        )
        updated = conn.execute(
            """
            SELECT f.*, mf.rel_path AS folder_rel_path
            FROM music_audit_findings f
            LEFT JOIN music_folders mf ON mf.id = f.folder_id
            WHERE f.id = ?
            """,
            (int(finding_id),),
        ).fetchone()

    return _serialize_finding_row(updated) if updated else None
