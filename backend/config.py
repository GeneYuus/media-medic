from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional, Sequence
from urllib.parse import urlparse, urlunparse


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw.strip())
    except ValueError:
        return default


def resolve_music_root() -> Path:
    """Resolve MUSIC_ROOT with graceful fallback to legacy /music/jellyfin alias."""
    explicit = os.getenv("MUSIC_ROOT", "").strip()
    if explicit:
        return Path(explicit)
    primary = Path("/media/music")
    legacy = Path("/music/jellyfin")
    if primary.exists():
        return primary
    if legacy.exists():
        return legacy
    return primary


def resolve_db_path() -> Path:
    """Resolve SQLite WAL database path with backwards-compatible env fallback."""
    raw = (
        os.getenv("MEDIA_MEDIC_DB_PATH", "").strip()
        or os.getenv("MUSIC_CURATOR_DB_PATH", "").strip()
        or "/data/media_medic.db"
    )
    return Path(raw)


def resolve_static_dir() -> Path:
    raw = (
        os.getenv("MEDIA_MEDIC_STATIC_DIR", "").strip()
        or os.getenv("MUSIC_CURATOR_STATIC_DIR", "").strip()
        or "/app/static"
    )
    return Path(raw)


# Canonical Pass 1 module-level configuration constants
APP_NAME: str = os.getenv("APP_NAME", "Media Medic")
APP_SHORT: str = os.getenv("APP_SHORT", "MM")
APP_VERSION: str = "1.0.0-pass13"

MUSIC_ROOT: Path = resolve_music_root()
JELLYFIN_MUSIC_ROOT: Path = Path(os.getenv("JELLYFIN_MUSIC_ROOT", "/music/jellyfin"))
MOVIES_ROOT: Path = Path(os.getenv("MOVIES_ROOT", "/media/movies"))
TV_ROOT: Path = Path(os.getenv("TV_ROOT", "/media/tv"))
STAGING_ROOT: Path = Path(os.getenv("STAGING_ROOT", "/staging"))
SABNZBD_INCOMPLETE_DIR: Path = Path(
    os.getenv("SABNZBD_INCOMPLETE_DIR", str(STAGING_ROOT / "sabnzbd" / "incomplete"))
)
SABNZBD_COMPLETE_DIR: Path = Path(
    os.getenv("SABNZBD_COMPLETE_DIR", str(STAGING_ROOT / "sabnzbd" / "complete"))
)
RDTCLIENT_STAGING_DIR: Path = Path(
    os.getenv("RDTCLIENT_STAGING_DIR", str(STAGING_ROOT / "rdtclient"))
)
REMUX_WORK_ROOT: Path = Path(os.getenv("REMUX_WORK_ROOT", "/remux-work"))
REMUX_OUT_ROOT: Path = Path(os.getenv("REMUX_OUT_ROOT", "/remux-out"))
DB_PATH: Path = resolve_db_path()

JELLYFIN_URL: str = os.getenv("JELLYFIN_URL", "http://jellyfin:8096")
JELLYFIN_API_KEY: str = os.getenv("JELLYFIN_API_KEY", "")
JELLYFIN_MUSIC_LIB_ID: str = os.getenv(
    "JELLYFIN_MUSIC_LIB_ID", "7e64e319657a9516ec78490da03edccb"
)

RADARR_URL: str = os.getenv("RADARR_URL", "http://radarr:7878")
RADARR_API_KEY: str = os.getenv("RADARR_API_KEY", "")
SONARR_URL: str = os.getenv("SONARR_URL", "http://sonarr:8989")
SONARR_API_KEY: str = os.getenv("SONARR_API_KEY", "")

# Pass 9 portable connector defaults (blank URLs remain unconfigured until explicitly set)
PROWLARR_URL: str = os.getenv("PROWLARR_URL", "")
PROWLARR_API_KEY: str = os.getenv("PROWLARR_API_KEY", "")
BAZARR_URL: str = os.getenv("BAZARR_URL", "")
BAZARR_API_KEY: str = os.getenv("BAZARR_API_KEY", "")
SABNZBD_URL: str = os.getenv("SABNZBD_URL", "")
SABNZBD_API_KEY: str = os.getenv("SABNZBD_API_KEY", "")
QBIT_URL: str = os.getenv("QBIT_URL", "")
QBIT_USERNAME: str = os.getenv("QBIT_USERNAME", "")
QBIT_PASSWORD: str = os.getenv("QBIT_PASSWORD", "")
PUBLIC_MEDIA_MEDIC_URL: str = os.getenv("PUBLIC_MEDIA_MEDIC_URL", "http://media-medic:3090")

DEFAULT_ARR_PATH_MAPS: str = (
    "/data/Movies=/media/movies,"
    "/data/TV=/media/tv,"
    "/movies=/media/movies,"
    "/data/media/movies=/media/movies,"
    "/tv=/media/tv,"
    "/data/media/tv=/media/tv"
)


def _parse_raw_path_map_entries(raw: str | None) -> list[tuple[str, str]]:
    text = (raw or "").strip()
    if not text:
        return []
    pairs: list[tuple[str, str]] = []
    seen_src: set[str] = set()
    for entry in text.split(","):
        cleaned = entry.strip()
        if not cleaned or "=" not in cleaned:
            continue
        src, dst = cleaned.split("=", 1)
        src_norm = src.strip().replace("\\", "/").rstrip("/")
        dst_norm = dst.strip().replace("\\", "/").rstrip("/")
        if not src_norm or not dst_norm:
            continue
        if src_norm not in seen_src:
            seen_src.add(src_norm)
            pairs.append((src_norm, dst_norm))
    return pairs


def parse_arr_path_maps(
    raw: str | None,
    *,
    merge_defaults: bool = True,
) -> list[tuple[str, str]]:
    """
    Parse comma-separated `arr_prefix=mm_prefix` pairs, longest prefix first.
    Runtime overrides take precedence over DEFAULT_ARR_PATH_MAPS when keys overlap,
    while preserving default mappings for unspecified prefixes.
    """
    custom_pairs = _parse_raw_path_map_entries(raw)
    merged: dict[str, str] = {}
    for src, dst in custom_pairs:
        merged[src] = dst
    if merge_defaults or not merged:
        for src, dst in _parse_raw_path_map_entries(DEFAULT_ARR_PATH_MAPS):
            merged.setdefault(src, dst)
    pairs = list(merged.items())
    pairs.sort(key=lambda item: len(item[0]), reverse=True)
    return pairs


def format_arr_path_maps(pairs: Sequence[tuple[str, str]]) -> str:
    return ",".join(f"{src}={dst}" for src, dst in pairs)


def _env_foreign_default_audio(default: str = "original") -> str:
    raw = os.getenv("FOREIGN_DEFAULT_AUDIO", default).strip().lower()
    return raw if raw in {"original", "english"} else default


def _env_int(name: str, default: int, *, min_value: int = 1) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return max(min_value, int(raw.strip()))
    except ValueError:
        return default


def _env_hw_accel(default: str = "cpu") -> str:
    raw = os.getenv("VIDEO_TRANSCODE_HW_ACCEL", default).strip().lower()
    return raw if raw in {"cpu", "nvenc", "qsv"} else default


def _env_qbit_flavor(default: str = "auto") -> str:
    raw = os.getenv("QBIT_FLAVOR", default).strip().lower()
    return raw if raw in {"auto", "rdtclient", "qbittorrent"} else default


def _env_clamped_float(
    name: str,
    default: float,
    *,
    min_value: float,
    max_value: float,
) -> float:
    val = _env_float(name, default)
    return max(min_value, min(max_value, val))


def parse_protected_indexer_names(
    raw: str | Sequence[str] | None,
    *,
    default: Sequence[str] = ("NZBgeek",),
) -> tuple[str, ...]:
    """Parse comma-separated or list protected indexer names, preserving order and deduplicating case-insensitively."""
    if raw is None:
        items: list[str] = list(default)
    elif isinstance(raw, str):
        items = [part.strip() for part in raw.split(",")]
    else:
        items = [str(part).strip() for part in raw]

    seen: set[str] = set()
    cleaned: list[str] = []
    for item in items:
        if not item:
            continue
        key = item.lower()
        if key not in seen:
            seen.add(key)
            cleaned.append(item)
    return tuple(cleaned)


def format_protected_indexer_names(names: Sequence[str]) -> str:
    return ",".join(parse_protected_indexer_names(names, default=()))


def _resolve_prowlarr_protected_names() -> tuple[str, ...]:
    raw_names = os.getenv("PROWLARR_WATCHDOG_PROTECTED_NAMES")
    if raw_names is not None:
        return parse_protected_indexer_names(raw_names, default=())
    raw_legacy = os.getenv("PROWLARR_WATCHDOG_PROTECTED_INDEXERS")
    if raw_legacy is not None:
        return parse_protected_indexer_names(raw_legacy, default=())
    return ("NZBgeek",)


def _resolve_prowlarr_watchdog_enabled(prowlarr_url: str, prowlarr_api_key: str) -> bool:
    default_enabled = bool(prowlarr_url and prowlarr_api_key)
    return _env_bool("PROWLARR_WATCHDOG_ENABLED", default_enabled)


QBIT_FLAVOR: str = _env_qbit_flavor("auto")
MM_WEBHOOK_SECRET: str = os.getenv("MM_WEBHOOK_SECRET", "")
ARR_WEBHOOK_SECRET: str = os.getenv("ARR_WEBHOOK_SECRET", "")
ARR_PATH_MAPS: str = os.getenv("ARR_PATH_MAPS", DEFAULT_ARR_PATH_MAPS)
FOREIGN_DEFAULT_AUDIO: str = _env_foreign_default_audio("original")
KEEP_LOSSLESS_AUDIO_DEFAULT: bool = _env_bool("KEEP_LOSSLESS_AUDIO_DEFAULT", False)

ARR_AUTO_REMUX_ON_IMPORT: bool = _env_bool("ARR_AUTO_REMUX_ON_IMPORT", False)
RELOCATE_FILES_DEFAULT: bool = _env_bool("RELOCATE_FILES_DEFAULT", False)
EXTERNAL_ENRICHMENT_DEFAULT: bool = _env_bool("EXTERNAL_ENRICHMENT_DEFAULT", False)
MIN_FREE_SPACE_MULTIPLIER: float = _env_float("MIN_FREE_SPACE_MULTIPLIER", 1.15)
ALWAYS_USE_STAGING: bool = os.getenv("ALWAYS_USE_STAGING", "true").lower() == "true"
STAGING_SPACE_MULTIPLIER: float = _env_float("STAGING_SPACE_MULTIPLIER", 2.1)
VIDEO_MAX_CONCURRENCY: int = _env_int("VIDEO_MAX_CONCURRENCY", 1, min_value=1)
VIDEO_TRANSCODE_HW_ACCEL: str = _env_hw_accel("cpu")

# Pass 10 Prowlarr Indexer Watchdog defaults
PROWLARR_WATCHDOG_ENABLED: bool = _resolve_prowlarr_watchdog_enabled(PROWLARR_URL, PROWLARR_API_KEY)
PROWLARR_WATCHDOG_INTERVAL_MINUTES: int = _env_int("PROWLARR_WATCHDOG_INTERVAL_MINUTES", 360, min_value=15)
PROWLARR_WATCHDOG_TIMEOUT_SECONDS: float = _env_clamped_float(
    "PROWLARR_WATCHDOG_TIMEOUT_SECONDS", 15.0, min_value=3.0, max_value=60.0
)
PROWLARR_WATCHDOG_PROTECT_USENET: bool = _env_bool("PROWLARR_WATCHDOG_PROTECT_USENET", True)
PROWLARR_WATCHDOG_PROTECTED_NAMES: tuple[str, ...] = _resolve_prowlarr_protected_names()
PROWLARR_WATCHDOG_AUTO_REENABLE_PROBE: bool = _env_bool("PROWLARR_WATCHDOG_AUTO_REENABLE_PROBE", False)


def _resolve_download_bridge_enabled(sabnzbd_url: str, qbit_url: str) -> bool:
    default_enabled = bool((sabnzbd_url or "").strip() or (qbit_url or "").strip())
    return _env_bool("DOWNLOAD_BRIDGE_ENABLED", default_enabled)


# Pass 11 Download Bridge defaults
DOWNLOAD_BRIDGE_ENABLED: bool = _resolve_download_bridge_enabled(SABNZBD_URL, QBIT_URL)
DOWNLOAD_BRIDGE_ACTIVE_POLL_SECONDS: float = _env_clamped_float(
    "DOWNLOAD_BRIDGE_ACTIVE_POLL_SECONDS", 5.0, min_value=2.0, max_value=60.0
)
DOWNLOAD_BRIDGE_IDLE_POLL_SECONDS: float = _env_clamped_float(
    "DOWNLOAD_BRIDGE_IDLE_POLL_SECONDS", 30.0, min_value=5.0, max_value=300.0
)
DOWNLOAD_BRIDGE_SETTLE_DELAY_SECONDS: float = _env_clamped_float(
    "DOWNLOAD_BRIDGE_SETTLE_DELAY_SECONDS", 2.0, min_value=0.0, max_value=30.0
)
DOWNLOAD_BRIDGE_COALESCE_WINDOW_SECONDS: float = _env_clamped_float(
    "DOWNLOAD_BRIDGE_COALESCE_WINDOW_SECONDS", 5.0, min_value=0.0, max_value=60.0
)

# Pass 12 Multi-Channel Notification defaults
TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "").strip()
NTFY_URL: str = os.getenv("NTFY_URL", "").strip()
NTFY_TOPIC: str = os.getenv("NTFY_TOPIC", "").strip()
NTFY_TOKEN: str = os.getenv("NTFY_TOKEN", "").strip()
DISCORD_WEBHOOK_URL: str = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
MM_STATUS_WEBHOOK_URL: str = os.getenv("MM_STATUS_WEBHOOK_URL", "").strip()

NOTIFY_TELEGRAM_ENABLED: bool = _env_bool(
    "NOTIFY_TELEGRAM_ENABLED", bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)
)
NOTIFY_NTFY_ENABLED: bool = _env_bool(
    "NOTIFY_NTFY_ENABLED", bool(NTFY_URL and NTFY_TOPIC)
)
NOTIFY_DISCORD_ENABLED: bool = _env_bool(
    "NOTIFY_DISCORD_ENABLED", bool(DISCORD_WEBHOOK_URL)
)
NOTIFY_WEBHOOK_ENABLED: bool = _env_bool(
    "NOTIFY_WEBHOOK_ENABLED", bool(MM_STATUS_WEBHOOK_URL)
)

NOTIFY_ON_DOWNLOAD: bool = _env_bool("NOTIFY_ON_DOWNLOAD", False)
NOTIFY_ON_DIRECT_PLAY_READY: bool = _env_bool("NOTIFY_ON_DIRECT_PLAY_READY", True)
NOTIFY_ON_REMUX_PROGRESS: bool = _env_bool("NOTIFY_ON_REMUX_PROGRESS", True)
NOTIFY_ON_REMUX_COMPLETE: bool = _env_bool("NOTIFY_ON_REMUX_COMPLETE", True)
NOTIFY_ON_FAILURE: bool = _env_bool("NOTIFY_ON_FAILURE", True)
NOTIFY_ON_WATCHDOG_SUSPEND: bool = _env_bool("NOTIFY_ON_WATCHDOG_SUSPEND", True)

TELEGRAM_EDIT_INTERVAL_SEC: float = _env_clamped_float(
    "TELEGRAM_EDIT_INTERVAL_SEC", 4.0, min_value=1.0, max_value=60.0
)
TELEGRAM_SILENT_UPDATES: bool = _env_bool("TELEGRAM_SILENT_UPDATES", True)
TELEGRAM_PING_ON_FAILURE: bool = _env_bool("TELEGRAM_PING_ON_FAILURE", True)
TELEGRAM_PING_ON_WATCHDOG: bool = _env_bool("TELEGRAM_PING_ON_WATCHDOG", True)
TELEGRAM_PING_ON_READY: bool = _env_bool("TELEGRAM_PING_ON_READY", False)
TELEGRAM_INCLUDE_HASHTAGS: bool = _env_bool("TELEGRAM_INCLUDE_HASHTAGS", True)

# Pass 12 Canonical State Machine, Webhook Deduplication & Stale-Trace Reconciler defaults
WEBHOOK_DEDUPE_SECONDS: int = _env_int("WEBHOOK_DEDUPE_SECONDS", 120, min_value=0)
STALE_TRACE_MINUTES: int = _env_int("STALE_TRACE_MINUTES", 30, min_value=1)
STALE_TRACE_RECONCILE_INTERVAL_SECONDS: int = _env_int(
    "STALE_TRACE_RECONCILE_INTERVAL_SECONDS", 300, min_value=15
)
STALE_TRACE_RECONCILER_ENABLED: bool = _env_bool("STALE_TRACE_RECONCILER_ENABLED", True)

# Pass 14 C: SSD Staging Orchestrator, Disk-Guard & Orphan Sweeper defaults
C_MIN_FREE_GB: float = _env_clamped_float("C_MIN_FREE_GB", 25.0, min_value=0.0, max_value=100000.0)
D_MIN_FREE_GB: float = _env_clamped_float("D_MIN_FREE_GB", 50.0, min_value=0.0, max_value=100000.0)
C_PREFLIGHT_MULTIPLIER: float = _env_clamped_float(
    "C_PREFLIGHT_MULTIPLIER", 1.2, min_value=1.0, max_value=10.0
)
STAGING_ORPHAN_HOURS: float = _env_clamped_float(
    "STAGING_ORPHAN_HOURS", 24.0, min_value=0.0, max_value=8760.0
)
# Pass 17 End-to-End C: Staging Enforcement & RemuxWork Cleanup defaults
KEEP_FAILED_REMUX_WORK: bool = _env_bool("KEEP_FAILED_REMUX_WORK", False)
STAGING_AUTO_SWEEP_ON_STARTUP: bool = _env_bool("STAGING_AUTO_SWEEP_ON_STARTUP", False)

_SECRET_URL_RE = re.compile(
    r"(https?://[^/\s:@]+:)([^@\s]+)(@)",
    re.IGNORECASE,
)
_TELEGRAM_BOT_URL_RE = re.compile(
    r"(bot\d+:[A-Za-z0-9_-]{8,})",
    re.IGNORECASE,
)
_DISCORD_HOOK_RE = re.compile(
    r"(https?://(?:canary\.|ptb\.)?discord(?:app)?\.com/api/webhooks/\d+/)([^\s\"'<>/?]+)",
    re.IGNORECASE,
)
_BEARER_TOKEN_RE = re.compile(
    r"(Bearer\s+)([A-Za-z0-9._~+/=-]{6,})",
    re.IGNORECASE,
)
_QUERY_SECRET_RE = re.compile(
    r"([?&](?:token|key|api_key|apikey|secret|password|auth|sig)=)([^&\s\"'<>]+)",
    re.IGNORECASE,
)


def fingerprint_secret(value: Optional[str]) -> str:
    """Return a non-reversible short SHA-256 fingerprint for safe internal DB indexing."""
    cleaned = (value or "").strip()
    if not cleaned:
        return ""
    digest = hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:16]
    return f"sha256:{digest}"


def scrub_secrets(
    text: Optional[str],
    settings: Optional["RuntimeSettings"] = None,
    extra_secrets: Sequence[Optional[str]] = (),
) -> str:
    """Scrub all configured secret values and token patterns from logs, errors, DB summaries, and SSE."""
    if not text:
        return ""
    cleaned = str(text)
    cfg = settings or get_settings()

    candidates: list[str] = [
        cfg.telegram_bot_token,
        cfg.telegram_chat_id,
        cfg.telegram_webhook_secret,
        cfg.ntfy_token,
        cfg.ntfy_topic,
        cfg.discord_webhook_url,
        cfg.status_webhook_url,
        cfg.mm_webhook_secret,
        cfg.arr_webhook_secret,
        cfg.jellyfin_api_key,
        cfg.radarr_api_key,
        cfg.sonarr_api_key,
        cfg.prowlarr_api_key,
        cfg.bazarr_api_key,
        cfg.sabnzbd_api_key,
        cfg.qbit_password,
        os.getenv("TELEGRAM_BOT_TOKEN", ""),
        os.getenv("TELEGRAM_CHAT_ID", ""),
        os.getenv("TELEGRAM_WEBHOOK_SECRET", ""),
        os.getenv("NTFY_TOKEN", ""),
        os.getenv("DISCORD_WEBHOOK_URL", ""),
        os.getenv("MM_STATUS_WEBHOOK_URL", ""),
        os.getenv("MM_WEBHOOK_SECRET", ""),
        os.getenv("ARR_WEBHOOK_SECRET", ""),
        os.getenv("BAZARR_API_KEY", ""),
    ]
    candidates.extend(str(s or "") for s in extra_secrets)

    # Also extract sensitive path segments from configured webhook URLs
    for hook in (cfg.discord_webhook_url, cfg.status_webhook_url):
        if hook:
            parsed = urlparse(hook)
            if parsed.password:
                candidates.append(parsed.password)
            if parsed.query:
                candidates.append(parsed.query)
            tail = (parsed.path or "").rstrip("/").split("/")[-1]
            if len(tail) >= 8:
                candidates.append(tail)

    # Replace longest secrets first to avoid partial replacements
    unique_secrets = sorted(
        {c.strip() for c in candidates if c and len(c.strip()) >= 4},
        key=len,
        reverse=True,
    )
    for secret in unique_secrets:
        if secret in cleaned:
            cleaned = cleaned.replace(secret, "[REDACTED]")

    cleaned = _SECRET_URL_RE.sub(r"\1[REDACTED]\3", cleaned)
    cleaned = _TELEGRAM_BOT_URL_RE.sub("bot[REDACTED]", cleaned)
    cleaned = _DISCORD_HOOK_RE.sub(r"\1[REDACTED]", cleaned)
    cleaned = _BEARER_TOKEN_RE.sub(r"\1[REDACTED]", cleaned)
    cleaned = _QUERY_SECRET_RE.sub(r"\1[REDACTED]", cleaned)
    return cleaned



def mask_secret(value: Optional[str]) -> Optional[str]:
    """Return a masked hint (e.g. `****a91f`) for configured secrets, never plaintext."""
    cleaned = (value or "").strip()
    if not cleaned:
        return None
    if len(cleaned) >= 8:
        return f"****{cleaned[-4:]}"
    if len(cleaned) >= 4:
        return f"****{cleaned[-2:]}"
    return "****"


def sanitize_url_for_display(raw_url: Optional[str]) -> str:
    """Strip any embedded userinfo (user:pass@) before returning a connector URL."""
    cleaned = (raw_url or "").strip().rstrip("/")
    if not cleaned:
        return ""
    parsed = urlparse(cleaned)
    if not parsed.scheme or not parsed.netloc:
        return cleaned
    if parsed.username is not None or parsed.password is not None:
        host = parsed.hostname or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        netloc = f"{host}:{parsed.port}" if parsed.port else host
        return urlunparse(
            (parsed.scheme, netloc, parsed.path, parsed.params, parsed.query, "")
        ).rstrip("/")
    return cleaned


def mask_url_secret(raw_url: Optional[str]) -> Optional[str]:
    """Mask secret path tokens/queries on webhook URLs while preserving host visibility."""
    cleaned = sanitize_url_for_display(raw_url)
    if not cleaned:
        return None
    parsed = urlparse(cleaned)
    if not parsed.scheme or not parsed.netloc:
        return mask_secret(cleaned)
    tail = (parsed.path or "").rstrip("/").split("/")[-1]
    hint = mask_secret(tail) if tail else "****"
    return f"{parsed.scheme}://{parsed.netloc}/{hint}"


@dataclass(frozen=True)
class RuntimeSettings:
    app_name: str
    app_short: str
    version: str
    music_root: Path
    movies_root: Path
    tv_root: Path
    staging_root: Path
    db_path: Path
    jellyfin_url: str
    jellyfin_api_key: str
    jellyfin_music_lib_id: str
    radarr_url: str
    radarr_api_key: str
    sonarr_url: str
    sonarr_api_key: str
    arr_webhook_secret: str
    arr_path_maps: tuple[tuple[str, str], ...]
    foreign_default_audio: str
    keep_lossless_audio_default: bool
    arr_auto_remux_on_import: bool
    relocate_files_default: bool
    external_enrichment_default: bool
    min_free_space_multiplier: float
    always_use_staging: bool = True
    staging_space_multiplier: float = 2.1
    video_max_concurrency: int = 1
    video_transcode_hw_accel: str = "cpu"
    prowlarr_url: str = ""
    prowlarr_api_key: str = ""
    sabnzbd_url: str = ""
    sabnzbd_api_key: str = ""
    qbit_url: str = ""
    qbit_username: str = ""
    qbit_password: str = ""
    qbit_flavor: str = "auto"
    public_media_medic_url: str = "http://media-medic:3090"
    prowlarr_watchdog_enabled: bool = False
    prowlarr_watchdog_interval_minutes: int = 360
    prowlarr_watchdog_timeout_seconds: float = 15.0
    prowlarr_watchdog_protect_usenet: bool = True
    prowlarr_watchdog_protected_names: tuple[str, ...] = ("NZBgeek",)
    prowlarr_watchdog_auto_reenable_probe: bool = False
    download_bridge_enabled: bool = False
    download_bridge_active_poll_seconds: float = 5.0
    download_bridge_idle_poll_seconds: float = 30.0
    download_bridge_settle_delay_seconds: float = 2.0
    download_bridge_coalesce_window_seconds: float = 5.0
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    ntfy_url: str = ""
    ntfy_topic: str = ""
    ntfy_token: str = ""
    discord_webhook_url: str = ""
    status_webhook_url: str = ""
    telegram_enabled: bool = False
    ntfy_enabled: bool = False
    discord_enabled: bool = False
    webhook_enabled: bool = False
    notify_on_download: bool = False
    notify_on_direct_play_ready: bool = True
    notify_on_remux_progress: bool = True
    notify_on_remux_complete: bool = True
    notify_on_failure: bool = True
    notify_on_watchdog_suspend: bool = True
    telegram_edit_interval_sec: float = 4.0
    telegram_silent_updates: bool = True
    telegram_ping_on_failure: bool = True
    telegram_ping_on_watchdog: bool = True
    telegram_ping_on_ready: bool = False
    telegram_include_hashtags: bool = True
    webhook_dedupe_seconds: int = 120
    stale_trace_minutes: int = 30
    stale_trace_reconcile_interval_seconds: int = 300
    stale_trace_reconciler_enabled: bool = True
    mm_webhook_secret: str = ""
    remux_work_root: Path = Path("/remux-work")
    remux_out_root: Path = Path("/remux-out")
    sabnzbd_incomplete_dir: Path = Path("/staging/sabnzbd/incomplete")
    sabnzbd_complete_dir: Path = Path("/staging/sabnzbd/complete")
    rdtclient_staging_dir: Path = Path("/staging/rdtclient")
    jellyfin_music_root: Path = Path("/music/jellyfin")
    c_min_free_gb: float = 25.0
    d_min_free_gb: float = 50.0
    c_preflight_multiplier: float = 1.2
    staging_orphan_hours: float = 24.0
    keep_failed_remux_work: bool = False
    staging_auto_sweep_on_startup: bool = False
    bazarr_url: str = ""
    bazarr_api_key: str = ""
    telegram_webhook_secret: str = ""
    ssh_host: str = "host.docker.internal"
    ssh_port: int = 22
    ssh_bridge_dir: Optional[Path] = None
    ssh_host_helper_url: str = ""

    @property
    def effective_webhook_secret(self) -> str:
        """Resolve shared webhook secret with MM_WEBHOOK_SECRET taking priority over legacy ARR_WEBHOOK_SECRET."""
        return (self.mm_webhook_secret or "").strip() or (self.arr_webhook_secret or "").strip()

    @property
    def webhook_secret_source(self) -> Optional[str]:
        if (self.mm_webhook_secret or "").strip():
            return "MM_WEBHOOK_SECRET"
        if (self.arr_webhook_secret or "").strip():
            return "ARR_WEBHOOK_SECRET"
        return None


Settings = RuntimeSettings


def get_settings() -> RuntimeSettings:
    """Read live environment settings (supports runtime overrides and test monkeypatching)."""
    return RuntimeSettings(
        app_name=os.getenv("APP_NAME", "Media Medic"),
        app_short=os.getenv("APP_SHORT", "MM"),
        version=APP_VERSION,
        music_root=resolve_music_root(),
        movies_root=Path(os.getenv("MOVIES_ROOT", "/media/movies")),
        tv_root=Path(os.getenv("TV_ROOT", "/media/tv")),
        staging_root=(staging_root := Path(os.getenv("STAGING_ROOT", "/staging"))),
        db_path=resolve_db_path(),
        jellyfin_url=os.getenv("JELLYFIN_URL", "http://jellyfin:8096").strip(),
        jellyfin_api_key=os.getenv("JELLYFIN_API_KEY", "").strip(),
        jellyfin_music_lib_id=os.getenv(
            "JELLYFIN_MUSIC_LIB_ID", "7e64e319657a9516ec78490da03edccb"
        ).strip(),
        radarr_url=os.getenv("RADARR_URL", "http://radarr:7878").strip(),
        radarr_api_key=os.getenv("RADARR_API_KEY", "").strip(),
        sonarr_url=os.getenv("SONARR_URL", "http://sonarr:8989").strip(),
        sonarr_api_key=os.getenv("SONARR_API_KEY", "").strip(),
        arr_webhook_secret=os.getenv("ARR_WEBHOOK_SECRET", "").strip(),
        arr_path_maps=tuple(parse_arr_path_maps(os.getenv("ARR_PATH_MAPS"))),
        foreign_default_audio=_env_foreign_default_audio("original"),
        keep_lossless_audio_default=_env_bool("KEEP_LOSSLESS_AUDIO_DEFAULT", False),
        arr_auto_remux_on_import=_env_bool("ARR_AUTO_REMUX_ON_IMPORT", False),
        relocate_files_default=_env_bool("RELOCATE_FILES_DEFAULT", False),
        external_enrichment_default=_env_bool("EXTERNAL_ENRICHMENT_DEFAULT", False),
        min_free_space_multiplier=_env_float("MIN_FREE_SPACE_MULTIPLIER", 1.15),
        always_use_staging=_env_bool("ALWAYS_USE_STAGING", True),
        staging_space_multiplier=_env_float("STAGING_SPACE_MULTIPLIER", 2.1),
        video_max_concurrency=_env_int("VIDEO_MAX_CONCURRENCY", 1, min_value=1),
        video_transcode_hw_accel=_env_hw_accel("cpu"),
        prowlarr_url=(prowlarr_url := os.getenv("PROWLARR_URL", "").strip()),
        prowlarr_api_key=(prowlarr_api_key := os.getenv("PROWLARR_API_KEY", "").strip()),
        sabnzbd_url=(sabnzbd_url := os.getenv("SABNZBD_URL", "").strip()),
        sabnzbd_api_key=os.getenv("SABNZBD_API_KEY", "").strip(),
        qbit_url=(qbit_url := os.getenv("QBIT_URL", "").strip()),
        qbit_username=os.getenv("QBIT_USERNAME", "").strip(),
        qbit_password=os.getenv("QBIT_PASSWORD", "").strip(),
        qbit_flavor=_env_qbit_flavor("auto"),
        public_media_medic_url=(
            os.getenv("PUBLIC_MEDIA_MEDIC_URL", "http://media-medic:3090").strip()
            or "http://media-medic:3090"
        ),
        prowlarr_watchdog_enabled=_resolve_prowlarr_watchdog_enabled(
            prowlarr_url, prowlarr_api_key
        ),
        prowlarr_watchdog_interval_minutes=_env_int(
            "PROWLARR_WATCHDOG_INTERVAL_MINUTES", 360, min_value=15
        ),
        prowlarr_watchdog_timeout_seconds=_env_clamped_float(
            "PROWLARR_WATCHDOG_TIMEOUT_SECONDS", 15.0, min_value=3.0, max_value=60.0
        ),
        prowlarr_watchdog_protect_usenet=_env_bool(
            "PROWLARR_WATCHDOG_PROTECT_USENET", True
        ),
        prowlarr_watchdog_protected_names=_resolve_prowlarr_protected_names(),
        prowlarr_watchdog_auto_reenable_probe=_env_bool(
            "PROWLARR_WATCHDOG_AUTO_REENABLE_PROBE", False
        ),
        download_bridge_enabled=_resolve_download_bridge_enabled(
            sabnzbd_url, qbit_url
        ),
        download_bridge_active_poll_seconds=_env_clamped_float(
            "DOWNLOAD_BRIDGE_ACTIVE_POLL_SECONDS", 5.0, min_value=2.0, max_value=60.0
        ),
        download_bridge_idle_poll_seconds=_env_clamped_float(
            "DOWNLOAD_BRIDGE_IDLE_POLL_SECONDS", 30.0, min_value=5.0, max_value=300.0
        ),
        download_bridge_settle_delay_seconds=_env_clamped_float(
            "DOWNLOAD_BRIDGE_SETTLE_DELAY_SECONDS", 2.0, min_value=0.0, max_value=30.0
        ),
        download_bridge_coalesce_window_seconds=_env_clamped_float(
            "DOWNLOAD_BRIDGE_COALESCE_WINDOW_SECONDS", 5.0, min_value=0.0, max_value=60.0
        ),
        telegram_bot_token=(tg_token := os.getenv("TELEGRAM_BOT_TOKEN", "").strip()),
        telegram_chat_id=(tg_chat := os.getenv("TELEGRAM_CHAT_ID", "").strip()),
        ntfy_url=(ntfy_url := os.getenv("NTFY_URL", "").strip().rstrip("/")),
        ntfy_topic=(ntfy_topic := os.getenv("NTFY_TOPIC", "").strip()),
        ntfy_token=os.getenv("NTFY_TOKEN", "").strip(),
        discord_webhook_url=(discord_url := os.getenv("DISCORD_WEBHOOK_URL", "").strip()),
        status_webhook_url=(status_hook := os.getenv("MM_STATUS_WEBHOOK_URL", "").strip()),
        telegram_enabled=_env_bool("NOTIFY_TELEGRAM_ENABLED", bool(tg_token and tg_chat)),
        ntfy_enabled=_env_bool("NOTIFY_NTFY_ENABLED", bool(ntfy_url and ntfy_topic)),
        discord_enabled=_env_bool("NOTIFY_DISCORD_ENABLED", bool(discord_url)),
        webhook_enabled=_env_bool("NOTIFY_WEBHOOK_ENABLED", bool(status_hook)),
        notify_on_download=_env_bool("NOTIFY_ON_DOWNLOAD", False),
        notify_on_direct_play_ready=_env_bool("NOTIFY_ON_DIRECT_PLAY_READY", True),
        notify_on_remux_progress=_env_bool("NOTIFY_ON_REMUX_PROGRESS", True),
        notify_on_remux_complete=_env_bool("NOTIFY_ON_REMUX_COMPLETE", True),
        notify_on_failure=_env_bool("NOTIFY_ON_FAILURE", True),
        notify_on_watchdog_suspend=_env_bool("NOTIFY_ON_WATCHDOG_SUSPEND", True),
        telegram_edit_interval_sec=_env_clamped_float(
            "TELEGRAM_EDIT_INTERVAL_SEC", 4.0, min_value=1.0, max_value=60.0
        ),
        telegram_silent_updates=_env_bool("TELEGRAM_SILENT_UPDATES", True),
        telegram_ping_on_failure=_env_bool("TELEGRAM_PING_ON_FAILURE", True),
        telegram_ping_on_watchdog=_env_bool("TELEGRAM_PING_ON_WATCHDOG", True),
        telegram_ping_on_ready=_env_bool("TELEGRAM_PING_ON_READY", False),
        telegram_include_hashtags=_env_bool("TELEGRAM_INCLUDE_HASHTAGS", True),
        webhook_dedupe_seconds=_env_int("WEBHOOK_DEDUPE_SECONDS", 120, min_value=0),
        stale_trace_minutes=_env_int("STALE_TRACE_MINUTES", 30, min_value=1),
        stale_trace_reconcile_interval_seconds=_env_int(
            "STALE_TRACE_RECONCILE_INTERVAL_SECONDS", 300, min_value=15
        ),
        stale_trace_reconciler_enabled=_env_bool("STALE_TRACE_RECONCILER_ENABLED", True),
        mm_webhook_secret=os.getenv("MM_WEBHOOK_SECRET", "").strip(),
        remux_work_root=Path(os.getenv("REMUX_WORK_ROOT", "/remux-work")),
        remux_out_root=Path(os.getenv("REMUX_OUT_ROOT", "/remux-out")),
        sabnzbd_incomplete_dir=Path(
            os.getenv("SABNZBD_INCOMPLETE_DIR", "").strip()
            or str(staging_root / "sabnzbd" / "incomplete")
        ),
        sabnzbd_complete_dir=Path(
            os.getenv("SABNZBD_COMPLETE_DIR", "").strip()
            or str(staging_root / "sabnzbd" / "complete")
        ),
        rdtclient_staging_dir=Path(
            os.getenv("RDTCLIENT_STAGING_DIR", "").strip()
            or str(staging_root / "rdtclient")
        ),
        jellyfin_music_root=Path(os.getenv("JELLYFIN_MUSIC_ROOT", "/music/jellyfin")),
        c_min_free_gb=_env_clamped_float("C_MIN_FREE_GB", 25.0, min_value=0.0, max_value=100000.0),
        d_min_free_gb=_env_clamped_float("D_MIN_FREE_GB", 50.0, min_value=0.0, max_value=100000.0),
        c_preflight_multiplier=_env_clamped_float(
            "C_PREFLIGHT_MULTIPLIER", 1.2, min_value=1.0, max_value=10.0
        ),
        staging_orphan_hours=_env_clamped_float(
            "STAGING_ORPHAN_HOURS", 24.0, min_value=0.0, max_value=8760.0
        ),
        keep_failed_remux_work=_env_bool("KEEP_FAILED_REMUX_WORK", False),
        staging_auto_sweep_on_startup=_env_bool("STAGING_AUTO_SWEEP_ON_STARTUP", False),
        bazarr_url=os.getenv("BAZARR_URL", "").strip(),
        bazarr_api_key=os.getenv("BAZARR_API_KEY", "").strip(),
        telegram_webhook_secret=os.getenv("TELEGRAM_WEBHOOK_SECRET", "").strip(),
        ssh_host=(os.getenv("MM_SSH_HOST", "host.docker.internal").strip() or "host.docker.internal"),
        ssh_port=_env_int("MM_SSH_PORT", 22, min_value=1),
        ssh_bridge_dir=(
            Path(raw_bridge)
            if (raw_bridge := os.getenv("MM_SSH_BRIDGE_DIR", "").strip())
            else None
        ),
        ssh_host_helper_url=os.getenv("MM_SSH_HOST_HELPER_URL", "").strip(),
    )


def redact_notification_config_for_api(
    settings: Optional[RuntimeSettings] = None,
) -> dict[str, Any]:
    """Return secret-redacted multi-channel notification config & subscription flags."""
    cfg = settings or get_settings()
    tg_configured = bool(cfg.telegram_bot_token and cfg.telegram_chat_id)
    ntfy_configured = bool(cfg.ntfy_url and cfg.ntfy_topic)
    discord_configured = bool(cfg.discord_webhook_url)
    webhook_configured = bool(cfg.status_webhook_url)

    return {
        "telegram_enabled": bool(cfg.telegram_enabled),
        "telegram_configured": tg_configured,
        "telegram_bot_token_configured": bool(cfg.telegram_bot_token),
        "telegram_bot_token_hint": mask_secret(cfg.telegram_bot_token),
        "telegram_chat_id_configured": bool(cfg.telegram_chat_id),
        "telegram_chat_id_hint": mask_secret(cfg.telegram_chat_id),
        "telegram_edit_interval_sec": float(cfg.telegram_edit_interval_sec),
        "telegram_silent_updates": bool(cfg.telegram_silent_updates),
        "telegram_ping_on_failure": bool(cfg.telegram_ping_on_failure),
        "telegram_ping_on_watchdog": bool(cfg.telegram_ping_on_watchdog),
        "telegram_ping_on_ready": bool(cfg.telegram_ping_on_ready),
        "telegram_include_hashtags": bool(cfg.telegram_include_hashtags),
        "ntfy_enabled": bool(cfg.ntfy_enabled),
        "ntfy_configured": ntfy_configured,
        "ntfy_url": sanitize_url_for_display(cfg.ntfy_url),
        "ntfy_topic_configured": bool(cfg.ntfy_topic),
        "ntfy_topic_hint": mask_secret(cfg.ntfy_topic),
        "ntfy_token_configured": bool(cfg.ntfy_token),
        "ntfy_token_hint": mask_secret(cfg.ntfy_token),
        "discord_enabled": bool(cfg.discord_enabled),
        "discord_configured": discord_configured,
        "discord_webhook_url_hint": mask_url_secret(cfg.discord_webhook_url),
        "webhook_enabled": bool(cfg.webhook_enabled),
        "webhook_configured": webhook_configured,
        "status_webhook_url_configured": webhook_configured,
        "status_webhook_url_hint": mask_url_secret(cfg.status_webhook_url),
        "hmac_signing_configured": bool(cfg.arr_webhook_secret),
        "hmac_signing_hint": mask_secret(cfg.arr_webhook_secret),
        "subscriptions": {
            "notify_on_download": bool(cfg.notify_on_download),
            "notify_on_direct_play_ready": bool(cfg.notify_on_direct_play_ready),
            "notify_on_remux_progress": bool(cfg.notify_on_remux_progress),
            "notify_on_remux_complete": bool(cfg.notify_on_remux_complete),
            "notify_on_failure": bool(cfg.notify_on_failure),
            "notify_on_watchdog_suspend": bool(cfg.notify_on_watchdog_suspend),
        },
        "notify_on_download": bool(cfg.notify_on_download),
        "notify_on_direct_play_ready": bool(cfg.notify_on_direct_play_ready),
        "notify_on_remux_progress": bool(cfg.notify_on_remux_progress),
        "notify_on_remux_complete": bool(cfg.notify_on_remux_complete),
        "notify_on_failure": bool(cfg.notify_on_failure),
        "notify_on_watchdog_suspend": bool(cfg.notify_on_watchdog_suspend),
    }


def redact_settings_for_api(settings: Optional[RuntimeSettings] = None) -> dict[str, Any]:
    """
    Serialize runtime settings for API responses with strict secret redaction.
    Raw API keys, passwords, webhook secrets, and bot tokens are NEVER returned.
    """
    cfg = settings or get_settings()
    notif = redact_notification_config_for_api(cfg)

    return {
        "arr_auto_remux_on_import": cfg.arr_auto_remux_on_import,
        "keep_lossless_audio_default": cfg.keep_lossless_audio_default,
        "foreign_default_audio": cfg.foreign_default_audio,
        "always_use_staging": cfg.always_use_staging,
        "external_enrichment_default": cfg.external_enrichment_default,
        "relocate_files_default": cfg.relocate_files_default,
        "min_free_space_multiplier": cfg.min_free_space_multiplier,
        "staging_space_multiplier": cfg.staging_space_multiplier,
        "video_max_concurrency": cfg.video_max_concurrency,
        "video_transcode_hw_accel": cfg.video_transcode_hw_accel,
        "public_media_medic_url": sanitize_url_for_display(cfg.public_media_medic_url),
        "arr_path_maps": [
            {"source": src, "target": dst} for src, dst in cfg.arr_path_maps
        ],
        "arr_path_maps_raw": format_arr_path_maps(cfg.arr_path_maps),
        "jellyfin_url": sanitize_url_for_display(cfg.jellyfin_url),
        "jellyfin_api_key_configured": bool(cfg.jellyfin_api_key),
        "jellyfin_api_key_hint": mask_secret(cfg.jellyfin_api_key),
        "radarr_url": sanitize_url_for_display(cfg.radarr_url),
        "radarr_api_key_configured": bool(cfg.radarr_api_key),
        "radarr_api_key_hint": mask_secret(cfg.radarr_api_key),
        "sonarr_url": sanitize_url_for_display(cfg.sonarr_url),
        "sonarr_api_key_configured": bool(cfg.sonarr_api_key),
        "sonarr_api_key_hint": mask_secret(cfg.sonarr_api_key),
        "arr_webhook_secret_configured": bool(cfg.arr_webhook_secret),
        "arr_webhook_secret_hint": mask_secret(cfg.arr_webhook_secret),
        "mm_webhook_secret_configured": bool(cfg.mm_webhook_secret),
        "mm_webhook_secret_hint": mask_secret(cfg.mm_webhook_secret),
        "webhook_secret_configured": bool(cfg.effective_webhook_secret),
        "webhook_secret_source": cfg.webhook_secret_source,
        "webhook_secret_hint": mask_secret(cfg.effective_webhook_secret),
        "prowlarr_url": sanitize_url_for_display(cfg.prowlarr_url),
        "prowlarr_api_key_configured": bool(cfg.prowlarr_api_key),
        "prowlarr_api_key_hint": mask_secret(cfg.prowlarr_api_key),
        "bazarr_url": sanitize_url_for_display(cfg.bazarr_url),
        "bazarr_api_key_configured": bool(cfg.bazarr_api_key),
        "bazarr_api_key_hint": mask_secret(cfg.bazarr_api_key),
        "staging_root": cfg.staging_root.as_posix(),
        "sabnzbd_incomplete_dir": cfg.sabnzbd_incomplete_dir.as_posix(),
        "sabnzbd_complete_dir": cfg.sabnzbd_complete_dir.as_posix(),
        "rdtclient_staging_dir": cfg.rdtclient_staging_dir.as_posix(),
        "remux_work_root": cfg.remux_work_root.as_posix(),
        "remux_out_root": cfg.remux_out_root.as_posix(),
        "keep_failed_remux_work": bool(cfg.keep_failed_remux_work),
        "staging_auto_sweep_on_startup": bool(cfg.staging_auto_sweep_on_startup),
        "prowlarr_watchdog_enabled": cfg.prowlarr_watchdog_enabled,
        "prowlarr_watchdog_interval_minutes": cfg.prowlarr_watchdog_interval_minutes,
        "prowlarr_watchdog_timeout_seconds": cfg.prowlarr_watchdog_timeout_seconds,
        "prowlarr_watchdog_protect_usenet": cfg.prowlarr_watchdog_protect_usenet,
        "prowlarr_watchdog_protected_names": list(cfg.prowlarr_watchdog_protected_names),
        "prowlarr_watchdog_auto_reenable_probe": cfg.prowlarr_watchdog_auto_reenable_probe,
        "sabnzbd_url": sanitize_url_for_display(cfg.sabnzbd_url),
        "sabnzbd_api_key_configured": bool(cfg.sabnzbd_api_key),
        "sabnzbd_api_key_hint": mask_secret(cfg.sabnzbd_api_key),
        "qbit_url": sanitize_url_for_display(cfg.qbit_url),
        "qbit_username": cfg.qbit_username,
        "qbit_flavor": cfg.qbit_flavor,
        "qbit_password_configured": bool(cfg.qbit_password),
        "qbit_password_hint": mask_secret(cfg.qbit_password),
        "download_bridge_enabled": cfg.download_bridge_enabled,
        "download_bridge_active_poll_seconds": cfg.download_bridge_active_poll_seconds,
        "download_bridge_idle_poll_seconds": cfg.download_bridge_idle_poll_seconds,
        "download_bridge_settle_delay_seconds": cfg.download_bridge_settle_delay_seconds,
        "download_bridge_coalesce_window_seconds": cfg.download_bridge_coalesce_window_seconds,
        "telegram_enabled": notif["telegram_enabled"],
        "telegram_configured": notif["telegram_configured"],
        "telegram_bot_token_hint": notif["telegram_bot_token_hint"],
        "telegram_chat_id_hint": notif["telegram_chat_id_hint"],
        "telegram_edit_interval_sec": notif["telegram_edit_interval_sec"],
        "telegram_silent_updates": notif["telegram_silent_updates"],
        "telegram_ping_on_failure": notif["telegram_ping_on_failure"],
        "telegram_ping_on_watchdog": notif["telegram_ping_on_watchdog"],
        "telegram_ping_on_ready": notif["telegram_ping_on_ready"],
        "telegram_include_hashtags": notif["telegram_include_hashtags"],
        "ntfy_enabled": notif["ntfy_enabled"],
        "ntfy_configured": notif["ntfy_configured"],
        "ntfy_url": notif["ntfy_url"],
        "ntfy_topic_hint": notif["ntfy_topic_hint"],
        "ntfy_token_configured": notif["ntfy_token_configured"],
        "ntfy_token_hint": notif["ntfy_token_hint"],
        "discord_enabled": notif["discord_enabled"],
        "discord_configured": notif["discord_configured"],
        "discord_webhook_url_hint": notif["discord_webhook_url_hint"],
        "webhook_enabled": notif["webhook_enabled"],
        "status_webhook_url_configured": notif["status_webhook_url_configured"],
        "status_webhook_url_hint": notif["status_webhook_url_hint"],
        "notify_on_download": notif["notify_on_download"],
        "notify_on_direct_play_ready": notif["notify_on_direct_play_ready"],
        "notify_on_remux_progress": notif["notify_on_remux_progress"],
        "notify_on_remux_complete": notif["notify_on_remux_complete"],
        "notify_on_failure": notif["notify_on_failure"],
        "notify_on_watchdog_suspend": notif["notify_on_watchdog_suspend"],
        "webhook_dedupe_seconds": cfg.webhook_dedupe_seconds,
        "stale_trace_minutes": cfg.stale_trace_minutes,
        "stale_trace_reconcile_interval_seconds": cfg.stale_trace_reconcile_interval_seconds,
        "stale_trace_reconciler_enabled": cfg.stale_trace_reconciler_enabled,
    }
