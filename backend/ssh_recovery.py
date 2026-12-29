"""Windows host OpenSSH probe, bridge trigger, and PS 5.1 recovery scripts."""
from __future__ import annotations

import asyncio
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import httpx

from .config import Settings, get_settings

_HOST_BAD_RE = re.compile(r"""[\s;&|`'"<>\\]""")
_WATCHDOG_FRESH_SEC = 180.0


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _validate_host(raw: Optional[str], default_host: str) -> str:
    host = (raw if raw is not None else default_host or "").strip()
    if not host or len(host) > 128 or _HOST_BAD_RE.search(host):
        raise ValueError("Invalid SSH host")
    return host


def _validate_port(raw: Optional[int], default_port: int) -> int:
    val = int(default_port if raw is None else raw)
    if val < 1 or val > 65535:
        raise ValueError("SSH port must be between 1 and 65535")
    return val


def _resolve_bridge_dir(cfg: Settings) -> Path:
    if cfg.ssh_bridge_dir is not None:
        return Path(cfg.ssh_bridge_dir)
    return Path(cfg.staging_root) / ".mm-ssh-bridge"


def _build_ps51_oneline(port: int) -> str:
    return (
        "Set-Service -Name sshd -StartupType Automatic; "
        "Start-Service -Name sshd; "
        "if (-not (Get-NetFirewallRule -Name 'OpenSSH-Server-In-TCP' "
        "-ErrorAction SilentlyContinue)) { "
        "New-NetFirewallRule -Name 'OpenSSH-Server-In-TCP' "
        "-DisplayName 'OpenSSH Server (sshd)' -Enabled True "
        f"-Direction Inbound -Protocol TCP -Action Allow -LocalPort {port} "
        "} else { Enable-NetFirewallRule -Name 'OpenSSH-Server-In-TCP' }"
    )


def _read_json(path: Path) -> Optional[dict[str, Any]]:
    try:
        if not path.is_file():
            return None
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def _inspect_bridge(bridge_dir: Path) -> dict[str, Any]:
    hb = _read_json(bridge_dir / "heartbeat.json")
    last_seen: Optional[str] = None
    sshd_status: Optional[str] = None
    active = False
    if hb:
        raw_ts = hb.get("last_seen") or hb.get("checked_at") or hb.get("timestamp")
        if isinstance(raw_ts, str) and raw_ts.strip():
            last_seen = raw_ts.strip()
            try:
                dt = datetime.fromisoformat(last_seen.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                age = (datetime.now(timezone.utc) - dt).total_seconds()
                active = age <= _WATCHDOG_FRESH_SEC
            except Exception:
                active = False
        raw_st = hb.get("sshd_status") or hb.get("status")
        if isinstance(raw_st, str):
            sshd_status = raw_st.strip() or None
    return {
        "watchdog_active": active,
        "watchdog_last_seen": last_seen,
        "watchdog_sshd_status": sshd_status,
        "pending_request": _read_json(bridge_dir / "reenable-request.json"),
        "last_result": _read_json(bridge_dir / "last-result.json"),
    }


async def probe_ssh_endpoint(
    host: str, port: int, timeout_sec: float = 2.0
) -> dict[str, Any]:
    checked_at = _utc_now_iso()
    t0 = time.monotonic()
    writer = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout_sec
        )
        latency_ms = round((time.monotonic() - t0) * 1000.0, 2)
        banner: Optional[str] = None
        try:
            raw = await asyncio.wait_for(reader.readline(), timeout=min(1.0, timeout_sec))
            if raw:
                banner = raw.decode("utf-8", errors="replace").strip() or None
        except Exception:
            banner = None
        return {
            "host": host,
            "port": port,
            "reachable": True,
            "ssh_banner_valid": bool(banner and banner.startswith("SSH-")),
            "banner": banner,
            "latency_ms": latency_ms,
            "error": None,
            "checked_at": checked_at,
        }
    except Exception as exc:
        return {
            "host": host,
            "port": port,
            "reachable": False,
            "ssh_banner_valid": False,
            "banner": None,
            "latency_ms": None,
            "error": str(exc) or type(exc).__name__,
            "checked_at": checked_at,
        }
    finally:
        if writer is not None:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass


async def get_ssh_recovery_status(
    host: Optional[str] = None,
    port: Optional[int] = None,
    settings: Optional[Settings] = None,
) -> dict[str, Any]:
    cfg = settings or get_settings()
    resolved_host = _validate_host(host, cfg.ssh_host)
    resolved_port = _validate_port(port, cfg.ssh_port)
    bridge_dir = _resolve_bridge_dir(cfg)
    probe = await probe_ssh_endpoint(resolved_host, resolved_port)
    bridge = _inspect_bridge(bridge_dir)
    return {
        "ok": True,
        "status": "online" if probe["reachable"] else "offline",
        "host": resolved_host,
        "port": resolved_port,
        "reachable": bool(probe["reachable"]),
        "ssh_banner_valid": bool(probe["ssh_banner_valid"]),
        "banner": probe["banner"],
        "latency_ms": probe["latency_ms"],
        "error": probe["error"],
        "checked_at": probe["checked_at"],
        "bridge_dir": str(bridge_dir),
        "watchdog_active": bridge["watchdog_active"],
        "watchdog_last_seen": bridge["watchdog_last_seen"],
        "watchdog_sshd_status": bridge["watchdog_sshd_status"],
        "pending_request": bridge["pending_request"],
        "last_result": bridge["last_result"],
        "host_helper_configured": bool((cfg.ssh_host_helper_url or "").strip()),
        "powershell_oneline": _build_ps51_oneline(resolved_port),
    }


async def trigger_ssh_reenable(
    host: Optional[str] = None,
    port: Optional[int] = None,
    wait_seconds: float = 3.0,
    settings: Optional[Settings] = None,
) -> dict[str, Any]:
    cfg = settings or get_settings()
    r_host = _validate_host(host, cfg.ssh_host)
    r_port = _validate_port(port, cfg.ssh_port)
    wait_sec = max(0.0, min(10.0, float(wait_seconds)))
    bdir = _resolve_bridge_dir(cfg)
    ps_cmd = _build_ps51_oneline(r_port)
    bridge = _inspect_bridge(bdir)

    probe = await probe_ssh_endpoint(r_host, r_port)
    if probe["reachable"]:
        return {
            "ok": True, "action": "already_online",
            "message": "SSH endpoint is already reachable.",
            "request_id": None, "trigger_written": False, "trigger_error": None,
            "helper_notified": False, "helper_error": None,
            "watchdog_active": bridge["watchdog_active"],
            "probe": probe, "powershell_oneline": ps_cmd, "bridge_dir": str(bdir),
        }

    req_id = uuid.uuid4().hex[:12]
    trig_ok, trig_err = False, None
    payload = {"request_id": req_id, "host": r_host, "port": r_port, "requested_at": _utc_now_iso()}
    try:
        bdir.mkdir(parents=True, exist_ok=True)
        tmp = bdir / f".reenable-{req_id}.tmp"
        tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        os.replace(tmp, bdir / "reenable-request.json")
        trig_ok = True
    except Exception as exc:
        trig_err = str(exc)

    help_ok, help_err = False, None
    h_url = (cfg.ssh_host_helper_url or "").strip()
    if h_url:
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                r = await client.post(h_url, json=payload)
                help_ok = 200 <= r.status_code < 300
                if not help_ok:
                    help_err = f"HTTP {r.status_code}"
        except Exception as exc:
            help_err = str(exc)

    deadline = time.monotonic() + wait_sec
    while time.monotonic() < deadline:
        await asyncio.sleep(min(0.2, max(0.05, deadline - time.monotonic())))
        probe = await probe_ssh_endpoint(r_host, r_port)
        if probe["reachable"]:
            break

    if probe["reachable"]:
        ok, act, msg = True, "recovered", "SSH endpoint recovered and is accepting connections."
    elif bridge["watchdog_active"] or help_ok:
        ok, act, msg = True, "triggered_watchdog", "Re-enable dispatched; awaiting host watchdog."
    else:
        ok, act, msg = False, "needs_powershell_fallback", "SSH still offline; run PS 5.1 fallback."

    return {
        "ok": ok, "action": act, "message": msg, "request_id": req_id,
        "trigger_written": trig_ok, "trigger_error": trig_err,
        "helper_notified": help_ok, "helper_error": help_err,
        "watchdog_active": bridge["watchdog_active"],
        "probe": probe, "powershell_oneline": ps_cmd, "bridge_dir": str(bdir),
    }


def generate_ssh_host_script(mode: str = "fix", port: int = 22) -> str:
    r_port = _validate_port(port, 22)
    norm = (mode or "fix").strip().lower()
    if norm not in ("fix", "install-watchdog"):
        raise ValueError("mode must be 'fix' or 'install-watchdog'")
    D = chr(36)
    if norm == "fix":
        lines = [
            "# Media Medic - Windows OpenSSH Recovery Script (PowerShell 5.1)",
            f'{D}ErrorActionPreference = "Stop"',
            f"{D}Port = {r_port}",
            "Set-Service -Name sshd -StartupType Automatic",
            "Start-Service -Name sshd",
            f"{D}rule = Get-NetFirewallRule -Name 'OpenSSH-Server-In-TCP' -ErrorAction SilentlyContinue",
            f"if (-not {D}rule) {{",
            f"    New-NetFirewallRule -Name 'OpenSSH-Server-In-TCP' -DisplayName 'OpenSSH Server (sshd)' -Enabled True -Direction Inbound -Protocol TCP -Action Allow -LocalPort {D}Port | Out-Null",
            "} else {",
            "    Enable-NetFirewallRule -Name 'OpenSSH-Server-In-TCP' | Out-Null",
            "}",
            "Get-Service -Name sshd | Select-Object Name, Status, StartType",
        ]
        return "\n".join(lines) + "\n"
    lines = [
        "# Media Medic - Install Host SSH Watchdog Task (PowerShell 5.1)",
        f'{D}ErrorActionPreference = "Stop"',
        f"{D}Port = {r_port}",
        f'{D}TaskName = "MediaMedic-SSH-Watchdog"',
        f'{D}ScriptDir = Join-Path {D}env:ProgramData "MediaMedic"',
        f'{D}BridgeDir = Join-Path (Join-Path {D}env:TEMP "media-medic") ".mm-ssh-bridge"',
        f"New-Item -ItemType Directory -Path {D}ScriptDir -Force | Out-Null",
        f"New-Item -ItemType Directory -Path {D}BridgeDir -Force | Out-Null",
        f'{D}Worker = Join-Path {D}ScriptDir "mm-ssh-watchdog.ps1"',
        f"{D}Body = @'",
        f'{D}ErrorActionPreference = "SilentlyContinue"',
        f'{D}BridgeDir = Join-Path (Join-Path {D}env:TEMP "media-medic") ".mm-ssh-bridge"',
        f'{D}Req = Join-Path {D}BridgeDir "reenable-request.json"',
        f"{D}svc = Get-Service -Name sshd",
        f"if ((Test-Path {D}Req) -or ({D}svc.Status -ne 'Running')) {{",
        "    Set-Service -Name sshd -StartupType Automatic; Start-Service -Name sshd",
        "    Enable-NetFirewallRule -Name 'OpenSSH-Server-In-TCP' | Out-Null",
        f"    if (Test-Path {D}Req) {{ Remove-Item -Path {D}Req -Force }}",
        "}",
        f'{D}hb = @{{ last_seen = (Get-Date).ToUniversalTime().ToString("o"); sshd_status = (Get-Service -Name sshd).Status.ToString() }}',
        f'{D}hb | ConvertTo-Json | Set-Content -Path (Join-Path {D}BridgeDir "heartbeat.json") -Encoding UTF8',
        "'@",
        f"Set-Content -Path {D}Worker -Value {D}Body -Encoding UTF8",
        f'{D}Act = New-ScheduledTaskAction -Execute "powershell.exe" -Argument ("-NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -File " + [char]34 + {D}Worker + [char]34)',
        f"{D}Trig = New-ScheduledTaskTrigger -Once -At (Get-Date) -RepetitionInterval (New-TimeSpan -Minutes 1)",
        f'{D}Prin = New-ScheduledTaskPrincipal -UserId "SYSTEM" -LogonType ServiceAccount -RunLevel Highest',
        f"Register-ScheduledTask -TaskName {D}TaskName -Action {D}Act -Trigger {D}Trig -Principal {D}Prin -Force | Out-Null",
        f'Write-Output ("Installed " + {D}TaskName + " (TCP " + {D}Port + ")")',
    ]
    return "\n".join(lines) + "\n"
