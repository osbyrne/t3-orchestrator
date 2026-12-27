"""Self-sleep and automatic wakeup scheduling via systemd user timers or crontab."""

from __future__ import annotations

import datetime as dt
import os
import shutil
import subprocess
import sys
from pathlib import Path

from .config import OrchestratorConfig
from .state import iso_utc

CRON_MARKER = "# t3-orchestrator-managed"


def _systemd_dir() -> Path:
    return Path.home() / ".config" / "systemd" / "user"


def _tick_exec_line(cfg: OrchestratorConfig) -> str:
    py = sys.executable or "python3"
    pkg_root = Path(__file__).resolve().parent.parent
    return f"env PYTHONPATH={pkg_root} {py} -m t3_orchestrator.cli --config {cfg.config_path} tick"


def install_safety_schedule(cfg: OrchestratorConfig, backend: str | None = None) -> str:
    """Install the recurring safety-net timer (15-min interval, flock-guarded)."""
    chosen = backend or cfg.schedule_backend
    if chosen == "none":
        return "schedule backend disabled"
    if chosen == "systemd" and shutil.which("systemctl"):
        return _install_systemd_base(cfg)
    return _install_cron_base(cfg)


def schedule_exact_wakeup(cfg: OrchestratorConfig, wake_at: dt.datetime) -> str:
    """Schedule a one-shot wakeup right when quota/cooldown resets."""
    chosen = cfg.schedule_backend
    if chosen == "none":
        return f"no-op wake schedule ({iso_utc(wake_at)})"
    if chosen == "systemd" and shutil.which("systemctl"):
        return _update_systemd_wake_timer(cfg, wake_at)
    return _install_cron_base(cfg, wake_at=wake_at)


def _systemd_exec_parts(cfg: OrchestratorConfig) -> tuple[str, Path]:
    py = sys.executable or shutil.which("python3") or "/usr/bin/env python3"
    pkg_root = Path(__file__).resolve().parent.parent
    return f"{py} -m t3_orchestrator.cli --config {cfg.config_path} tick", pkg_root


def _install_systemd_base(cfg: OrchestratorConfig) -> str:
    unit_dir = _systemd_dir()
    unit_dir.mkdir(parents=True, exist_ok=True)

    exec_cmd, pkg_root = _systemd_exec_parts(cfg)
    base_path = os.environ.get(
        "PATH",
        "/run/current-system/sw/bin:/etc/profiles/per-user/osbyrne/bin:/usr/bin:/bin",
    )
    extra_bins = [
        str(Path.home() / ".local" / "bin"),
        str(Path.home() / ".forge" / "bin"),
        str(Path.home() / ".cargo" / "bin"),
    ]
    parts = [p for p in extra_bins if p not in base_path.split(":")]
    path_env = ":".join(parts + [base_path]) if parts else base_path

    service_text = f"""[Unit]
Description=t3-orchestrator autonomous tick ({cfg.project_name})
After=network-online.target

[Service]
Type=oneshot
Environment=PATH={path_env}
Environment=PYTHONPATH={pkg_root}
WorkingDirectory={cfg.repo_path}
ExecStart={exec_cmd}
StandardOutput=append:{cfg.state_dir}/orchestrator.log
StandardError=append:{cfg.state_dir}/orchestrator.log
"""
    timer_text = f"""[Unit]
Description=t3-orchestrator safety-net periodic tick ({cfg.project_name})

[Timer]
OnBootSec=2min
OnUnitActiveSec={cfg.safety_interval_minutes}min
Persistent=true
Unit=t3-orchestrator-{cfg.project_name}.service

[Install]
WantedBy=timers.target
"""
    svc_name = f"t3-orchestrator-{cfg.project_name}.service"
    tmr_name = f"t3-orchestrator-{cfg.project_name}.timer"
    (unit_dir / svc_name).write_text(service_text, encoding="utf-8")
    (unit_dir / tmr_name).write_text(timer_text, encoding="utf-8")

    subprocess.run(["systemctl", "--user", "daemon-reload"], check=False)
    subprocess.run(["systemctl", "--user", "enable", "--now", tmr_name], check=False)
    return f"installed systemd user service/timer: {tmr_name} (every {cfg.safety_interval_minutes}m)"


def _update_systemd_wake_timer(cfg: OrchestratorConfig, wake_at: dt.datetime) -> str:
    unit_dir = _systemd_dir()
    unit_dir.mkdir(parents=True, exist_ok=True)
    on_cal = wake_at.astimezone(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    wake_tmr = f"t3-orchestrator-{cfg.project_name}-wake.timer"
    timer_text = f"""[Unit]
Description=t3-orchestrator exact quota-reset wakeup ({cfg.project_name})

[Timer]
OnCalendar={on_cal}
Persistent=true
Unit=t3-orchestrator-{cfg.project_name}.service

[Install]
WantedBy=timers.target
"""
    (unit_dir / wake_tmr).write_text(timer_text, encoding="utf-8")
    subprocess.run(["systemctl", "--user", "daemon-reload"], check=False)
    subprocess.run(["systemctl", "--user", "enable", "--now", wake_tmr], check=False)
    return f"scheduled systemd wakeup {wake_tmr} at {on_cal}"


def _install_cron_base(cfg: OrchestratorConfig, wake_at: dt.datetime | None = None) -> str:
    if not shutil.which("crontab"):
        return "crontab not available; rely on external scheduler"
    existing = subprocess.run(
        ["crontab", "-l"],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        check=False,
    )
    lines = [
        ln
        for ln in (existing.stdout.splitlines() if existing.returncode == 0 else [])
        if CRON_MARKER not in ln
    ]
    exec_cmd = f"{_tick_exec_line(cfg)} >> {cfg.state_dir}/orchestrator.log 2>&1"
    interval = max(1, min(59, cfg.safety_interval_minutes))
    lines.append(f"*/{interval} * * * * {exec_cmd} {CRON_MARKER}")
    if wake_at is not None:
        w = wake_at.astimezone(dt.timezone.utc)
        lines.append(f"{w.minute} {w.hour} {w.day} {w.month} * {exec_cmd} {CRON_MARKER}-wake")
    payload = "\n".join(lines).strip() + "\n"
    subprocess.run(["crontab", "-"], input=payload, text=True, check=False)
    return f"updated crontab (every {interval}m" + (f", exact wake {iso_utc(wake_at)})" if wake_at else ")")
