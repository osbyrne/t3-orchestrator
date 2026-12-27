"""Crash-proof opportunistic worker offload (e.g., water laptop when online).

Never crashes the control plane if the worker laptop sleeps, closes its lid, or drops
its SSH/Tailscale connection mid-command.
"""

from __future__ import annotations

import json
import re
import subprocess
from dataclasses import dataclass

from .config import OrchestratorConfig, WorkerOffloadConfig


class WorkerDisconnectedError(RuntimeError):
    """Raised when an opportunistic worker drops mid-flight (triggers clean local fallback)."""


@dataclass(frozen=True)
class WorkerStatus:
    name: str
    online: bool
    reason: str
    t3_linked_online: bool = False
    ssh_online: bool = False
    on_ac_power: bool | None = None
    load_avg_1m: float | None = None


def probe_t3_environment(t3_bin: str, env_name: str, base_dir: str | None = None) -> bool:
    cmd = [t3_bin, "environment", "list", "--json"]
    if base_dir:
        cmd.extend(["--base-dir", base_dir])
    try:
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=6, check=False)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return False
    if proc.returncode != 0:
        return False
    try:
        data = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return False
    links = data if isinstance(data, list) else data.get("links", [])
    for item in links:
        label = str(item.get("label") or item.get("name") or "").lower()
        if label == env_name.lower() and bool(item.get("reachable") or item.get("online") or item.get("answers")):
            return True
    return False


def probe_worker(cfg: OrchestratorConfig) -> WorkerStatus:
    off: WorkerOffloadConfig = cfg.offload
    if not off.enabled:
        return WorkerStatus(name=off.name, online=False, reason="offload disabled")

    t3_online = probe_t3_environment(cfg.t3_bin, off.t3_environment_name, cfg.quota.t3_base_dir)

    probe_script = "uptime; pmset -g batt 2>/dev/null || true"
    ssh_cmd = [
        "ssh",
        "-o",
        f"ConnectTimeout={off.ssh_timeout_seconds}",
        "-o",
        "BatchMode=yes",
        "-o",
        "ServerAliveInterval=5",
        "-o",
        "ServerAliveCountMax=2",
        off.ssh_host,
        probe_script,
    ]
    try:
        proc = subprocess.run(
            ssh_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=off.ssh_timeout_seconds + 4,
            check=False,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return WorkerStatus(
            name=off.name,
            online=t3_online,
            reason="ssh unreachable (timeout)" if not t3_online else "t3 linked online; ssh unreachable",
            t3_linked_online=t3_online,
            ssh_online=False,
        )

    if proc.returncode != 0:
        return WorkerStatus(
            name=off.name,
            online=t3_online,
            reason=f"ssh offline (rc={proc.returncode})",
            t3_linked_online=t3_online,
            ssh_online=False,
        )

    out = proc.stdout
    on_ac: bool | None = None
    if "AC Power" in out:
        on_ac = True
    elif "Battery Power" in out:
        on_ac = False

    load_1m: float | None = None
    m = re.search(r"load averages?:\s*([0-9]+(?:\.[0-9]+)?)", out)
    if m:
        load_1m = float(m.group(1))

    if off.require_ac_power and on_ac is False:
        return WorkerStatus(
            name=off.name,
            online=False,
            reason="on battery power (require_ac_power=true)",
            t3_linked_online=t3_online,
            ssh_online=True,
            on_ac_power=on_ac,
            load_avg_1m=load_1m,
        )

    if load_1m is not None and load_1m > off.max_load_avg:
        return WorkerStatus(
            name=off.name,
            online=False,
            reason=f"worker busy (load={load_1m:.2f} > {off.max_load_avg:.2f})",
            t3_linked_online=t3_online,
            ssh_online=True,
            on_ac_power=on_ac,
            load_avg_1m=load_1m,
        )

    return WorkerStatus(
        name=off.name,
        online=True,
        reason="online and idle",
        t3_linked_online=t3_online,
        ssh_online=True,
        on_ac_power=on_ac,
        load_avg_1m=load_1m,
    )


def run_optional_remote_command(
    cfg: OrchestratorConfig,
    remote_cmd: str,
    timeout: int = 300,
) -> tuple[bool, str]:
    """Run a non-blocking cross-platform verification on `water`.

    Returns `(ran_and_passed, detail)`. If `water` disconnects mid-run (rc=255 or timeout),
    raises `WorkerDisconnectedError` so the caller can gracefully ignore or fall back locally.
    """
    off = cfg.offload
    ssh_cmd = [
        "ssh",
        "-o",
        f"ConnectTimeout={off.ssh_timeout_seconds}",
        "-o",
        "BatchMode=yes",
        "-o",
        "ServerAliveInterval=10",
        "-o",
        "ServerAliveCountMax=3",
        off.ssh_host,
        remote_cmd,
    ]
    try:
        proc = subprocess.run(
            ssh_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise WorkerDisconnectedError(f"{off.name} timed out after {timeout}s") from exc

    if proc.returncode == 255:
        raise WorkerDisconnectedError(f"{off.name} SSH connection dropped mid-command")
    return proc.returncode == 0, proc.stdout[-2000:]
