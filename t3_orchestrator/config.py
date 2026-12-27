"""Configuration loader for t3-orchestrator."""

from __future__ import annotations

import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class ProviderConfig:
    name: str
    driver: str  # "antigravity" | "codex" | "opencode"
    model: str
    options: dict[str, str] = field(default_factory=dict)
    roles: tuple[str, ...] = ("implementer", "architect", "reviewer")
    priority: int = 10
    enabled: bool = True
    # Window IDs inside `t3 usage limits` (for codex/antigravity)
    session_window_id: str | None = None
    weekly_window_id: str | None = None
    # Optional per-provider quota/pacing overrides (fall back to global [quota] if None)
    hard_weekly_cap_pct: float | None = None
    session_cap_pct: float | None = None
    pacing_base_pct: float | None = None
    # Token/USD caps for providers not covered by `t3 usage limits` (e.g., opencode)
    daily_usd_cap: float | None = None
    weekly_usd_cap: float | None = None
    # CLI fallback command if `runner_mode == "cli"`
    cli_command: str | None = None


@dataclass(frozen=True)
class QuotaConfig:
    hard_weekly_cap_pct: float = 95.0
    session_cap_pct: float = 92.0
    pacing_base_pct: float = 35.0
    resume_hysteresis_pct: float = 2.0
    stale_cache_buffer_pct: float = 2.5
    stale_cache_minutes: int = 30
    reset_grace_seconds: int = 120
    default_429_cooldown_seconds: int = 1800
    t3_base_dir: str | None = None


@dataclass(frozen=True)
class WorkerOffloadConfig:
    enabled: bool = False
    name: str = "water"
    ssh_host: str = "water"
    ssh_timeout_seconds: int = 2
    require_ac_power: bool = False
    max_load_avg: float = 6.0
    remote_repo_path: str | None = None
    run_cross_platform_tests: bool = True
    t3_environment_name: str = "water"


@dataclass(frozen=True)
class GateConfig:
    protected_paths: tuple[str, ...] = ("oracle/", "bench/run_bench.py", "bench/fixtures/")
    build_commands: tuple[str, ...] = ()
    oracle_command: str | None = None
    benchmark_command: str | None = None
    benchmark_host: str | None = None
    max_attempts_per_task: int = 3
    task_timeout_seconds: int = 1800
    auto_merge: bool = True
    auto_push: bool = True
    auto_release: bool = True
    create_issue_on_block: bool = True


@dataclass(frozen=True)
class OrchestratorConfig:
    project_name: str
    repo_path: Path
    roadmap_path: Path
    state_dir: Path
    default_branch: str
    runner_mode: str  # "t3" | "cli"
    t3_bin: str
    schedule_backend: str  # "systemd" | "cron" | "none"
    safety_interval_minutes: int
    max_tasks_per_tick: int
    providers: tuple[ProviderConfig, ...]
    quota: QuotaConfig
    offload: WorkerOffloadConfig
    gate: GateConfig
    config_path: Path


def _expand(path_str: str, base_dir: Path) -> Path:
    p = Path(path_str).expanduser()
    return p if p.is_absolute() else (base_dir / p).resolve()


def load_config(path: str | Path) -> OrchestratorConfig:
    cfg_path = Path(path).expanduser().resolve()
    raw: dict[str, Any] = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
    base_dir = cfg_path.parent

    proj = raw["project"]
    repo_path = _expand(proj["repo_path"], base_dir)
    roadmap_rel = proj.get("roadmap_path", "tasks/roadmap.json")
    roadmap_path = Path(roadmap_rel).expanduser()
    if not roadmap_path.is_absolute():
        roadmap_path = (repo_path / roadmap_path).resolve()

    state_dir = _expand(proj.get("state_dir", "~/.local/state/t3-orchestrator"), base_dir)

    runtime = raw.get("runtime", {})
    quota_raw = raw.get("quota", {})
    offload_raw = raw.get("offload", {})
    gate_raw = raw.get("gate", {})

    providers = []
    for p in raw.get("providers", []):
        providers.append(
            ProviderConfig(
                name=p["name"],
                driver=p["driver"],
                model=p["model"],
                options=dict(p.get("options", {})),
                roles=tuple(p.get("roles", ["implementer", "architect", "reviewer"])),
                priority=int(p.get("priority", 10)),
                enabled=bool(p.get("enabled", True)),
                session_window_id=p.get("session_window_id"),
                weekly_window_id=p.get("weekly_window_id"),
                hard_weekly_cap_pct=float(p["hard_weekly_cap_pct"]) if "hard_weekly_cap_pct" in p else None,
                session_cap_pct=float(p["session_cap_pct"]) if "session_cap_pct" in p else None,
                pacing_base_pct=float(p["pacing_base_pct"]) if "pacing_base_pct" in p else None,
                daily_usd_cap=float(p["daily_usd_cap"]) if "daily_usd_cap" in p else None,
                weekly_usd_cap=float(p["weekly_usd_cap"]) if "weekly_usd_cap" in p else None,
                cli_command=p.get("cli_command"),
            )
        )
    providers.sort(key=lambda x: x.priority)

    return OrchestratorConfig(
        project_name=proj["name"],
        repo_path=repo_path,
        roadmap_path=roadmap_path,
        state_dir=state_dir,
        default_branch=proj.get("default_branch", "main"),
        runner_mode=runtime.get("runner_mode", "t3"),
        t3_bin=runtime.get("t3_bin", "t3"),
        schedule_backend=runtime.get("schedule_backend", "systemd"),
        safety_interval_minutes=int(runtime.get("safety_interval_minutes", 15)),
        max_tasks_per_tick=int(runtime.get("max_tasks_per_tick", 2)),
        providers=tuple(providers),
        quota=QuotaConfig(
            hard_weekly_cap_pct=float(quota_raw.get("hard_weekly_cap_pct", 95.0)),
            session_cap_pct=float(quota_raw.get("session_cap_pct", 92.0)),
            pacing_base_pct=float(quota_raw.get("pacing_base_pct", 35.0)),
            resume_hysteresis_pct=float(quota_raw.get("resume_hysteresis_pct", 2.0)),
            stale_cache_buffer_pct=float(quota_raw.get("stale_cache_buffer_pct", 2.5)),
            stale_cache_minutes=int(quota_raw.get("stale_cache_minutes", 30)),
            reset_grace_seconds=int(quota_raw.get("reset_grace_seconds", 120)),
            default_429_cooldown_seconds=int(quota_raw.get("default_429_cooldown_seconds", 1800)),
            t3_base_dir=quota_raw.get("t3_base_dir"),
        ),
        offload=WorkerOffloadConfig(
            enabled=bool(offload_raw.get("enabled", False)),
            name=offload_raw.get("name", "water"),
            ssh_host=offload_raw.get("ssh_host", "water"),
            ssh_timeout_seconds=int(offload_raw.get("ssh_timeout_seconds", 2)),
            require_ac_power=bool(offload_raw.get("require_ac_power", False)),
            max_load_avg=float(offload_raw.get("max_load_avg", 6.0)),
            remote_repo_path=offload_raw.get("remote_repo_path"),
            run_cross_platform_tests=bool(offload_raw.get("run_cross_platform_tests", True)),
            t3_environment_name=offload_raw.get("t3_environment_name", "water"),
        ),
        gate=GateConfig(
            protected_paths=tuple(
                gate_raw.get("protected_paths", ["oracle/", "bench/run_bench.py", "bench/fixtures/"])
            ),
            build_commands=tuple(gate_raw.get("build_commands", [])),
            oracle_command=gate_raw.get("oracle_command"),
            benchmark_command=gate_raw.get("benchmark_command"),
            benchmark_host=gate_raw.get("benchmark_host"),
            max_attempts_per_task=int(gate_raw.get("max_attempts_per_task", 3)),
            task_timeout_seconds=int(gate_raw.get("task_timeout_seconds", 1800)),
            auto_merge=bool(gate_raw.get("auto_merge", True)),
            auto_push=bool(gate_raw.get("auto_push", True)),
            auto_release=bool(gate_raw.get("auto_release", True)),
            create_issue_on_block=bool(gate_raw.get("create_issue_on_block", True)),
        ),
        config_path=cfg_path,
    )
