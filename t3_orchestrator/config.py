"""Configuration loader for t3-orchestrator."""

from __future__ import annotations

import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


VALID_TIERS = ("low", "medium", "high")


@dataclass(frozen=True)
class TierProfile:
    """Model + provider option override for a specific task intelligence tier."""

    model: str | None = None
    options: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ProviderConfig:
    name: str
    driver: str  # "antigravity" | "codex" | "opencode" | "claudeAgent"
    model: str
    options: dict[str, str] = field(default_factory=dict)
    roles: tuple[str, ...] = ("implementer", "architect", "reviewer")
    priority: int = 10
    enabled: bool = True
    # Intelligence tier bounds and per-tier model/effort profiles
    min_tier: str = "low"
    max_tier: str = "high"
    tier_profiles: dict[str, TierProfile] = field(default_factory=dict)
    # Ordered backup models on the same provider (e.g., rotating free OpenCode models)
    fallback_models: tuple[str, ...] = ()
    auto_discover_models: bool = False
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

    def resolve_profile(self, tier: str) -> tuple[str, dict[str, str]]:
        """Return `(model, options)` for the requested tier, falling back to base config."""
        prof = self.tier_profiles.get(tier)
        if prof is None:
            return self.model, dict(self.options)
        merged_opts = dict(self.options)
        merged_opts.update(prof.options)
        return prof.model or self.model, merged_opts


@dataclass(frozen=True)
class QuotaConfig:
    hard_weekly_cap_pct: float = 95.0
    session_cap_pct: float = 92.0
    pacing_base_pct: float = 35.0
    resume_hysteresis_pct: float = 2.0
    stale_cache_buffer_pct: float = 2.5
    stale_cache_minutes: int = 30
    reset_grace_seconds: int = 120
    # Backoff & circuit breaker tuning
    default_429_cooldown_seconds: int = 900  # 15m initial transient 429 backoff
    max_429_cooldown_seconds: int = 21600  # 6h exponential backoff cap
    hard_quota_cooldown_seconds: int = 43200  # 12h cooldown on free/plan exhaustion
    auth_error_cooldown_seconds: int = 21600  # 6h cooldown on unauthenticated/disabled
    model_cooldown_seconds: int = 7200  # 2h cooldown on a single misbehaving model
    circuit_breaker_threshold: int = 3  # consecutive failures before opening circuit
    t3_base_dir: str | None = None


@dataclass(frozen=True)
class RoutingConfig:
    """Task intelligence tiering, escalation, and strict role/tier matching."""

    strict_role_matching: bool = True
    escalate_on_retry: bool = True
    min_runs_for_demotion: int = 4
    demotion_pass_rate_threshold: float = 0.25
    auto_settle_failed_threads: bool = True


@dataclass(frozen=True)
class NotificationConfig:
    """Human-in-the-loop escalation channels and deduplication."""

    enabled: bool = True
    dedupe_hours: float = 12.0
    create_github_issues: bool = True
    write_inbox_file: bool = True
    # Optional shell command notified with ORCH_SEVERITY, ORCH_KEY, ORCH_TITLE, ORCH_BODY env vars
    notify_command: str | None = None
    # Escalate if all capable providers are unavailable for at least this many hours
    stall_alert_hours: float = 6.0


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
    routing: RoutingConfig = field(default_factory=RoutingConfig)
    notifications: NotificationConfig = field(default_factory=NotificationConfig)


def _expand(path_str: str, base_dir: Path) -> Path:
    p = Path(path_str).expanduser()
    return p if p.is_absolute() else (base_dir / p).resolve()


def _parse_tier_profiles(raw_profiles: dict[str, Any] | None) -> dict[str, TierProfile]:
    if not raw_profiles:
        return {}
    out: dict[str, TierProfile] = {}
    for tier_name, prof in raw_profiles.items():
        if tier_name not in VALID_TIERS or not isinstance(prof, dict):
            continue
        opts = {str(k): str(v) for k, v in dict(prof.get("options", {})).items()}
        out[tier_name] = TierProfile(
            model=str(prof["model"]) if prof.get("model") else None,
            options=opts,
        )
    return out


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
    routing_raw = raw.get("routing", {})
    notif_raw = raw.get("notifications", {})
    offload_raw = raw.get("offload", {})
    gate_raw = raw.get("gate", {})

    providers = []
    for p in raw.get("providers", []):
        min_tier = str(p.get("min_tier", "low"))
        max_tier = str(p.get("max_tier", "high"))
        providers.append(
            ProviderConfig(
                name=p["name"],
                driver=p["driver"],
                model=p["model"],
                options={str(k): str(v) for k, v in dict(p.get("options", {})).items()},
                roles=tuple(p.get("roles", ["implementer", "architect", "reviewer"])),
                priority=int(p.get("priority", 10)),
                enabled=bool(p.get("enabled", True)),
                min_tier=min_tier if min_tier in VALID_TIERS else "low",
                max_tier=max_tier if max_tier in VALID_TIERS else "high",
                tier_profiles=_parse_tier_profiles(p.get("tier_profiles")),
                fallback_models=tuple(str(m) for m in p.get("fallback_models", [])),
                auto_discover_models=bool(p.get("auto_discover_models", False)),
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

    gate_cfg = GateConfig(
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
    )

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
            default_429_cooldown_seconds=int(quota_raw.get("default_429_cooldown_seconds", 900)),
            max_429_cooldown_seconds=int(quota_raw.get("max_429_cooldown_seconds", 21600)),
            hard_quota_cooldown_seconds=int(quota_raw.get("hard_quota_cooldown_seconds", 43200)),
            auth_error_cooldown_seconds=int(quota_raw.get("auth_error_cooldown_seconds", 21600)),
            model_cooldown_seconds=int(quota_raw.get("model_cooldown_seconds", 7200)),
            circuit_breaker_threshold=int(quota_raw.get("circuit_breaker_threshold", 3)),
            t3_base_dir=quota_raw.get("t3_base_dir"),
        ),
        routing=RoutingConfig(
            strict_role_matching=bool(routing_raw.get("strict_role_matching", True)),
            escalate_on_retry=bool(routing_raw.get("escalate_on_retry", True)),
            min_runs_for_demotion=int(routing_raw.get("min_runs_for_demotion", 4)),
            demotion_pass_rate_threshold=float(routing_raw.get("demotion_pass_rate_threshold", 0.25)),
            auto_settle_failed_threads=bool(routing_raw.get("auto_settle_failed_threads", True)),
        ),
        notifications=NotificationConfig(
            enabled=bool(notif_raw.get("enabled", True)),
            dedupe_hours=float(notif_raw.get("dedupe_hours", 12.0)),
            create_github_issues=bool(notif_raw.get("create_github_issues", gate_cfg.create_issue_on_block)),
            write_inbox_file=bool(notif_raw.get("write_inbox_file", True)),
            notify_command=notif_raw.get("notify_command"),
            stall_alert_hours=float(notif_raw.get("stall_alert_hours", 6.0)),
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
        gate=gate_cfg,
        config_path=cfg_path,
    )
