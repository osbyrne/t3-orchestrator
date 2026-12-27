"""Agent execution adapters: T3 Code native (`t3 thread start`) + direct CLI fallback."""

from __future__ import annotations

import datetime as dt
import json
import re
import shlex
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import OrchestratorConfig, ProviderConfig
from .state import utcnow


@dataclass(frozen=True)
class RunnerOutcome:
    ok: bool
    rate_limited: bool
    provider_unavailable: bool
    infra_error: bool
    retry_after: dt.datetime | None
    structured_output: dict[str, Any] | None
    raw_output: str
    error: str | None = None


PROVIDER_UNAVAILABLE_PATTERNS = [
    re.compile(r"provider.*disabled", re.IGNORECASE),
    re.compile(r"not\s+(?:signed\s+in|authenticated|logged\s+in|configured|enabled)", re.IGNORECASE),
    re.compile(r"unknown\s+provider", re.IGNORECASE),
    re.compile(r"authentication\s+required", re.IGNORECASE),
    re.compile(r"unauthorized|invalid\s+api\s+key|missing.*credential", re.IGNORECASE),
]


def detect_provider_unavailable(text: str) -> bool:
    return any(p.search(text) for p in PROVIDER_UNAVAILABLE_PATTERNS)


RATE_LIMIT_PATTERNS = [
    re.compile(r"\b429\b", re.IGNORECASE),
    re.compile(r"rate[\s_-]?limit", re.IGNORECASE),
    re.compile(r"quota\s+(?:exceeded|exhausted|limit)", re.IGNORECASE),
    re.compile(r"usage\s+limit", re.IGNORECASE),
    re.compile(r"too\s+many\s+requests", re.IGNORECASE),
    re.compile(r"resource_exhausted", re.IGNORECASE),
]


def detect_rate_limit(text: str, default_cooldown_s: int) -> tuple[bool, dt.datetime | None]:
    if not any(p.search(text) for p in RATE_LIMIT_PATTERNS):
        return False, None
    # Try parsing explicit "retry after X seconds/minutes" hints
    m = re.search(r"retry[\s_-]*after[:\s]+([0-9]+)\s*(s|sec|seconds|m|min|minutes|h|hours)?", text, re.IGNORECASE)
    if m:
        val = int(m.group(1))
        unit = (m.group(2) or "s").lower()
        if unit.startswith("h"):
            delta = dt.timedelta(hours=val)
        elif unit.startswith("m"):
            delta = dt.timedelta(minutes=val)
        else:
            delta = dt.timedelta(seconds=val)
        return True, utcnow() + delta + dt.timedelta(seconds=30)
    return True, utcnow() + dt.timedelta(seconds=default_cooldown_s)


def run_worker_turn(
    cfg: OrchestratorConfig,
    provider: ProviderConfig,
    worktree_path: Path,
    branch: str,
    task_title: str,
    prompt_text: str,
    schema_path: Path,
) -> RunnerOutcome:
    if cfg.runner_mode == "t3":
        return _run_via_t3(cfg, provider, worktree_path, branch, task_title, prompt_text, schema_path)
    return _run_via_cli(cfg, provider, worktree_path, prompt_text)


def _run_via_t3(
    cfg: OrchestratorConfig,
    provider: ProviderConfig,
    worktree_path: Path,
    branch: str,
    task_title: str,
    prompt_text: str,
    schema_path: Path,
) -> RunnerOutcome:
    cmd = [
        cfg.t3_bin,
        "thread",
        "start",
        "--title",
        f"[orch] {task_title}",
        "--provider",
        provider.driver,
        "--model",
        provider.model,
        "--worktree",
        cfg.default_branch,
        "--branch",
        branch,
        "--output-schema",
        str(schema_path),
        "--wait",
        "--json",
    ]
    if cfg.quota.t3_base_dir:
        cmd.extend(["--base-dir", cfg.quota.t3_base_dir])
    for opt_k, opt_v in provider.options.items():
        cmd.extend(["--option", f"{opt_k}={opt_v}"])
    cmd.extend([str(cfg.repo_path), "-"])

    try:
        proc = subprocess.run(
            cmd,
            input=prompt_text,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=cfg.gate.task_timeout_seconds,
            check=False,
        )
    except FileNotFoundError:
        return RunnerOutcome(
            ok=False,
            rate_limited=False,
            provider_unavailable=False,
            infra_error=True,
            retry_after=None,
            structured_output=None,
            raw_output="",
            error=f"t3 binary not found: {cfg.t3_bin}",
        )
    except subprocess.TimeoutExpired:
        return RunnerOutcome(
            ok=False,
            rate_limited=False,
            provider_unavailable=False,
            infra_error=True,
            retry_after=None,
            structured_output=None,
            raw_output="",
            error=f"t3 worker timed out after {cfg.gate.task_timeout_seconds}s",
        )

    combined = f"{proc.stdout}\n{proc.stderr}"
    is_rl, retry_at = detect_rate_limit(combined, cfg.quota.default_429_cooldown_seconds)
    if is_rl:
        return RunnerOutcome(
            ok=False,
            rate_limited=True,
            provider_unavailable=False,
            infra_error=False,
            retry_after=retry_at,
            structured_output=None,
            raw_output=combined[-4000:],
            error="provider rate limited / quota exhausted",
        )

    if proc.returncode != 0 and detect_provider_unavailable(combined):
        return RunnerOutcome(
            ok=False,
            rate_limited=False,
            provider_unavailable=True,
            infra_error=False,
            retry_after=utcnow() + dt.timedelta(hours=4),
            structured_output=None,
            raw_output=combined[-4000:],
            error=f"provider unavailable/unauthenticated: {proc.stderr[-300:] or proc.stdout[-300:]}",
        )

    parsed: dict[str, Any] | None = None
    try:
        payload = json.loads(proc.stdout)
        if isinstance(payload, dict):
            parsed = payload.get("output") if isinstance(payload.get("output"), dict) else payload
    except json.JSONDecodeError:
        parsed = None

    if proc.returncode != 0:
        return RunnerOutcome(
            ok=False,
            rate_limited=False,
            provider_unavailable=False,
            infra_error=False,
            retry_after=None,
            structured_output=parsed,
            raw_output=combined[-4000:],
            error=f"t3 thread start exited with {proc.returncode}: {proc.stderr[-500:]}",
        )

    return RunnerOutcome(
        ok=True,
        rate_limited=False,
        provider_unavailable=False,
        infra_error=False,
        retry_after=None,
        structured_output=parsed,
        raw_output=combined[-4000:],
    )


def _run_via_cli(
    cfg: OrchestratorConfig,
    provider: ProviderConfig,
    worktree_path: Path,
    prompt_text: str,
) -> RunnerOutcome:
    if not provider.cli_command:
        return RunnerOutcome(
            ok=False,
            rate_limited=False,
            provider_unavailable=True,
            infra_error=False,
            retry_after=utcnow() + dt.timedelta(hours=4),
            structured_output=None,
            raw_output="",
            error=f"provider {provider.name} has no cli_command configured for runner_mode='cli'",
        )

    cmd = shlex.split(provider.cli_command)
    try:
        proc = subprocess.run(
            cmd,
            input=prompt_text,
            cwd=str(worktree_path),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=cfg.gate.task_timeout_seconds,
            check=False,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired) as exc:
        return RunnerOutcome(
            ok=False,
            rate_limited=False,
            provider_unavailable=False,
            infra_error=True,
            retry_after=None,
            structured_output=None,
            raw_output="",
            error=str(exc),
        )

    combined = f"{proc.stdout}\n{proc.stderr}"
    is_rl, retry_at = detect_rate_limit(combined, cfg.quota.default_429_cooldown_seconds)
    if is_rl:
        return RunnerOutcome(
            ok=False,
            rate_limited=True,
            provider_unavailable=False,
            infra_error=False,
            retry_after=retry_at,
            structured_output=None,
            raw_output=combined[-4000:],
            error="provider rate limited / quota exhausted",
        )

    return RunnerOutcome(
        ok=proc.returncode == 0,
        rate_limited=False,
        provider_unavailable=False,
        infra_error=False,
        retry_after=None,
        structured_output=None,
        raw_output=combined[-4000:],
        error=None if proc.returncode == 0 else f"cli exited {proc.returncode}: {proc.stderr[-400:]}",
    )
