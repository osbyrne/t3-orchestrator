"""Agent execution adapters: T3 Code native (`t3 thread start`) + direct CLI fallback."""

from __future__ import annotations

import datetime as dt
import json
import re
import shlex
import subprocess
import time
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
    error_kind: str = "none"  # none | rate_limit | hard_quota | auth_error | model_error | waiting_for_input | infra | task_failed
    hard_quota: bool = False
    model_error: bool = False
    waiting_for_input: bool = False
    thread_id: str | None = None
    duration_seconds: float | None = None


HARD_QUOTA_PATTERNS = [
    re.compile(r"free\s+usage\s+limit\s+reached", re.IGNORECASE),
    re.compile(r"subscribe\s+to\s+opencode", re.IGNORECASE),
    re.compile(r"insufficient_quota", re.IGNORECASE),
    re.compile(r"billing\s+(?:hard\s+)?limit", re.IGNORECASE),
    re.compile(r"credit\s+balance\s+(?:is\s+)?too\s+low", re.IGNORECASE),
    re.compile(r"out\s+of\s+credits", re.IGNORECASE),
    re.compile(r"(?:daily|monthly)\s+(?:usage\s+)?limit\s+(?:reached|exceeded)", re.IGNORECASE),
    re.compile(r"plan\s+limit\s+reached", re.IGNORECASE),
]

PROVIDER_UNAVAILABLE_PATTERNS = [
    re.compile(r"provider.*disabled", re.IGNORECASE),
    re.compile(r"not\s+(?:signed\s+in|authenticated|logged\s+in|configured|enabled)", re.IGNORECASE),
    re.compile(r"unknown\s+provider", re.IGNORECASE),
    re.compile(r"authentication\s+required", re.IGNORECASE),
    re.compile(r"unauthorized|invalid\s+api\s+key|missing.*credential", re.IGNORECASE),
]

MODEL_ERROR_PATTERNS = [
    re.compile(r"model\s+['\"`]?[\w./:-]+['\"`]?\s+(?:not\s+found|does\s+not\s+exist|unavailable|deprecated)", re.IGNORECASE),
    re.compile(r"unknown\s+model", re.IGNORECASE),
    re.compile(r"unsupported\s+model", re.IGNORECASE),
    re.compile(r"invalid\s+model", re.IGNORECASE),
]

RATE_LIMIT_PATTERNS = [
    re.compile(r"\b429\b", re.IGNORECASE),
    re.compile(r"rate[\s_-]?limit", re.IGNORECASE),
    re.compile(r"quota\s+(?:exceeded|exhausted|limit)", re.IGNORECASE),
    re.compile(r"usage\s+limit", re.IGNORECASE),
    re.compile(r"too\s+many\s+requests", re.IGNORECASE),
    re.compile(r"resource_exhausted", re.IGNORECASE),
]


def detect_hard_quota(text: str) -> bool:
    return any(p.search(text) for p in HARD_QUOTA_PATTERNS)


def detect_provider_unavailable(text: str) -> bool:
    return any(p.search(text) for p in PROVIDER_UNAVAILABLE_PATTERNS)


def detect_model_error(text: str) -> bool:
    return any(p.search(text) for p in MODEL_ERROR_PATTERNS)


def parse_retry_after(text: str) -> dt.datetime | None:
    m = re.search(
        r"retry[\s_-]*after[:\s]+([0-9]+)\s*(s|sec|seconds|m|min|minutes|h|hours)?",
        text,
        re.IGNORECASE,
    )
    if not m:
        return None
    val = int(m.group(1))
    unit = (m.group(2) or "s").lower()
    if unit.startswith("h"):
        delta = dt.timedelta(hours=val)
    elif unit.startswith("m"):
        delta = dt.timedelta(minutes=val)
    else:
        delta = dt.timedelta(seconds=val)
    return utcnow() + delta + dt.timedelta(seconds=30)


def detect_rate_limit(text: str, default_cooldown_s: int) -> tuple[bool, dt.datetime | None]:
    if not any(p.search(text) for p in RATE_LIMIT_PATTERNS):
        return False, None
    explicit = parse_retry_after(text)
    return True, explicit or (utcnow() + dt.timedelta(seconds=default_cooldown_s))


def classify_error(text: str, returncode: int) -> tuple[str, dt.datetime | None]:
    """Classify worker failure into a concrete error_kind and optional explicit retry_after."""
    if returncode == 2:
        return "waiting_for_input", None
    if detect_hard_quota(text):
        return "hard_quota", parse_retry_after(text)
    if returncode != 0 and detect_provider_unavailable(text):
        return "auth_error", None
    if returncode != 0 and detect_model_error(text):
        return "model_error", None
    if any(p.search(text) for p in RATE_LIMIT_PATTERNS):
        return "rate_limit", parse_retry_after(text)
    return "task_failed", None


def _extract_thread_id(stdout: str, payload: dict[str, Any] | None) -> str | None:
    if isinstance(payload, dict):
        for key in ("threadId", "thread_id", "id"):
            val = payload.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        thread_obj = payload.get("thread")
        if isinstance(thread_obj, dict) and isinstance(thread_obj.get("threadId"), str):
            return thread_obj["threadId"].strip()
    m = re.search(r'"threadId"\s*:\s*"([^"]+)"', stdout)
    if m:
        return m.group(1)
    return None


def settle_t3_thread(cfg: OrchestratorConfig, thread_id: str) -> bool:
    """Settle a T3 thread so transient/aborted error threads don't litter the sidebar."""
    if not thread_id or cfg.runner_mode != "t3":
        return False
    cmd = [cfg.t3_bin, "thread", "settle", thread_id]
    if cfg.quota.t3_base_dir:
        cmd.extend(["--base-dir", cfg.quota.t3_base_dir])
    try:
        proc = subprocess.run(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=10,
            check=False,
        )
        return proc.returncode == 0
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return False


def cleanup_failed_orch_threads(cfg: OrchestratorConfig, title_prefix: str = "[orch]") -> int:
    """Settle unsettled failed `[orch]` threads in T3 Code to clean up the sidebar."""
    if cfg.runner_mode != "t3":
        return 0
    cmd = [cfg.t3_bin, "thread", "list", "--project", str(cfg.repo_path), "--json"]
    if cfg.quota.t3_base_dir:
        cmd.extend(["--base-dir", cfg.quota.t3_base_dir])
    try:
        proc = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=15,
            check=False,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return 0
    if proc.returncode != 0:
        return 0
    try:
        threads = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return 0
    if not isinstance(threads, list):
        return 0

    settled = 0
    for th in threads:
        if not isinstance(th, dict):
            continue
        title = str(th.get("title") or "")
        status = str(th.get("status") or "")
        if not title.startswith(title_prefix):
            continue
        if th.get("settled"):
            continue
        if status in ("failed", "cancelled"):
            tid = th.get("threadId")
            if isinstance(tid, str) and settle_t3_thread(cfg, tid):
                settled += 1
    return settled


def run_worker_turn(
    cfg: OrchestratorConfig,
    provider: ProviderConfig,
    worktree_path: Path,
    branch: str,
    task_title: str,
    prompt_text: str,
    schema_path: Path,
    *,
    model: str | None = None,
    options: dict[str, str] | None = None,
) -> RunnerOutcome:
    chosen_model = model or provider.model
    chosen_opts = options if options is not None else dict(provider.options)
    if cfg.runner_mode == "t3":
        return _run_via_t3(
            cfg,
            provider,
            worktree_path,
            branch,
            task_title,
            prompt_text,
            schema_path,
            chosen_model,
            chosen_opts,
        )
    return _run_via_cli(cfg, provider, worktree_path, prompt_text)


def _run_via_t3(
    cfg: OrchestratorConfig,
    provider: ProviderConfig,
    worktree_path: Path,
    branch: str,
    task_title: str,
    prompt_text: str,
    schema_path: Path,
    model: str,
    options: dict[str, str],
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
        model,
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
    for opt_k, opt_v in options.items():
        cmd.extend(["--option", f"{opt_k}={opt_v}"])
    cmd.extend([str(cfg.repo_path), "-"])

    t0 = time.monotonic()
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
            error_kind="infra",
            duration_seconds=round(time.monotonic() - t0, 2),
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
            error_kind="infra",
            duration_seconds=round(time.monotonic() - t0, 2),
        )

    duration = round(time.monotonic() - t0, 2)
    combined = f"{proc.stdout}\n{proc.stderr}"

    payload: dict[str, Any] | None = None
    parsed: dict[str, Any] | None = None
    try:
        raw_json = json.loads(proc.stdout)
        if isinstance(raw_json, dict):
            payload = raw_json
            parsed = raw_json.get("output") if isinstance(raw_json.get("output"), dict) else raw_json
    except json.JSONDecodeError:
        payload = None
        parsed = None

    thread_id = _extract_thread_id(proc.stdout, payload)

    # Exit code 2 from `t3 thread start --wait` means the agent paused waiting for human input
    if proc.returncode == 2:
        return RunnerOutcome(
            ok=False,
            rate_limited=False,
            provider_unavailable=False,
            infra_error=False,
            retry_after=None,
            structured_output=parsed,
            raw_output=combined[-4000:],
            error="worker is waiting for human input in T3 thread",
            error_kind="waiting_for_input",
            waiting_for_input=True,
            thread_id=thread_id,
            duration_seconds=duration,
        )

    err_kind, explicit_retry = classify_error(combined, proc.returncode)
    if err_kind == "hard_quota":
        return RunnerOutcome(
            ok=False,
            rate_limited=True,
            provider_unavailable=False,
            infra_error=False,
            retry_after=explicit_retry,
            structured_output=None,
            raw_output=combined[-4000:],
            error="hard quota / free usage limit exhausted",
            error_kind="hard_quota",
            hard_quota=True,
            thread_id=thread_id,
            duration_seconds=duration,
        )

    if err_kind == "auth_error":
        return RunnerOutcome(
            ok=False,
            rate_limited=False,
            provider_unavailable=True,
            infra_error=False,
            retry_after=None,
            structured_output=None,
            raw_output=combined[-4000:],
            error=f"provider unavailable/unauthenticated: {proc.stderr[-300:] or proc.stdout[-300:]}",
            error_kind="auth_error",
            thread_id=thread_id,
            duration_seconds=duration,
        )

    if err_kind == "model_error":
        return RunnerOutcome(
            ok=False,
            rate_limited=False,
            provider_unavailable=False,
            infra_error=False,
            retry_after=None,
            structured_output=None,
            raw_output=combined[-4000:],
            error=f"model error on {model}: {proc.stderr[-300:] or proc.stdout[-300:]}",
            error_kind="model_error",
            model_error=True,
            thread_id=thread_id,
            duration_seconds=duration,
        )

    if err_kind == "rate_limit":
        return RunnerOutcome(
            ok=False,
            rate_limited=True,
            provider_unavailable=False,
            infra_error=False,
            retry_after=explicit_retry,
            structured_output=None,
            raw_output=combined[-4000:],
            error="provider rate limited / quota exhausted",
            error_kind="rate_limit",
            thread_id=thread_id,
            duration_seconds=duration,
        )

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
            error_kind="task_failed",
            thread_id=thread_id,
            duration_seconds=duration,
        )

    return RunnerOutcome(
        ok=True,
        rate_limited=False,
        provider_unavailable=False,
        infra_error=False,
        retry_after=None,
        structured_output=parsed,
        raw_output=combined[-4000:],
        error_kind="none",
        thread_id=thread_id,
        duration_seconds=duration,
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
            retry_after=None,
            structured_output=None,
            raw_output="",
            error=f"provider {provider.name} has no cli_command configured for runner_mode='cli'",
            error_kind="auth_error",
        )

    cmd = shlex.split(provider.cli_command)
    t0 = time.monotonic()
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
            error_kind="infra",
            duration_seconds=round(time.monotonic() - t0, 2),
        )

    duration = round(time.monotonic() - t0, 2)
    combined = f"{proc.stdout}\n{proc.stderr}"
    err_kind, explicit_retry = classify_error(combined, proc.returncode)
    if err_kind == "hard_quota":
        return RunnerOutcome(
            ok=False,
            rate_limited=True,
            provider_unavailable=False,
            infra_error=False,
            retry_after=explicit_retry,
            structured_output=None,
            raw_output=combined[-4000:],
            error="hard quota / free usage limit exhausted",
            error_kind="hard_quota",
            hard_quota=True,
            duration_seconds=duration,
        )
    if err_kind == "rate_limit":
        return RunnerOutcome(
            ok=False,
            rate_limited=True,
            provider_unavailable=False,
            infra_error=False,
            retry_after=explicit_retry,
            structured_output=None,
            raw_output=combined[-4000:],
            error="provider rate limited / quota exhausted",
            error_kind="rate_limit",
            duration_seconds=duration,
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
        error_kind="none" if proc.returncode == 0 else "task_failed",
        duration_seconds=duration,
    )
