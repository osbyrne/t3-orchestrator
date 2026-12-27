"""Worktree lifecycle, anti-drift merge gate, benchmarking, and GitHub release automation."""

from __future__ import annotations

import fnmatch
import platform
import re
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import OrchestratorConfig


@dataclass(frozen=True)
class GateResult:
    passed: bool
    reason: str
    changed_files: tuple[str, ...] = ()
    logs: str = ""


def _git(repo: Path, args: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=check,
    )


def branch_name_for(task_id: str, attempt: int) -> str:
    safe_id = re.sub(r"[^a-zA-Z0-9._-]+", "-", task_id.lower())
    return f"orch/{safe_id}-a{attempt}"


def prepare_branch_slot(cfg: OrchestratorConfig, branch: str) -> None:
    """Remove any stale worktree/branch for `branch` before T3 creates a fresh worktree."""
    existing = find_worktree_for_branch(cfg.repo_path, branch)
    if existing:
        remove_worktree(cfg, existing)
    _git(cfg.repo_path, ["branch", "-D", branch], check=False)


def find_worktree_for_branch(repo_path: Path, branch: str) -> Path | None:
    proc = _git(repo_path, ["worktree", "list", "--porcelain"], check=False)
    if proc.returncode != 0:
        return None
    cur_path: Path | None = None
    target_ref = f"refs/heads/{branch}"
    for line in proc.stdout.splitlines():
        if line.startswith("worktree "):
            cur_path = Path(line[len("worktree ") :].strip())
        elif line.startswith("branch ") and line[len("branch ") :].strip() == target_ref:
            return cur_path
        elif not line.strip():
            cur_path = None
    return None


def create_worktree(cfg: OrchestratorConfig, task_id: str, attempt: int) -> tuple[Path, str]:
    wt_root = cfg.state_dir / "worktrees"
    wt_root.mkdir(parents=True, exist_ok=True)
    safe_id = re.sub(r"[^a-zA-Z0-9._-]+", "-", task_id.lower())
    branch = branch_name_for(task_id, attempt)
    wt_path = wt_root / f"{safe_id}-a{attempt}"

    prepare_branch_slot(cfg, branch)
    if wt_path.exists():
        _git(cfg.repo_path, ["worktree", "remove", "--force", str(wt_path)], check=False)
        if wt_path.exists():
            shutil.rmtree(wt_path, ignore_errors=True)

    _git(cfg.repo_path, ["worktree", "add", "-b", branch, str(wt_path), cfg.default_branch], check=True)
    return wt_path, branch


def remove_worktree(cfg: OrchestratorConfig, wt_path: Path) -> None:
    _git(cfg.repo_path, ["worktree", "remove", "--force", str(wt_path)], check=False)
    if wt_path.exists():
        shutil.rmtree(wt_path, ignore_errors=True)


def check_protected_paths(changed_files: list[str], protected_patterns: tuple[str, ...]) -> list[str]:
    violations: list[str] = []
    for f in changed_files:
        norm = f.lstrip("./")
        for pat in protected_patterns:
            p = pat.lstrip("./")
            if p.endswith("/") and norm.startswith(p):
                violations.append(norm)
                break
            if fnmatch.fnmatch(norm, p) or norm == p:
                violations.append(norm)
                break
    return violations


def run_shell_command(cmd: str, cwd: Path, timeout: int = 900) -> tuple[bool, str]:
    import os

    env = dict(os.environ)
    extra = [
        str(Path.home() / ".local" / "bin"),
        str(Path.home() / ".forge" / "bin"),
        str(Path.home() / ".cargo" / "bin"),
    ]
    cur_path = env.get("PATH", "")
    parts = [p for p in extra if p not in cur_path.split(":")]
    env["PATH"] = ":".join(parts + ([cur_path] if cur_path else []))

    proc = subprocess.run(
        ["bash", "-c", cmd],
        cwd=str(cwd),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=timeout,
        check=False,
    )
    return proc.returncode == 0, proc.stdout[-4000:]


def verify_worktree(cfg: OrchestratorConfig, wt_path: Path, task: dict[str, Any]) -> GateResult:
    # Ensure worker committed its work (auto-commit clean changes if left unstaged? No: fail if dirty, or inspect diff)
    status = _git(wt_path, ["status", "--porcelain"], check=True).stdout.strip()
    if status:
        return GateResult(
            passed=False,
            reason=f"worktree has uncommitted/untracked changes:\n{status[:500]}",
        )

    diff_names = [
        ln.strip()
        for ln in _git(wt_path, ["diff", "--name-only", f"{cfg.default_branch}..HEAD"], check=True).stdout.splitlines()
        if ln.strip()
    ]
    if not diff_names:
        return GateResult(passed=False, reason="no commits produced relative to default branch")

    violations = check_protected_paths(diff_names, cfg.gate.protected_paths)
    if violations:
        return GateResult(
            passed=False,
            reason=f"unauthorized edits to protected paths: {', '.join(violations)}",
            changed_files=tuple(diff_names),
        )

    logs: list[str] = []
    commands = list(task.get("verification_commands") or cfg.gate.build_commands)
    if cfg.gate.oracle_command and cfg.gate.oracle_command not in commands:
        commands.append(cfg.gate.oracle_command)

    for cmd in commands:
        ok, out = run_shell_command(cmd, cwd=wt_path)
        logs.append(f"$ {cmd}\n{out}")
        if not ok:
            return GateResult(
                passed=False,
                reason=f"verification command failed: `{cmd}`",
                changed_files=tuple(diff_names),
                logs="\n\n".join(logs)[-4000:],
            )

    return GateResult(
        passed=True,
        reason="all gates passed",
        changed_files=tuple(diff_names),
        logs="\n\n".join(logs)[-4000:],
    )


def bump_workspace_semver(cargo_toml: Path, bump: str = "patch") -> str | None:
    if not cargo_toml.is_file():
        return None
    text = cargo_toml.read_text(encoding="utf-8")
    m = re.search(r'(version\s*=\s*")([0-9]+)\.([0-9]+)\.([0-9]+)(")', text)
    if not m:
        return None
    major, minor, patch = int(m.group(2)), int(m.group(3)), int(m.group(4))
    if bump == "minor":
        minor += 1
        patch = 0
    else:
        patch += 1
    new_ver = f"{major}.{minor}.{patch}"
    updated = text[: m.start()] + f'{m.group(1)}{new_ver}{m.group(5)}' + text[m.end() :]
    cargo_toml.write_text(updated, encoding="utf-8")
    return new_ver


def merge_benchmark_and_release(
    cfg: OrchestratorConfig,
    branch: str,
    task: dict[str, Any],
    summary: str,
) -> tuple[str, str | None]:
    """Merge verified branch to default branch, run official benchmarks on `air`, tag, and push."""
    repo = cfg.repo_path
    _git(repo, ["checkout", cfg.default_branch], check=True)
    _git(
        repo,
        ["merge", "--no-ff", branch, "-m", f"feat({task['id']}): {task['title']}"],
        check=True,
    )

    new_ver = bump_workspace_semver(repo / "Cargo.toml", bump="patch")
    label = f"v{new_ver}" if new_ver else f"task-{task['id'].lower()}"

    # Run official tracked benchmarks ONLY on the pinned benchmark host (e.g. `air`)
    host_now = platform.node().split(".")[0]
    bench_note = ""
    if cfg.gate.benchmark_command and (not cfg.gate.benchmark_host or cfg.gate.benchmark_host == host_now):
        cmd = cfg.gate.benchmark_command.replace("{label}", label)
        ok, out = run_shell_command(cmd, cwd=repo, timeout=900)
        if ok:
            bench_note = "Official benchmark recorded in `bench/HISTORY.md`."
        else:
            bench_note = f"Benchmark warning (non-fatal): {out[-300:]}"

    # Commit version bump + benchmark artifacts if anything changed
    dirty = _git(repo, ["status", "--porcelain"], check=True).stdout.strip()
    if dirty:
        _git(repo, ["add", "Cargo.toml", "bench/"], check=False)
        staged = _git(repo, ["diff", "--cached", "--name-only"], check=True).stdout.strip()
        if staged:
            _git(repo, ["commit", "-m", f"chore(release): {label} + benchmarks"], check=True)

    head_sha = _git(repo, ["rev-parse", "--short", "HEAD"], check=True).stdout.strip()
    tag_created: str | None = None
    if new_ver:
        tag = f"v{new_ver}"
        res = _git(repo, ["tag", "-a", tag, "-m", f"{cfg.project_name} {tag}: {task['title']}"], check=False)
        if res.returncode == 0:
            tag_created = tag

    if cfg.gate.auto_push:
        _git(repo, ["push", "origin", cfg.default_branch, "--tags"], check=False)

    if cfg.gate.auto_release and tag_created and shutil.which("gh"):
        notes = f"## {task['id']}: {task['title']}\n\n{summary}\n\n{bench_note}\n"
        subprocess.run(
            ["gh", "release", "create", tag_created, "--title", f"{cfg.project_name} {tag_created}", "--notes", notes],
            cwd=str(repo),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )

    return head_sha, tag_created


def file_blocked_issue(cfg: OrchestratorConfig, task: dict[str, Any], error_log: str) -> str | None:
    if not cfg.gate.create_issue_on_block or not shutil.which("gh"):
        return None
    title = f"[orchestrator] Task {task['id']} blocked: {task['title']}"
    body = (
        f"Autonomous task `{task['id']}` exhausted `{cfg.gate.max_attempts_per_task}` attempts and is marked `BLOCKED`.\n\n"
        f"### Last Error\n```\n{error_log[:3000]}\n```\n\n"
        f"To resume after fixing, run:\n`python3 -m t3_orchestrator.cli --config {cfg.config_path} reset-task {task['id']}`\n"
    )
    proc = subprocess.run(
        ["gh", "issue", "create", "--title", title, "--body", body],
        cwd=str(cfg.repo_path),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )
    return proc.stdout.strip() if proc.returncode == 0 else None
