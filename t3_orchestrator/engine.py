"""Main idempotent orchestration tick loop with flock, DAG scheduling, and self-sleep."""

from __future__ import annotations

import datetime as dt
import fcntl
import json
import platform
from pathlib import Path
from typing import Any

from .config import OrchestratorConfig
from .gate import (
    branch_name_for,
    create_worktree,
    file_blocked_issue,
    find_worktree_for_branch,
    merge_benchmark_and_release,
    prepare_branch_slot,
    remove_worktree,
    verify_worktree,
)
from .prompt import build_worker_prompt
from .quota import fetch_t3_limits, fetch_t3_tokens, select_provider_for_role
from .runner import run_worker_turn
from .scheduler import schedule_exact_wakeup
from .state import StateStore, iso_utc, parse_iso_utc, utcnow
from .workers import WorkerDisconnectedError, probe_worker, run_optional_remote_command


def load_roadmap(roadmap_path: Path) -> list[dict[str, Any]]:
    data = json.loads(roadmap_path.read_text(encoding="utf-8"))
    return list(data.get("tasks", []))


def pick_next_ready_task(
    roadmap_tasks: list[dict[str, Any]],
    task_states: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    done_ids = {tid for tid, st in task_states.items() if st.get("status") == "done"}
    for task in roadmap_tasks:
        tid = task["id"]
        st = task_states.get(tid, {})
        if st.get("status", "pending") != "pending":
            continue
        deps = task.get("depends_on", [])
        if all(d in done_ids for d in deps):
            return task
    return None


def _log(msg: str) -> None:
    print(f"[{iso_utc(utcnow())}] {msg}", flush=True)


def run_tick(cfg: OrchestratorConfig, force: bool = False) -> int:
    cfg.state_dir.mkdir(parents=True, exist_ok=True)
    lock_path = cfg.state_dir / "orchestrator.lock"

    with open(lock_path, "w", encoding="utf-8") as lock_file:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            _log("Another orchestrator tick is already running; exiting cleanly.")
            return 0

        store = StateStore(cfg.state_dir)
        try:
            return _run_locked_tick(cfg, store, force=force)
        finally:
            store.close()


def _run_locked_tick(cfg: OrchestratorConfig, store: StateStore, force: bool) -> int:
    now = utcnow()
    stale = store.reconcile_stale_runs()
    if stale:
        _log(f"Reconciled {stale} interrupted run(s) from prior shutdown.")

    sleep_until = parse_iso_utc(store.get_kv("sleep_until"))
    if not force and sleep_until and sleep_until > now:
        _log(f"Sleeping until {iso_utc(sleep_until)} (quota/pacing pause). Exiting quickly.")
        return 0

    roadmap = load_roadmap(cfg.roadmap_path)
    store.sync_roadmap_tasks(roadmap)

    schema_path = Path(__file__).resolve().parent.parent / "schemas" / "worker_result.json"

    tasks_executed = 0
    while tasks_executed < cfg.max_tasks_per_tick:
        task_states = store.get_task_states()
        task = pick_next_ready_task(roadmap, task_states)
        if task is None:
            _log("No ready pending tasks in roadmap DAG (all done or blocked).")
            return 0

        role = str(task.get("role", "implementer"))
        limits_data = fetch_t3_limits(cfg)
        tokens_data = fetch_t3_tokens(cfg, days=7)
        cooldowns = store.get_active_cooldowns()

        selected, decisions, wake_at = select_provider_for_role(
            cfg, role, limits_data, tokens_data, cooldowns
        )

        if selected is None:
            wake_target = wake_at or (utcnow() + dt.timedelta(minutes=30))
            store.set_kv("sleep_until", iso_utc(wake_target))
            sched_msg = schedule_exact_wakeup(cfg, wake_target)
            reasons = "; ".join(f"{d.provider.name}: {d.reason}" for d in decisions)
            _log(f"All providers paused ({reasons}). Sleeping until {iso_utc(wake_target)} ({sched_msg}).")
            return 0

        store.set_kv("sleep_until", None)
        provider = selected.provider
        t_state = task_states[task["id"]]
        attempt = int(t_state.get("attempts", 0)) + 1

        _log(
            f"Starting task {task['id']} (attempt {attempt}/{cfg.gate.max_attempts_per_task}) "
            f"via {provider.name} ({provider.driver}/{provider.model})"
        )

        if cfg.runner_mode == "t3":
            branch = branch_name_for(task["id"], attempt)
            prepare_branch_slot(cfg, branch)
            wt_path: Path | None = None
        else:
            wt_path, branch = create_worktree(cfg, task["id"], attempt)

        run_id = store.start_run(
            task_id=task["id"],
            attempt=attempt,
            provider=provider.name,
            model=provider.model,
            worker_host=platform.node().split(".")[0],
            branch=branch,
        )

        prompt_text = build_worker_prompt(cfg, task, attempt, t_state.get("last_error"))
        outcome = run_worker_turn(
            cfg,
            provider,
            wt_path or cfg.repo_path,
            branch,
            task["title"],
            prompt_text,
            schema_path,
        )

        if wt_path is None:
            wt_path = find_worktree_for_branch(cfg.repo_path, branch)

        if outcome.rate_limited or outcome.provider_unavailable:
            cd_until = outcome.retry_after or (
                utcnow() + dt.timedelta(seconds=cfg.quota.default_429_cooldown_seconds)
            )
            reason = outcome.error or ("rate limited" if outcome.rate_limited else "provider unavailable")
            store.set_cooldown(provider.name, cd_until, reason)
            store.finish_run(
                run_id,
                task["id"],
                run_status="rate_limited" if outcome.rate_limited else "provider_unavailable",
                task_status="pending",
                summary=f"{provider.name}: {reason}; failing over",
                increment_attempt=False,
                last_error=t_state.get("last_error"),
            )
            if wt_path:
                remove_worktree(cfg, wt_path)
            _log(f"Provider {provider.name} unavailable ({reason}); cooled down until {iso_utc(cd_until)}. Failing over immediately.")
            continue

        if outcome.infra_error:
            store.finish_run(
                run_id,
                task["id"],
                run_status="infra_error",
                task_status="pending",
                summary=outcome.error or "infrastructure error",
                increment_attempt=False,
                last_error=t_state.get("last_error"),
            )
            if wt_path:
                remove_worktree(cfg, wt_path)
            _log(f"Infrastructure error on {provider.name}: {outcome.error}. Task left pending without burning retry.")
            return 1

        if wt_path is None:
            err_msg = f"t3 did not create expected worktree for branch {branch}. Output: {outcome.error or outcome.raw_output[-800:]}"
            exhausted = attempt >= cfg.gate.max_attempts_per_task
            issue_url = file_blocked_issue(cfg, task, err_msg) if exhausted else None
            store.finish_run(
                run_id,
                task["id"],
                run_status="failed",
                task_status="blocked" if exhausted else "pending",
                summary=err_msg,
                increment_attempt=True,
                last_error=err_msg,
                issue_url=issue_url,
            )
            _log(f"Task {task['id']} attempt {attempt} failed: no worktree created.")
            tasks_executed += 1
            continue

        # Verify worktree via immutable anti-drift gate
        gate = verify_worktree(cfg, wt_path, task)
        if not outcome.ok or not gate.passed:
            err_msg = gate.reason if not gate.passed else (outcome.error or "worker failed")
            if gate.logs:
                err_msg = f"{err_msg}\n\n{gate.logs}"
            exhausted = attempt >= cfg.gate.max_attempts_per_task
            issue_url = file_blocked_issue(cfg, task, err_msg) if exhausted else None
            store.finish_run(
                run_id,
                task["id"],
                run_status="failed",
                task_status="blocked" if exhausted else "pending",
                summary=err_msg,
                increment_attempt=True,
                last_error=err_msg,
                issue_url=issue_url,
            )
            remove_worktree(cfg, wt_path)
            _log(f"Task {task['id']} attempt {attempt} failed gate: {gate.reason}" + (f" -> BLOCKED ({issue_url})" if exhausted else ""))
            tasks_executed += 1
            continue

        # Optional opportunistic cross-platform check on `water` (crash-proof!)
        worker_note = ""
        if cfg.offload.enabled and cfg.offload.run_cross_platform_tests:
            w_status = probe_worker(cfg)
            if w_status.online and w_status.ssh_online and cfg.offload.remote_repo_path:
                _log(f"Worker {w_status.name} is online ({w_status.reason}); running opportunistic macOS check.")
                try:
                    remote_cmd = (
                        f"cd {cfg.offload.remote_repo_path} && git fetch origin && "
                        f"(forge test || cargo test)"
                    )
                    w_ok, w_out = run_optional_remote_command(cfg, remote_cmd, timeout=240)
                    worker_note = f"{w_status.name} check: {'PASS' if w_ok else 'WARN'}"
                except WorkerDisconnectedError as exc:
                    _log(f"Worker {w_status.name} went offline mid-check ({exc}); continuing cleanly on control host.")
                    worker_note = f"{w_status.name} went offline mid-check (ignored safely)"
            else:
                _log(f"Worker {w_status.name} unavailable ({w_status.reason}); continuing locally.")

        worker_summary = (
            str(outcome.structured_output.get("summary"))
            if outcome.structured_output and outcome.structured_output.get("summary")
            else f"Completed {task['id']} via {provider.name}"
        )
        if worker_note:
            worker_summary = f"{worker_summary} [{worker_note}]"

        completed_sha: str | None = None
        tag_created: str | None = None
        if cfg.gate.auto_merge:
            completed_sha, tag_created = merge_benchmark_and_release(cfg, branch, task, worker_summary)

        store.finish_run(
            run_id,
            task["id"],
            run_status="completed",
            task_status="done",
            summary=worker_summary,
            increment_attempt=True,
            last_error=None,
            completed_sha=completed_sha,
        )
        remove_worktree(cfg, wt_path)
        _log(f"Task {task['id']} COMPLETED (sha={completed_sha}, tag={tag_created}).")
        tasks_executed += 1

    return 0
