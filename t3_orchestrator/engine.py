"""Main idempotent orchestration tick loop with flock, DAG scheduling, tiering, and escalation."""

from __future__ import annotations

import datetime as dt
import fcntl
import json
import platform
from pathlib import Path
from typing import Any

from .catalog import discover_models_by_driver
from .config import OrchestratorConfig
from .gate import (
    branch_name_for,
    create_worktree,
    find_worktree_for_branch,
    merge_benchmark_and_release,
    prepare_branch_slot,
    remove_worktree,
    verify_worktree,
)
from .notify import escalate_incident, resolve_incident_and_refresh
from .prompt import build_worker_prompt
from .quota import (
    compute_backoff_seconds,
    fetch_t3_limits,
    fetch_t3_tokens,
    select_provider_for_role,
)
from .routing import classify_task_tier, effective_tier_for_attempt, extract_effort_label
from .runner import run_worker_turn, settle_t3_thread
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


def _driver_today_usd(tokens_data: dict[str, Any] | None, driver: str, today_iso: str) -> float | None:
    if not tokens_data:
        return None
    total = 0.0
    for bucket in tokens_data.get("buckets", []):
        if bucket.get("provider") == driver and bucket.get("day") == today_iso:
            total += float(bucket.get("t3CostUsd") or bucket.get("costUsd") or 0.0)
    return round(total, 6)


def _extract_worker_blockers(structured: dict[str, Any] | None) -> list[str]:
    if not isinstance(structured, dict):
        return []
    raw = structured.get("blockers")
    if not isinstance(raw, list):
        return []
    return [str(b).strip() for b in raw if str(b).strip()]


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
    discovered_by_driver = discover_models_by_driver(cfg)

    tasks_executed = 0
    while tasks_executed < cfg.max_tasks_per_tick:
        task_states = store.get_task_states()
        task = pick_next_ready_task(roadmap, task_states)
        if task is None:
            _log("No ready pending tasks in roadmap DAG (all done or blocked).")
            return 0

        role = str(task.get("role", "implementer"))
        t_state = task_states[task["id"]]
        attempt = int(t_state.get("attempts", 0)) + 1
        base_tier = classify_task_tier(task)
        eff_tier = effective_tier_for_attempt(base_tier, attempt, cfg.routing.escalate_on_retry)

        limits_data = fetch_t3_limits(cfg)
        tokens_data = fetch_t3_tokens(cfg, days=7)
        cooldowns = store.get_active_cooldowns()
        pass_rates = store.model_pass_rates()

        selected, decisions, wake_at = select_provider_for_role(
            cfg,
            role,
            limits_data,
            tokens_data,
            cooldowns,
            tier=eff_tier,
            model_pass_rates=pass_rates,
            discovered_by_driver=discovered_by_driver,
        )

        if selected is None:
            wake_target = wake_at or (utcnow() + dt.timedelta(minutes=30))
            store.set_kv("sleep_until", iso_utc(wake_target))
            sched_msg = schedule_exact_wakeup(cfg, wake_target)
            reasons = "; ".join(f"{d.provider.name}: {d.reason}" for d in decisions)
            _log(
                f"All capable providers paused for {task['id']} (role={role}, tier={eff_tier}): "
                f"({reasons}). Sleeping until {iso_utc(wake_target)} ({sched_msg})."
            )
            wait_hours = (wake_target - utcnow()).total_seconds() / 3600.0
            if wait_hours >= cfg.notifications.stall_alert_hours:
                escalate_incident(
                    cfg,
                    store,
                    incident_key="all_providers_stalled",
                    severity="warn",
                    title=f"All providers paused for {wait_hours:.1f}h (waiting on {task['id']})",
                    body=(
                        f"Task `{task['id']}` (`{task['title']}`, role=`{role}`, tier=`{eff_tier}`) "
                        f"cannot run because all capable providers are paused or circuit-broken.\n\n"
                        f"**Provider status:**\n"
                        + "\n".join(f"- `{d.provider.name}`: {d.reason}" for d in decisions)
                        + f"\n\nNext scheduled wakeup: `{iso_utc(wake_target)}`"
                    ),
                    create_issue=False,
                    suggested_actions=[
                        f"Check quotas/models: `python3 -m t3_orchestrator.cli --config {cfg.config_path} quota`",
                        f"Check catalog/auth: `python3 -m t3_orchestrator.cli --config {cfg.config_path} models`",
                        f"Reset cooldowns if resolved: `python3 -m t3_orchestrator.cli --config {cfg.config_path} clear-cooldowns`",
                    ],
                )
            return 0

        store.set_kv("sleep_until", None)
        provider = selected.provider
        chosen_model = selected.selected_model or provider.model
        chosen_opts = selected.selected_options if selected.selected_options is not None else dict(provider.options)
        effort_label = selected.selected_effort or extract_effort_label(chosen_opts)

        _log(
            f"Starting task {task['id']} (attempt {attempt}/{cfg.gate.max_attempts_per_task}, "
            f"role={role}, tier={eff_tier}, effort={effort_label}) "
            f"via {provider.name} ({provider.driver}/{chosen_model})"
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
            model=chosen_model,
            worker_host=platform.node().split(".")[0],
            branch=branch,
            effort=effort_label,
            tier=eff_tier,
        )

        today_iso = utcnow().date().isoformat()
        usd_before = _driver_today_usd(tokens_data, provider.driver, today_iso)

        prompt_text = build_worker_prompt(
            cfg,
            task,
            attempt,
            t_state.get("last_error"),
            tier=eff_tier,
        )
        outcome = run_worker_turn(
            cfg,
            provider,
            wt_path or cfg.repo_path,
            branch,
            task["title"],
            prompt_text,
            schema_path,
            model=chosen_model,
            options=chosen_opts,
        )

        # Compute approximate run USD delta from `t3 usage tokens` when available
        run_cost_usd: float | None = None
        if usd_before is not None and not outcome.rate_limited and not outcome.provider_unavailable and not outcome.model_error:
            after_tokens = fetch_t3_tokens(cfg, days=1)
            usd_after = _driver_today_usd(after_tokens, provider.driver, today_iso)
            if usd_after is not None and usd_after >= usd_before:
                run_cost_usd = round(usd_after - usd_before, 6)

        if wt_path is None:
            wt_path = find_worktree_for_branch(cfg.repo_path, branch)

        # 1. Worker explicitly paused waiting for human answer (t3 exit code 2)
        if outcome.waiting_for_input:
            summary = f"Worker paused waiting for human input on {task['id']}"
            if outcome.thread_id:
                summary += f" (thread={outcome.thread_id})"
            _, issue_url = escalate_incident(
                cfg,
                store,
                incident_key=f"task_needs_human:{task['id']}",
                severity="action_required",
                title=f"Worker needs your input on {task['id']}: {task['title']}",
                body=(
                    f"The autonomous worker for `{task['id']}` paused waiting for an answer in T3 Code.\n\n"
                    f"- **Provider / Model:** `{provider.name}` (`{chosen_model}`, effort=`{effort_label}`)\n"
                    f"- **T3 Thread ID:** `{outcome.thread_id or 'unknown'}`\n"
                    f"- **Branch:** `{branch}`\n\n"
                    f"### Worker Output Tail\n```\n{outcome.raw_output[-1500:]}\n```"
                ),
                thread_id=outcome.thread_id,
                create_issue=True,
                suggested_actions=[
                    "Reply directly in the open T3 thread, or inspect it with `t3 thread show <thread_id>`.",
                    f"Once resolved, resume with `python3 -m t3_orchestrator.cli --config {cfg.config_path} reset-task {task['id']}`.",
                ],
            )
            store.finish_run(
                run_id,
                task["id"],
                run_status="waiting_for_input",
                task_status="needs_human",
                summary=summary,
                increment_attempt=False,
                last_error=summary,
                issue_url=issue_url,
                duration_seconds=outcome.duration_seconds,
                thread_id=outcome.thread_id,
                error_kind=outcome.error_kind,
                cost_usd=run_cost_usd,
            )
            _log(f"Task {task['id']} paused waiting for human input (thread={outcome.thread_id}).")
            return 0

        # 2. Model-specific error -> cool down only `provider::model` and rotate immediately
        if outcome.model_error:
            model_key = f"{provider.name}::{chosen_model}"
            streak = store.get_failure_streak(model_key) + 1
            cd_secs = compute_backoff_seconds("model_error", streak, cfg.quota)
            cd_until = utcnow() + dt.timedelta(seconds=cd_secs)
            reason = outcome.error or f"model {chosen_model} unavailable"
            store.set_cooldown(
                model_key,
                cd_until,
                reason,
                error_kind="model_error",
                consecutive_failures=streak,
                circuit_open=True,
            )
            store.finish_run(
                run_id,
                task["id"],
                run_status="model_error",
                task_status="pending",
                summary=f"{model_key}: {reason}; rotating model",
                increment_attempt=False,
                last_error=t_state.get("last_error"),
                duration_seconds=outcome.duration_seconds,
                thread_id=outcome.thread_id,
                error_kind="model_error",
            )
            if wt_path:
                remove_worktree(cfg, wt_path)
            if cfg.routing.auto_settle_failed_threads and outcome.thread_id:
                settle_t3_thread(cfg, outcome.thread_id)
            _log(f"Model {model_key} failed ({reason}); cooled down until {iso_utc(cd_until)}. Rotating immediately.")
            continue

        # 3. Hard quota / transient rate limit / auth error -> exponential backoff + circuit breaker + sidebar cleanup
        if outcome.hard_quota or outcome.rate_limited or outcome.provider_unavailable:
            streak = store.get_failure_streak(provider.name) + 1
            backoff_secs = compute_backoff_seconds(outcome.error_kind, streak, cfg.quota)
            backoff_until = utcnow() + dt.timedelta(seconds=backoff_secs)
            if outcome.retry_after and outcome.retry_after > backoff_until:
                cd_until = outcome.retry_after
            elif outcome.retry_after and outcome.error_kind == "rate_limit" and streak == 1:
                cd_until = outcome.retry_after
            else:
                cd_until = backoff_until

            circuit_open = (
                outcome.hard_quota
                or outcome.provider_unavailable
                or streak >= cfg.quota.circuit_breaker_threshold
            )
            reason = outcome.error or outcome.error_kind
            store.set_cooldown(
                provider.name,
                cd_until,
                reason,
                error_kind=outcome.error_kind,
                consecutive_failures=streak,
                circuit_open=circuit_open,
            )
            run_stat = (
                "hard_quota"
                if outcome.hard_quota
                else ("provider_unavailable" if outcome.provider_unavailable else "rate_limited")
            )
            store.finish_run(
                run_id,
                task["id"],
                run_status=run_stat,
                task_status="pending",
                summary=f"{provider.name} ({chosen_model}): {reason} [streak={streak}, circuit_open={circuit_open}]",
                increment_attempt=False,
                last_error=t_state.get("last_error"),
                duration_seconds=outcome.duration_seconds,
                thread_id=outcome.thread_id,
                error_kind=outcome.error_kind,
            )
            if wt_path:
                remove_worktree(cfg, wt_path)
            if cfg.routing.auto_settle_failed_threads and outcome.thread_id:
                settle_t3_thread(cfg, outcome.thread_id)

            if circuit_open:
                escalate_incident(
                    cfg,
                    store,
                    incident_key=f"provider_circuit_open:{provider.name}",
                    severity="action_required" if outcome.provider_unavailable else "warn",
                    title=f"Provider `{provider.name}` circuit opened ({outcome.error_kind})",
                    body=(
                        f"Provider `{provider.name}` (`{provider.driver}/{chosen_model}`) hit `{outcome.error_kind}` "
                        f"(consecutive failures: {streak}) and has been cooled down until `{iso_utc(cd_until)}`.\n\n"
                        f"**Error:** {reason}\n\n"
                        f"The circuit breaker is open so this provider will not spam retries."
                    ),
                    create_issue=outcome.provider_unavailable,
                    suggested_actions=[
                        f"Inspect live models/auth: `python3 -m t3_orchestrator.cli --config {cfg.config_path} models`",
                        f"Clear once fixed: `python3 -m t3_orchestrator.cli --config {cfg.config_path} clear-cooldowns --provider {provider.name}`",
                    ],
                )
            _log(
                f"Provider {provider.name} unavailable ({outcome.error_kind}, streak={streak}, "
                f"circuit_open={circuit_open}); cooled down until {iso_utc(cd_until)}. Failing over."
            )
            continue

        # 4. Infrastructure error (binary missing, timeout)
        if outcome.infra_error:
            store.finish_run(
                run_id,
                task["id"],
                run_status="infra_error",
                task_status="pending",
                summary=outcome.error or "infrastructure error",
                increment_attempt=False,
                last_error=t_state.get("last_error"),
                duration_seconds=outcome.duration_seconds,
                thread_id=outcome.thread_id,
                error_kind="infra",
                cost_usd=run_cost_usd,
            )
            if wt_path:
                remove_worktree(cfg, wt_path)
            _log(f"Infrastructure error on {provider.name}: {outcome.error}. Task left pending without burning retry.")
            return 1

        # Provider ran cleanly — reset failure streak & resolve provider/stall incidents
        store.record_provider_success(provider.name, chosen_model)
        resolve_incident_and_refresh(cfg, store, f"provider_circuit_open:{provider.name}")
        resolve_incident_and_refresh(cfg, store, "all_providers_stalled")

        # 5. Honor explicit worker blockers (`worker_result.json` status == "blocked" or non-empty blockers)
        structured = outcome.structured_output if isinstance(outcome.structured_output, dict) else None
        worker_status = str(structured.get("status", "")).strip().lower() if structured else ""
        blockers = _extract_worker_blockers(structured)
        if worker_status == "blocked" or blockers:
            worker_summary = str(structured.get("summary") or outcome.error or "Worker reported blocker") if structured else "Worker reported blocker"
            blockers_md = "\n".join(f"- {b}" for b in blockers) if blockers else "- Worker set `status = \"blocked\"`."
            body = (
                f"Worker for `{task['id']}` (`{task['title']}`) reported unresolvable blocker(s) "
                f"on attempt {attempt} via `{provider.name}` (`{chosen_model}`, effort=`{effort_label}`).\n\n"
                f"### Summary\n{worker_summary}\n\n"
                f"### Blockers\n{blockers_md}"
            )
            _, issue_url = escalate_incident(
                cfg,
                store,
                incident_key=f"task_blocked:{task['id']}",
                severity="action_required",
                title=f"Task {task['id']} blocked (worker requested help): {task['title']}",
                body=body,
                thread_id=outcome.thread_id,
                create_issue=True,
                suggested_actions=[
                    f"After resolving the blocker, resume with: `python3 -m t3_orchestrator.cli --config {cfg.config_path} reset-task {task['id']}`",
                ],
            )
            store.finish_run(
                run_id,
                task["id"],
                run_status="blocked",
                task_status="blocked",
                summary=f"BLOCKED by worker: {worker_summary}",
                increment_attempt=True,
                last_error=body[:2000],
                issue_url=issue_url,
                duration_seconds=outcome.duration_seconds,
                thread_id=outcome.thread_id,
                error_kind="worker_blocked",
                cost_usd=run_cost_usd,
            )
            if wt_path:
                remove_worktree(cfg, wt_path)
            _log(f"Task {task['id']} reported worker blockers -> BLOCKED (issue={issue_url}).")
            tasks_executed += 1
            continue

        if wt_path is None:
            err_msg = f"t3 did not create expected worktree for branch {branch}. Output: {outcome.error or outcome.raw_output[-800:]}"
            exhausted = attempt >= cfg.gate.max_attempts_per_task
            issue_url = None
            if exhausted:
                _, issue_url = escalate_incident(
                    cfg,
                    store,
                    incident_key=f"task_blocked:{task['id']}",
                    severity="action_required",
                    title=f"Task {task['id']} blocked after {attempt} attempts: {task['title']}",
                    body=f"Task `{task['id']}` exhausted `{cfg.gate.max_attempts_per_task}` attempts.\n\n### Last Error\n```\n{err_msg[:3000]}\n```",
                    thread_id=outcome.thread_id,
                    create_issue=True,
                    suggested_actions=[
                        f"Resume after fixing: `python3 -m t3_orchestrator.cli --config {cfg.config_path} reset-task {task['id']}`",
                    ],
                )
            store.finish_run(
                run_id,
                task["id"],
                run_status="failed",
                task_status="blocked" if exhausted else "pending",
                summary=err_msg,
                increment_attempt=True,
                last_error=err_msg,
                issue_url=issue_url,
                duration_seconds=outcome.duration_seconds,
                thread_id=outcome.thread_id,
                error_kind="no_worktree",
                cost_usd=run_cost_usd,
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
            issue_url = None
            if exhausted:
                _, issue_url = escalate_incident(
                    cfg,
                    store,
                    incident_key=f"task_blocked:{task['id']}",
                    severity="action_required",
                    title=f"Task {task['id']} blocked after {attempt} attempts: {task['title']}",
                    body=f"Task `{task['id']}` exhausted `{cfg.gate.max_attempts_per_task}` attempts.\n\n### Last Error\n```\n{err_msg[:3000]}\n```",
                    thread_id=outcome.thread_id,
                    create_issue=True,
                    suggested_actions=[
                        f"Resume after fixing: `python3 -m t3_orchestrator.cli --config {cfg.config_path} reset-task {task['id']}`",
                    ],
                )
            store.finish_run(
                run_id,
                task["id"],
                run_status="failed",
                task_status="blocked" if exhausted else "pending",
                summary=err_msg,
                increment_attempt=True,
                last_error=err_msg,
                issue_url=issue_url,
                duration_seconds=outcome.duration_seconds,
                thread_id=outcome.thread_id,
                error_kind="gate_failed" if not gate.passed else "task_failed",
                cost_usd=run_cost_usd,
            )
            remove_worktree(cfg, wt_path)
            _log(
                f"Task {task['id']} attempt {attempt} failed gate: {gate.reason}"
                + (f" -> BLOCKED ({issue_url})" if exhausted else "")
            )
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
                    w_ok, _ = run_optional_remote_command(cfg, remote_cmd, timeout=240)
                    worker_note = f"{w_status.name} check: {'PASS' if w_ok else 'WARN'}"
                except WorkerDisconnectedError as exc:
                    _log(f"Worker {w_status.name} went offline mid-check ({exc}); continuing cleanly on control host.")
                    worker_note = f"{w_status.name} went offline mid-check (ignored safely)"
            else:
                _log(f"Worker {w_status.name} unavailable ({w_status.reason}); continuing locally.")

        worker_summary = (
            str(structured.get("summary"))
            if structured and structured.get("summary")
            else f"Completed {task['id']} via {provider.name}"
        )
        if worker_note:
            worker_summary = f"{worker_summary} [{worker_note}]"

        completed_sha: str | None = None
        tag_created: str | None = None
        if cfg.gate.auto_merge:
            completed_sha, tag_created = merge_benchmark_and_release(cfg, branch, task, worker_summary)

        resolve_incident_and_refresh(cfg, store, f"task_blocked:{task['id']}")
        resolve_incident_and_refresh(cfg, store, f"task_needs_human:{task['id']}")

        store.finish_run(
            run_id,
            task["id"],
            run_status="completed",
            task_status="done",
            summary=worker_summary,
            increment_attempt=True,
            last_error=None,
            completed_sha=completed_sha,
            duration_seconds=outcome.duration_seconds,
            thread_id=outcome.thread_id,
            error_kind="none",
            cost_usd=run_cost_usd,
        )
        remove_worktree(cfg, wt_path)
        _log(f"Task {task['id']} COMPLETED (sha={completed_sha}, tag={tag_created}).")
        tasks_executed += 1

    return 0
