"""Command-line interface for t3-orchestrator."""

from __future__ import annotations

import argparse
import json
import sys

from .config import load_config
from .engine import load_roadmap, pick_next_ready_task, run_tick
from .quota import fetch_t3_limits, fetch_t3_tokens, select_provider_for_role
from .scheduler import install_safety_schedule
from .state import StateStore, iso_utc
from .workers import probe_worker


def cmd_quota(cfg) -> int:
    store = StateStore(cfg.state_dir)
    try:
        limits_data = fetch_t3_limits(cfg)
        tokens_data = fetch_t3_tokens(cfg, days=7)
        cooldowns = store.get_active_cooldowns()
        selected, decisions, wake_at = select_provider_for_role(
            cfg, "implementer", limits_data, tokens_data, cooldowns
        )
        payload = {
            "t3_limits_available": limits_data is not None,
            "t3_tokens_available": tokens_data is not None,
            "selected_for_implementer": selected.provider.name if selected else None,
            "wake_at": iso_utc(wake_at) if wake_at else None,
            "providers": [
                {
                    "name": d.provider.name,
                    "driver": d.provider.driver,
                    "model": d.provider.model,
                    "eligible": d.eligible,
                    "reason": d.reason,
                    "effective_session_pct": d.effective_session_pct,
                    "effective_weekly_pct": d.effective_weekly_pct,
                    "allowed_weekly_pct": d.allowed_weekly_pct,
                    "wake_at": iso_utc(d.wake_at) if d.wake_at else None,
                }
                for d in decisions
            ],
        }
        print(json.dumps(payload, indent=2))
        return 0
    finally:
        store.close()


def cmd_status(cfg) -> int:
    store = StateStore(cfg.state_dir)
    try:
        roadmap = load_roadmap(cfg.roadmap_path)
        store.sync_roadmap_tasks(roadmap)
        states = store.get_task_states()
        next_task = pick_next_ready_task(roadmap, states)
        counts: dict[str, int] = {}
        for st in states.values():
            s = st["status"]
            counts[s] = counts.get(s, 0) + 1
        payload = {
            "project": cfg.project_name,
            "repo_path": str(cfg.repo_path),
            "sleep_until": store.get_kv("sleep_until"),
            "task_counts": counts,
            "next_ready_task": {
                "id": next_task["id"],
                "title": next_task["title"],
                "role": next_task.get("role", "implementer"),
            }
            if next_task
            else None,
            "recent_runs": store.recent_runs(5),
        }
        print(json.dumps(payload, indent=2))
        return 0
    finally:
        store.close()


def cmd_probe_worker(cfg) -> int:
    st = probe_worker(cfg)
    print(json.dumps(st.__dict__, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="t3-orch", description="Quota-aware T3 Code autonomous dev orchestrator")
    parser.add_argument("--config", required=True, help="Path to orchestrator TOML config")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("quota", help="Show live provider quotas, pacing allowances, and next wakeup")
    sub.add_parser("status", help="Show roadmap progress, sleep timer, and recent runs")
    sub.add_parser("probe-worker", help="Probe opportunistic offload worker (e.g., water)")

    p_tick = sub.add_parser("tick", help="Run one idempotent flock-guarded orchestration tick")
    p_tick.add_argument("--force", action="store_true", help="Ignore sleep_until pause and re-evaluate quota now")

    p_sched = sub.add_parser("install-schedule", help="Install recurring safety-net timer (systemd or cron)")
    p_sched.add_argument("--backend", choices=["systemd", "cron", "none"], default=None)

    p_reset = sub.add_parser("reset-task", help="Reset a blocked/failed task back to pending")
    p_reset.add_argument("task_id", help="Task ID from roadmap.json")

    p_clear = sub.add_parser("clear-cooldowns", help="Clear provider cooldowns and sleep_until pause")
    p_clear.add_argument("--provider", default=None, help="Optional single provider name to clear")

    args = parser.parse_args(argv)
    cfg = load_config(args.config)

    if args.command == "quota":
        return cmd_quota(cfg)
    if args.command == "status":
        return cmd_status(cfg)
    if args.command == "probe-worker":
        return cmd_probe_worker(cfg)
    if args.command == "tick":
        return run_tick(cfg, force=args.force)
    if args.command == "install-schedule":
        print(install_safety_schedule(cfg, backend=args.backend))
        return 0
    if args.command == "reset-task":
        store = StateStore(cfg.state_dir)
        try:
            store.reset_task(args.task_id)
            print(f"Reset task {args.task_id} to pending (attempts=0).")
            return 0
        finally:
            store.close()
    if args.command == "clear-cooldowns":
        store = StateStore(cfg.state_dir)
        try:
            n = store.clear_cooldowns(args.provider)
            store.set_kv("sleep_until", None)
            print(f"Cleared {n} cooldown(s) and reset sleep_until.")
            return 0
        finally:
            store.close()
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
