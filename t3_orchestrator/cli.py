"""Command-line interface for t3-orchestrator."""

from __future__ import annotations

import argparse
import json
import sys

from .catalog import audit_model_catalog, discover_models_by_driver
from .config import load_config
from .engine import load_roadmap, pick_next_ready_task, run_tick
from .notify import inbox_path_for, resolve_incident_and_refresh, write_inbox_markdown
from .quota import fetch_t3_limits, fetch_t3_tokens, select_provider_for_role
from .routing import classify_task_tier
from .runner import cleanup_failed_orch_threads
from .scheduler import install_safety_schedule
from .state import StateStore, iso_utc
from .workers import probe_worker


def cmd_quota(cfg, role: str = "implementer", tier: str = "medium") -> int:
    store = StateStore(cfg.state_dir)
    try:
        limits_data = fetch_t3_limits(cfg)
        tokens_data = fetch_t3_tokens(cfg, days=7)
        cooldowns = store.get_active_cooldowns()
        pass_rates = store.model_pass_rates()
        discovered = discover_models_by_driver(cfg)
        selected, decisions, wake_at = select_provider_for_role(
            cfg,
            role,
            limits_data,
            tokens_data,
            cooldowns,
            tier=tier,
            model_pass_rates=pass_rates,
            discovered_by_driver=discovered,
        )
        payload = {
            "t3_limits_available": limits_data is not None,
            "t3_tokens_available": tokens_data is not None,
            "requested_role": role,
            "requested_tier": tier,
            "selected_provider": selected.provider.name if selected else None,
            "selected_model": selected.selected_model if selected else None,
            "selected_effort": selected.selected_effort if selected else None,
            "wake_at": iso_utc(wake_at) if wake_at else None,
            "providers": [
                {
                    "name": d.provider.name,
                    "driver": d.provider.driver,
                    "model": d.selected_model or d.provider.model,
                    "effort": d.selected_effort,
                    "tier_bounds": f"{d.provider.min_tier}..{d.provider.max_tier}",
                    "roles": list(d.provider.roles),
                    "eligible": d.eligible,
                    "circuit_open": d.circuit_open,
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
        open_incidents = store.list_incidents(include_resolved=False)
        payload = {
            "project": cfg.project_name,
            "repo_path": str(cfg.repo_path),
            "sleep_until": store.get_kv("sleep_until"),
            "open_incidents": len(open_incidents),
            "inbox_path": str(inbox_path_for(cfg)),
            "task_counts": counts,
            "next_ready_task": {
                "id": next_task["id"],
                "title": next_task["title"],
                "role": next_task.get("role", "implementer"),
                "classified_tier": classify_task_tier(next_task),
            }
            if next_task
            else None,
            "recent_runs": store.recent_runs(5),
        }
        print(json.dumps(payload, indent=2))
        return 0
    finally:
        store.close()


def cmd_models(cfg) -> int:
    store = StateStore(cfg.state_dir)
    try:
        limits_data = fetch_t3_limits(cfg)
        tokens_data = fetch_t3_tokens(cfg, days=7)
        stats = store.model_stats()
        audit = audit_model_catalog(cfg, limits_data, tokens_data, stats)
        print(json.dumps(audit, indent=2))
        return 0
    finally:
        store.close()


def cmd_report(cfg) -> int:
    store = StateStore(cfg.state_dir)
    try:
        stats = store.model_stats()
        tokens_data = fetch_t3_tokens(cfg, days=7)
        payload = {
            "project": cfg.project_name,
            "model_efficiency": stats,
            "open_incidents": store.list_incidents(include_resolved=False),
            "t3_tokens_7d_buckets": (tokens_data or {}).get("buckets", []),
        }
        print(json.dumps(payload, indent=2))
        return 0
    finally:
        store.close()


def cmd_inbox(cfg, include_resolved: bool = False, resolve_key: str | None = None) -> int:
    store = StateStore(cfg.state_dir)
    try:
        if resolve_key:
            n = resolve_incident_and_refresh(cfg, store, resolve_key)
            print(f"Resolved {n} incident(s) matching '{resolve_key}'.")
            return 0
        write_inbox_markdown(cfg, store)
        incidents = store.list_incidents(include_resolved=include_resolved)
        print(
            json.dumps(
                {
                    "inbox_path": str(inbox_path_for(cfg)),
                    "incidents": incidents,
                },
                indent=2,
            )
        )
        return 0
    finally:
        store.close()


def cmd_cleanup_threads(cfg) -> int:
    settled = cleanup_failed_orch_threads(cfg)
    print(f"Settled {settled} failed [orch] thread(s).")
    return 0


def cmd_probe_worker(cfg) -> int:
    st = probe_worker(cfg)
    print(json.dumps(st.__dict__, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="t3-orch", description="Quota-aware T3 Code autonomous dev orchestrator")
    parser.add_argument("--config", required=True, help="Path to orchestrator TOML config")
    sub = parser.add_subparsers(dest="command", required=True)

    p_quota = sub.add_parser("quota", help="Show live provider quotas, pacing allowances, tier routing, and next wakeup")
    p_quota.add_argument("--role", default="implementer", help="Task role to evaluate (implementer, architect, reviewer)")
    p_quota.add_argument("--tier", choices=["low", "medium", "high"], default="medium", help="Intelligence tier to evaluate")

    sub.add_parser("status", help="Show roadmap progress, sleep timer, open incidents, and recent runs")
    sub.add_parser("models", help="Audit configured models against live CLI catalogs, auth state, and efficiency")
    sub.add_parser("report", help="Show empirical model pass-rate, latency, and cost efficiency report")

    p_inbox = sub.add_parser("inbox", help="View or resolve human-in-the-loop escalation incidents")
    p_inbox.add_argument("--all", action="store_true", help="Include resolved incidents")
    p_inbox.add_argument("--resolve", default=None, help="Resolve an incident by incident_key")

    sub.add_parser("cleanup-threads", help="Settle unsettled failed [orch] threads in T3 Code")
    sub.add_parser("probe-worker", help="Probe opportunistic offload worker (e.g., water)")

    p_tick = sub.add_parser("tick", help="Run one idempotent flock-guarded orchestration tick")
    p_tick.add_argument("--force", action="store_true", help="Ignore sleep_until pause and re-evaluate quota now")

    p_sched = sub.add_parser("install-schedule", help="Install recurring safety-net timer (systemd or cron)")
    p_sched.add_argument("--backend", choices=["systemd", "cron", "none"], default=None)

    p_reset = sub.add_parser("reset-task", help="Reset a blocked/needs_human/failed task back to pending")
    p_reset.add_argument("task_id", help="Task ID from roadmap.json")

    p_clear = sub.add_parser("clear-cooldowns", help="Clear provider/model cooldowns and sleep_until pause")
    p_clear.add_argument("--provider", default=None, help="Optional single provider name to clear")

    args = parser.parse_args(argv)
    cfg = load_config(args.config)

    if args.command == "quota":
        return cmd_quota(cfg, role=args.role, tier=args.tier)
    if args.command == "status":
        return cmd_status(cfg)
    if args.command == "models":
        return cmd_models(cfg)
    if args.command == "report":
        return cmd_report(cfg)
    if args.command == "inbox":
        return cmd_inbox(cfg, include_resolved=args.all, resolve_key=args.resolve)
    if args.command == "cleanup-threads":
        return cmd_cleanup_threads(cfg)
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
            resolve_incident_and_refresh(cfg, store, f"task_blocked:{args.task_id}")
            resolve_incident_and_refresh(cfg, store, f"task_needs_human:{args.task_id}")
            print(f"Reset task {args.task_id} to pending (attempts=0).")
            return 0
        finally:
            store.close()
    if args.command == "clear-cooldowns":
        store = StateStore(cfg.state_dir)
        try:
            n = store.clear_cooldowns(args.provider)
            store.set_kv("sleep_until", None)
            if args.provider:
                resolve_incident_and_refresh(cfg, store, f"provider_circuit_open:{args.provider}")
            print(f"Cleared {n} cooldown(s) and reset sleep_until.")
            return 0
        finally:
            store.close()
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
