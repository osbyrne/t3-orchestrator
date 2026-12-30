# t3-orchestrator

A zero-dependency Python 3.11+ autonomous engineering orchestrator built natively around **T3 Code** (`t3 usage limits`, `t3 usage tokens`, `t3 thread start/settle/list`, `t3 environment list`).

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/architecture-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="docs/architecture-light.svg" />
  <img src="docs/architecture-light.svg" alt="t3-orchestrator architecture diagram" />
</picture>

*Source: [docs/architecture.mmd](docs/architecture.mmd) — rendered with [Pele](https://pele.run).*

## Key Capabilities

- **Multi-subscription, intelligence-tiered routing & failover:** Routes across Codex, Antigravity, and OpenCode with per-tier model & effort profiles (`low` / `medium` / `high`), automatic task complexity classification, attempt-based effort escalation (`low -> medium -> high`), and strict role/tier gating so `architect` / `high`-tier tasks never silently degrade to underpowered overflow models.
- **Anti-spam quota pacing, exponential backoff & circuit breakers:** Reads live `usedPercent` and `resetsAt` from `t3 usage limits` (treating expired cached `resetsAt` timestamps as reset instead of locking out healthy providers), distinguishes transient 429s (capped exponential backoff) from hard/free-tier exhaustion (12h circuit breaker) and auth errors (6h circuit breaker), prevents circuit-broken overflow providers from hijacking wakeup timers, and auto-settles aborted rate-limit threads so the T3 sidebar stays clean.
- **Live model catalog discovery & efficiency telemetry:** Audits configured providers against live CLI catalogs (e.g. `opencode models`) and `t3 usage limits`/`tokens`, rotates around cooled-down or empirically failing models, and records per-run duration, tier, effort, cost, and pass rate in SQLite.
- **Zero-token human-in-the-loop escalation:** Honors `worker_result.json` `status: "blocked"` and `blockers` immediately without burning retries, handles T3 `waiting_for_input` (exit code 2) pauses cleanly, deduplicates incidents in SQLite, maintains `INBOX.md`, opens GitHub issues on actionable blocks, and supports optional `notify_command` shell hooks.
- **Self-pause & automatic wakeup:** Computes the exact earliest capable-provider reset/pacing unlock time, persists `sleep_until` in SQLite, and schedules exact wakeup via systemd user one-shot timers (or crontab fallback) backed by an `flock`-guarded safety-net timer.
- **Anti-drift verification gates & crash-proof worker offload (`water`):** Verifies builds, tests, protected paths, and differential oracles in isolated worktrees before merging, benchmarking on `air`, and releasing.

## Quick Start

```bash
# Inspect live quota, tier routing, and next wakeup
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml quota --role architect --tier high

# Audit configured models against live catalogs, auth state, and efficiency
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml models

# View empirical model pass-rate, latency, and cost efficiency report
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml report

# View or resolve open human-in-the-loop incidents
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml inbox

# Settle any unsettled failed [orch] threads in T3 Code
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml cleanup-threads

# Inspect orchestrator state and next ready task
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml status

# Execute one idempotent orchestration tick (safe under cron / systemd timer)
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml tick

# Install systemd user timers (or --backend cron) on air
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml install-schedule
```
