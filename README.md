# t3-orchestrator

A zero-dependency Python 3.11+ autonomous engineering orchestrator built natively around **T3 Code** (`t3 usage limits`, `t3 usage tokens`, `t3 thread start`, `t3 environment list`).

## Key Capabilities

- **Multi-subscription routing & failover:** Uses Gemini (Antigravity), GPT (Codex), and OpenCode subscriptions via T3 Code (with direct CLI fallback).
- **Exact quota awareness + aggressive pacing curve:** Reads live `usedPercent` and `resetsAt` from `t3 usage limits` (both 5-hour session and 7-day weekly windows) plus `t3 usage tokens`. Never burns more than 95% of weekly quota, paces assertively across the week, and detects reactive 429 rate limits.
- **Self-pause & automatic wakeup:** When all providers are at their cap or in cooldown, computes the exact earliest `resetsAt` / pacing unlock time, persists `sleep_until` in SQLite, and schedules its own wakeup via a systemd user one-shot timer (or crontab fallback) backed by a 15-minute `flock`-guarded safety-net timer.
- **Anti-drift verification gates:** Runs every task in an isolated git worktree, blocks unauthorized edits to protected paths (e.g., `oracle/**`, `bench/run_bench.py`), verifies build + tests + differential oracle before merging to `main`, runs reproducible benchmarks on the control host (`air`), bumps versions, and pushes releases to GitHub.
- **Crash-proof opportunistic worker offload (`water`):** Probes `water` with short timeouts (via T3 linked environments or SSH) to run parallel checks or offload load when awake, and transparently falls back to `air` if `water` goes to sleep mid-task.

## Quick Start

```bash
# Inspect live quota and pacing decisions
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml quota

# Inspect orchestrator state and next ready task
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml status

# Execute one idempotent orchestration tick (safe under cron / systemd timer)
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml tick

# Install systemd user timers (or --cron for crontab) on air
python3 -m t3_orchestrator.cli --config configs/nix-rs.toml install-schedule
```
