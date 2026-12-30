"""Prompt generator for self-contained autonomous worker turns."""

from __future__ import annotations

from typing import Any

from .config import OrchestratorConfig


def build_worker_prompt(
    cfg: OrchestratorConfig,
    task: dict[str, Any],
    attempt: int,
    last_error: str | None,
    *,
    tier: str = "medium",
) -> str:
    criteria = "\n".join(f"- {c}" for c in task.get("acceptance_criteria", []))
    verify = "\n".join(f"- `{c}`" for c in task.get("verification_commands", []))
    crates = ", ".join(task.get("target_crates", [])) or "any"
    protected = ", ".join(f"`{p}`" for p in cfg.gate.protected_paths)

    retry_block = ""
    if last_error:
        retry_block = f"""
## Previous Attempt Failure (Attempt #{attempt - 1})
Fix the exact issue below instead of repeating the same approach:
```
{last_error[:2000]}
```
"""

    return f"""You are an autonomous systems engineer working on **{cfg.project_name}**.
You are running in an isolated git worktree branch for task **{task['id']}** (attempt {attempt}/{cfg.gate.max_attempts_per_task}, intelligence tier `{tier}`).

First, read `PLAN.md` and `AGENTS.md` in this repository. Follow every rule in `AGENTS.md`.

## Task Specification
- **ID:** `{task['id']}` (Phase {task.get('phase', '?')})
- **Title:** {task['title']}
- **Role:** `{task.get('role', 'implementer')}`
- **Target Crates:** {crates}

### Description
{task['description']}

### Acceptance Criteria
{criteria}

### Required Verification Commands
Run all of these before finishing:
{verify}
{retry_block}
## Hard Guardrails
1. **Use Forge (`forge build`, `forge test`)** whenever `forge` is installed (ensure `export PATH="$HOME/.forge/bin:$HOME/.cargo/bin:$HOME/.local/bin:$PATH"` if your shell profile resets `PATH`); only fall back to `cargo` if `forge` is missing.
2. **NEVER edit protected paths:** {protected}. Any edit to protected paths will cause the automated merge gate to reject your branch.
3. **Never fake a native implementation** by shelling out to upstream `nix` when the task asks for native Rust code.
4. **Document every breaking CLI/API change** in `docs/BREAKING_CHANGES.md` and `CHANGELOG.md`.
5. **Commit all your changes cleanly** on this worktree branch before finishing (no untracked temporary files).
6. **Ask for human help when genuinely blocked:** If you hit an unresolvable blocker (e.g., a bug in a protected path like `oracle/`, missing credentials/system toolchain, or an ambiguous architectural requirement), do NOT hack around it or leave broken code — set `"status": "blocked"` and put clear, actionable items in `"blockers"` so the orchestrator immediately notifies the user.
7. Submit your final structured JSON output matching the required schema.
"""
