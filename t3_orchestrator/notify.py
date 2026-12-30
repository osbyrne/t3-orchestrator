"""Deduplicated human-in-the-loop escalation (INBOX.md, GitHub Issues, optional hook)."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

from .config import OrchestratorConfig
from .state import StateStore, iso_utc, utcnow


def inbox_path_for(cfg: OrchestratorConfig) -> Path:
    return cfg.state_dir / "INBOX.md"


def write_inbox_markdown(cfg: OrchestratorConfig, store: StateStore) -> Path | None:
    if not cfg.notifications.write_inbox_file:
        return None
    open_incidents = store.list_incidents(include_resolved=False)
    inbox = inbox_path_for(cfg)
    lines = [
        f"# Orchestrator Inbox — `{cfg.project_name}`",
        "",
        f"_Last updated: {iso_utc(utcnow())}_",
        "",
    ]
    if not open_incidents:
        lines.append("All clear — no open incidents requiring human attention.")
    else:
        lines.append(f"**{len(open_incidents)} open incident(s):**")
        lines.append("")
        for inc in open_incidents:
            sev = str(inc["severity"]).upper()
            lines.append(f"## [{sev}] {inc['title']}")
            lines.append(f"- **Key:** `{inc['incident_key']}`")
            lines.append(f"- **Last notified:** {inc['notified_at']} (occurrences: {inc['occurrences']})")
            if inc.get("thread_id"):
                lines.append(f"- **T3 Thread ID:** `{inc['thread_id']}`")
            if inc.get("issue_url"):
                lines.append(f"- **GitHub Issue:** {inc['issue_url']}")
            lines.append("")
            lines.append(inc["summary"])
            lines.append("")
    inbox.write_text("\n".join(lines).strip() + "\n", encoding="utf-8")
    return inbox


def _create_github_issue(cfg: OrchestratorConfig, title: str, body: str) -> str | None:
    if not cfg.notifications.create_github_issues or not shutil.which("gh"):
        return None
    proc = subprocess.run(
        ["gh", "issue", "create", "--title", title, "--body", body],
        cwd=str(cfg.repo_path),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )
    return proc.stdout.strip() if proc.returncode == 0 else None


def _run_notify_hook(
    cfg: OrchestratorConfig,
    incident_key: str,
    severity: str,
    title: str,
    body: str,
) -> bool:
    cmd = cfg.notifications.notify_command
    if not cmd:
        return False
    env = dict(os.environ)
    env.update(
        {
            "ORCH_PROJECT": cfg.project_name,
            "ORCH_KEY": incident_key,
            "ORCH_SEVERITY": severity,
            "ORCH_TITLE": title,
            "ORCH_BODY": body[:4000],
        }
    )
    try:
        proc = subprocess.run(
            ["bash", "-c", cmd],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
        return proc.returncode == 0
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return False


def escalate_incident(
    cfg: OrchestratorConfig,
    store: StateStore,
    *,
    incident_key: str,
    severity: str,
    title: str,
    body: str,
    thread_id: str | None = None,
    create_issue: bool = False,
    suggested_actions: list[str] | None = None,
) -> tuple[bool, str | None]:
    """Record and deliver a deduplicated human escalation without burning LLM tokens.

    Returns `(notified_externally, issue_url)`.
    """
    full_body = body.strip()
    if suggested_actions:
        actions_md = "\n".join(f"- {a}" for a in suggested_actions)
        full_body = f"{full_body}\n\n### Suggested Actions\n{actions_md}"

    if not cfg.notifications.enabled:
        store.record_incident(incident_key, severity, title, full_body, thread_id=thread_id)
        write_inbox_markdown(cfg, store)
        return False, None

    should_notify = store.should_notify_incident(
        incident_key,
        dedupe_hours=cfg.notifications.dedupe_hours,
    )
    issue_url: str | None = None
    if should_notify:
        if create_issue:
            issue_url = _create_github_issue(cfg, f"[orchestrator] {title}", full_body)
        _run_notify_hook(cfg, incident_key, severity, title, full_body)

    store.record_incident(
        incident_key,
        severity,
        title,
        full_body,
        thread_id=thread_id,
        issue_url=issue_url,
    )
    write_inbox_markdown(cfg, store)
    return should_notify, issue_url


def resolve_incident_and_refresh(
    cfg: OrchestratorConfig,
    store: StateStore,
    incident_key: str,
) -> int:
    changed = store.resolve_incident(incident_key)
    if changed:
        write_inbox_markdown(cfg, store)
    return changed
