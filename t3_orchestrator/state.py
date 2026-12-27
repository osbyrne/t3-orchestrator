"""Durable SQLite state store for tasks, attempts, provider cooldowns, and sleep timers."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
from pathlib import Path
from typing import Any


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso_utc(ts: dt.datetime) -> str:
    return ts.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_utc(raw: str | None) -> dt.datetime | None:
    if not raw:
        return None
    s = raw.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(s)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


class StateStore:
    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.state_dir / "orchestrator.sqlite"
        self._conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA busy_timeout=15000;")
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS tasks (
                id TEXT PRIMARY KEY,
                status TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                last_branch TEXT,
                last_provider TEXT,
                completed_sha TEXT,
                issue_url TEXT,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_id TEXT NOT NULL,
                attempt INTEGER NOT NULL,
                provider TEXT NOT NULL,
                model TEXT NOT NULL,
                worker_host TEXT NOT NULL,
                branch TEXT NOT NULL,
                status TEXT NOT NULL,
                summary TEXT,
                started_at TEXT NOT NULL,
                finished_at TEXT
            );

            CREATE TABLE IF NOT EXISTS provider_cooldowns (
                provider TEXT PRIMARY KEY,
                cooldown_until TEXT NOT NULL,
                reason TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS kv (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def sync_roadmap_tasks(self, roadmap_tasks: list[dict[str, Any]]) -> None:
        now = iso_utc(utcnow())
        for task in roadmap_tasks:
            tid = task["id"]
            default_status = task.get("status", "pending")
            self._conn.execute(
                """
                INSERT OR IGNORE INTO tasks (id, status, attempts, updated_at)
                VALUES (?, ?, 0, ?)
                """,
                (tid, default_status, now),
            )
        self._conn.commit()

    def reconcile_stale_runs(self) -> int:
        """Mark interrupted in-progress runs from prior crashes without burning code retries."""
        now = iso_utc(utcnow())
        cur = self._conn.execute(
            "SELECT id, task_id FROM runs WHERE status = 'running'"
        )
        stale = cur.fetchall()
        for row in stale:
            self._conn.execute(
                "UPDATE runs SET status = 'infra_interrupted', finished_at = ?, summary = 'Interrupted by process/host restart' WHERE id = ?",
                (now, row["id"]),
            )
            self._conn.execute(
                "UPDATE tasks SET status = 'pending', updated_at = ? WHERE id = ? AND status = 'in_progress'",
                (now, row["task_id"]),
            )
        self._conn.commit()
        return len(stale)

    def get_task_states(self) -> dict[str, dict[str, Any]]:
        cur = self._conn.execute("SELECT * FROM tasks")
        return {row["id"]: dict(row) for row in cur.fetchall()}

    def start_run(
        self,
        task_id: str,
        attempt: int,
        provider: str,
        model: str,
        worker_host: str,
        branch: str,
    ) -> int:
        now = iso_utc(utcnow())
        self._conn.execute(
            "UPDATE tasks SET status = 'in_progress', last_branch = ?, last_provider = ?, updated_at = ? WHERE id = ?",
            (branch, provider, now, task_id),
        )
        cur = self._conn.execute(
            """
            INSERT INTO runs (task_id, attempt, provider, model, worker_host, branch, status, started_at)
            VALUES (?, ?, ?, ?, ?, ?, 'running', ?)
            """,
            (task_id, attempt, provider, model, worker_host, branch, now),
        )
        self._conn.commit()
        return int(cur.lastrowid)

    def finish_run(
        self,
        run_id: int,
        task_id: str,
        run_status: str,
        task_status: str,
        summary: str,
        increment_attempt: bool = False,
        last_error: str | None = None,
        completed_sha: str | None = None,
        issue_url: str | None = None,
    ) -> None:
        now = iso_utc(utcnow())
        self._conn.execute(
            "UPDATE runs SET status = ?, summary = ?, finished_at = ? WHERE id = ?",
            (run_status, summary[:4000], now, run_id),
        )
        inc_sql = "attempts = attempts + 1," if increment_attempt else ""
        self._conn.execute(
            f"""
            UPDATE tasks
            SET status = ?,
                {inc_sql}
                last_error = ?,
                completed_sha = COALESCE(?, completed_sha),
                issue_url = COALESCE(?, issue_url),
                updated_at = ?
            WHERE id = ?
            """,
            (task_status, last_error, completed_sha, issue_url, now, task_id),
        )
        self._conn.commit()

    def reset_task(self, task_id: str) -> None:
        now = iso_utc(utcnow())
        self._conn.execute(
            "UPDATE tasks SET status = 'pending', attempts = 0, last_error = NULL, updated_at = ? WHERE id = ?",
            (now, task_id),
        )
        self._conn.commit()

    def set_cooldown(self, provider: str, until: dt.datetime, reason: str) -> None:
        now = iso_utc(utcnow())
        self._conn.execute(
            """
            INSERT INTO provider_cooldowns (provider, cooldown_until, reason, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(provider) DO UPDATE SET
                cooldown_until = excluded.cooldown_until,
                reason = excluded.reason,
                updated_at = excluded.updated_at
            """,
            (provider, iso_utc(until), reason[:500], now),
        )
        self._conn.commit()

    def get_active_cooldowns(self, now: dt.datetime | None = None) -> dict[str, tuple[dt.datetime, str]]:
        now = now or utcnow()
        cur = self._conn.execute("SELECT provider, cooldown_until, reason FROM provider_cooldowns")
        active: dict[str, tuple[dt.datetime, str]] = {}
        for row in cur.fetchall():
            until = parse_iso_utc(row["cooldown_until"])
            if until and until > now:
                active[row["provider"]] = (until, row["reason"])
        return active

    def clear_cooldowns(self, provider: str | None = None) -> int:
        if provider:
            cur = self._conn.execute("DELETE FROM provider_cooldowns WHERE provider = ?", (provider,))
        else:
            cur = self._conn.execute("DELETE FROM provider_cooldowns")
        self._conn.commit()
        return cur.rowcount

    def set_kv(self, key: str, value: Any) -> None:
        now = iso_utc(utcnow())
        self._conn.execute(
            """
            INSERT INTO kv (key, value, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
            """,
            (key, json.dumps(value), now),
        )
        self._conn.commit()

    def get_kv(self, key: str, default: Any = None) -> Any:
        cur = self._conn.execute("SELECT value FROM kv WHERE key = ?", (key,))
        row = cur.fetchone()
        return json.loads(row["value"]) if row else default

    def recent_runs(self, limit: int = 10) -> list[dict[str, Any]]:
        cur = self._conn.execute(
            "SELECT * FROM runs ORDER BY id DESC LIMIT ?",
            (limit,),
        )
        return [dict(r) for r in cur.fetchall()]
