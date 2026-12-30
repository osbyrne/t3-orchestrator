"""Durable SQLite state store for tasks, runs/telemetry, backoff cooldowns, and incidents."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
from dataclasses import dataclass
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


@dataclass(frozen=True)
class CooldownEntry:
    target: str  # provider name or "provider::model"
    until: dt.datetime
    reason: str
    error_kind: str = "rate_limit"
    consecutive_failures: int = 1
    circuit_open: bool = False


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

    def _ensure_columns(self, table: str, columns: dict[str, str]) -> None:
        existing = {
            row["name"]
            for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
        }
        for col, ddl in columns.items():
            if col not in existing:
                self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}")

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

            CREATE TABLE IF NOT EXISTS incidents (
                incident_key TEXT PRIMARY KEY,
                severity TEXT NOT NULL,
                title TEXT NOT NULL,
                summary TEXT NOT NULL,
                notified_at TEXT NOT NULL,
                resolved_at TEXT,
                occurrences INTEGER NOT NULL DEFAULT 1,
                thread_id TEXT,
                issue_url TEXT
            );

            CREATE TABLE IF NOT EXISTS kv (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        # Forward-compatible additive migrations for existing orchestrator.sqlite databases
        self._ensure_columns(
            "runs",
            {
                "effort": "TEXT",
                "tier": "TEXT",
                "duration_seconds": "REAL",
                "thread_id": "TEXT",
                "error_kind": "TEXT",
                "cost_usd": "REAL",
                "tokens_total": "INTEGER",
            },
        )
        self._ensure_columns(
            "provider_cooldowns",
            {
                "consecutive_failures": "INTEGER NOT NULL DEFAULT 1",
                "error_kind": "TEXT NOT NULL DEFAULT 'rate_limit'",
                "circuit_open": "INTEGER NOT NULL DEFAULT 0",
            },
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
        cur = self._conn.execute("SELECT id, task_id FROM runs WHERE status = 'running'")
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
        *,
        effort: str | None = None,
        tier: str | None = None,
    ) -> int:
        now = iso_utc(utcnow())
        self._conn.execute(
            "UPDATE tasks SET status = 'in_progress', last_branch = ?, last_provider = ?, updated_at = ? WHERE id = ?",
            (branch, provider, now, task_id),
        )
        cur = self._conn.execute(
            """
            INSERT INTO runs (task_id, attempt, provider, model, worker_host, branch, status, started_at, effort, tier)
            VALUES (?, ?, ?, ?, ?, ?, 'running', ?, ?, ?)
            """,
            (task_id, attempt, provider, model, worker_host, branch, now, effort, tier),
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
        *,
        duration_seconds: float | None = None,
        thread_id: str | None = None,
        error_kind: str | None = None,
        cost_usd: float | None = None,
        tokens_total: int | None = None,
    ) -> None:
        now = iso_utc(utcnow())
        self._conn.execute(
            """
            UPDATE runs
            SET status = ?,
                summary = ?,
                finished_at = ?,
                duration_seconds = COALESCE(?, duration_seconds),
                thread_id = COALESCE(?, thread_id),
                error_kind = COALESCE(?, error_kind),
                cost_usd = COALESCE(?, cost_usd),
                tokens_total = COALESCE(?, tokens_total)
            WHERE id = ?
            """,
            (
                run_status,
                summary[:4000],
                now,
                duration_seconds,
                thread_id,
                error_kind,
                cost_usd,
                tokens_total,
                run_id,
            ),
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

    # --- Cooldowns & circuit breakers (supports both provider and "provider::model" keys) ---

    def get_failure_streak(self, target: str) -> int:
        cur = self._conn.execute(
            "SELECT consecutive_failures FROM provider_cooldowns WHERE provider = ?",
            (target,),
        )
        row = cur.fetchone()
        return int(row["consecutive_failures"]) if row else 0

    def set_cooldown(
        self,
        provider: str,
        until: dt.datetime,
        reason: str,
        *,
        error_kind: str = "rate_limit",
        consecutive_failures: int | None = None,
        circuit_open: bool = False,
    ) -> CooldownEntry:
        now = iso_utc(utcnow())
        streak = consecutive_failures if consecutive_failures is not None else (self.get_failure_streak(provider) + 1)
        self._conn.execute(
            """
            INSERT INTO provider_cooldowns (
                provider, cooldown_until, reason, updated_at,
                consecutive_failures, error_kind, circuit_open
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(provider) DO UPDATE SET
                cooldown_until = excluded.cooldown_until,
                reason = excluded.reason,
                updated_at = excluded.updated_at,
                consecutive_failures = excluded.consecutive_failures,
                error_kind = excluded.error_kind,
                circuit_open = excluded.circuit_open
            """,
            (provider, iso_utc(until), reason[:500], now, streak, error_kind, 1 if circuit_open else 0),
        )
        self._conn.commit()
        return CooldownEntry(
            target=provider,
            until=until,
            reason=reason[:500],
            error_kind=error_kind,
            consecutive_failures=streak,
            circuit_open=circuit_open,
        )

    def record_provider_success(self, provider: str, model: str | None = None) -> None:
        """Reset failure streak and close any circuit breaker after a healthy turn."""
        self._conn.execute("DELETE FROM provider_cooldowns WHERE provider = ?", (provider,))
        if model:
            self._conn.execute(
                "DELETE FROM provider_cooldowns WHERE provider = ?",
                (f"{provider}::{model}",),
            )
        self._conn.commit()

    def get_active_cooldowns(self, now: dt.datetime | None = None) -> dict[str, CooldownEntry]:
        now = now or utcnow()
        cur = self._conn.execute(
            """
            SELECT provider, cooldown_until, reason, error_kind, consecutive_failures, circuit_open
            FROM provider_cooldowns
            """
        )
        active: dict[str, CooldownEntry] = {}
        for row in cur.fetchall():
            until = parse_iso_utc(row["cooldown_until"])
            if until and until > now:
                active[row["provider"]] = CooldownEntry(
                    target=row["provider"],
                    until=until,
                    reason=row["reason"],
                    error_kind=row["error_kind"] or "rate_limit",
                    consecutive_failures=int(row["consecutive_failures"] or 1),
                    circuit_open=bool(row["circuit_open"]),
                )
        return active

    def clear_cooldowns(self, provider: str | None = None) -> int:
        if provider:
            cur = self._conn.execute(
                "DELETE FROM provider_cooldowns WHERE provider = ? OR provider LIKE ?",
                (provider, f"{provider}::%"),
            )
        else:
            cur = self._conn.execute("DELETE FROM provider_cooldowns")
        self._conn.commit()
        return cur.rowcount

    # --- Deduplicated Human-in-the-Loop Incidents ---

    def should_notify_incident(
        self,
        incident_key: str,
        dedupe_hours: float = 12.0,
        now: dt.datetime | None = None,
    ) -> bool:
        now = now or utcnow()
        cur = self._conn.execute(
            "SELECT notified_at, resolved_at FROM incidents WHERE incident_key = ?",
            (incident_key,),
        )
        row = cur.fetchone()
        if row is None or row["resolved_at"] is not None:
            return True
        last = parse_iso_utc(row["notified_at"])
        if last is None:
            return True
        return (now - last) >= dt.timedelta(hours=dedupe_hours)

    def record_incident(
        self,
        incident_key: str,
        severity: str,
        title: str,
        summary: str,
        *,
        thread_id: str | None = None,
        issue_url: str | None = None,
        now: dt.datetime | None = None,
    ) -> None:
        now_s = iso_utc(now or utcnow())
        self._conn.execute(
            """
            INSERT INTO incidents (
                incident_key, severity, title, summary, notified_at,
                resolved_at, occurrences, thread_id, issue_url
            )
            VALUES (?, ?, ?, ?, ?, NULL, 1, ?, ?)
            ON CONFLICT(incident_key) DO UPDATE SET
                severity = excluded.severity,
                title = excluded.title,
                summary = excluded.summary,
                notified_at = excluded.notified_at,
                resolved_at = NULL,
                occurrences = incidents.occurrences + 1,
                thread_id = COALESCE(excluded.thread_id, incidents.thread_id),
                issue_url = COALESCE(excluded.issue_url, incidents.issue_url)
            """,
            (incident_key, severity, title[:300], summary[:4000], now_s, thread_id, issue_url),
        )
        self._conn.commit()

    def resolve_incident(self, incident_key: str, now: dt.datetime | None = None) -> int:
        now_s = iso_utc(now or utcnow())
        cur = self._conn.execute(
            "UPDATE incidents SET resolved_at = ? WHERE incident_key = ? AND resolved_at IS NULL",
            (now_s, incident_key),
        )
        self._conn.commit()
        return cur.rowcount

    def list_incidents(self, include_resolved: bool = False) -> list[dict[str, Any]]:
        if include_resolved:
            cur = self._conn.execute("SELECT * FROM incidents ORDER BY notified_at DESC")
        else:
            cur = self._conn.execute(
                "SELECT * FROM incidents WHERE resolved_at IS NULL ORDER BY notified_at DESC"
            )
        return [dict(r) for r in cur.fetchall()]

    # --- Efficiency Telemetry ---

    def model_stats(self) -> list[dict[str, Any]]:
        """Aggregate empirical pass rates, latency, and cost by (provider, model, effort, tier)."""
        cur = self._conn.execute(
            """
            SELECT
                provider,
                model,
                COALESCE(effort, 'default') AS effort,
                COALESCE(tier, 'unknown') AS tier,
                COUNT(*) AS total_runs,
                SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed,
                SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed,
                SUM(CASE WHEN status IN ('rate_limited', 'hard_quota', 'provider_unavailable') THEN 1 ELSE 0 END) AS quota_blocked,
                AVG(CASE WHEN duration_seconds IS NOT NULL THEN duration_seconds END) AS avg_duration_s,
                SUM(COALESCE(cost_usd, 0.0)) AS total_cost_usd
            FROM runs
            GROUP BY provider, model, COALESCE(effort, 'default'), COALESCE(tier, 'unknown')
            ORDER BY total_runs DESC
            """
        )
        rows = []
        for r in cur.fetchall():
            d = dict(r)
            graded = int(d["completed"]) + int(d["failed"])
            d["graded_runs"] = graded
            d["pass_rate"] = round(d["completed"] / graded, 3) if graded > 0 else None
            if d["avg_duration_s"] is not None:
                d["avg_duration_s"] = round(float(d["avg_duration_s"]), 1)
            d["total_cost_usd"] = round(float(d["total_cost_usd"] or 0.0), 4)
            rows.append(d)
        return rows

    def model_pass_rates(self) -> dict[tuple[str, str], tuple[int, float]]:
        """Return `(provider, model) -> (graded_runs, pass_rate)` for routing/demotion."""
        cur = self._conn.execute(
            """
            SELECT
                provider,
                model,
                SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed,
                SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed
            FROM runs
            GROUP BY provider, model
            """
        )
        out: dict[tuple[str, str], tuple[int, float]] = {}
        for r in cur.fetchall():
            comp = int(r["completed"] or 0)
            fail = int(r["failed"] or 0)
            graded = comp + fail
            if graded > 0:
                out[(r["provider"], r["model"])] = (graded, comp / graded)
        return out

    # --- KV & Recent Runs ---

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
