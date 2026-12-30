import datetime as dt
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from t3_orchestrator.catalog import resolve_model_for_provider
from t3_orchestrator.config import (
    GateConfig,
    NotificationConfig,
    OrchestratorConfig,
    ProviderConfig,
    QuotaConfig,
    RoutingConfig,
    TierProfile,
    WorkerOffloadConfig,
    load_config,
)
from t3_orchestrator.engine import _run_locked_tick
from t3_orchestrator.notify import escalate_incident, inbox_path_for
from t3_orchestrator.quota import (
    compute_backoff_seconds,
    evaluate_provider,
    select_provider_for_role,
)
from t3_orchestrator.routing import (
    classify_task_tier,
    effective_tier_for_attempt,
    extract_effort_label,
)
from t3_orchestrator.runner import RunnerOutcome, classify_error
from t3_orchestrator.state import CooldownEntry, StateStore, iso_utc


def _make_test_cfg(tmp: Path) -> OrchestratorConfig:
    repo = tmp / "repo"
    repo.mkdir(exist_ok=True)
    roadmap = repo / "roadmap.json"
    roadmap.write_text(
        json.dumps(
            {
                "tasks": [
                    {
                        "id": "T-01",
                        "phase": 1,
                        "title": "Fix docs typo in README",
                        "role": "implementer",
                        "depends_on": [],
                        "target_crates": ["nix-rs-cli"],
                        "description": "Fix a minor typo in README.",
                        "acceptance_criteria": ["README updated"],
                        "verification_commands": ["true"],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    codex = ProviderConfig(
        name="codex-gpt",
        driver="codex",
        model="gpt-6.3-astra",
        priority=10,
        roles=("implementer", "reviewer", "architect"),
        min_tier="low",
        max_tier="high",
        session_window_id="primary",
        weekly_window_id="secondary",
        options={"reasoningEffort": "medium"},
        tier_profiles={
            "low": TierProfile(model="gpt-6.3-astra", options={"reasoningEffort": "low"}),
            "medium": TierProfile(model="gpt-6.3-astra", options={"reasoningEffort": "medium"}),
            "high": TierProfile(model="gpt-6.3-astra", options={"reasoningEffort": "high"}),
        },
    )
    ag = ProviderConfig(
        name="antigravity-gemini",
        driver="antigravity",
        model="gemini-4-neon",
        priority=20,
        roles=("architect", "reviewer", "implementer"),
        min_tier="low",
        max_tier="high",
        session_window_id="gemini-5h",
        weekly_window_id="gemini-weekly",
        options={"thought_level": "medium"},
        tier_profiles={
            "low": TierProfile(model="gemini-4-carbon", options={"thought_level": "low"}),
            "medium": TierProfile(model="gemini-4-neon", options={"thought_level": "medium"}),
            "high": TierProfile(model="gemini-4-neon", options={"thought_level": "high"}),
        },
    )
    opencode = ProviderConfig(
        name="opencode-free",
        driver="opencode",
        model="opencode/deepseek-v4.1-flash-free",
        fallback_models=("opencode/muse-ember-1.1-free", "opencode/mimo-v2.6-flash-free"),
        auto_discover_models=True,
        priority=30,
        roles=("implementer", "reviewer"),
        min_tier="low",
        max_tier="medium",
        options={"variant": "t3:default"},
        tier_profiles={
            "low": TierProfile(options={"variant": "low"}),
            "medium": TierProfile(options={"variant": "high"}),
        },
    )
    return OrchestratorConfig(
        project_name="test-proj",
        repo_path=repo,
        roadmap_path=roadmap,
        state_dir=tmp / "state",
        default_branch="main",
        runner_mode="t3",
        t3_bin="t3",
        schedule_backend="none",
        safety_interval_minutes=15,
        max_tasks_per_tick=1,
        providers=(codex, ag, opencode),
        quota=QuotaConfig(),
        offload=WorkerOffloadConfig(enabled=False),
        gate=GateConfig(auto_merge=False, auto_push=False, auto_release=False, create_issue_on_block=False),
        config_path=tmp / "config.toml",
        routing=RoutingConfig(strict_role_matching=True, escalate_on_retry=True, auto_settle_failed_threads=True),
        notifications=NotificationConfig(enabled=True, create_github_issues=False, write_inbox_file=True),
    )


class TestErrorClassificationAndBackoff(unittest.TestCase):
    def test_classify_opencode_hard_quota(self) -> None:
        text = "Free usage limit reached. Connect a provider or subscribe to OpenCode Go to keep going, or switch models."
        kind, _ = classify_error(text, 1)
        self.assertEqual(kind, "hard_quota")

    def test_classify_waiting_for_input_exit_2(self) -> None:
        kind, _ = classify_error("Waiting for user confirmation", 2)
        self.assertEqual(kind, "waiting_for_input")

    def test_classify_model_and_auth_errors(self) -> None:
        self.assertEqual(classify_error("Model 'opencode/foo' not found", 1)[0], "model_error")
        self.assertEqual(classify_error("Claude Code is not signed in", 1)[0], "auth_error")
        self.assertEqual(classify_error("HTTP 429 Too Many Requests", 1)[0], "rate_limit")

    def test_exponential_backoff_and_caps(self) -> None:
        qcfg = QuotaConfig(
            default_429_cooldown_seconds=900,
            max_429_cooldown_seconds=21600,
            hard_quota_cooldown_seconds=43200,
            auth_error_cooldown_seconds=21600,
        )
        self.assertEqual(compute_backoff_seconds("rate_limit", 1, qcfg), 900)
        self.assertEqual(compute_backoff_seconds("rate_limit", 2, qcfg), 1800)
        self.assertEqual(compute_backoff_seconds("rate_limit", 3, qcfg), 3600)
        self.assertEqual(compute_backoff_seconds("rate_limit", 6, qcfg), 21600)
        self.assertEqual(compute_backoff_seconds("hard_quota", 1, qcfg), 43200)
        self.assertEqual(compute_backoff_seconds("auth_error", 1, qcfg), 21600)


class TestStaleResetAndSmartWakeup(unittest.TestCase):
    def setUp(self) -> None:
        self.now = dt.datetime(2026, 12, 30, 12, 0, 0, tzinfo=dt.timezone.utc)

    def test_expired_cached_session_window_is_treated_as_reset(self) -> None:
        provider = ProviderConfig(
            name="codex-gpt",
            driver="codex",
            model="gpt-6.3-astra",
            session_window_id="primary",
            weekly_window_id="secondary",
        )
        # Cached 3 hours ago at 100%, but resetsAt was 1 hour ago!
        limits = {
            "accounts": [
                {
                    "driver": "codex",
                    "limits": {
                        "checkedAt": iso_utc(self.now - dt.timedelta(hours=3)),
                        "windows": [
                            {
                                "id": "primary",
                                "usedPercent": 100.0,
                                "resetsAt": iso_utc(self.now - dt.timedelta(hours=1)),
                                "windowDurationMins": 300,
                            },
                            {
                                "id": "secondary",
                                "usedPercent": 20.0,
                                "resetsAt": iso_utc(self.now + dt.timedelta(days=5)),
                                "windowDurationMins": 10080,
                            },
                        ],
                    },
                }
            ]
        }
        decision = evaluate_provider(provider, QuotaConfig(), limits, None, {}, now=self.now)
        self.assertTrue(decision.eligible)
        self.assertEqual(decision.effective_session_pct, 0.0)

    def test_architect_high_tier_never_degrades_to_opencode_and_ignores_its_wakeup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = _make_test_cfg(Path(td))
            codex_reset = self.now + dt.timedelta(hours=3)
            ag_reset = self.now + dt.timedelta(hours=4)
            limits = {
                "accounts": [
                    {
                        "driver": "codex",
                        "limits": {
                            "checkedAt": iso_utc(self.now - dt.timedelta(minutes=5)),
                            "windows": [
                                {"id": "primary", "usedPercent": 96.0, "resetsAt": iso_utc(codex_reset), "windowDurationMins": 300},
                            ],
                        },
                    },
                    {
                        "driver": "antigravity",
                        "limits": {
                            "checkedAt": iso_utc(self.now - dt.timedelta(minutes=5)),
                            "windows": [
                                {"id": "gemini-5h", "usedPercent": 95.0, "resetsAt": iso_utc(ag_reset), "windowDurationMins": 300},
                            ],
                        },
                    },
                ]
            }
            # Even with OpenCode completely healthy (no cooldown), an architect high-tier task must NOT pick it!
            selected, _, wake_at = select_provider_for_role(
                cfg, "architect", limits, None, {}, now=self.now, tier="high"
            )
            self.assertIsNone(selected)
            self.assertEqual(wake_at, codex_reset + dt.timedelta(seconds=120))

    def test_circuit_broken_provider_does_not_hijack_wakeup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = _make_test_cfg(Path(td))
            codex_reset = self.now + dt.timedelta(hours=2)
            ag_reset = self.now + dt.timedelta(hours=3)
            limits = {
                "accounts": [
                    {
                        "driver": "codex",
                        "limits": {
                            "checkedAt": iso_utc(self.now - dt.timedelta(minutes=2)),
                            "windows": [
                                {"id": "primary", "usedPercent": 99.0, "resetsAt": iso_utc(codex_reset), "windowDurationMins": 300},
                            ],
                        },
                    },
                    {
                        "driver": "antigravity",
                        "limits": {
                            "checkedAt": iso_utc(self.now - dt.timedelta(minutes=2)),
                            "windows": [
                                {"id": "gemini-5h", "usedPercent": 99.0, "resetsAt": iso_utc(ag_reset), "windowDurationMins": 300},
                            ],
                        },
                    },
                ]
            }
            # OpenCode circuit is open for 30m (sooner than Codex 2h reset), but should NOT hijack wakeup!
            cooldowns = {
                "opencode-free": CooldownEntry(
                    target="opencode-free",
                    until=self.now + dt.timedelta(minutes=30),
                    reason="hard quota",
                    error_kind="hard_quota",
                    consecutive_failures=1,
                    circuit_open=True,
                )
            }
            selected, _, wake_at = select_provider_for_role(
                cfg, "implementer", limits, None, cooldowns, now=self.now, tier="medium"
            )
            self.assertIsNone(selected)
            self.assertEqual(wake_at, codex_reset + dt.timedelta(seconds=120))


class TestTieringAndModelRotation(unittest.TestCase):
    def test_task_classification_and_attempt_escalation(self) -> None:
        doc_task = {"title": "Update README badges", "role": "implementer", "target_crates": ["nix-rs-cli"], "description": "Docs"}
        med_task = {"title": "Add json output flag", "role": "implementer", "target_crates": ["nix-rs-cli"], "description": "Implement --json"}
        arch_task = {"title": "Verify concurrency with Miri and Loom", "role": "architect", "target_crates": ["nix-rs-eval"], "description": "Lock-free arena"}
        explicit = {"title": "Anything", "role": "architect", "tier": "low", "description": ""}

        self.assertEqual(classify_task_tier(doc_task), "low")
        self.assertEqual(classify_task_tier(med_task), "medium")
        self.assertEqual(classify_task_tier(arch_task), "high")
        self.assertEqual(classify_task_tier(explicit), "low")

        self.assertEqual(effective_tier_for_attempt("low", 1, True), "low")
        self.assertEqual(effective_tier_for_attempt("low", 2, True), "medium")
        self.assertEqual(effective_tier_for_attempt("low", 3, True), "high")
        self.assertEqual(effective_tier_for_attempt("medium", 1, True), "medium")
        self.assertEqual(effective_tier_for_attempt("medium", 2, True), "high")

    def test_tier_profiles_and_model_rotation_and_demotion(self) -> None:
        now = dt.datetime(2026, 12, 30, 12, 0, 0, tzinfo=dt.timezone.utc)
        p = ProviderConfig(
            name="opencode-free",
            driver="opencode",
            model="opencode/deepseek-v4.1-flash-free",
            fallback_models=("opencode/muse-ember-1.1-free",),
            auto_discover_models=True,
        )
        # 1. Primary cooled down -> rotates to fallback
        cds = {
            "opencode-free::opencode/deepseek-v4.1-flash-free": CooldownEntry(
                target="opencode-free::opencode/deepseek-v4.1-flash-free",
                until=now + dt.timedelta(hours=1),
                reason="model not found",
                error_kind="model_error",
            )
        }
        mdl, opts, note = resolve_model_for_provider(p, "low", cds, discovered_models=["opencode/mimo-v2.6-flash-free"])
        self.assertEqual(mdl, "opencode/muse-ember-1.1-free")
        self.assertIn("rotated", note or "")

        # 2. Both configured models cooled down -> rotates to live-discovered free model
        cds["opencode-free::opencode/muse-ember-1.1-free"] = CooldownEntry(
            target="opencode-free::opencode/muse-ember-1.1-free",
            until=now + dt.timedelta(hours=1),
            reason="model error",
            error_kind="model_error",
        )
        mdl2, _, _ = resolve_model_for_provider(
            p,
            "low",
            cds,
            discovered_models=["opencode/big-pickle", "opencode/mimo-v2.6-flash-free"],
        )
        self.assertEqual(mdl2, "opencode/mimo-v2.6-flash-free")

        # 3. Empirical demotion moves low-pass-rate primary behind healthy fallback
        pass_rates = {("opencode-free", "opencode/deepseek-v4.1-flash-free"): (5, 0.2)}
        mdl3, _, note3 = resolve_model_for_provider(p, "low", {}, model_pass_rates=pass_rates, routing_cfg=RoutingConfig())
        self.assertEqual(mdl3, "opencode/muse-ember-1.1-free")
        self.assertIn("demoted", note3 or "")

    def test_real_nix_rs_config_loads_tier_profiles(self) -> None:
        cfg_path = Path(__file__).resolve().parent.parent / "configs" / "nix-rs.toml"
        cfg = load_config(cfg_path)
        by_name = {p.name: p for p in cfg.providers}
        m_low, o_low = by_name["codex-gpt"].resolve_profile("low")
        m_high, o_high = by_name["codex-gpt"].resolve_profile("high")
        self.assertEqual(m_low, "gpt-6.3-astra")
        self.assertEqual(extract_effort_label(o_low), "low")
        self.assertEqual(extract_effort_label(o_high), "high")
        ag_low, ag_o_low = by_name["antigravity-gemini"].resolve_profile("low")
        self.assertEqual(ag_low, "gemini-4-carbon")
        self.assertEqual(extract_effort_label(ag_o_low), "low")
        self.assertEqual(by_name["opencode-free"].max_tier, "medium")


class TestStateMigrationAndEngineEscalation(unittest.TestCase):
    def test_additive_sqlite_migration_on_legacy_db(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            db_path = state_dir / "orchestrator.sqlite"
            conn = sqlite3.connect(str(db_path))
            conn.executescript(
                """
                CREATE TABLE tasks (id TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT, last_branch TEXT, last_provider TEXT, completed_sha TEXT, issue_url TEXT, updated_at TEXT NOT NULL);
                CREATE TABLE runs (id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL, attempt INTEGER NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL, worker_host TEXT NOT NULL, branch TEXT NOT NULL, status TEXT NOT NULL, summary TEXT, started_at TEXT NOT NULL, finished_at TEXT);
                CREATE TABLE provider_cooldowns (provider TEXT PRIMARY KEY, cooldown_until TEXT NOT NULL, reason TEXT NOT NULL, updated_at TEXT NOT NULL);
                CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
                """
            )
            conn.commit()
            conn.close()

            store = StateStore(state_dir)
            try:
                store.set_cooldown("opencode-free", dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=1), "test", error_kind="hard_quota", circuit_open=True)
                cds = store.get_active_cooldowns()
                self.assertTrue(cds["opencode-free"].circuit_open)
                self.assertEqual(cds["opencode-free"].error_kind, "hard_quota")
                self.assertEqual(store.list_incidents(), [])
            finally:
                store.close()

    def test_worker_blockers_immediately_block_and_notify_inbox(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = _make_test_cfg(Path(td))
            store = StateStore(cfg.state_dir)
            try:
                blocked_outcome = RunnerOutcome(
                    ok=True,
                    rate_limited=False,
                    provider_unavailable=False,
                    infra_error=False,
                    retry_after=None,
                    structured_output={
                        "status": "blocked",
                        "summary": "Oracle test vector disagrees with upstream nix 2.24",
                        "commits": [],
                        "tests_ran": [],
                        "breaking_changes": [],
                        "blockers": ["oracle/differential.py expects old JSON schema for path-info"],
                    },
                    raw_output="{}",
                    thread_id="mcp:test-thread-1",
                    duration_seconds=12.5,
                )
                with (
                    mock.patch("t3_orchestrator.engine.fetch_t3_limits", return_value=None),
                    mock.patch("t3_orchestrator.engine.fetch_t3_tokens", return_value=None),
                    mock.patch("t3_orchestrator.engine.discover_models_by_driver", return_value={}),
                    mock.patch("t3_orchestrator.engine.prepare_branch_slot"),
                    mock.patch("t3_orchestrator.engine.find_worktree_for_branch", return_value=None),
                    mock.patch("t3_orchestrator.engine.run_worker_turn", return_value=blocked_outcome),
                ):
                    rc = _run_locked_tick(cfg, store, force=True)
                self.assertEqual(rc, 0)
                st = store.get_task_states()["T-01"]
                self.assertEqual(st["status"], "blocked")
                self.assertEqual(st["attempts"], 1)  # did NOT burn all 3 attempts!
                incidents = store.list_incidents()
                self.assertEqual(len(incidents), 1)
                self.assertEqual(incidents[0]["incident_key"], "task_blocked:T-01")
                inbox_text = inbox_path_for(cfg).read_text(encoding="utf-8")
                self.assertIn("oracle/differential.py expects old JSON schema", inbox_text)
            finally:
                store.close()

    def test_hard_quota_opens_circuit_settles_thread_and_dedupes_incident(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = _make_test_cfg(Path(td))
            # Keep only opencode-free enabled so hard_quota opens circuit and sleeps cleanly
            cfg = OrchestratorConfig(
                **{**cfg.__dict__, "providers": (cfg.providers[2],)}
            )
            store = StateStore(cfg.state_dir)
            try:
                hq_outcome = RunnerOutcome(
                    ok=False,
                    rate_limited=True,
                    provider_unavailable=False,
                    infra_error=False,
                    retry_after=None,
                    structured_output=None,
                    raw_output="Free usage limit reached. Subscribe to OpenCode Go.",
                    error="hard quota / free usage limit exhausted",
                    error_kind="hard_quota",
                    hard_quota=True,
                    thread_id="mcp:spam-thread-99",
                    duration_seconds=3.8,
                )
                with (
                    mock.patch("t3_orchestrator.engine.fetch_t3_limits", return_value=None),
                    mock.patch("t3_orchestrator.engine.fetch_t3_tokens", return_value=None),
                    mock.patch("t3_orchestrator.engine.discover_models_by_driver", return_value={}),
                    mock.patch("t3_orchestrator.engine.prepare_branch_slot"),
                    mock.patch("t3_orchestrator.engine.find_worktree_for_branch", return_value=None),
                    mock.patch("t3_orchestrator.engine.run_worker_turn", return_value=hq_outcome),
                    mock.patch("t3_orchestrator.engine.settle_t3_thread", return_value=True) as mock_settle,
                ):
                    rc = _run_locked_tick(cfg, store, force=True)
                self.assertEqual(rc, 0)
                mock_settle.assert_called_once_with(cfg, "mcp:spam-thread-99")
                cds = store.get_active_cooldowns()
                self.assertTrue(cds["opencode-free"].circuit_open)
                self.assertEqual(cds["opencode-free"].error_kind, "hard_quota")
                # Must NOT have burned an attempt
                self.assertEqual(store.get_task_states()["T-01"]["attempts"], 0)
                # Incident deduplication check
                notified_again, _ = escalate_incident(
                    cfg, store, incident_key="provider_circuit_open:opencode-free", severity="warn", title="dup", body="dup"
                )
                self.assertFalse(notified_again)
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
