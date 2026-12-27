import datetime as dt
import unittest

from t3_orchestrator.config import ProviderConfig, QuotaConfig
from t3_orchestrator.quota import (
    compute_paced_weekly_cap,
    evaluate_provider,
    solve_pacing_wake_time,
)
from t3_orchestrator.state import iso_utc


class TestQuotaPacing(unittest.TestCase):
    def setUp(self) -> None:
        self.qcfg = QuotaConfig(
            hard_weekly_cap_pct=95.0,
            session_cap_pct=92.0,
            pacing_base_pct=35.0,
            resume_hysteresis_pct=2.0,
            stale_cache_buffer_pct=2.5,
            stale_cache_minutes=30,
            reset_grace_seconds=120,
        )
        self.now = dt.datetime(2026, 12, 27, 12, 0, 0, tzinfo=dt.timezone.utc)

    def test_pacing_curve_bounds(self) -> None:
        # Start of week (7 days remaining): base allowance = 35%
        resets_7d = self.now + dt.timedelta(minutes=10080)
        elapsed, cap = compute_paced_weekly_cap(self.now, resets_7d, 10080, self.qcfg)
        self.assertAlmostEqual(elapsed, 0.0, places=3)
        self.assertAlmostEqual(cap, 35.0, places=2)

        # Mid-week (3.5 days remaining): 35 + 65 * 0.5 = 67.5%
        resets_half = self.now + dt.timedelta(minutes=5040)
        elapsed, cap = compute_paced_weekly_cap(self.now, resets_half, 10080, self.qcfg)
        self.assertAlmostEqual(elapsed, 0.5, places=3)
        self.assertAlmostEqual(cap, 67.5, places=2)

        # Final hour of week: strictly capped at hard_weekly_cap_pct = 95.0%
        resets_1h = self.now + dt.timedelta(minutes=60)
        _, cap = compute_paced_weekly_cap(self.now, resets_1h, 10080, self.qcfg)
        self.assertEqual(cap, 95.0)

    def test_hard_weekly_cap_sleeps_until_reset(self) -> None:
        provider = ProviderConfig(
            name="antigravity-gemini",
            driver="antigravity",
            model="gemini-4-neon",
            session_window_id="gemini-5h",
            weekly_window_id="gemini-weekly",
        )
        w_reset = self.now + dt.timedelta(days=2)
        limits = {
            "accounts": [
                {
                    "driver": "antigravity",
                    "limits": {
                        "checkedAt": iso_utc(self.now - dt.timedelta(minutes=5)),
                        "windows": [
                            {"id": "gemini-5h", "usedPercent": 10.0, "resetsAt": iso_utc(self.now + dt.timedelta(hours=3)), "windowDurationMins": 300},
                            {"id": "gemini-weekly", "usedPercent": 95.1, "resetsAt": iso_utc(w_reset), "windowDurationMins": 10080},
                        ],
                    },
                }
            ]
        }
        decision = evaluate_provider(provider, self.qcfg, limits, None, {}, now=self.now)
        self.assertFalse(decision.eligible)
        self.assertIn("weekly hard cap", decision.reason)
        self.assertEqual(decision.wake_at, w_reset + dt.timedelta(seconds=120))

    def test_stale_cache_buffer_prevents_overshoot(self) -> None:
        provider = ProviderConfig(
            name="codex-gpt",
            driver="codex",
            model="gpt-6.3-astra",
            session_window_id="primary",
            weekly_window_id="secondary",
        )
        w_reset = self.now + dt.timedelta(hours=2)
        # Cached 2 hours ago at 93.0% -> +2.5% stale buffer => 95.5% >= 95% hard cap!
        limits = {
            "accounts": [
                {
                    "driver": "codex",
                    "limits": {
                        "checkedAt": iso_utc(self.now - dt.timedelta(hours=2)),
                        "windows": [
                            {"id": "primary", "usedPercent": 20.0, "resetsAt": iso_utc(self.now + dt.timedelta(hours=2)), "windowDurationMins": 300},
                            {"id": "secondary", "usedPercent": 93.0, "resetsAt": iso_utc(w_reset), "windowDurationMins": 10080},
                        ],
                    },
                }
            ]
        }
        decision = evaluate_provider(provider, self.qcfg, limits, None, {}, now=self.now)
        self.assertFalse(decision.eligible)
        self.assertEqual(decision.effective_weekly_pct, 95.5)

    def test_pacing_wake_solver_is_before_reset(self) -> None:
        w_reset = self.now + dt.timedelta(days=6)  # ~14% elapsed, allowed ~44.3%
        wake = solve_pacing_wake_time(self.now, w_reset, 10080, 50.0, self.qcfg)
        self.assertGreater(wake, self.now)
        self.assertLess(wake, w_reset)

    def test_per_provider_gentler_caps_override_global(self) -> None:
        gentle_ag = ProviderConfig(
            name="antigravity-gemini",
            driver="antigravity",
            model="gemini-4-neon",
            session_window_id="gemini-5h",
            weekly_window_id="gemini-weekly",
            hard_weekly_cap_pct=75.0,
            session_cap_pct=65.0,
            pacing_base_pct=15.0,
        )
        w_reset = self.now + dt.timedelta(hours=1)
        limits = {
            "accounts": [
                {
                    "driver": "antigravity",
                    "limits": {
                        "checkedAt": iso_utc(self.now - dt.timedelta(minutes=2)),
                        "windows": [
                            {"id": "gemini-5h", "usedPercent": 66.0, "resetsAt": iso_utc(self.now + dt.timedelta(hours=2)), "windowDurationMins": 300},
                            {"id": "gemini-weekly", "usedPercent": 20.0, "resetsAt": iso_utc(w_reset), "windowDurationMins": 10080},
                        ],
                    },
                }
            ]
        }
        decision = evaluate_provider(gentle_ag, self.qcfg, limits, None, {}, now=self.now)
        self.assertFalse(decision.eligible)
        self.assertIn("65.0% cap", decision.reason)

    def test_opencode_usd_cap(self) -> None:
        provider = ProviderConfig(
            name="opencode-primary",
            driver="opencode",
            model="opencode/claude-sonnet-5-6",
            daily_usd_cap=10.0,
            weekly_usd_cap=50.0,
        )
        tokens = {
            "buckets": [
                {"day": "2026-12-27", "provider": "opencode", "t3CostUsd": 10.5},
            ]
        }
        decision = evaluate_provider(provider, self.qcfg, None, tokens, {}, now=self.now)
        self.assertFalse(decision.eligible)
        self.assertIn("daily USD cap", decision.reason)


if __name__ == "__main__":
    unittest.main()
