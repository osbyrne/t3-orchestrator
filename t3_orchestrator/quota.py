"""Quota reader, aggressive pacing curve (<= 95% weekly cap), backoff, and exact wake-time solver."""

from __future__ import annotations

import datetime as dt
import json
import subprocess
from dataclasses import dataclass
from typing import Any

from .catalog import resolve_model_for_provider
from .config import OrchestratorConfig, ProviderConfig, QuotaConfig
from .routing import extract_effort_label, provider_supports_tier
from .state import CooldownEntry, iso_utc, parse_iso_utc, utcnow


@dataclass(frozen=True)
class ProviderDecision:
    provider: ProviderConfig
    eligible: bool
    reason: str
    selected_model: str | None = None
    selected_options: dict[str, str] | None = None
    selected_effort: str | None = None
    effective_weekly_pct: float | None = None
    allowed_weekly_pct: float | None = None
    effective_session_pct: float | None = None
    wake_at: dt.datetime | None = None
    circuit_open: bool = False


def run_t3_json(t3_bin: str, args: list[str], base_dir: str | None = None, timeout: int = 20) -> dict[str, Any] | None:
    cmd = [t3_bin, *args]
    if base_dir:
        cmd.extend(["--base-dir", base_dir])
    try:
        proc = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError:
        return None


def fetch_t3_limits(cfg: OrchestratorConfig) -> dict[str, Any] | None:
    return run_t3_json(cfg.t3_bin, ["usage", "limits"], base_dir=cfg.quota.t3_base_dir)


def fetch_t3_tokens(cfg: OrchestratorConfig, days: int = 7) -> dict[str, Any] | None:
    today = utcnow().date()
    since = (today - dt.timedelta(days=days - 1)).isoformat()
    until = today.isoformat()
    return run_t3_json(
        cfg.t3_bin,
        ["usage", "tokens", "--since", since, "--until", until],
        base_dir=cfg.quota.t3_base_dir,
    )


def compute_backoff_seconds(
    error_kind: str,
    consecutive_failures: int,
    qcfg: QuotaConfig,
) -> int:
    """Compute cooldown duration using error-class rules + capped exponential backoff."""
    if error_kind == "hard_quota":
        return qcfg.hard_quota_cooldown_seconds
    if error_kind == "auth_error":
        return qcfg.auth_error_cooldown_seconds
    if error_kind == "model_error":
        return qcfg.model_cooldown_seconds
    # Transient rate_limit: exponential backoff capped at max_429_cooldown_seconds
    exp = max(0, min(consecutive_failures - 1, 5))
    return min(qcfg.max_429_cooldown_seconds, qcfg.default_429_cooldown_seconds * (2**exp))


def compute_paced_weekly_cap(
    now: dt.datetime,
    resets_at: dt.datetime | None,
    window_duration_mins: int,
    qcfg: QuotaConfig,
) -> tuple[float, float]:
    """Compute (elapsed_fraction, allowed_weekly_pct) using an assertive pacing curve.

    Never exceeds `qcfg.hard_weekly_cap_pct` (default 95.0%).
    """
    if resets_at is None or window_duration_mins <= 0:
        return 1.0, qcfg.hard_weekly_cap_pct
    remaining_mins = max(0.0, (resets_at - now).total_seconds() / 60.0)
    elapsed = min(1.0, max(0.0, 1.0 - (remaining_mins / float(window_duration_mins))))
    base = qcfg.pacing_base_pct
    allowed = min(qcfg.hard_weekly_cap_pct, base + (100.0 - base) * elapsed)
    return elapsed, round(allowed, 2)


def solve_pacing_wake_time(
    now: dt.datetime,
    resets_at: dt.datetime,
    window_duration_mins: int,
    effective_used_pct: float,
    qcfg: QuotaConfig,
) -> dt.datetime:
    """Return the earliest UTC time when the pacing curve unlocks or the window resets."""
    reset_wake = resets_at + dt.timedelta(seconds=qcfg.reset_grace_seconds)
    target_pct = effective_used_pct + qcfg.resume_hysteresis_pct
    if target_pct >= qcfg.hard_weekly_cap_pct:
        return reset_wake

    base = qcfg.pacing_base_pct
    if target_pct <= base:
        return now + dt.timedelta(minutes=5)

    needed_elapsed = (target_pct - base) / max(1.0, 100.0 - base)
    if needed_elapsed >= 1.0:
        return reset_wake

    window_start = resets_at - dt.timedelta(minutes=window_duration_mins)
    unlock_at = window_start + dt.timedelta(minutes=needed_elapsed * window_duration_mins)
    if unlock_at <= now:
        return now + dt.timedelta(minutes=5)
    return min(unlock_at, reset_wake)


def _find_account_windows(limits_data: dict[str, Any] | None, driver: str) -> tuple[dt.datetime | None, dict[str, dict[str, Any]]]:
    if not limits_data:
        return None, {}
    for acct in limits_data.get("accounts", []):
        if acct.get("driver") == driver:
            limits = acct.get("limits", {})
            checked_at = parse_iso_utc(limits.get("checkedAt"))
            windows = {w["id"]: w for w in limits.get("windows", []) if "id" in w}
            return checked_at, windows
    return None, {}


def _sum_provider_usd(tokens_data: dict[str, Any] | None, driver: str, today_iso: str) -> tuple[float, float]:
    """Return (today_usd, weekly_usd) from `t3 usage tokens`."""
    if not tokens_data:
        return 0.0, 0.0
    today_usd = 0.0
    weekly_usd = 0.0
    for bucket in tokens_data.get("buckets", []):
        if bucket.get("provider") != driver:
            continue
        cost = float(bucket.get("t3CostUsd") or bucket.get("costUsd") or 0.0)
        weekly_usd += cost
        if bucket.get("day") == today_iso:
            today_usd += cost
    return round(today_usd, 4), round(weekly_usd, 4)


def _effective_quota_for(provider: ProviderConfig, qcfg: QuotaConfig) -> QuotaConfig:
    """Apply optional per-provider pacing/cap overrides on top of global QuotaConfig."""
    if (
        provider.hard_weekly_cap_pct is None
        and provider.session_cap_pct is None
        and provider.pacing_base_pct is None
    ):
        return qcfg
    return QuotaConfig(
        hard_weekly_cap_pct=(
            provider.hard_weekly_cap_pct
            if provider.hard_weekly_cap_pct is not None
            else qcfg.hard_weekly_cap_pct
        ),
        session_cap_pct=(
            provider.session_cap_pct
            if provider.session_cap_pct is not None
            else qcfg.session_cap_pct
        ),
        pacing_base_pct=(
            provider.pacing_base_pct
            if provider.pacing_base_pct is not None
            else qcfg.pacing_base_pct
        ),
        resume_hysteresis_pct=qcfg.resume_hysteresis_pct,
        stale_cache_buffer_pct=qcfg.stale_cache_buffer_pct,
        stale_cache_minutes=qcfg.stale_cache_minutes,
        reset_grace_seconds=qcfg.reset_grace_seconds,
        default_429_cooldown_seconds=qcfg.default_429_cooldown_seconds,
        max_429_cooldown_seconds=qcfg.max_429_cooldown_seconds,
        hard_quota_cooldown_seconds=qcfg.hard_quota_cooldown_seconds,
        auth_error_cooldown_seconds=qcfg.auth_error_cooldown_seconds,
        model_cooldown_seconds=qcfg.model_cooldown_seconds,
        circuit_breaker_threshold=qcfg.circuit_breaker_threshold,
        t3_base_dir=qcfg.t3_base_dir,
    )


def _normalize_cooldowns(
    cooldowns: dict[str, CooldownEntry | tuple[dt.datetime, str]],
) -> dict[str, CooldownEntry]:
    normalized: dict[str, CooldownEntry] = {}
    for key, val in cooldowns.items():
        if isinstance(val, CooldownEntry):
            normalized[key] = val
        else:
            until, reason = val
            normalized[key] = CooldownEntry(target=key, until=until, reason=reason)
    return normalized


def evaluate_provider(
    provider: ProviderConfig,
    qcfg: QuotaConfig,
    limits_data: dict[str, Any] | None,
    tokens_data: dict[str, Any] | None,
    cooldowns: dict[str, CooldownEntry | tuple[dt.datetime, str]],
    now: dt.datetime | None = None,
    *,
    tier: str = "medium",
    model_pass_rates: dict[tuple[str, str], tuple[int, float]] | None = None,
    discovered_models: list[str] | None = None,
) -> ProviderDecision:
    now = now or utcnow()
    qcfg = _effective_quota_for(provider, qcfg)
    cd_map = _normalize_cooldowns(cooldowns)

    if not provider.enabled:
        return ProviderDecision(provider=provider, eligible=False, reason="disabled in config")

    if provider.name in cd_map:
        cd = cd_map[provider.name]
        if cd.until > now:
            tag = "circuit open" if cd.circuit_open else "cooldown"
            streak_txt = f", streak={cd.consecutive_failures}" if cd.consecutive_failures > 1 else ""
            return ProviderDecision(
                provider=provider,
                eligible=False,
                reason=f"{tag} until {iso_utc(cd.until)} ({cd.error_kind}: {cd.reason}{streak_txt})",
                wake_at=cd.until,
                circuit_open=cd.circuit_open,
            )

    checked_at, windows = _find_account_windows(limits_data, provider.driver)
    stale_buf = 0.0
    if checked_at is not None:
        age_mins = (now - checked_at).total_seconds() / 60.0
        if age_mins >= qcfg.stale_cache_minutes:
            stale_buf = qcfg.stale_cache_buffer_pct

    # Check 5-hour session window (if present in `t3 usage limits`)
    eff_session: float | None = None
    if provider.session_window_id and provider.session_window_id in windows:
        sw = windows[provider.session_window_id]
        s_reset = parse_iso_utc(sw.get("resetsAt"))
        # Critical fix: if the cached window's resetsAt is already in the past, the window reset!
        if s_reset is not None and s_reset <= now:
            eff_session = 0.0
        else:
            raw_used = float(sw.get("usedPercent", 0.0))
            eff_session = round(min(100.0, raw_used + stale_buf), 2)
            if eff_session >= qcfg.session_cap_pct:
                wake = (
                    s_reset + dt.timedelta(seconds=qcfg.reset_grace_seconds)
                    if s_reset and s_reset > now
                    else now + dt.timedelta(minutes=30)
                )
                return ProviderDecision(
                    provider=provider,
                    eligible=False,
                    reason=f"session window {eff_session:.1f}% >= {qcfg.session_cap_pct:.1f}% cap",
                    effective_session_pct=eff_session,
                    wake_at=wake,
                )

    # Check 7-day weekly window (if present in `t3 usage limits`)
    eff_weekly: float | None = None
    allowed_weekly: float | None = None
    if provider.weekly_window_id and provider.weekly_window_id in windows:
        ww = windows[provider.weekly_window_id]
        w_reset = parse_iso_utc(ww.get("resetsAt"))
        w_dur = int(ww.get("windowDurationMins", 10080))
        if w_reset is not None and w_reset <= now:
            eff_weekly = 0.0
            allowed_weekly = qcfg.pacing_base_pct
        else:
            raw_used = float(ww.get("usedPercent", 0.0))
            eff_weekly = round(min(100.0, raw_used + stale_buf), 2)
            _, allowed_weekly = compute_paced_weekly_cap(now, w_reset, w_dur, qcfg)

            if eff_weekly >= qcfg.hard_weekly_cap_pct:
                wake = (
                    w_reset + dt.timedelta(seconds=qcfg.reset_grace_seconds)
                    if w_reset and w_reset > now
                    else now + dt.timedelta(hours=6)
                )
                return ProviderDecision(
                    provider=provider,
                    eligible=False,
                    reason=f"weekly hard cap reached ({eff_weekly:.1f}% >= {qcfg.hard_weekly_cap_pct:.1f}%)",
                    effective_weekly_pct=eff_weekly,
                    allowed_weekly_pct=allowed_weekly,
                    effective_session_pct=eff_session,
                    wake_at=wake,
                )

            if eff_weekly >= allowed_weekly:
                wake = (
                    solve_pacing_wake_time(now, w_reset, w_dur, eff_weekly, qcfg)
                    if w_reset and w_reset > now
                    else now + dt.timedelta(hours=2)
                )
                return ProviderDecision(
                    provider=provider,
                    eligible=False,
                    reason=f"weekly pacing pause ({eff_weekly:.1f}% >= paced {allowed_weekly:.1f}%)",
                    effective_weekly_pct=eff_weekly,
                    allowed_weekly_pct=allowed_weekly,
                    effective_session_pct=eff_session,
                    wake_at=wake,
                )

    # Check token/USD caps (especially for OpenCode, which is absent from `t3 usage limits`)
    if provider.daily_usd_cap is not None or provider.weekly_usd_cap is not None:
        today_iso = now.date().isoformat()
        today_usd, weekly_usd = _sum_provider_usd(tokens_data, provider.driver, today_iso)
        if provider.daily_usd_cap is not None and today_usd >= provider.daily_usd_cap:
            tomorrow = dt.datetime.combine(
                now.date() + dt.timedelta(days=1),
                dt.time(0, 5),
                tzinfo=dt.timezone.utc,
            )
            return ProviderDecision(
                provider=provider,
                eligible=False,
                reason=f"daily USD cap reached (${today_usd:.2f} >= ${provider.daily_usd_cap:.2f})",
                wake_at=tomorrow,
            )
        if provider.weekly_usd_cap is not None and weekly_usd >= provider.weekly_usd_cap:
            wake = now + dt.timedelta(hours=12)
            return ProviderDecision(
                provider=provider,
                eligible=False,
                reason=f"weekly USD cap reached (${weekly_usd:.2f} >= ${provider.weekly_usd_cap:.2f})",
                wake_at=wake,
            )

    chosen_model, chosen_opts, note = resolve_model_for_provider(
        provider,
        tier,
        cd_map,
        model_pass_rates=model_pass_rates,
        discovered_models=discovered_models,
    )
    if chosen_model is None:
        # Earliest model cooldown expiry on this provider
        model_wakes = [
            cd.until
            for k, cd in cd_map.items()
            if k.startswith(f"{provider.name}::") and cd.until > now
        ]
        wake = min(model_wakes) if model_wakes else now + dt.timedelta(hours=2)
        return ProviderDecision(
            provider=provider,
            eligible=False,
            reason=note or "all candidate models on cooldown",
            effective_weekly_pct=eff_weekly,
            allowed_weekly_pct=allowed_weekly,
            effective_session_pct=eff_session,
            wake_at=wake,
            circuit_open=True,
        )

    reason = f"eligible ({note})" if note else "eligible"
    return ProviderDecision(
        provider=provider,
        eligible=True,
        reason=reason,
        selected_model=chosen_model,
        selected_options=chosen_opts,
        selected_effort=extract_effort_label(chosen_opts),
        effective_weekly_pct=eff_weekly,
        allowed_weekly_pct=allowed_weekly,
        effective_session_pct=eff_session,
        wake_at=None,
    )


def select_provider_for_role(
    cfg: OrchestratorConfig,
    role: str,
    limits_data: dict[str, Any] | None,
    tokens_data: dict[str, Any] | None,
    cooldowns: dict[str, CooldownEntry | tuple[dt.datetime, str]],
    now: dt.datetime | None = None,
    *,
    tier: str = "medium",
    model_pass_rates: dict[tuple[str, str], tuple[int, float]] | None = None,
    discovered_by_driver: dict[str, list[str]] | None = None,
) -> tuple[ProviderDecision | None, list[ProviderDecision], dt.datetime | None]:
    """Select the highest-priority eligible provider matching `(role, tier)`, or compute smart `wake_at`."""
    now = now or utcnow()
    disc = discovered_by_driver or {}

    decisions = [
        evaluate_provider(
            p,
            cfg.quota,
            limits_data,
            tokens_data,
            cooldowns,
            now=now,
            tier=tier,
            model_pass_rates=model_pass_rates,
            discovered_models=disc.get(p.driver),
        )
        for p in cfg.providers
    ]

    # 1. Exact role + tier match
    for d in decisions:
        if d.eligible and role in d.provider.roles and provider_supports_tier(d.provider, tier):
            return d, decisions, None

    # 2. Optional fallback when strict_role_matching is disabled AND task is not high-tier/architect
    if not cfg.routing.strict_role_matching and tier != "high" and role != "architect":
        for d in decisions:
            if d.eligible and provider_supports_tier(d.provider, tier):
                return d, decisions, None

    # Smart wakeup solver: only consider providers actually capable of running this `(role, tier)`
    capable_decisions = [
        d
        for d in decisions
        if d.provider.enabled
        and provider_supports_tier(d.provider, tier)
        and (role in d.provider.roles or (not cfg.routing.strict_role_matching and tier != "high"))
    ]
    if not capable_decisions:
        capable_decisions = [d for d in decisions if d.provider.enabled]

    # Prefer healthy quota-paced resets over circuit-broken providers so a broken free tier
    # cannot hijack the wakeup timer and spam retries before paid providers reset.
    healthy_wakes = [
        d.wake_at
        for d in capable_decisions
        if not d.circuit_open and d.wake_at is not None and d.wake_at > now
    ]
    all_wakes = [
        d.wake_at
        for d in capable_decisions
        if d.wake_at is not None and d.wake_at > now
    ]
    wake_candidates = healthy_wakes or all_wakes
    wake_at = min(wake_candidates) if wake_candidates else now + dt.timedelta(minutes=30)
    return None, decisions, wake_at
