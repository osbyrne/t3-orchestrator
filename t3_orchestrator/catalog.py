"""Live model catalog discovery, empirical ranking, and model rotation."""

from __future__ import annotations

import shutil
import subprocess
from typing import Any

from .config import OrchestratorConfig, ProviderConfig, RoutingConfig
from .state import CooldownEntry


def discover_opencode_models(timeout: int = 8) -> list[str]:
    """Query the live OpenCode CLI model catalog if installed."""
    if not shutil.which("opencode"):
        return []
    try:
        proc = subprocess.run(
            ["opencode", "models"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return []
    if proc.returncode != 0:
        return []
    models: list[str] = []
    for raw in proc.stdout.splitlines():
        line = raw.strip()
        if not line or " " in line or "/" not in line:
            continue
        models.append(line)
    return models


def discover_models_by_driver(cfg: OrchestratorConfig) -> dict[str, list[str]]:
    """Return live discovered models per driver when supported by local CLIs."""
    result: dict[str, list[str]] = {}
    if any(p.driver == "opencode" and p.enabled for p in cfg.providers):
        oc = discover_opencode_models()
        if oc:
            result["opencode"] = oc
    return result


def resolve_model_for_provider(
    provider: ProviderConfig,
    tier: str,
    cooldowns: dict[str, CooldownEntry],
    model_pass_rates: dict[tuple[str, str], tuple[int, float]] | None = None,
    routing_cfg: RoutingConfig | None = None,
    discovered_models: list[str] | None = None,
) -> tuple[str | None, dict[str, str], str | None]:
    """Choose the best active `(model, options, note)` for `provider` at `tier`.

    - Starts with the tier-specific `(model, options)` profile.
    - Appends `provider.fallback_models` and (if `auto_discover_models=True`) live-discovered
      free models from the local CLI catalog.
    - Skips any model currently on a per-model cooldown (`provider::model`).
    - Deprioritizes models whose empirical gate pass rate is below threshold.
    """
    primary_model, options = provider.resolve_profile(tier)
    candidates: list[str] = [primary_model]

    for m in provider.fallback_models:
        if m not in candidates:
            candidates.append(m)

    if provider.auto_discover_models and discovered_models:
        # Only auto-rotate into free models on free-tier providers unless already configured
        prefer_free = primary_model.endswith("-free") or "free" in provider.name.lower()
        for m in discovered_models:
            if m in candidates:
                continue
            if prefer_free and not m.endswith("-free"):
                continue
            candidates.append(m)

    # Drop models on active per-model cooldown
    available = [m for m in candidates if f"{provider.name}::{m}" not in cooldowns]
    if not available:
        return None, options, "all candidate models on cooldown"

    # Empirical demotion: move models with proven poor gate pass rate to the end
    pass_rates = model_pass_rates or {}
    min_runs = routing_cfg.min_runs_for_demotion if routing_cfg else 4
    min_rate = routing_cfg.demotion_pass_rate_threshold if routing_cfg else 0.25

    healthy: list[str] = []
    demoted: list[str] = []
    for m in available:
        stats = pass_rates.get((provider.name, m))
        if stats is not None and stats[0] >= min_runs and stats[1] < min_rate:
            demoted.append(m)
        else:
            healthy.append(m)

    ordered = healthy + demoted
    chosen = ordered[0]
    note: str | None = None
    if chosen != primary_model:
        if f"{provider.name}::{primary_model}" in cooldowns:
            note = f"rotated from cooled-down {primary_model} to {chosen}"
        elif primary_model in demoted:
            note = f"demoted low-pass-rate {primary_model} in favor of {chosen}"
        else:
            note = f"selected fallback model {chosen}"
    return chosen, options, note


def audit_model_catalog(
    cfg: OrchestratorConfig,
    limits_data: dict[str, Any] | None,
    tokens_data: dict[str, Any] | None,
    model_stats: list[dict[str, Any]],
) -> dict[str, Any]:
    """Compare configured providers/models against live CLI catalogs, auth state, and telemetry."""
    discovered = discover_models_by_driver(cfg)
    authenticated_drivers = {
        str(acct.get("driver"))
        for acct in (limits_data or {}).get("accounts", [])
        if acct.get("driver")
    }

    # Summarize 7d cost/sessions by (provider, model) from `t3 usage tokens`
    usage_by_model: dict[str, dict[str, Any]] = {}
    for bucket in (tokens_data or {}).get("buckets", []):
        drv = str(bucket.get("provider") or "")
        mdl = str(bucket.get("model") or "")
        key = f"{drv}/{mdl}"
        entry = usage_by_model.setdefault(
            key,
            {"driver": drv, "model": mdl, "cost_usd_7d": 0.0, "sessions_7d": 0, "records_7d": 0},
        )
        entry["cost_usd_7d"] = round(
            entry["cost_usd_7d"] + float(bucket.get("t3CostUsd") or bucket.get("costUsd") or 0.0),
            4,
        )
        entry["sessions_7d"] += int(bucket.get("sessions") or 0)
        entry["records_7d"] += int(bucket.get("records") or 0)

    recommendations: list[str] = []
    provider_audits: list[dict[str, Any]] = []

    for p in cfg.providers:
        live = discovered.get(p.driver, [])
        configured_models = [p.model, *p.fallback_models]
        for prof in p.tier_profiles.values():
            if prof.model and prof.model not in configured_models:
                configured_models.append(prof.model)

        missing_from_live = [m for m in configured_models if live and m not in live]
        new_free_models = [
            m for m in live if m.endswith("-free") and m not in configured_models
        ]
        auth_ok: bool | None = None
        if p.session_window_id or p.weekly_window_id:
            auth_ok = p.driver in authenticated_drivers
            if not auth_ok:
                recommendations.append(
                    f"Provider '{p.name}' ({p.driver}) is not present in `t3 usage limits`; check sign-in/auth."
                )

        if missing_from_live:
            recommendations.append(
                f"Provider '{p.name}' references model(s) missing from live catalog: {', '.join(missing_from_live)}"
            )
        if new_free_models and p.driver == "opencode":
            recommendations.append(
                f"Live OpenCode catalog has additional free model(s) available for rotation: {', '.join(new_free_models)}"
            )
        if not p.tier_profiles:
            recommendations.append(
                f"Provider '{p.name}' has no tier_profiles; add low/medium/high effort profiles to avoid over-spending on simple tasks."
            )

        provider_audits.append(
            {
                "name": p.name,
                "driver": p.driver,
                "enabled": p.enabled,
                "primary_model": p.model,
                "fallback_models": list(p.fallback_models),
                "tier_bounds": f"{p.min_tier}..{p.max_tier}",
                "tier_profiles": {
                    k: {"model": v.model or p.model, "options": v.options}
                    for k, v in p.tier_profiles.items()
                },
                "auth_visible_in_limits": auth_ok,
                "missing_from_live_catalog": missing_from_live,
                "new_free_models_available": new_free_models,
            }
        )

    # Check empirical pass rates for demotion recommendations
    for st in model_stats:
        if st["graded_runs"] >= cfg.routing.min_runs_for_demotion and (st["pass_rate"] or 0.0) < cfg.routing.demotion_pass_rate_threshold:
            recommendations.append(
                f"Model {st['provider']}/{st['model']} ({st['effort']}) has low gate pass rate "
                f"({st['completed']}/{st['graded_runs']} = {st['pass_rate']*100:.0f}%); consider replacing or restricting tier."
            )

    return {
        "authenticated_limit_drivers": sorted(authenticated_drivers),
        "discovered_live_models": discovered,
        "providers": provider_audits,
        "usage_7d_by_model": sorted(usage_by_model.values(), key=lambda x: x["cost_usd_7d"], reverse=True),
        "empirical_model_stats": model_stats,
        "recommendations": recommendations,
    }
