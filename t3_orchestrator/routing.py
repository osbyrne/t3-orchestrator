"""Task intelligence tiering, retry escalation, and provider capability matching."""

from __future__ import annotations

import re
from typing import Any

from .config import ProviderConfig, VALID_TIERS

TIER_ORDER: dict[str, int] = {"low": 0, "medium": 1, "high": 2}
ORDER_TO_TIER: tuple[str, ...] = ("low", "medium", "high")

_HIGH_COMPLEXITY_RE = re.compile(
    r"\b("
    r"miri|loom|lock[\s-]?free|atomic|sandbox|namespace|seatbelt|deadlock|"
    r"sans[\s-]?i/o|sans[\s-]?io|simfs|deterministic\s+simulation|dst|"
    r"bytecode|compiler|stack[\s-]?vm|pratt\s+parser|unsafe|security|"
    r"fuzz(?:ing)?|property[\s-]?test|merkle|fastcdc|daemon"
    r")\b",
    re.IGNORECASE,
)

_LOW_COMPLEXITY_RE = re.compile(
    r"\b("
    r"readme|changelog|typo|docs?\b|documentation|format(?:ting)?|"
    r"lint|bump|rename|comment|badge|status\s+table"
    r")\b",
    re.IGNORECASE,
)


def classify_task_tier(task: dict[str, Any]) -> str:
    """Classify a roadmap task into an intelligence tier: 'low', 'medium', or 'high'."""
    explicit = str(task.get("tier") or task.get("complexity") or "").strip().lower()
    if explicit in VALID_TIERS:
        return explicit

    role = str(task.get("role", "implementer")).strip().lower()
    title = str(task.get("title", ""))
    desc = str(task.get("description", ""))
    crates = list(task.get("target_crates") or [])
    text = f"{title}\n{desc}"

    has_high_signal = bool(_HIGH_COMPLEXITY_RE.search(text))
    has_low_signal = bool(_LOW_COMPLEXITY_RE.search(title))

    if role == "architect":
        if has_low_signal and not has_high_signal and len(crates) <= 1:
            return "medium"
        return "high"

    if has_high_signal or len(crates) >= 4:
        return "high"

    if role == "reviewer":
        return "medium" if len(crates) >= 2 else "low"

    if has_low_signal and len(crates) <= 1:
        return "low"

    return "medium"


def effective_tier_for_attempt(base_tier: str, attempt: int, escalate_on_retry: bool = True) -> str:
    """Escalate intelligence tier on retries so attempt 1 stays lean and attempt 2+ gets stronger."""
    base_idx = TIER_ORDER.get(base_tier, 1)
    if not escalate_on_retry or attempt <= 1:
        return ORDER_TO_TIER[base_idx]
    escalated_idx = min(len(ORDER_TO_TIER) - 1, base_idx + (attempt - 1))
    return ORDER_TO_TIER[escalated_idx]


def provider_supports_tier(provider: ProviderConfig, tier: str) -> bool:
    t_idx = TIER_ORDER.get(tier, 1)
    lo = TIER_ORDER.get(provider.min_tier, 0)
    hi = TIER_ORDER.get(provider.max_tier, 2)
    return lo <= t_idx <= hi


def extract_effort_label(options: dict[str, str]) -> str:
    for key in ("reasoningEffort", "thought_level", "effort", "variant"):
        val = options.get(key)
        if val:
            return str(val)
    return "default"
