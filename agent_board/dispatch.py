"""Dispatch mode contract shared by Agent Board CLIs."""

from __future__ import annotations

VALID_DISPATCH_MODES = frozenset(
    {
        "codex_direct",
        "subagent_sonnet",
        "subagent_opus",
        "subagent_haiku",
        "agent_opus",
        "agent_sonnet",
        "agent_gpt_5_5",
        "agent_gpt_5_3_codex",
        "gemini",
        "gemini_2_5_flash",
        "gemini_2_5_pro",
        "gemini_2_5_flash_lite",
        "inline",
    }
)

MODEL_TO_DISPATCH = {
    "sonnet": "subagent_sonnet",
    "opus": "subagent_opus",
    "haiku": "subagent_haiku",
    "codex": "codex_direct",
    "gemini": "gemini",
}

IMPLEMENTATION_DISPATCH = "agent_gpt_5_5"
A_FIX_DISPATCH = IMPLEMENTATION_DISPATCH
REVIEW_DISPATCH = "agent_opus"
LIGHT_REVIEW_DISPATCH = "gemini_2_5_flash"
BUDGET_REVIEW_DISPATCH = "gemini_2_5_flash_lite"
VALIDATION_DISPATCH = "agent_gpt_5_3_codex"

ROLE_DEFAULT_DISPATCH = {
    "A": IMPLEMENTATION_DISPATCH,
    "A_FIX": A_FIX_DISPATCH,
    "B": REVIEW_DISPATCH,
    "C": VALIDATION_DISPATCH,
}

ROLE_MODE_DEFAULTS = {
    "A": {"mode_name": IMPLEMENTATION_DISPATCH, "provider": "codex", "model": "gpt-5.5"},
    "A_FIX": {"mode_name": A_FIX_DISPATCH, "provider": "codex", "model": "gpt-5.5"},
    "B": {"mode_name": REVIEW_DISPATCH, "provider": "claude", "model": "opus"},
    "C": {"mode_name": VALIDATION_DISPATCH, "provider": "codex", "model": "gpt-5.3-codex"},
}

TASK_SESSION_MODES = {
    "agent_opus": {"provider": "claude", "model": "opus"},
    "agent_sonnet": {"provider": "claude", "model": "sonnet"},
    "agent_gpt_5_5": {"provider": "codex", "model": "gpt-5.5"},
    "agent_gpt_5_3_codex": {"provider": "codex", "model": "gpt-5.3-codex"},
}

CODEX_TASK_SESSION_DISPATCH_MODES = frozenset(
    mode for mode, config in TASK_SESSION_MODES.items() if config["provider"] == "codex"
)

DISPATCH_COMMAND_MODELS = {
    "subagent_opus": "opus",
    "subagent_sonnet": "sonnet",
    "subagent_haiku": "haiku",
}

GEMINI_DISPATCH_MODELS = {
    "gemini_2_5_flash": "gemini-2.5-flash",
    "gemini_2_5_pro": "gemini-2.5-pro",
    "gemini_2_5_flash_lite": "gemini-2.5-flash-lite",
}

DISPATCH_MODEL_LABELS = {
    "subagent_opus": "opus",
    "subagent_sonnet": "sonnet",
    "subagent_haiku": "haiku",
    "agent_gpt_5_5": "gpt-5.5",
    "agent_gpt_5_3_codex": "gpt-5.3-codex",
    "agent_opus": "opus",
    "agent_sonnet": "sonnet",
    "gemini_2_5_flash": "gemini-2.5-flash",
    "gemini_2_5_flash_lite": "gemini-2.5-flash-lite",
    "gemini_2_5_pro": "gemini-2.5-pro",
}


def is_valid_dispatch_mode(mode: str) -> bool:
    return mode in VALID_DISPATCH_MODES


def dispatch_for_chain_role(role: str) -> str:
    return ROLE_DEFAULT_DISPATCH[role]


def default_dispatch_for_model(model: str, *, background: bool = False, fallback: str = "inline") -> str:
    if background and model == "codex":
        return IMPLEMENTATION_DISPATCH
    return MODEL_TO_DISPATCH.get(model, fallback)
