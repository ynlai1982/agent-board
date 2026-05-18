"""Deterministic task-card chain coordinator.

MVP command:
  task-chain.py advance <parent_id> [--dry-run] [--json] [--hub-db=<path>]

The coordinator does not run agents or edit repositories. It reads card state,
parses TASK_HANDOFF_V1 blocks, and creates only the next executable card via
task-card.py unless --dry-run is used.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional

from agent_board.dispatch import (  # noqa: E402
    BUDGET_REVIEW_DISPATCH,
    IMPLEMENTATION_DISPATCH,
    LIGHT_REVIEW_DISPATCH,
    REVIEW_DISPATCH,
    VALIDATION_DISPATCH,
    dispatch_for_chain_role,
)
from agent_board import supervisor as task_supervisor  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_HUB_DB = Path(os.environ.get("AGENT_BOARD_HUB_DB", Path.home() / ".local" / "share" / "agent-board" / "hub.db"))
AGENT_BOARD_CLI = Path(__file__).resolve().parents[1] / "scripts" / "agent-board.py"
TASK_CARD = AGENT_BOARD_CLI
HANDOFF_RE = re.compile(r"\[TASK_HANDOFF_V1\]\s*(.*?)\s*\[/TASK_HANDOFF_V1\]", re.DOTALL)
HANDOFF_OPEN_RE = re.compile(r"\[TASK_HANDOFF_V1\]\s*", re.DOTALL)
STATE_RE = re.compile(r"\[TASK_CHAIN_STATE_V1\]\s*(.*?)\s*\[/TASK_CHAIN_STATE_V1\]", re.DOTALL)
A_SPEC_RE = re.compile(r"\[TASK_CHAIN_A_SPEC\]\s*(.*?)\s*\[/TASK_CHAIN_A_SPEC\]", re.DOTALL)
JSON_FENCE_RE = re.compile(r"^```(?:json)?\s*(.*?)\s*```$", re.DOTALL | re.IGNORECASE)
REVIEW_MODE_ENV = "TASK_CHAIN_REVIEW_MODE"
REVIEW_AUTO = "auto"
REVIEW_AUTO_GEMINI_DEFAULT = "auto-gemini-default"
REVIEW_FORCE_OPUS = "always-opus"
REVIEW_FORCE_GEMINI_FLASH = "always-gemini-flash"
REVIEW_FORCE_GEMINI_FLASH_LITE = "always-gemini-flash-lite"
DEFAULT_REVIEW_MODE = REVIEW_FORCE_OPUS
CORE_REVIEW_FILES = (
    "task-worker.py",
    "task-chain.py",
    "ready-dispatcher.py",
    "roadmap-runner.py",
    "hub-schema.sql",
)
HIGH_RISK_REVIEW_PHRASES = (
    "provider resume",
    "task-chain advance",
    "roadmap advance",
)
INFRA_RISK_REVIEW_KEYWORDS = (
    "worker",
    "dispatch",
    "session",
    "lock",
    "lease",
    "migration",
    "schema",
    "transaction",
    "rollback",
    "race",
    "cas",
)
LOW_RISK_REVIEW_SIGNALS = (
    "docs",
    "help text",
    "notification wording",
    "test-only",
    "test_",
    "tests/",
    "comments",
    "read-only display",
    "cli validation",
)
REVIEW_MODE_POLICY_DOCS = {
    "default": DEFAULT_REVIEW_MODE,
    "env": REVIEW_MODE_ENV,
    "precedence": ["CLI --review-mode", "chain refs review_mode", f"env {REVIEW_MODE_ENV}", DEFAULT_REVIEW_MODE],
    "policies": {
        REVIEW_AUTO: "legacy conservative auto policy: use Gemini only for explicit low-risk reviews, otherwise Opus",
        REVIEW_AUTO_GEMINI_DEFAULT: "active default policy: use gemini_2_5_flash unless high-risk signals or missing handoff require Opus",
        REVIEW_FORCE_OPUS: "rollback policy: always dispatch B review to agent_opus",
        REVIEW_FORCE_GEMINI_FLASH: "operator override: always dispatch B review to gemini_2_5_flash",
        REVIEW_FORCE_GEMINI_FLASH_LITE: "budget override: always dispatch B review to gemini_2_5_flash_lite",
    },
}

A_BOOTSTRAP = """Role bootstrap: You are the coding owner for this A implementation session.
Implement the requested change, keep edits scoped, run the required verification, and return a final TASK_HANDOFF_V1 implementation block using the exact [TASK_HANDOFF_V1] JSON wrapper.
The JSON object must include at minimum "schema": "task_handoff_v1", "role": "implementation", "verdict", "card_id", "parent_id", "changed_files", "validation_contract", "commands", "blockers", and "next_recommendation"."""

A_FIX_BOOTSTRAP = """Role bootstrap: You are continuing the same A implementation session.
Fix only the blocking review or validation findings listed below. Do not add unrelated refactors or new scope. Return the final handoff using the exact [TASK_HANDOFF_V1] JSON wrapper.
The JSON object must include at minimum "schema": "task_handoff_v1", "role": "implementation", "verdict", "card_id", "parent_id", "changed_files", "validation_contract", "commands", "blockers", and "next_recommendation"."""

B_BOOTSTRAP = """Role bootstrap: You are the code reviewer and spec compliance reviewer for this B review session.
Review the concrete implementation artifact against the parent Validation Contract. Separate blockers from nits and return a final TASK_HANDOFF_V1 review block using the exact [TASK_HANDOFF_V1] JSON wrapper.
The JSON object must include at minimum "schema": "task_handoff_v1", "role": "review", "verdict", "card_id", "parent_id", "reviewed_card_id", "blockers", "nits", and "next_recommendation"."""

C_BOOTSTRAP = """Role bootstrap: You are the QA validator for this C validation session.
Independently verify the parent Validation Contract against the A implementation artifact and B review handoff. Return a final TASK_HANDOFF_V1 validation block using the exact [TASK_HANDOFF_V1] JSON wrapper.
The JSON object must include at minimum "schema": "task_handoff_v1", "role": "validation", "verdict", "card_id", "parent_id", "validated_card_id", "validation_contract", "commands", "blockers", and "next_recommendation"."""


@dataclass
class Action:
    kind: str
    reason: str = ""
    phase: Optional[str] = None
    title: Optional[str] = None
    spec: Optional[str] = None
    model: str = "codex"
    dispatch_mode: Optional[str] = None
    parent_id: Optional[int] = None
    depends_on: Optional[List[int]] = None
    active_card_id: Optional[int] = None
    source_card_id: Optional[int] = None
    created_card_id: Optional[int] = None
    chain_id: Optional[str] = None
    refs: Optional[Dict[str, Any]] = None


class HubReader:
    def __init__(self, db_path: Path = DEFAULT_HUB_DB):
        self.db_path = Path(db_path)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def get_card(self, card_id: int) -> Optional[Dict[str, Any]]:
        conn = self._connect()
        try:
            row = conn.execute(
                """
                SELECT c.*, wr.handoff_json AS worker_handoff_json,
                       wr.handoff_block_path AS worker_handoff_block_path
                FROM cards c
                LEFT JOIN worker_runs wr
                  ON wr.id = (SELECT MAX(id) FROM worker_runs WHERE card_id = c.id)
                WHERE c.id = ?
                """,
                (card_id,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def child_cards(self, parent_id: int) -> List[Dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                """
                SELECT c.*, wr.handoff_json AS worker_handoff_json,
                       wr.handoff_block_path AS worker_handoff_block_path
                FROM cards c
                LEFT JOIN worker_runs wr
                  ON wr.id = (SELECT MAX(id) FROM worker_runs WHERE card_id = c.id)
                WHERE c.parent_id = ?
                ORDER BY c.id
                """,
                (parent_id,),
            ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()


class TaskCardClient:
    def __init__(self, script_path: Path = TASK_CARD):
        self.script_path = Path(script_path)

    def _task_card_command(self, *args: str) -> List[str]:
        if self.script_path.name == "agent-board.py":
            return [sys.executable, str(self.script_path), "task-card", *args]
        return [sys.executable, str(self.script_path), *args]

    def create(self, action: Action, parent: Dict[str, Any]) -> int:
        if not action.spec or not action.title or not action.phase:
            raise ValueError("create action missing title/spec/phase")
        spec = f"{action.title}\n\n{action.spec}"
        cmd = self._task_card_command(
            "create",
            "custom",
            spec,
            parent.get("priority") or "normal",
            action.model,
            f"--project={parent.get('project_slug') or 'agent-board'}",
            f"--dispatch={action.dispatch_mode or 'inline'}",
            f"--parent-card={parent['id']}",
            f"--channel={parent.get('source_channel') or 'task-board'}",
            f"--trigger=task-chain advance parent #{parent['id']} phase {action.phase}",
        )
        for dep in action.depends_on or []:
            cmd.append(f"--depends={dep}")
        if action.refs:
            cmd.append("--refs=" + json.dumps(action.refs, ensure_ascii=False))
        result = subprocess.run(cmd, check=True, text=True, capture_output=True)
        match = re.search(r"Task #(\d+) created", result.stdout)
        if not match:
            raise RuntimeError(f"unable to parse created card id: {result.stdout.strip()}")
        return int(match.group(1))

    def discuss_state(self, parent_id: int, action: Action, created_card_id: Optional[int]) -> None:
        state = {
            "schema": "task_chain_state_v1",
            "parent_id": parent_id,
            "chain_id": action.chain_id,
            "phase": action.phase,
            "active_card_id": created_card_id or action.active_card_id,
            "last_processed_card_id": action.source_card_id,
            "round": (action.refs or {}).get("chain_round", 1),
            "next_action": action.kind,
        }
        if action.refs and action.refs.get("review_dispatch_mode"):
            state["review_dispatch"] = {
                "dispatch_mode": action.refs.get("review_dispatch_mode"),
                "policy": action.refs.get("review_dispatch_policy"),
                "risk": action.refs.get("review_dispatch_risk"),
                "reasons": action.refs.get("review_dispatch_reasons") or [],
            }
        block = format_state_block(state)
        subprocess.run(
            self._task_card_command(
                "discuss",
                str(parent_id),
                "task-chain",
                "status",
                block,
            ),
            check=True,
        )


def _valid_handoff_payload(payload: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(payload, dict):
        return None
    schema = str(payload.get("schema", "")).lower()
    if schema and schema != "task_handoff_v1":
        return None
    if not schema:
        if not payload.get("role") or not payload.get("verdict"):
            return None
        payload = dict(payload)
        payload["schema"] = "task_handoff_v1"
    return payload


def _strip_json_fence(text: str) -> str:
    match = JSON_FENCE_RE.match(text.strip())
    return match.group(1).strip() if match else text


def extract_last_handoff(text: Optional[str]) -> Optional[Dict[str, Any]]:
    if not text:
        return None
    matches = HANDOFF_RE.findall(text)
    if matches:
        try:
            return _valid_handoff_payload(json.loads(_strip_json_fence(matches[-1])))
        except json.JSONDecodeError:
            return None
    open_matches = list(HANDOFF_OPEN_RE.finditer(text))
    if not open_matches:
        return None
    trailing = _strip_json_fence(text[open_matches[-1].end():].strip())
    try:
        payload, _ = json.JSONDecoder().raw_decode(trailing)
    except json.JSONDecodeError:
        return None
    return _valid_handoff_payload(payload)


def normalize_handoff_role(role: Any) -> Any:
    normalized = str(role or "").strip().lower().replace("-", "_").replace(" ", "_")
    aliases = {
        "coder": "implementation",
        "coding": "implementation",
        "developer": "implementation",
        "design": "implementation",
        "designer": "implementation",
        "implementer": "implementation",
        "reviewer": "review",
        "code_reviewer": "review",
        "qa": "validation",
        "validator": "validation",
        "qa_validator": "validation",
    }
    return aliases.get(normalized, normalized)


def normalize_handoff_verdict(role: Any, verdict: Any) -> Any:
    normalized = str(verdict or "").strip().lower().replace("-", "_").replace(" ", "_")
    canonical = task_supervisor.canonical_verdict_alias(role, verdict)
    if canonical:
        return canonical
    if normalize_handoff_role(role) == "implementation":
        aliases = {
            "ready_for_review": "implemented",
            "ready": "implemented",
            "complete": "implemented",
            "completed": "implemented",
            "pass": "implemented",
            "passed": "implemented",
        }
        if normalized.startswith("implemented"):
            return "implemented"
        return aliases.get(normalized, normalized)
    return normalized


def slugify_chain_id(title: str) -> str:
    ascii_words = re.findall(r"[A-Za-z0-9]+", title.lower())
    slug = "-".join(ascii_words)
    slug = re.sub(r"-+", "-", slug).strip("-")
    return slug or "chain"


def format_state_block(state: Dict[str, Any]) -> str:
    return "[TASK_CHAIN_STATE_V1]\n" + json.dumps(state, ensure_ascii=False, indent=2) + "\n[/TASK_CHAIN_STATE_V1]"


def review_mode_policy_docs() -> Dict[str, Any]:
    return json.loads(json.dumps(REVIEW_MODE_POLICY_DOCS))


def extract_last_state(text: Optional[str], chain_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
    if not text:
        return None
    selected = None
    for raw in STATE_RE.findall(text):
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if payload.get("schema") != "task_chain_state_v1":
            continue
        if chain_id and payload.get("chain_id") != chain_id:
            continue
        selected = payload
    return selected


def _handoff_for(card: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    text = card.get("result_log")
    full_path = card.get("result_log_full_path")
    if full_path:
        try:
            text = Path(full_path).read_text(encoding="utf-8")
        except OSError:
            pass
    handoff = extract_last_handoff(text)
    if handoff:
        return handoff

    worker_handoff_json = card.get("worker_handoff_json")
    if worker_handoff_json:
        try:
            return _valid_handoff_payload(json.loads(worker_handoff_json))
        except json.JSONDecodeError:
            pass

    worker_handoff_path = card.get("worker_handoff_block_path")
    if worker_handoff_path:
        try:
            return extract_last_handoff(Path(worker_handoff_path).read_text(encoding="utf-8"))
        except OSError:
            pass
    return None


handoff_for = _handoff_for


def _artifact_text(card: Dict[str, Any]) -> str:
    text = card.get("result_log") or ""
    full_path = card.get("result_log_full_path")
    if full_path:
        try:
            text = Path(full_path).read_text(encoding="utf-8")
        except OSError:
            pass
    return text


def _artifact_excerpt(card: Dict[str, Any], max_chars: int = 16000) -> str:
    text = _artifact_text(card).strip()
    if not text:
        return "(no artifact text recorded)"
    if len(text) <= max_chars:
        return text
    omitted = len(text) - max_chars
    return f"{text[:max_chars].rstrip()}\n\n[truncated {omitted} chars]"


def _format_handoff(handoff: Optional[Dict[str, Any]]) -> str:
    if not handoff:
        return "(no valid TASK_HANDOFF_V1 block found)"
    return json.dumps(handoff, ensure_ascii=False, indent=2)


def parse_refs(card: Dict[str, Any]) -> Dict[str, Any]:
    raw = card.get("refs")
    if not raw:
        return {}
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return payload if isinstance(payload, dict) else {}


def card_chain_id(card: Dict[str, Any]) -> Optional[str]:
    refs = parse_refs(card)
    if refs.get("chain_id"):
        return str(refs["chain_id"])
    match = re.match(r"\[[ABC]'?:(.*?)\]", card.get("title") or "")
    return match.group(1) if match else None


def card_chain_round(card: Dict[str, Any]) -> int:
    refs = parse_refs(card)
    try:
        return int(refs.get("chain_round") or 1)
    except (TypeError, ValueError):
        return 1


def filter_children_for_chain(
    children: List[Dict[str, Any]],
    chain_id: Optional[str],
) -> tuple[Optional[str], List[Dict[str, Any]], Optional[str]]:
    known = sorted({cid for cid in (card_chain_id(child) for child in children) if cid})
    if chain_id:
        return chain_id, [child for child in children if card_chain_id(child) == chain_id], None
    if len(known) == 1:
        selected = known[0]
        return selected, [child for child in children if card_chain_id(child) == selected], None
    if len(known) > 1:
        return None, [], f"multiple active chains found: {', '.join(known)}; pass --chain"
    return None, children, None


def _chain_refs(
    chain_id: Optional[str],
    role: str,
    round_no: int = 1,
    workdir: Optional[str] = None,
    extra: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    if not chain_id and not workdir:
        return None
    refs = {"chain_id": chain_id, "chain_role": role, "chain_round": round_no}
    if workdir:
        refs["workdir"] = workdir
    if extra:
        refs.update(extra)
    return refs


def card_workdir(card: Dict[str, Any]) -> Optional[str]:
    refs = parse_refs(card)
    workdir = refs.get("workdir")
    return str(workdir) if workdir else None


def card_review_mode(card: Dict[str, Any]) -> Optional[str]:
    refs = parse_refs(card)
    review_mode = refs.get("review_mode")
    return str(review_mode) if review_mode else None


def first_review_mode(*cards: Optional[Dict[str, Any]]) -> Optional[str]:
    for card in cards:
        if not card:
            continue
        review_mode = card_review_mode(card)
        if review_mode:
            return review_mode
    return None


def _extract_initial_a_spec(parent: Dict[str, Any]) -> Optional[str]:
    match = A_SPEC_RE.search(parent.get("spec") or "")
    return match.group(1).strip() if match else None


extract_initial_a_spec = _extract_initial_a_spec


def _validation_contract(parent: Dict[str, Any]) -> str:
    spec = parent.get("spec") or ""
    idx = spec.lower().find("validation contract")
    return spec[idx:].strip() if idx >= 0 else "Validation Contract: use the parent card requirements."


def _role_spec(bootstrap: str, body: str) -> str:
    return f"{bootstrap}\n\n{body}"


def _needs_human(reason: str, parent_id: int, source_card_id: Optional[int] = None) -> Action:
    return Action(kind="needs_human", reason=reason, parent_id=parent_id, source_card_id=source_card_id)


def _review_signal_text(parent: Dict[str, Any], impl: Dict[str, Any], handoff: Optional[Dict[str, Any]], chain_id: Optional[str]) -> str:
    parts: List[str] = [
        str(parent.get("title") or ""),
        str(parent.get("spec") or ""),
        str(impl.get("title") or ""),
        str(chain_id or ""),
        json.dumps(parse_refs(impl), ensure_ascii=False, sort_keys=True),
    ]
    if handoff:
        for key in ("changed_files", "validation_contract", "commands", "next_recommendation", "summary", "result_summary"):
            value = handoff.get(key)
            if value is not None:
                parts.append(json.dumps(value, ensure_ascii=False, sort_keys=True) if not isinstance(value, str) else value)
    return "\n".join(parts).lower()


def _signal_reasons(text: str, signals: tuple[str, ...], prefix: str) -> List[str]:
    reasons = []
    for signal in signals:
        if signal.lower() in text:
            reasons.append(f"{prefix}:{signal}")
    return reasons


def _changed_files_from_handoff(handoff: Optional[Dict[str, Any]]) -> List[str]:
    if not handoff:
        return []
    files = handoff.get("changed_files") or []
    return [str(path) for path in files] if isinstance(files, list) else []


def _docs_or_tests_only(paths: List[str]) -> bool:
    return bool(paths) and all(
        any(token in path.lower() for token in ("docs/", "readme", "test", ".md"))
        for path in paths
    )


def select_review_dispatch(
    parent: Dict[str, Any],
    impl: Dict[str, Any],
    handoff: Optional[Dict[str, Any]],
    chain_id: Optional[str],
    mode_override: Optional[str] = None,
) -> Dict[str, Any]:
    policy = (mode_override or os.environ.get(REVIEW_MODE_ENV) or DEFAULT_REVIEW_MODE).strip().lower()
    if policy == REVIEW_FORCE_OPUS:
        return {"dispatch_mode": REVIEW_DISPATCH, "model": "opus", "risk": "override", "policy": policy, "reasons": ["override:always-opus"]}
    if policy == REVIEW_FORCE_GEMINI_FLASH:
        return {"dispatch_mode": LIGHT_REVIEW_DISPATCH, "model": "gemini", "risk": "override", "policy": policy, "reasons": ["override:always-gemini-flash"]}
    if policy == REVIEW_FORCE_GEMINI_FLASH_LITE:
        return {"dispatch_mode": BUDGET_REVIEW_DISPATCH, "model": "gemini", "risk": "override", "policy": policy, "reasons": ["override:always-gemini-flash-lite"]}

    if not handoff:
        return {"dispatch_mode": REVIEW_DISPATCH, "model": "opus", "risk": "high", "policy": policy, "reasons": ["missing_handoff"]}

    text = _review_signal_text(parent, impl, handoff, chain_id)
    changed_files = _changed_files_from_handoff(handoff)
    docs_or_tests_only = _docs_or_tests_only(changed_files)
    high_reasons = []
    for path in changed_files:
        lowered = path.lower()
        for signal in CORE_REVIEW_FILES:
            if signal in lowered:
                high_reasons.append(f"high:file:{signal}")
    high_reasons.extend(_signal_reasons(text, HIGH_RISK_REVIEW_PHRASES, "high"))
    if not docs_or_tests_only:
        high_reasons.extend(_signal_reasons(text, INFRA_RISK_REVIEW_KEYWORDS, "high"))
    if high_reasons:
        return {"dispatch_mode": REVIEW_DISPATCH, "model": "opus", "risk": "high", "policy": policy, "reasons": sorted(set(high_reasons))}

    low_reasons = _signal_reasons(text, LOW_RISK_REVIEW_SIGNALS, "low")
    if docs_or_tests_only:
        low_reasons.append("low:test_docs_only_files")
    if low_reasons:
        return {"dispatch_mode": LIGHT_REVIEW_DISPATCH, "model": "gemini", "risk": "low", "policy": policy, "reasons": sorted(set(low_reasons))}

    if policy == REVIEW_AUTO_GEMINI_DEFAULT:
        return {"dispatch_mode": LIGHT_REVIEW_DISPATCH, "model": "gemini", "risk": "medium", "policy": policy, "reasons": ["default:gemini_flash"]}

    return {"dispatch_mode": REVIEW_DISPATCH, "model": "opus", "risk": "high", "policy": policy, "reasons": ["no_low_risk_signal"]}


def start_chain(
    reader: HubReader,
    client: TaskCardClient,
    parent_id: int,
    chain_title: str,
    chain_id: Optional[str],
    a_spec: str,
    dispatch_mode: str,
    dry_run: bool,
    workdir: Optional[str] = None,
    review_mode: Optional[str] = None,
) -> Action:
    parent = reader.get_card(parent_id)
    if parent is None:
        return _needs_human(f"parent card #{parent_id} not found", parent_id)
    final_chain_id = chain_id or slugify_chain_id(chain_title)
    action = Action(
        kind="create_card",
        phase="implementation",
        title=f"[A:{final_chain_id}] {chain_title}",
        spec=_role_spec(A_BOOTSTRAP, a_spec),
        model=parent.get("suggested_model") or "codex",
        dispatch_mode=dispatch_mode,
        parent_id=parent_id,
        depends_on=[],
        chain_id=final_chain_id,
        refs=_chain_refs(final_chain_id, "A", 1, workdir, {"review_mode": review_mode} if review_mode else None),
    )
    if not dry_run:
        created_id = client.create(action, parent)
        action.created_card_id = created_id
        client.discuss_state(parent_id, action, created_id)
    return action


def _review_spec(parent: Dict[str, Any], impl: Dict[str, Any], handoff: Dict[str, Any]) -> str:
    body = (
        "Review the implementation handoff and concrete artifact. Do not rely on session memory.\n\n"
        f"Parent card: #{parent['id']}\n"
        f"Implementation card: #{impl['id']}\n"
        f"Commit: {handoff.get('commit') or 'not provided'}\n"
        f"Changed files: {json.dumps(handoff.get('changed_files') or [], ensure_ascii=False)}\n\n"
        "Implementation handoff:\n"
        f"{_format_handoff(handoff)}\n\n"
        "Implementation artifact excerpt:\n"
        f"{_artifact_excerpt(impl)}\n\n"
        f"{_validation_contract(parent)}\n\n"
        "Return a final TASK_HANDOFF_V1 review block with verdict pass, blocker, or needs_human. "
        "Separate blockers from nits."
    )
    return _role_spec(B_BOOTSTRAP, body)


def _fix_spec(parent: Dict[str, Any], review: Dict[str, Any], handoff: Dict[str, Any]) -> str:
    blockers = handoff.get("blockers") or []
    body = (
        "Fix only the blocking review findings below, then return a TASK_HANDOFF_V1 implementation handoff.\n\n"
        f"Parent card: #{parent['id']}\n"
        f"Review card: #{review['id']}\n"
        f"Blockers: {json.dumps(blockers, ensure_ascii=False, indent=2)}\n\n"
        f"{_validation_contract(parent)}"
    )
    return _role_spec(A_FIX_BOOTSTRAP, body)


def _validation_spec(parent: Dict[str, Any], impl: Dict[str, Any], review: Dict[str, Any]) -> str:
    review_handoff = _handoff_for(review)
    body = (
        "Verify the implementation against the parent Validation Contract and reviewed artifacts.\n\n"
        f"Parent card: #{parent['id']}\n"
        f"Implementation artifact: #{impl['id']}\n"
        f"Review artifact: #{review['id']}\n\n"
        "Implementation artifact excerpt:\n"
        f"{_artifact_excerpt(impl)}\n\n"
        "Review handoff:\n"
        f"{_format_handoff(review_handoff)}\n\n"
        "Review artifact excerpt:\n"
        f"{_artifact_excerpt(review)}\n\n"
        f"{_validation_contract(parent)}\n\n"
        "Return a final TASK_HANDOFF_V1 validation block with verdict pass, fail, or needs_human."
    )
    return _role_spec(C_BOOTSTRAP, body)


def decide_next(reader: HubReader, parent_id: int, chain_id: Optional[str] = None, review_mode: Optional[str] = None) -> Action:
    parent = reader.get_card(parent_id)
    if parent is None:
        return _needs_human(f"parent card #{parent_id} not found", parent_id)

    children = reader.child_cards(parent_id)
    selected_chain_id, children, filter_error = filter_children_for_chain(children, chain_id)
    if filter_error:
        return _needs_human(filter_error, parent_id)
    for child in children:
        if child.get("status") in {"ready", "running"}:
            return Action(
                kind="noop",
                reason=f"child #{child['id']} is {child.get('status')}",
                parent_id=parent_id,
                active_card_id=child["id"],
                chain_id=selected_chain_id,
            )

    if not children:
        initial_spec = _extract_initial_a_spec(parent)
        if not initial_spec:
            return _needs_human("parent has no TASK_CHAIN_A_SPEC block", parent_id)
        return Action(
            kind="create_card",
            phase="implementation",
            title="[A] Implement task-chain step",
            spec=_role_spec(A_BOOTSTRAP, initial_spec),
            model=parent.get("suggested_model") or "codex",
            dispatch_mode=dispatch_for_chain_role("A"),
            parent_id=parent_id,
            depends_on=[],
            chain_id=selected_chain_id,
            refs=_chain_refs(selected_chain_id, "A", 1),
        )

    done_children = [child for child in children if child.get("status") == "done"]
    if not done_children:
        return _needs_human("no active child and no done child to advance from", parent_id)

    last = done_children[-1]
    handoff = _handoff_for(last)
    if not handoff:
        return _needs_human(f"child #{last['id']} is done but has no valid TASK_HANDOFF_V1 handoff", parent_id, last["id"])

    role = normalize_handoff_role(handoff.get("role"))
    verdict = normalize_handoff_verdict(handoff.get("role"), handoff.get("verdict"))

    if role == "implementation":
        if verdict != "implemented":
            return _needs_human(f"implementation card #{last['id']} verdict is {verdict}", parent_id, last["id"])
        round_no = card_chain_round(last)
        workdir = card_workdir(last)
        impl_refs = parse_refs(last)
        selected_review_mode = review_mode or impl_refs.get("review_mode")
        review_dispatch = select_review_dispatch(parent, last, handoff, selected_chain_id, selected_review_mode)
        review_refs = {
            "review_dispatch_mode": review_dispatch["dispatch_mode"],
            "review_dispatch_policy": review_dispatch["policy"],
            "review_dispatch_risk": review_dispatch["risk"],
            "review_dispatch_reasons": review_dispatch["reasons"],
        }
        if selected_review_mode:
            review_refs["review_mode"] = selected_review_mode
        return Action(
            kind="create_card",
            phase="review",
            title=f"[B:{selected_chain_id}] Review implementation #{last['id']}" if selected_chain_id else f"[B] Review implementation #{last['id']}",
            spec=_review_spec(parent, last, handoff),
            model=review_dispatch["model"],
            dispatch_mode=review_dispatch["dispatch_mode"],
            parent_id=parent_id,
            depends_on=[last["id"]],
            source_card_id=last["id"],
            chain_id=selected_chain_id,
            refs=_chain_refs(selected_chain_id, "B", round_no, workdir, review_refs),
        )

    if role == "review":
        reviewed_id = handoff.get("reviewed_card_id")
        impl = next((child for child in done_children if child["id"] == reviewed_id), done_children[-2] if len(done_children) > 1 else last)
        workdir = card_workdir(last) or card_workdir(impl)
        if verdict == "pass":
            round_no = card_chain_round(last)
            return Action(
                kind="create_card",
                phase="validation",
                title=f"[C:{selected_chain_id}] Verify implementation #{impl['id']}" if selected_chain_id else f"[C] Verify implementation #{impl['id']}",
                spec=_validation_spec(parent, impl, last),
                model="codex",
                dispatch_mode=dispatch_for_chain_role("C"),
                parent_id=parent_id,
                depends_on=[last["id"]],
                source_card_id=last["id"],
                chain_id=selected_chain_id,
                refs=_chain_refs(selected_chain_id, "C", round_no, workdir),
            )
        if verdict == "blocker":
            round_no = card_chain_round(last) + 1
            propagated_review_mode = first_review_mode(impl, last)
            refs_extra = {"review_mode": propagated_review_mode} if propagated_review_mode else None
            return Action(
                kind="create_card",
                phase="fix",
                title=f"[A':{selected_chain_id}] Fix blockers from review #{last['id']}" if selected_chain_id else f"[A'] Fix blockers from review #{last['id']}",
                spec=_fix_spec(parent, last, handoff),
                model="codex",
                dispatch_mode=dispatch_for_chain_role("A_FIX"),
                parent_id=parent_id,
                depends_on=[last["id"]],
                source_card_id=last["id"],
                chain_id=selected_chain_id,
                refs=_chain_refs(selected_chain_id, "A_FIX", round_no, workdir, refs_extra),
            )
        return _needs_human(f"review card #{last['id']} verdict is {verdict}", parent_id, last["id"])

    if role == "validation":
        workdir = card_workdir(last)
        if verdict == "pass":
            return Action(kind="complete", reason=f"validation card #{last['id']} passed", parent_id=parent_id, source_card_id=last["id"], chain_id=selected_chain_id)
        if verdict == "fail":
            round_no = card_chain_round(last) + 1
            validated_id = handoff.get("validated_card_id")
            impl = next((child for child in done_children if child["id"] == validated_id), None)
            propagated_review_mode = first_review_mode(impl, last)
            refs_extra = {"review_mode": propagated_review_mode} if propagated_review_mode else None
            return Action(
                kind="create_card",
                phase="fix",
                title=f"[A':{selected_chain_id}] Fix validation failures from #{last['id']}" if selected_chain_id else f"[A'] Fix validation failures from #{last['id']}",
                spec=_fix_spec(parent, last, handoff),
                model="codex",
                dispatch_mode=dispatch_for_chain_role("A_FIX"),
                parent_id=parent_id,
                depends_on=[last["id"]],
                source_card_id=last["id"],
                chain_id=selected_chain_id,
                refs=_chain_refs(selected_chain_id, "A_FIX", round_no, workdir, refs_extra),
            )
        return _needs_human(f"validation card #{last['id']} verdict is {verdict}", parent_id, last["id"])

    return _needs_human(f"child #{last['id']} has unsupported handoff role {role!r}", parent_id, last["id"])


def run_advance(
    parent_id: int,
    dry_run: bool,
    hub_db: Path,
    as_json: bool,
    chain_id: Optional[str] = None,
    review_mode: Optional[str] = None,
) -> int:
    reader = HubReader(hub_db)
    action = decide_next(reader, parent_id, chain_id=chain_id, review_mode=review_mode)
    parent = reader.get_card(parent_id)
    created_id: Optional[int] = None
    if not dry_run and action.kind == "create_card":
        if parent is None:
            print(f"parent card #{parent_id} not found", file=sys.stderr)
            return 1
        client = TaskCardClient()
        created_id = client.create(action, parent)
        client.discuss_state(parent_id, action, created_id)
    elif not dry_run and action.kind in {"needs_human", "complete", "noop"}:
        if action.kind == "needs_human" and action.source_card_id is not None:
            source = reader.get_card(action.source_card_id)
            conn = sqlite3.connect(hub_db)
            try:
                task_supervisor.record_task_chain_failure(
                    conn,
                    parent_id=parent_id,
                    source_card_id=action.source_card_id,
                    reason=action.reason,
                    artifact_text=_artifact_text(source or {}),
                )
            finally:
                conn.close()
        TaskCardClient().discuss_state(parent_id, action, None)

    payload = asdict(action)
    if created_id is not None:
        payload["created_card_id"] = created_id
    if as_json or dry_run:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        if created_id is not None:
            print(f"created_card_id={created_id} phase={action.phase}")
        else:
            print(f"{action.kind}: {action.reason}")
    return 0 if action.kind != "needs_human" else 2


def _hub_table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    return row is not None


def collect_review_dispatch_metrics(hub_db: Path, limit: int = 25) -> Dict[str, Any]:
    conn = sqlite3.connect(hub_db)
    conn.row_factory = sqlite3.Row
    try:
        if not _hub_table_exists(conn, "card_discussion"):
            return {
                "schema": "review_dispatch_metrics_v1",
                "count": 0,
                "by_mode": {},
                "by_risk": {},
                "by_policy": {},
                "decisions": [],
            }
        rows = conn.execute(
            """
            SELECT d.id AS discussion_id, d.card_id AS parent_id, d.ts, d.content,
                   p.title AS parent_title
            FROM card_discussion d
            LEFT JOIN cards p ON p.id = d.card_id
            WHERE d.author = 'task-chain'
              AND d.content LIKE '%review_dispatch%'
            ORDER BY d.id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        decisions: List[Dict[str, Any]] = []
        by_mode: Dict[str, int] = {}
        by_risk: Dict[str, int] = {}
        by_policy: Dict[str, int] = {}
        for row in rows:
            state = extract_last_state(row["content"])
            if not state or not state.get("review_dispatch"):
                continue
            review_dispatch = state["review_dispatch"]
            review_card_id = state.get("active_card_id")
            review_card: Optional[Dict[str, Any]] = None
            outcome = "unknown"
            review_card_status = "unknown"
            if review_card_id:
                card_row = conn.execute("SELECT * FROM cards WHERE id = ?", (review_card_id,)).fetchone()
                if card_row:
                    review_card = dict(card_row)
                    review_card_status = str(review_card.get("status") or "unknown")
                    handoff = _handoff_for(review_card)
                    outcome = str(handoff.get("verdict")) if handoff and handoff.get("verdict") else review_card_status
            mode = str(review_dispatch.get("dispatch_mode") or "unknown")
            risk = str(review_dispatch.get("risk") or "unknown")
            policy = str(review_dispatch.get("policy") or "unknown")
            by_mode[mode] = by_mode.get(mode, 0) + 1
            by_risk[risk] = by_risk.get(risk, 0) + 1
            by_policy[policy] = by_policy.get(policy, 0) + 1
            decisions.append(
                {
                    "discussion_id": row["discussion_id"],
                    "ts": row["ts"],
                    "parent_id": row["parent_id"],
                    "parent_title": row["parent_title"],
                    "chain_id": state.get("chain_id"),
                    "review_card_id": review_card_id,
                    "review_card_status": review_card_status,
                    "dispatch_mode": mode,
                    "policy": policy,
                    "risk": risk,
                    "reasons": review_dispatch.get("reasons") or [],
                    "outcome": outcome,
                }
            )
        return {
            "schema": "review_dispatch_metrics_v1",
            "count": len(decisions),
            "by_mode": by_mode,
            "by_risk": by_risk,
            "by_policy": by_policy,
            "decisions": decisions,
            "policy_docs": review_mode_policy_docs(),
        }
    finally:
        conn.close()


def run_review_metrics(hub_db: Path, limit: int, as_json: bool) -> int:
    report = collect_review_dispatch_metrics(hub_db, limit=limit)
    if as_json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0
    print(f"review_dispatch_decisions={report['count']}")
    for mode, count in sorted(report["by_mode"].items()):
        print(f"mode {mode}: {count}")
    for decision in report["decisions"]:
        reasons = ",".join(decision["reasons"])
        print(
            f"#{decision['parent_id']} chain={decision.get('chain_id') or '-'} "
            f"review=#{decision.get('review_card_id') or '-'} mode={decision['dispatch_mode']} "
            f"risk={decision['risk']} policy={decision['policy']} outcome={decision['outcome']} "
            f"reasons={reasons}"
        )
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Advance a task-card A/B/C chain by one deterministic step.")
    sub = parser.add_subparsers(dest="command", required=True)
    start = sub.add_parser("start")
    start.add_argument("parent_id", type=int)
    start.add_argument("chain_title")
    start.add_argument("--chain")
    start.add_argument("--a-spec", required=True)
    start.add_argument("--dispatch", default=IMPLEMENTATION_DISPATCH)
    start.add_argument("--workdir")
    start.add_argument("--review-mode", choices=[
        REVIEW_AUTO,
        REVIEW_FORCE_OPUS,
        REVIEW_FORCE_GEMINI_FLASH,
        REVIEW_FORCE_GEMINI_FLASH_LITE,
        REVIEW_AUTO_GEMINI_DEFAULT,
    ])
    start.add_argument("--dry-run", action="store_true")
    start.add_argument("--json", action="store_true")
    start.add_argument("--hub-db", type=Path, default=DEFAULT_HUB_DB)
    advance = sub.add_parser("advance")
    advance.add_argument("parent_id", type=int)
    advance.add_argument("--chain")
    advance.add_argument("--review-mode", choices=[
        REVIEW_AUTO,
        REVIEW_FORCE_OPUS,
        REVIEW_FORCE_GEMINI_FLASH,
        REVIEW_FORCE_GEMINI_FLASH_LITE,
        REVIEW_AUTO_GEMINI_DEFAULT,
    ])
    advance.add_argument("--dry-run", action="store_true")
    advance.add_argument("--json", action="store_true")
    advance.add_argument("--hub-db", type=Path, default=DEFAULT_HUB_DB)
    metrics = sub.add_parser("review-metrics")
    metrics.add_argument("--limit", type=int, default=25)
    metrics.add_argument("--json", action="store_true")
    metrics.add_argument("--hub-db", type=Path, default=DEFAULT_HUB_DB)
    args = parser.parse_args(argv)
    if args.command == "start":
        action = start_chain(
            HubReader(args.hub_db),
            TaskCardClient(),
            args.parent_id,
            args.chain_title,
            args.chain,
            args.a_spec,
            args.dispatch,
            args.dry_run,
            args.workdir,
            args.review_mode,
        )
        if args.json or args.dry_run:
            print(json.dumps(asdict(action), ensure_ascii=False, indent=2))
        else:
            if action.created_card_id is not None:
                print(f"created_card_id={action.created_card_id} phase={action.phase}")
            else:
                print(f"{action.kind}: {action.reason}" if action.reason else f"{action.kind}: {action.chain_id}")
        return 0 if action.kind != "needs_human" else 2
    if args.command == "advance":
        return run_advance(args.parent_id, args.dry_run, args.hub_db, args.json, args.chain, args.review_mode)
    if args.command == "review-metrics":
        return run_review_metrics(args.hub_db, args.limit, args.json)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
