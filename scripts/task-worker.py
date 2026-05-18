#!/usr/bin/env python3
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from contextlib import closing
from pathlib import Path
from datetime import datetime, timedelta

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
AGENT_BOARD_CLI = SCRIPT_DIR / "agent-board.py"
TASK_CARD_COMMAND = [sys.executable, str(AGENT_BOARD_CLI), "task-card"]
TASK_CHAIN_COMMAND = [sys.executable, str(AGENT_BOARD_CLI), "task-chain"]
ROADMAP_RUNNER = SCRIPT_DIR / "roadmap-runner.py"
LOG_DIR = Path.home() / ".config/task-dispatch/worker-logs"
HEARTBEAT_INTERVAL_SECONDS = 60
WORKER_TIMEOUT_SECONDS = 5400
CLAUDE_HANDOFF_GRACE_SECONDS = 10
HUB_MODE_LOCK_TTL_SECONDS = WORKER_TIMEOUT_SECONDS
HUB_MODE_LOCK_HEARTBEAT_SECONDS = HEARTBEAT_INTERVAL_SECONDS
HUB_MODE_LOCK_WAIT_TIMEOUT_SECONDS = WORKER_TIMEOUT_SECONDS
HUB_MODE_LOCK_WAIT_POLL_SECONDS = 5
TASK_SESSION_PATH = Path.home() / ".config/task-dispatch/task-sessions.json"
HUB_DB_PATH = Path(os.environ.get("AGENT_BOARD_HUB_DB", Path.home() / ".local" / "share" / "agent-board" / "hub.db"))
HUB_SCHEMA_PATH = Path(os.environ.get("AGENT_BOARD_HUB_SCHEMA", REPO_ROOT / "schema" / "hub-schema.sql"))
SOURCE_NOTIFY_TARGETS: tuple[dict, ...] = ()
HANDOFF_RE = re.compile(r"\[TASK_HANDOFF_V1\]\s*(.*?)\s*\[/TASK_HANDOFF_V1\]", re.DOTALL)
JSON_FENCE_RE = re.compile(r"^```(?:json)?\s*(.*?)\s*```$", re.DOTALL | re.IGNORECASE)
AGENT_BOARD_ROOT = REPO_ROOT
if str(AGENT_BOARD_ROOT) not in sys.path:
    sys.path.insert(0, str(AGENT_BOARD_ROOT))
from agent_board.dispatch import (  # noqa: E402
    CODEX_TASK_SESSION_DISPATCH_MODES,
    DISPATCH_COMMAND_MODELS,
    GEMINI_DISPATCH_MODELS,
    TASK_SESSION_MODES,
)
from agent_board.timestamps import TPE, as_tpe as _as_tpe, now_tpe as _now_tpe  # noqa: E402
from agent_board import worker_sessions as _worker_sessions  # noqa: E402
from agent_board.worker_sessions import (  # noqa: E402
    HubModeLockTimeout,
    WorkerHubModeLock,
    acquire_hub_mode_lock,
    ensure_hub_mode_session,
    ensure_task_session,
    ensure_worker_artifact_columns,
    heartbeat_hub_mode_lock,
    hub_lock_role_for_card,
    hub_mode_session_key,
    parse_card_refs,
    release_hub_mode_lock,
    reset_task_session,
    resolve_hub_role_mode,
    task_session_key,
    update_task_session_id,
)


def run_task_card(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [*TASK_CARD_COMMAND, *args],
        text=True,
        capture_output=True,
        timeout=30,
    )


def load_card(card_id: int) -> dict:
    proc = run_task_card(["show", str(card_id), "--json"])
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or proc.stdout.strip())
    return json.loads(proc.stdout)


def load_env_value(path: Path, key: str) -> str | None:
    value = os.environ.get(key)
    if value:
        return value
    if not path.exists():
        return None
    for line in path.read_text(encoding="utf-8").splitlines():
        raw_key, sep, raw_value = line.partition("=")
        if sep and raw_key.strip() == key:
            return raw_value.strip().strip('"').strip("'")
    return None


def resolve_source_notification_target(source_channel: object, targets: tuple[dict, ...] = SOURCE_NOTIFY_TARGETS) -> tuple[str, dict] | None:
    source = str(source_channel or "").strip()
    if not source:
        return None
    for target in targets:
        config_path = Path(target["config_path"])
        if not config_path.exists():
            continue
        try:
            config = json.loads(config_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            continue
        channels = config.get("channels")
        if not isinstance(channels, dict):
            continue
        if source in channels:
            return source, target
        for channel_id, cfg in channels.items():
            if isinstance(cfg, dict) and str(cfg.get("name") or "") == source:
                return str(channel_id), target
    return None


def compact_source_notification_summary(status: str, summary: str) -> str:
    text = " ".join(str(summary or "").split())
    if status == "done" and ("[TASK_HANDOFF_V1]" in text or "TASK_HANDOFF_V1" in text):
        return "handoff captured on task card"
    if not text:
        return "no summary"
    return text[:220]


def notify_source_channel(card: dict, status: str, summary: str, targets: tuple[dict, ...] = SOURCE_NOTIFY_TARGETS) -> bool:
    resolved = resolve_source_notification_target(card.get("source_channel"), targets)
    if resolved is None:
        return False
    channel_id, target = resolved
    token = load_env_value(Path(target["env_path"]), str(target["token_env"]))
    if not token:
        return False

    title = str(card.get("title") or card.get("spec") or "").splitlines()[0][:160]
    text = "\n".join([
        f"Task #{card.get('id')} {status}",
        title,
        compact_source_notification_summary(status, summary),
    ])
    payload = json.dumps({"chat_id": channel_id, "text": text}).encode("utf-8")
    req = urllib.request.Request(
        f"{str(target['base_url']).rstrip('/')}/reply",
        data=payload,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read())
            return bool(body.get("ok"))
    except (OSError, urllib.error.HTTPError, json.JSONDecodeError):
        return False


def open_hub_db():
    return _worker_sessions.open_hub_db(HUB_DB_PATH, HUB_SCHEMA_PATH)


def update_hub_provider_session_id(conn, session_key: str, session_id: str | None, now: datetime | None = None) -> None:
    return _worker_sessions.update_hub_provider_session_id(conn, session_key, session_id, now or _now_tpe())


def ensure_hub_provider_session(conn, card: dict, now: datetime | None = None) -> dict:
    return _worker_sessions.ensure_hub_provider_session(conn, card, now or _now_tpe())


def reset_hub_provider_session(conn, session_key: str, run_id: str, card_id: int, now: datetime | None = None) -> dict:
    return _worker_sessions.reset_hub_provider_session(conn, session_key, run_id, card_id, now or _now_tpe())


def acquire_worker_hub_mode_lock(
    card_id: int,
    lease_id: str,
    card: dict,
    log,
    now: datetime | None = None,
    wait_timeout_seconds: float | None = None,
    wait_poll_seconds: float | None = None,
) -> WorkerHubModeLock | None:
    return _worker_sessions.acquire_worker_hub_mode_lock(
        card_id,
        lease_id,
        card,
        log,
        now or _now_tpe(),
        HUB_MODE_LOCK_WAIT_TIMEOUT_SECONDS if wait_timeout_seconds is None else wait_timeout_seconds,
        HUB_MODE_LOCK_WAIT_POLL_SECONDS if wait_poll_seconds is None else wait_poll_seconds,
        open_db=open_hub_db,
        heartbeat_seconds=HUB_MODE_LOCK_HEARTBEAT_SECONDS,
    )


def build_prompt(card: dict) -> str:
    spec = card.get("spec") or card.get("title") or ""
    context = card.get("context") or ""
    acceptance = card.get("acceptance") or ""
    return "\n\n".join(part for part in [spec, context, acceptance] if part)


def executor_cwd(card: dict) -> Path | None:
    workdir = parse_card_refs(card).get("workdir")
    if not workdir:
        return None
    path = Path(str(workdir)).expanduser()
    if not path.is_absolute():
        raise ValueError(f"workdir must be absolute: {workdir}")
    if not path.exists() or not path.is_dir():
        raise ValueError(f"workdir does not exist or is not a directory: {workdir}")
    return path


def build_auto_advance_command(card: dict, status: str) -> list[str] | None:
    if status != "done":
        return None
    parent_id = card.get("parent_id")
    if not parent_id:
        return None
    chain_id = parse_card_refs(card).get("chain_id")
    if not chain_id:
        return None
    return [
        *TASK_CHAIN_COMMAND,
        "advance",
        str(parent_id),
        "--chain",
        str(chain_id),
    ]


def auto_advance_chain(card: dict, status: str) -> subprocess.CompletedProcess[str] | None:
    cmd = build_auto_advance_command(card, status)
    if not cmd:
        return None
    cmd = [*cmd, "--json"]
    return subprocess.run(cmd, text=True, capture_output=True, timeout=120)


def _json_payload_from_proc(proc: subprocess.CompletedProcess[str]) -> dict | None:
    try:
        payload = json.loads(proc.stdout or "{}")
    except json.JSONDecodeError:
        return None
    return payload if isinstance(payload, dict) else None


def build_roadmap_advance_command(card: dict, task_chain_result: subprocess.CompletedProcess[str]) -> list[str] | None:
    payload = _json_payload_from_proc(task_chain_result)
    if not payload or payload.get("kind") != "complete":
        return None
    chain_id = payload.get("chain_id") or parse_card_refs(card).get("chain_id")
    if not chain_id:
        return None
    source_card_id = payload.get("source_card_id") or card.get("id")
    cmd = [
        sys.executable,
        str(ROADMAP_RUNNER),
        "advance",
        "--chain-id",
        str(chain_id),
        "--json",
        "--hub-db",
        str(HUB_DB_PATH),
        "--schema",
        str(HUB_SCHEMA_PATH),
    ]
    if source_card_id is not None:
        cmd.extend(["--source-card", str(source_card_id)])
    return cmd


def auto_advance_roadmap(card: dict, task_chain_result: subprocess.CompletedProcess[str] | None) -> subprocess.CompletedProcess[str] | None:
    if task_chain_result is None or task_chain_result.returncode not in {0, 2}:
        return None
    cmd = build_roadmap_advance_command(card, task_chain_result)
    if not cmd:
        return None
    return subprocess.run(cmd, text=True, capture_output=True, timeout=120)


def roadmap_advance_is_controlled(proc: subprocess.CompletedProcess[str]) -> bool:
    payload = _json_payload_from_proc(proc)
    outcome = payload.get("outcome") if payload else None
    if proc.returncode == 0 and outcome in {
        "started_next_slice",
        "completed_roadmap",
        "noop_not_roadmap_chain",
        "noop_paused",
        "noop_max_advance_guard",
    }:
        return True
    return proc.returncode == 2 and outcome == "needs_human"


def build_task_session_command(card: dict, session: dict) -> list[str]:
    prompt = build_prompt(card)
    provider = session.get("provider")
    model = session.get("model")
    session_id = session.get("session_id")
    if provider == "claude":
        if not session_id:
            raise ValueError("claude task session missing session_id")
        if session.get("_new_session"):
            return ["claude", "--model", model, "--session-id", session_id, "--print", prompt]
        return ["claude", "--model", model, "--resume", session_id, "--print", prompt]
    if provider == "codex":
        base = ["codex", "exec"]
        if session_id:
            base.extend(["resume", session_id])
        base.extend([
            "--skip-git-repo-check",
            "--dangerously-bypass-approvals-and-sandbox",
            "--json",
            "-m",
            model,
            prompt,
        ])
        return base
    raise ValueError(f"unsupported task session provider: {provider}")


def session_metadata_from_command(card: dict, cmd: list[str]) -> dict:
    mode = card.get("dispatch_mode")
    if cmd[:1] == ["codex"]:
        model = None
        if "-m" in cmd and cmd.index("-m") + 1 < len(cmd):
            model = cmd[cmd.index("-m") + 1]
        return {"provider": "codex", "model": model, "session_id": None}
    if cmd[:1] == ["claude"]:
        model = None
        if "--model" in cmd and cmd.index("--model") + 1 < len(cmd):
            model = cmd[cmd.index("--model") + 1]
        return {"provider": "claude", "model": model, "session_id": claude_session_id_from_command(cmd)}
    if mode in TASK_SESSION_MODES:
        return dict(TASK_SESSION_MODES[mode])
    return {}


def extract_codex_thread_id(output: str) -> str | None:
    for line in output.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict):
            continue
        if event.get("type") == "thread.started" and event.get("thread_id"):
            return str(event["thread_id"])
    return None


def extract_codex_agent_text(output: str) -> str | None:
    text = None
    for line in output.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict):
            continue
        item = event.get("item") if isinstance(event, dict) else None
        if isinstance(item, dict) and item.get("type") == "agent_message" and item.get("text"):
            text = str(item["text"])
    return text


def strip_json_fence(text: str) -> str:
    match = JSON_FENCE_RE.match(text.strip())
    if match:
        return match.group(1).strip()
    return text.strip()


def extract_last_task_handoff_block(text: str | None) -> tuple[str | None, dict | None, str, str | None]:
    if not text:
        return None, None, "missing", None
    matches = HANDOFF_RE.findall(text)
    if not matches:
        if "[TASK_HANDOFF_V1]" in text:
            return None, None, "invalid", "TASK_HANDOFF_V1 block is not closed"
        return None, None, "missing", None
    raw_json = matches[-1].strip()
    block = f"[TASK_HANDOFF_V1]\n{raw_json}\n[/TASK_HANDOFF_V1]"
    try:
        payload = json.loads(strip_json_fence(raw_json))
    except json.JSONDecodeError as exc:
        return block, None, "invalid", f"handoff JSON invalid: {exc}"
    if not isinstance(payload, dict):
        return block, None, "invalid", "handoff JSON must be an object"
    if payload.get("schema") != "task_handoff_v1":
        return block, payload, "invalid", "handoff schema must be task_handoff_v1"
    if not payload.get("role") or not payload.get("verdict"):
        return block, payload, "invalid", "handoff must include role and verdict"
    return block, payload, "valid", None


def extract_claude_assistant_text_from_transcript_path(path: Path, min_offset: int = 0) -> str | None:
    text = path.read_text(encoding="utf-8")
    if min_offset > 0:
        text = text[min_offset:]
    assistant_text = None
    for line in text.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        message = event.get("message") or {}
        if message.get("role") != "assistant":
            continue
        content = message.get("content") or []
        parts = [
            part.get("text", "")
            for part in content
            if isinstance(part, dict) and part.get("type") == "text"
        ]
        if parts:
            assistant_text = "\n".join(parts)
    return assistant_text


def _artifact_path(card_id: object, lease_id: str, suffix: str) -> Path:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    safe_lease = re.sub(r"[^A-Za-z0-9_.-]+", "-", str(lease_id))
    return LOG_DIR / f"{card_id}-{safe_lease}.{suffix}"


def _write_artifact_text(path: Path, text: str) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return str(path)


def build_artifact_result_summary(status: str, artifact: dict, fallback: str = "") -> str:
    parts = [f"worker {status}"]
    handoff_status = artifact.get("handoff_status")
    if handoff_status:
        parts.append(f"handoff={handoff_status}")
    payload = artifact.get("handoff_payload") if isinstance(artifact.get("handoff_payload"), dict) else {}
    if payload.get("role"):
        parts.append(f"role={payload['role']}")
    if payload.get("verdict"):
        parts.append(f"verdict={payload['verdict']}")
    if artifact.get("thread_id"):
        parts.append(f"thread_id={artifact['thread_id']}")
    if artifact.get("handoff_error"):
        parts.append(f"error={str(artifact['handoff_error'])[:120]}")
    if not payload and fallback:
        compact = " ".join(str(fallback).split())[:160]
        if compact and "TASK_HANDOFF_V1" not in compact:
            parts.append(compact)
    if artifact.get("log_path"):
        parts.append(f"log={Path(str(artifact['log_path'])).name}")
    return "; ".join(parts)[:500]


def capture_worker_artifacts(
    card: dict,
    lease_id: str,
    proc: subprocess.CompletedProcess[str],
    log_path: Path,
    cmd: list[str],
    session: dict | None = None,
    transcript_path: Path | None = None,
    transcript_baseline_size: int = 0,
) -> dict:
    session = session or {}
    card_id = card.get("id")
    stdout = proc.stdout or ""
    stderr = proc.stderr or ""
    provider = session.get("provider")
    if provider is None:
        if cmd[:1] == ["codex"]:
            provider = "codex"
        elif cmd[:1] == ["claude"]:
            provider = "claude"

    stdout_path = _write_artifact_text(_artifact_path(card_id, lease_id, "stdout.txt"), stdout)
    stderr_path = _write_artifact_text(_artifact_path(card_id, lease_id, "stderr.txt"), stderr)
    jsonl_path = None
    thread_id = None
    if provider == "codex":
        jsonl_path = _write_artifact_text(_artifact_path(card_id, lease_id, "codex.jsonl"), stdout)
        thread_id = extract_codex_thread_id(stdout)
        final_text = extract_codex_agent_text(stdout)
    elif provider == "claude":
        if transcript_path is None and session.get("session_id"):
            transcript_path = find_claude_transcript_path(str(session["session_id"]))
            transcript_baseline_size = 0
        if transcript_path:
            final_text = extract_claude_assistant_text_from_transcript_path(
                transcript_path,
                min_offset=transcript_baseline_size,
            )
        else:
            final_text = stdout.strip() or None
    else:
        final_text = stdout.strip() or None

    handoff_source = final_text or stdout
    block, payload, handoff_status, handoff_error = extract_last_task_handoff_block(handoff_source)
    final_path = None
    if final_text is not None:
        final_path = _write_artifact_text(_artifact_path(card_id, lease_id, "final.txt"), final_text)
    handoff_path = None
    if block:
        handoff_path = _write_artifact_text(_artifact_path(card_id, lease_id, "handoff.txt"), block)

    artifact = {
        "card_id": card_id,
        "lease_id": lease_id,
        "provider": provider,
        "model": session.get("model"),
        "thread_id": thread_id,
        "log_path": str(log_path),
        "stdout_path": stdout_path,
        "stderr_path": stderr_path,
        "jsonl_path": jsonl_path,
        "transcript_path": str(transcript_path) if transcript_path else None,
        "transcript_baseline_offset": transcript_baseline_size if transcript_path else None,
        "final_assistant_text": final_text,
        "final_assistant_message_path": final_path,
        "handoff_block_path": handoff_path,
        "handoff_status": handoff_status,
        "handoff_payload": payload,
        "handoff_error": handoff_error,
    }
    artifact["result_summary"] = build_artifact_result_summary(
        "completed" if proc.returncode == 0 else f"exited {proc.returncode}",
        artifact,
        final_text or stdout or stderr,
    )
    return artifact


def persist_worker_artifacts(card_id: int, lease_id: str, artifact: dict) -> None:
    payload = artifact.get("handoff_payload") if isinstance(artifact.get("handoff_payload"), dict) else None
    with closing(open_hub_db()) as conn:
        conn.execute(
            """
            UPDATE worker_runs
            SET log_path = ?,
                transcript_path = ?,
                stdout_path = ?,
                stderr_path = ?,
                jsonl_path = ?,
                final_assistant_message_path = ?,
                handoff_block_path = ?,
                provider_thread_id = ?,
                transcript_baseline_offset = ?,
                handoff_status = ?,
                handoff_role = ?,
                handoff_verdict = ?,
                handoff_json = ?,
                handoff_error = ?,
                result_summary = ?,
                updated_at = ?
            WHERE card_id = ? AND lease_id = ?
            """,
            (
                artifact.get("log_path"),
                artifact.get("transcript_path"),
                artifact.get("stdout_path"),
                artifact.get("stderr_path"),
                artifact.get("jsonl_path"),
                artifact.get("final_assistant_message_path"),
                artifact.get("handoff_block_path"),
                artifact.get("thread_id"),
                artifact.get("transcript_baseline_offset"),
                artifact.get("handoff_status"),
                payload.get("role") if payload else None,
                payload.get("verdict") if payload else None,
                json.dumps(payload, ensure_ascii=False, sort_keys=True) if payload else None,
                artifact.get("handoff_error"),
                artifact.get("result_summary"),
                _now_tpe().isoformat(timespec="seconds"),
                card_id,
                lease_id,
            ),
        )
        conn.commit()


def record_worker_run_execution_metadata(card_id: int, lease_id: str, card: dict, session_key: str) -> None:
    role = hub_lock_role_for_card(card)
    if role is None:
        return
    refs = parse_card_refs(card)
    with closing(open_hub_db()) as conn:
        role_mode = resolve_hub_role_mode(conn, role)
        conn.execute(
            """
            UPDATE worker_runs
            SET role = ?,
                mode_name = ?,
                project_slug = ?,
                chain_id = ?,
                parent_id = ?,
                session_key = ?,
                provider = ?,
                model = ?,
                updated_at = ?
            WHERE card_id = ? AND lease_id = ?
            """,
            (
                role,
                role_mode["mode_name"],
                card.get("project_slug"),
                refs.get("chain_id"),
                card.get("parent_id"),
                session_key,
                role_mode["provider"],
                role_mode["model"],
                _now_tpe().isoformat(timespec="seconds"),
                card_id,
                lease_id,
            ),
        )
        conn.commit()


def claude_session_id_from_command(cmd: list[str]) -> str | None:
    for flag in ("--session-id", "--resume"):
        if flag in cmd:
            index = cmd.index(flag)
            if index + 1 < len(cmd):
                return cmd[index + 1]
    return None


def find_claude_transcript_path(session_id: str) -> Path | None:
    projects = Path(os.environ.get("AGENT_BOARD_TRANSCRIPTS_DIR", Path.home() / ".local" / "share" / "agent-board" / "transcripts"))
    if not projects.exists():
        return None
    matches = list(projects.rglob(f"{session_id}.jsonl"))
    if not matches:
        return None
    return max(matches, key=lambda path: path.stat().st_mtime)


def extract_claude_handoff_from_transcript_path(path: Path, min_offset: int = 0) -> str | None:
    handoff = None
    text = path.read_text(encoding="utf-8")
    if min_offset > 0:
        text = text[min_offset:]
    for line in text.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        message = event.get("message") or {}
        if message.get("role") != "assistant":
            continue
        content = message.get("content") or []
        text = "\n".join(
            part.get("text", "")
            for part in content
            if isinstance(part, dict) and part.get("type") == "text"
        )
        marker = "[TASK_HANDOFF_V1]"
        if marker in text:
            handoff = text[text.index(marker):].strip()
    return handoff


def extract_claude_handoff_from_transcript(session_id: str) -> str | None:
    path = find_claude_transcript_path(session_id)
    if not path:
        return None
    return extract_claude_handoff_from_transcript_path(path)


def claude_transcript_baseline(session_id: str) -> tuple[Path | None, int]:
    path = find_claude_transcript_path(session_id)
    if not path:
        return None, 0
    try:
        return path, path.stat().st_size
    except OSError:
        return path, 0


def extract_claude_handoff_after_baseline(
    session_id: str,
    baseline_path: Path | None,
    baseline_size: int,
) -> str | None:
    path = find_claude_transcript_path(session_id)
    if not path:
        return None
    min_offset = baseline_size if baseline_path and path == baseline_path else 0
    return extract_claude_handoff_from_transcript_path(path, min_offset=min_offset)


def run_claude_task_session(cmd: list[str], cwd: Path | None, timeout: int) -> subprocess.CompletedProcess[str]:
    session_id = claude_session_id_from_command(cmd)
    if not session_id:
        raise ValueError("claude task session missing command session id")

    started = time.monotonic()
    handoff_seen_at = None
    handoff = None
    baseline_path, baseline_size = claude_transcript_baseline(session_id)
    proc = subprocess.Popen(
        cmd,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=str(cwd) if cwd else None,
    )
    while True:
        if proc.poll() is not None:
            stdout, stderr = proc.communicate()
            return subprocess.CompletedProcess(cmd, proc.returncode, stdout, stderr)

        if time.monotonic() - started >= timeout:
            proc.kill()
            stdout, stderr = proc.communicate()
            raise subprocess.TimeoutExpired(cmd, timeout, output=stdout, stderr=stderr)

        maybe_handoff = extract_claude_handoff_after_baseline(session_id, baseline_path, baseline_size)
        if maybe_handoff:
            handoff = maybe_handoff
            if handoff_seen_at is None:
                handoff_seen_at = time.monotonic()
            elif time.monotonic() - handoff_seen_at >= CLAUDE_HANDOFF_GRACE_SECONDS:
                proc.terminate()
                try:
                    _stdout, stderr = proc.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    _stdout, stderr = proc.communicate()
                return subprocess.CompletedProcess(cmd, 0, handoff, stderr)

        time.sleep(2)


def is_missing_claude_session_result(proc: subprocess.CompletedProcess[str]) -> bool:
    text = f"{proc.stdout or ''}\n{proc.stderr or ''}".lower()
    return proc.returncode != 0 and "no conversation found with session id" in text


def is_missing_codex_session_result(proc: subprocess.CompletedProcess[str]) -> bool:
    text = f"{proc.stdout or ''}\n{proc.stderr or ''}".lower()
    missing_markers = (
        "no conversation found",
        "conversation not found",
        "thread not found",
        "unknown thread",
    )
    return proc.returncode != 0 and any(marker in text for marker in missing_markers)


def creates_new_codex_task_session(card: dict, cmd: list[str]) -> bool:
    return (
        card.get("dispatch_mode") in CODEX_TASK_SESSION_DISPATCH_MODES
        and len(cmd) >= 4
        and cmd[:2] == ["codex", "exec"]
        and "resume" not in cmd[:4]
        and "--json" in cmd
    )


def captures_task_session_output(card: dict) -> bool:
    return (card.get("dispatch_mode") or "inline") in TASK_SESSION_MODES


def build_executor_command(card: dict) -> list[str]:
    mode = card.get("dispatch_mode") or "inline"
    prompt = build_prompt(card)
    if mode == "codex_direct":
        return ["codex", "exec", "--full-auto", prompt]
    if mode == "gemini":
        return ["gemini", "-p", prompt]
    if mode in GEMINI_DISPATCH_MODELS:
        return ["gemini", "-m", GEMINI_DISPATCH_MODELS[mode], "-p", prompt, "--output-format", "text"]
    if mode in TASK_SESSION_MODES:
        if hub_lock_role_for_card(card):
            with closing(open_hub_db()) as conn:
                session = ensure_hub_provider_session(conn, card)
        else:
            session = ensure_task_session(TASK_SESSION_PATH, mode, session_key=task_session_key(card))
        return build_task_session_command(card, session)
    if mode in DISPATCH_COMMAND_MODELS:
        model = DISPATCH_COMMAND_MODELS[mode]
        return ["claude", "--print", "--model", model, prompt]
    raise ValueError(f"unsupported dispatch_mode: {mode}")


class Heartbeat:
    def __init__(self, card_id: int, lease_id: str):
        self.card_id = card_id
        self.lease_id = lease_id
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.started = False

    def start(self) -> None:
        self.beat()
        self.started = True
        self.thread.start()

    def stop(self) -> None:
        if not self.started:
            return
        self.stop_event.set()
        self.thread.join(timeout=5)

    def beat(self) -> None:
        run_task_card([
            "worker-heartbeat",
            str(self.card_id),
            self.lease_id,
            f"--pid={os.getpid()}",
        ])

    def _run(self) -> None:
        while not self.stop_event.wait(HEARTBEAT_INTERVAL_SECONDS):
            self.beat()


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print("usage: task-worker.py <card_id> <lease_id>", file=sys.stderr)
        return 2
    card_id = int(argv[1])
    lease_id = argv[2]
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = LOG_DIR / f"{card_id}-{lease_id}.log"
    heartbeat = Heartbeat(card_id, lease_id)
    card: dict = {}
    summary = ""
    status = "failed_retry"
    result_text = ""
    hub_lock: WorkerHubModeLock | None = None
    artifact: dict | None = None

    try:
        card = load_card(card_id)
        if card.get("status") != "running":
            raise RuntimeError(f"card is not running: {card.get('status')}")
        cwd = executor_cwd(card)
        capture_task_session_output = captures_task_session_output(card)
        with log_path.open("w", encoding="utf-8") as log:
            heartbeat.start()
            hub_lock = acquire_worker_hub_mode_lock(card_id, lease_id, card, log)
            if hub_lock is not None:
                hub_lock.start()
            cmd = build_executor_command(card)
            if hub_lock is not None:
                record_worker_run_execution_metadata(card_id, lease_id, card, hub_lock.session_key)
            capture_codex_session = creates_new_codex_task_session(card, cmd)
            log.write(f"$ {' '.join(cmd)}\n\n")
            if cwd:
                log.write(f"cwd={cwd}\n\n")
            if capture_task_session_output:
                session_metadata = session_metadata_from_command(card, cmd)
                transcript_path = None
                transcript_baseline_size = 0
                if cmd[:1] == ["claude"] and claude_session_id_from_command(cmd):
                    transcript_path, transcript_baseline_size = claude_transcript_baseline(
                        claude_session_id_from_command(cmd) or ""
                    )
                    proc = run_claude_task_session(cmd, cwd, WORKER_TIMEOUT_SECONDS)
                else:
                    proc = subprocess.run(
                        cmd,
                        text=True,
                        capture_output=True,
                        timeout=WORKER_TIMEOUT_SECONDS,
                        cwd=str(cwd) if cwd else None,
                    )
                mode = card.get("dispatch_mode") or "inline"
                session_provider = TASK_SESSION_MODES.get(mode, {}).get("provider")
                missing_provider_session = (
                    session_provider == "claude" and is_missing_claude_session_result(proc)
                ) or (
                    session_provider == "codex" and "resume" in cmd[:4] and is_missing_codex_session_result(proc)
                )
                if missing_provider_session and mode in TASK_SESSION_MODES:
                    log.write(f"\n[task-worker] stale {session_provider} session; resetting and retrying once\n\n")
                    if hub_lock is not None:
                        with closing(open_hub_db()) as conn:
                            session = reset_hub_provider_session(conn, hub_lock.session_key, lease_id, card_id)
                    else:
                        session = reset_task_session(TASK_SESSION_PATH, mode, session_key=task_session_key(card))
                    cmd = build_task_session_command(card, session)
                    if hub_lock is not None:
                        record_worker_run_execution_metadata(card_id, lease_id, card, hub_lock.session_key)
                    session_metadata = session_metadata_from_command(card, cmd)
                    transcript_path = None
                    transcript_baseline_size = 0
                    log.write(f"$ {' '.join(cmd)}\n\n")
                    if cmd[:1] == ["claude"] and claude_session_id_from_command(cmd):
                        transcript_path, transcript_baseline_size = claude_transcript_baseline(
                            claude_session_id_from_command(cmd) or ""
                        )
                        proc = run_claude_task_session(cmd, cwd, WORKER_TIMEOUT_SECONDS)
                    else:
                        proc = subprocess.run(
                            cmd,
                            text=True,
                            capture_output=True,
                            timeout=WORKER_TIMEOUT_SECONDS,
                            cwd=str(cwd) if cwd else None,
                        )
                if proc.stdout:
                    log.write(proc.stdout)
                if proc.stderr:
                    log.write(proc.stderr)
                artifact = capture_worker_artifacts(
                    card=card,
                    lease_id=lease_id,
                    proc=proc,
                    log_path=log_path,
                    cmd=cmd,
                    session=session_metadata,
                    transcript_path=transcript_path,
                    transcript_baseline_size=transcript_baseline_size,
                )
                persist_worker_artifacts(card_id, lease_id, artifact)
                if proc.returncode == 0:
                    result_text = artifact.get("final_assistant_text") or ""
                    if card.get("dispatch_mode") in CODEX_TASK_SESSION_DISPATCH_MODES:
                        thread_id = artifact.get("thread_id")
                        if thread_id and hub_lock is not None:
                            with closing(open_hub_db()) as conn:
                                update_hub_provider_session_id(conn, hub_lock.session_key, thread_id)
                        elif thread_id and capture_codex_session:
                            update_task_session_id(
                                TASK_SESSION_PATH,
                                card["dispatch_mode"],
                                thread_id,
                                session_key=task_session_key(card),
                            )
                        elif capture_codex_session:
                            raise RuntimeError("codex task session did not emit thread_id")
            else:
                proc = subprocess.run(
                    cmd,
                    text=True,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    timeout=WORKER_TIMEOUT_SECONDS,
                    cwd=str(cwd) if cwd else None,
                )
                log.flush()
                artifact_proc = subprocess.CompletedProcess(
                    cmd,
                    proc.returncode,
                    log_path.read_text(encoding="utf-8"),
                    "",
                )
                artifact = capture_worker_artifacts(
                    card=card,
                    lease_id=lease_id,
                    proc=artifact_proc,
                    log_path=log_path,
                    cmd=cmd,
                )
                persist_worker_artifacts(card_id, lease_id, artifact)
        if proc.returncode == 0:
            status = "done"
            summary = (artifact or {}).get("result_summary") or result_text or f"worker completed; log={log_path}"
        else:
            summary = (artifact or {}).get("result_summary") or f"worker exited {proc.returncode}; log={log_path}"
    except subprocess.TimeoutExpired:
        summary = f"worker timed out after {WORKER_TIMEOUT_SECONDS}s; log={log_path}"
    except HubModeLockTimeout as exc:
        summary = f"{str(exc)[:300]}; log={log_path}"
    except Exception as exc:
        summary = f"worker error: {str(exc)[:300]}; log={log_path}"
    finally:
        heartbeat.stop()
        if hub_lock is not None:
            hub_lock.release()
    finish = run_task_card(["worker-finish", str(card_id), lease_id, status, summary])
    if finish.returncode != 0:
        print(finish.stderr or finish.stdout, file=sys.stderr)
        return finish.returncode
    notify_source_channel(card, status, summary)
    advance = auto_advance_chain(card, status)
    if advance and advance.returncode not in {0, 2}:
        print(advance.stderr or advance.stdout, file=sys.stderr)
    roadmap_advance = auto_advance_roadmap(card, advance)
    if roadmap_advance and not roadmap_advance_is_controlled(roadmap_advance):
        print(roadmap_advance.stderr or roadmap_advance.stdout, file=sys.stderr)
        return 1
    return 0 if status == "done" else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
