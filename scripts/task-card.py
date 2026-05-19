#!/usr/bin/env python3
"""task-card.py — 派工卡片 CRUD + Discord 同步

用法:
  task-card.py create <type> <spec> [priority] [model] [--session=<id>] [--channel=<name>] [--trigger=<text>] [--parent=<id>...] [--project=<slug>] [--dispatch=<mode>] [--status=<ready|needs_human>] [--depends=<id>...]
  task-card.py list [status]
  task-card.py update <id> <status> [result_log]
  task-card.py provenance <id>
  task-card.py ready-next          # 印出下一張 ready + deps 都 done 的卡（給 worker 用）

特點：
- fcntl.flock 保護 RMW 操作，os.replace 原子寫入
- Discord 發送/編輯失敗會明確回報並記錄 sync metadata
- 參數 + enum 驗證；token 載入用 ^anchor
- 創卡預設 status=ready（design 預設 needs_human），不傳 --dispatch 自動依 suggested_model 推斷
- 待人工 review 用 --status=needs_human 原子建卡，避免 ready-dispatch 競態
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta
from importlib import import_module
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

PENDING_PATH = Path.home() / ".config" / "task-dispatch" / "pending.json"
LOCK_PATH = Path.home() / ".config" / "task-dispatch" / ".lock"

# Hub DB is the Agent Board source of truth. pending.json is
# retained as a legacy cache/export for compatibility with older tooling.
REPO_ROOT = Path(__file__).resolve().parent.parent
HUB_DB_PATH = Path(os.environ.get("AGENT_BOARD_HUB_DB", Path.home() / ".local" / "share" / "agent-board" / "hub.db"))
HUB_SCHEMA_PATH = Path(os.environ.get("AGENT_BOARD_HUB_SCHEMA", REPO_ROOT / "schema" / "hub-schema.sql"))

AGENT_BOARD_ROOT = REPO_ROOT
if str(AGENT_BOARD_ROOT) not in sys.path:
    sys.path.insert(0, str(AGENT_BOARD_ROOT))
from agent_board.sync import (  # noqa: E402
    DISCORD_SYNC_PENDING,
)
from agent_board.dispatch import (  # noqa: E402
    VALID_DISPATCH_MODES,
    default_dispatch_for_model,
)
from agent_board import card_store  # noqa: E402
from agent_board import cache_mirror  # noqa: E402
from agent_board import discord_sync  # noqa: E402
from agent_board.hub_db import (  # noqa: E402
    add_missing_columns as _hub_add_missing_columns,
    apply_task_card_hub_migrations as _hub_apply_task_card_migrations,
    ensure_discord_sync_schema as _hub_ensure_discord_sync_schema,
    preflight_legacy_schema as _hub_preflight_legacy_schema,
    table_names as _hub_table_names,
)
from agent_board.search import (  # noqa: E402
    SearchOptions,
    format_human as _search_format_human,
    rebuild_search_index as _search_rebuild_index,
    search_cards as _search_cards,
)
from agent_board.timestamps import local_timestamp as _now_iso, tpe_timestamp  # noqa: E402

VALID_TYPES = {"pip-update", "brew-update", "npm-fix", "custom", "design"}
VALID_PRIORITIES = {"low", "normal", "urgent"}
VALID_MODELS = {"sonnet", "opus", "haiku", "codex", "gemini"}
VALID_STATUSES = {"ready", "running", "done", "failed_retry", "needs_human", "discord_sync_error"}
WORKER_ACTIVE_STATUSES = {"starting", "running"}
WORKER_TERMINAL_STATUS_BY_CARD_STATUS = {
    "done": "completed",
    "failed_retry": "failed",
    "needs_human": "failed",
}
STATUS_EMOJI = {
    "ready": "🟢",
    "running": "🟠",
    "done": "✅",
    "failed_retry": "🔄",
    "needs_human": "⚠️",
    "discord_sync_error": "🟣",
}
PROVENANCE_FIELDS = ("source_session_id", "source_channel", "trigger_context", "parent_refs")


def _discord_adapter():
    return import_module("agent_board.discord_adapter")


def card_markdown(card: Dict[str, Any]) -> str:
    return _discord_adapter().card_markdown(card)


def post_discord(text: str) -> Optional[str]:
    return _discord_adapter().post_discord(text)


def edit_discord(msg_id: str, text: str) -> bool:
    return _discord_adapter().edit_discord(msg_id, text)


def die(msg: str, code: int = 1) -> None:
    print(f"❌ {msg}", file=sys.stderr)
    sys.exit(code)


def usage(prog: str) -> str:
    return (
        f"用法: {prog} {{create|list|update|provenance|ready-next|show|project|thread|discuss|search|sync-report|sync-retry}} ...\n"
        "\n"
        "Commands:\n"
        "  create <type> <spec> [priority] [model] [--session=<id>] [--channel=<name>] [--trigger=<text>]\n"
        "         [--parent=<ref>...] [--parent-card=<id>] [--project=<slug>] [--dispatch=<mode>]\n"
        "         [--status=<ready|needs_human>] [--depends=<id>...]\n"
        "         [--context=<text>|--context-file=<path>] [--acceptance=<text>|--acceptance-file=<path>]\n"
        "         [--refs=<json>|--refs-file=<path>] [--provenance=<json>|--provenance-file=<path>]\n"
        "  list [status]\n"
        "  update <id> <status> [result_log]\n"
        "  provenance <id>\n"
        "  ready-next                  # 下一張可派工的 ready 卡 id（0 代表無）\n"
        "  claim-next [--worker-timeout-seconds=<n>]  # claim ready card and create worker lease\n"
        "  worker-heartbeat <card_id> <lease_id> [--pid=<pid>]\n"
        "  worker-finish <card_id> <lease_id> <done|failed_retry|needs_human> <summary>\n"
        "  worker-reconcile-stale [--stale-after-seconds=<n>]\n"
        "  worker-status [limit]\n"
        "  sync-report [--json] [--status=<sync_error|sync_pending|synced>] [--limit=<n>]\n"
        "  sync-retry [--dry-run] [--json] [--status=<...>] [--operation=<create|update|worker_finish>] [--max-attempts=<n>]\n"
        "  show <id> [--json]          # 從 hub.db 印單卡（--json 為機讀格式）\n"
        "  project [<slug> [--rich]]   # 列 project 卡；--rich 帶 memo + 最近 decisions（Flow 1）\n"
        "  thread <id>                 # 印 card discussion 整條 thread\n"
        "  discuss <id> <author> <type> [--session=<id>] [--refs=<json>] <content...>\n"
        "  search <query> [--json] [--status=<status>] [--type=<type>] [--project=<slug>]\n"
        "         [--parent=<id>|--parent-id=<id>] [--chain=<id>|--chain-id=<id>]\n"
        "         [--from=<date>] [--to=<date>] [--limit=<n>]\n"
        "\n"
        f"Dispatch modes: {sorted(VALID_DISPATCH_MODES)}\n"
        "  創卡預設 status=ready；design 預設 needs_human；不傳 --dispatch 自動依 suggested_model 推斷。\n"
        "  待人工 review 的卡用 `--status=needs_human` 原子建立，避免被 worker 撿走。\n"
        "  inline claim-next stdout: inline card_id=<id> moved_to=needs_human。\n"
        "  Discord sync failure is local-success: core card state is committed and sync-report shows retry candidates。\n"
        "  Agent Board source of truth 是 hub.db；pending.json 僅作 legacy cache/export。"
    )


def _hub_open_db() -> Optional[sqlite3.Connection]:
    """Open hub.db, applying schema + idempotent migrations. Return None on hard failure."""
    try:
        HUB_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(HUB_DB_PATH))
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA foreign_keys = ON")
        _hub_preflight_legacy_schema(conn)
        if HUB_SCHEMA_PATH.exists():
            conn.executescript(HUB_SCHEMA_PATH.read_text())
        _hub_apply_task_card_migrations(conn)
        _hub_ensure_discord_sync_schema(conn)
        conn.commit()
        return conn
    except Exception as e:
        print(f"⚠️ hub.db open failed: {e}", file=sys.stderr)
        return None


def sync_to_hub_db(data: Dict[str, Any]) -> None:
    try:
        cache_mirror.sync_to_hub_db(data, open_db=_hub_open_db, now_iso=_now_iso)
    except Exception as e:
        print(f"⚠️ hub.db sync failed: {e}", file=sys.stderr)


@contextmanager
def locked_rmw():
    with cache_mirror.locked_rmw(PENDING_PATH, LOCK_PATH) as data:
        yield data


def load_snapshot() -> Dict[str, Any]:
    return cache_mirror.load_snapshot(PENDING_PATH, LOCK_PATH)


def _pending_cache_write(data: Dict[str, Any]) -> None:
    cache_mirror._write_pending_cache(PENDING_PATH, data)


def _hub_row_to_cache_card(conn: sqlite3.Connection, row: sqlite3.Row) -> Dict[str, Any]:
    return cache_mirror.hub_row_to_cache_card(conn, row, now_iso=_now_iso)


def _hub_fetch_cache_card(card_id: int) -> Optional[Dict[str, Any]]:
    return cache_mirror.hub_fetch_cache_card(card_id, open_db=_hub_open_db, now_iso=_now_iso)


def _hub_create_card(card: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    try:
        return _card_store().create_card(card)
    except card_store.CardStoreUnavailable:
        return None
    except card_store.CardStoreError as e:
        die(str(e))


def _hub_list_cards(status: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
    try:
        return _card_store().list_cards(status)
    except card_store.CardStoreUnavailable:
        return None
    except card_store.CardStoreError as e:
        die(str(e))


def _prepare_result_log(card_id: int, status: str, result_log: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
    if result_log is None:
        return None, None
    if len(result_log) <= 800:
        return result_log, None
    log_dir = Path.home() / ".cache" / "task-dispatch" / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%dT%H%M%S")
    log_path = log_dir / f"task-{card_id}-{status}-{ts}.log"
    log_path.write_text(result_log, encoding="utf-8")
    return result_log[:700] + f"\n...(truncated, full: {log_path})", str(log_path)


def _hub_update_card_core(
    card_id: int,
    status: str,
    result_log: Optional[str],
) -> Optional[Dict[str, Any]]:
    log_value, full_path = _prepare_result_log(card_id, status, result_log)
    try:
        return _card_store().update_card_core(card_id, status, log_value, full_path)
    except card_store.CardStoreUnavailable:
        return None
    except card_store.CardStoreError as e:
        die(str(e))


def update_pending_cache_card(
    card_id: int,
    updates: Dict[str, Any],
    snapshot: Optional[Dict[str, Any]] = None,
) -> bool:
    return cache_mirror.update_pending_cache_card(PENDING_PATH, LOCK_PATH, card_id, updates, snapshot)


def _best_effort_pending_cache_update(
    card_id: int,
    updates: Dict[str, Any],
    snapshot: Optional[Dict[str, Any]] = None,
) -> None:
    try:
        update_pending_cache_card(card_id, updates, snapshot)
    except Exception as e:
        print(f"⚠️ pending.json cache update failed: {e}", file=sys.stderr)


def _mark_pending_discord_sync(card_id: int, status: str, error: Optional[str] = None) -> Dict[str, Any]:
    return cache_mirror.mark_pending_discord_sync(PENDING_PATH, LOCK_PATH, card_id, status, error)


def _card_store() -> card_store.TaskCardStore:
    return card_store.TaskCardStore(card_store.TaskCardStoreDeps(
        open_db=_hub_open_db,
        row_to_cache_card=_hub_row_to_cache_card,
        pending_cache_update=_best_effort_pending_cache_update,
        fetch_cache_card=_hub_fetch_cache_card,
        mark_pending_sync=_mark_pending_discord_sync,
        now_iso=_now_iso,
    ))


def _notify(stream: str, message: str) -> None:
    print(message, file=sys.stderr if stream == "stderr" else sys.stdout)


STRUCTURED_FIELDS = ("context", "acceptance", "refs", "provenance")
JSON_STRUCTURED_FIELDS = {"refs", "provenance"}


def _read_field_value(name: str, raw: str, is_json: bool) -> str:
    """Resolve --field=<value> ; '-' reads from stdin. Validates JSON if needed."""
    val = sys.stdin.read() if raw == "-" else raw
    if is_json:
        try:
            json.loads(val)
        except json.JSONDecodeError as e:
            die(f"--{name} 必須是合法 JSON: {e}")
    return val


def _read_field_file(name: str, path: str, is_json: bool) -> str:
    """Resolve --field-file=<path>."""
    p = Path(path).expanduser()
    if not p.exists():
        die(f"--{name}-file 路徑不存在: {path}")
    if not p.is_file():
        die(f"--{name}-file 不是普通檔案: {path}")
    try:
        val = p.read_text()
    except (PermissionError, IsADirectoryError, UnicodeDecodeError, OSError) as e:
        die(f"--{name}-file 讀取失敗: {e}")
    if is_json:
        try:
            json.loads(val)
        except json.JSONDecodeError as e:
            die(f"--{name}-file 內容必須是合法 JSON: {e}")
    return val


def parse_create_args(args: List[str]) -> Tuple[str, str, str, str, Dict[str, Any]]:
    if len(args) < 2:
        die(
            "用法: create <type> <spec> [priority] [model] [--session=<id>] [--channel=<name>] "
            "[--trigger=<text>] [--parent=<ref>...] [--parent-card=<id>] [--project=<slug>] [--dispatch=<mode>] "
            "[--depends=<id>...] [--context=<text>|--context-file=<path>] "
            "[--acceptance=<text>|--acceptance-file=<path>] [--refs=<json>|--refs-file=<path>] "
            "[--provenance=<json>|--provenance-file=<path>]"
        )

    ttype, spec = args[0], args[1]
    positionals: List[str] = []
    extras: Dict[str, Any] = {}
    parent_refs: List[str] = []
    depends_on: List[int] = []

    for arg in args[2:]:
        if arg.startswith("--session="):
            extras["source_session_id"] = arg.split("=", 1)[1]
        elif arg.startswith("--channel="):
            extras["source_channel"] = arg.split("=", 1)[1]
        elif arg.startswith("--trigger="):
            extras["trigger_context"] = arg.split("=", 1)[1]
        elif arg.startswith("--parent="):
            # Legacy free-form provenance: accepts any string (Discord IDs,
            # external ticket refs, etc.). Does NOT set the structural parent_id.
            parent_refs.append(arg.split("=", 1)[1])
        elif arg.startswith("--parent-card="):
            # Structural epic link: must be an existing card id; non-blocking
            # (children run regardless of parent status).
            raw = arg.split("=", 1)[1]
            try:
                extras["parent_id"] = int(raw)
            except ValueError:
                die(f"--parent-card 必須是整數 card id，收到: {raw!r}")
        elif arg.startswith("--project="):
            extras["project_slug"] = arg.split("=", 1)[1]
        elif arg.startswith("--dispatch="):
            mode = arg.split("=", 1)[1]
            if mode not in VALID_DISPATCH_MODES:
                die(f"--dispatch 必須是 {sorted(VALID_DISPATCH_MODES)}")
            extras["dispatch_mode"] = mode
        elif arg.startswith("--status="):
            status = arg.split("=", 1)[1]
            if status not in {"ready", "needs_human"}:
                die("--status 只能是 ready 或 needs_human")
            extras["initial_status"] = status
        elif arg.startswith("--depends="):
            raw = arg.split("=", 1)[1]
            try:
                depends_on.append(int(raw))
            except ValueError:
                die(f"--depends 必須是整數 id，收到: {raw!r}")
        elif arg.startswith("--pkg="):
            extras["pkg"] = arg.split("=", 1)[1]
        elif arg.startswith("--") and "=" in arg:
            # Structured fields: --context / --acceptance / --refs / --provenance
            # plus their --xxx-file=<path> variants.
            flag, _, raw = arg[2:].partition("=")
            if flag in STRUCTURED_FIELDS:
                extras[flag] = _read_field_value(flag, raw, flag in JSON_STRUCTURED_FIELDS)
            elif flag.endswith("-file") and flag[:-len("-file")] in STRUCTURED_FIELDS:
                name = flag[:-len("-file")]
                extras[name] = _read_field_file(name, raw, name in JSON_STRUCTURED_FIELDS)
            else:
                die(f"unknown flag: {arg}")
        elif arg.startswith("--"):
            die(f"unknown flag: {arg}")
        else:
            positionals.append(arg)

    if len(positionals) > 2:
        die(
            "用法: create <type> <spec> [priority] [model] [--session=<id>] [--channel=<name>] "
            "[--trigger=<text>] [--parent=<ref>...] [--parent-card=<id>] [--project=<slug>] [--dispatch=<mode>] "
            "[--depends=<id>...] [--context=<text>|--context-file=<path>] "
            "[--acceptance=<text>|--acceptance-file=<path>] [--refs=<json>|--refs-file=<path>] "
            "[--provenance=<json>|--provenance-file=<path>]"
        )

    priority = positionals[0] if len(positionals) > 0 else "normal"
    model = positionals[1] if len(positionals) > 1 else "sonnet"
    if parent_refs:
        extras["parent_refs"] = parent_refs
    if depends_on:
        extras["depends_on"] = depends_on

    return ttype, spec, priority, model, extras


AGE_GATED_TYPES = {"pip-update", "npm-fix"}
TYPE_TO_ECOSYSTEM = {"pip-update": "pip", "npm-fix": "npm", "brew-update": "brew"}
AGE_CHECK_SCRIPT = os.environ.get("AGENT_BOARD_AGE_CHECK_SCRIPT")


def _parse_pkg_spec(pkg: str) -> Tuple[str, str, str]:
    try:
        ecosystem, rest = pkg.split(":", 1)
        name, version = rest.rsplit("@", 1)
    except ValueError:
        die(f"--pkg 格式錯誤: {pkg!r}，應為 ecosystem:name@version")
    if not ecosystem or not name or not version:
        die(f"--pkg 有空欄位: {pkg!r}")
    return ecosystem, name, version


def enforce_age_gate(ttype: str, priority: str, spec: str, extras: Dict[str, Any]) -> None:
    """黃卡 7 天冷卻：pip-update/npm-fix 必須帶 --pkg 且滿 7 天才放行。
    priority=urgent 視為紅卡直通但仍要求 --trigger 說明。brew-update 不 gate。"""
    if ttype not in AGE_GATED_TYPES:
        return

    pkg = extras.get("pkg")
    if not pkg:
        die(f"{ttype} 卡必須帶 --pkg=ecosystem:name@version")

    pkg_ecosystem, pkg_name, _ = _parse_pkg_spec(pkg)
    expected = TYPE_TO_ECOSYSTEM[ttype]
    if pkg_ecosystem != expected:
        die(f"--pkg 的 ecosystem ({pkg_ecosystem}) 不符合 type ({ttype}，預期 {expected})")

    if pkg_name.lower() not in spec.lower():
        die(
            f"--pkg 的套件名 {pkg_name!r} 未出現在 spec 中；"
            f"spec 和 pkg 必須一致（防止卡片描述與 age 查詢對象脫鉤）"
        )

    if priority == "urgent":
        if not extras.get("trigger_context"):
            die(
                f"priority=urgent 跳過 age gate，但必須帶 --trigger=<KEV/CVE/exploit 原因> 留審計紀錄"
            )
        extras["pkg_age"] = {"bypass_reason": "urgent", "trigger": extras["trigger_context"]}
        return
    if not AGE_CHECK_SCRIPT:
        die("age check requires AGENT_BOARD_AGE_CHECK_SCRIPT for pip-update/npm-fix cards")

    import subprocess
    try:
        proc = subprocess.run(
            [sys.executable, str(AGE_CHECK_SCRIPT), pkg],
            capture_output=True, text=True, timeout=30,
        )
    except (subprocess.TimeoutExpired, FileNotFoundError) as e:
        die(f"age check 失敗: {e}")
    if proc.returncode == 3:
        die(f"age check 參數錯誤: {proc.stderr.strip()}")
    try:
        info = json.loads(proc.stdout)
    except json.JSONDecodeError:
        die(f"age check 回傳非 JSON: {proc.stdout!r}")
    extras["pkg_age"] = info
    if not info.get("eligible"):
        die(
            f"⛔ age gate 擋卡: {pkg} {info.get('reason')}\n"
            f"   若是紅卡 (KEV / active exploit)，請用 priority=urgent + --trigger 建卡"
        )


def cmd_create(args: List[str]) -> None:
    ttype, spec, priority, model, extras = parse_create_args(args)
    if ttype not in VALID_TYPES:
        die(f"type 必須是 {sorted(VALID_TYPES)}")
    if priority not in VALID_PRIORITIES:
        die(f"priority 必須是 {sorted(VALID_PRIORITIES)}")
    if model not in VALID_MODELS:
        die(f"model 必須是 {sorted(VALID_MODELS)}")
    if extras.get("project_slug"):
        project_slug = str(extras["project_slug"])
        if not re.match(r"^[a-z0-9][a-z0-9-]{0,63}$", project_slug):
            die(f"--project 必須是 slug 格式，收到: {project_slug!r}")
        # Existence check is best-effort: if hub.db is unavailable or the
        # projects table is missing/corrupt, trust the regex so local create
        # still works and hub sync can reconcile later.
        conn = _hub_open_db()
        if conn is not None:
            try:
                row = conn.execute(
                    "SELECT 1 FROM projects WHERE slug = ?", (project_slug,)
                ).fetchone()
                if row is None:
                    die(f"--project 指向不存在的 project slug: {project_slug}")
            except sqlite3.Error:
                pass
            finally:
                conn.close()

    enforce_age_gate(ttype, priority, spec, extras)

    # 不傳 --dispatch 自動依 suggested_model 推斷；ready 卡才會被 ready-dispatch 撿走
    if not extras.get("dispatch_mode"):
        extras["dispatch_mode"] = default_dispatch_for_model(model)
    initial_status = extras.pop("initial_status", None) or ("needs_human" if ttype == "design" else "ready")

    card = {
        "created_at": tpe_timestamp(),
        "type": ttype,
        "spec": spec,
        "priority": priority,
        "suggested_model": model,
        "status": initial_status,
        "discord_message_id": None,
        "discord_sync_status": DISCORD_SYNC_PENDING,
        "last_sync_error": None,
        "sync_attempted_at": None,
        "sync_version": 0,
        "result_log": None,
        "attempted_by": None,
    }
    card.update(extras)

    snapshot = _hub_create_card(card)
    if snapshot is not None:
        new_id = int(snapshot["id"])
        card = snapshot
        _best_effort_pending_cache_update(new_id, {}, snapshot)
    else:
        # Legacy fallback only when hub.db is unreachable.
        with locked_rmw() as data:
            new_id = data.get("next_id", 1)
            existing_ids = {c["id"] for c in data["cards"]}
            deps = extras.get("depends_on") or []
            invalid = [d for d in deps if d not in existing_ids]
            if invalid:
                die(f"--depends 指向不存在的卡 id: {invalid}")
            pid = extras.get("parent_id")
            if pid is not None and pid not in existing_ids:
                die(f"--parent 指向不存在的卡 id: {pid}")
            data["next_id"] = new_id + 1
            card["id"] = new_id
            data["cards"].append(card)

    # Optional Discord sync runs after core state commits.
    discord_sync.sync_after_create(
        _card_store(),
        new_id,
        card,
        post_discord=post_discord,
        card_markdown=card_markdown,
        notify=_notify,
    )


def cmd_list(args: List[str]) -> None:
    flt = args[0] if args else None
    if flt and flt not in VALID_STATUSES:
        die(f"status 必須是 {sorted(VALID_STATUSES)}")
    cards = _hub_list_cards(flt)
    if cards is None:
        print("⚠️ hub.db unavailable; falling back to legacy pending.json cache", file=sys.stderr)
        data = load_snapshot()
        cards = [c for c in data["cards"] if not flt or c["status"] == flt]
    for c in cards:
        e = STATUS_EMOJI.get(c["status"], "❓")
        print(f"{e} #{c['id']:3d} [{c['type']:12s}] [{c['status']:18s}] {c['spec'][:70]}")


def cmd_update(args: List[str]) -> None:
    if len(args) < 2:
        die("用法: update <id> <status> [result_log]")
    try:
        tid = int(args[0])
    except ValueError:
        die(f"id 必須是整數，收到: {args[0]!r}")
    status = args[1]
    result_log = args[2] if len(args) > 2 else None
    if status not in VALID_STATUSES:
        die(f"status 必須是 {sorted(VALID_STATUSES)}")

    snapshot = _hub_update_card_core(tid, status, result_log)
    if snapshot is not None:
        updates = {"status": status}
        if result_log is not None:
            updates["result_log"] = snapshot.get("result_log")
            updates["result_log_full_path"] = snapshot.get("result_log_full_path")
        _best_effort_pending_cache_update(tid, updates, snapshot)
    else:
        with locked_rmw() as data:
            card = next((c for c in data["cards"] if c["id"] == tid), None)
            if card is None:
                die(f"Task #{tid} 不存在")
            card["status"] = status
            if result_log is not None:
                log_value, full_path = _prepare_result_log(tid, status, result_log)
                card["result_log"] = log_value
                if full_path is None:
                    card.pop("result_log_full_path", None)
                else:
                    card["result_log_full_path"] = full_path
            snapshot = dict(card)

    if discord_sync.sync_after_update(
        _card_store(),
        tid,
        status,
        snapshot,
        edit_discord=edit_discord,
        card_markdown=card_markdown,
        notify=_notify,
    ):
        return
    print(f"✅ Task #{tid} → {status}")


def cmd_provenance(args: List[str]) -> None:
    if len(args) != 1:
        die("用法: provenance <id>")
    try:
        tid = int(args[0])
    except ValueError:
        die(f"id 必須是整數，收到: {args[0]!r}")

    data = load_snapshot()
    card = next((c for c in data["cards"] if c["id"] == tid), None)
    if card is None:
        die(f"Task #{tid} 不存在")

    if not any(card.get(field) for field in PROVENANCE_FIELDS):
        print("No provenance data")
        return

    if card.get("source_session_id"):
        print(f"source_session_id: {card['source_session_id']}")
    if card.get("source_channel"):
        print(f"source_channel: {card['source_channel']}")
    if card.get("trigger_context"):
        print(f"trigger_context: {card['trigger_context']}")
    if card.get("parent_refs"):
        print("parent_refs: " + ", ".join(str(ref) for ref in card["parent_refs"]))


def cmd_ready_next(_args: List[str]) -> None:
    """印出下一張可派工的 ready 卡 id（0 代表無）。
    條件：status=ready 且 depends_on 裡所有 id 都 status=done。
    依 priority(urgent>normal>low) + id ASC 排序。"""
    try:
        candidate = _card_store().ready_candidate()
    except card_store.CardStoreError as e:
        die(str(e))
    if candidate is None:
        print(0)
        return
    print(candidate["id"])


def cmd_claim_next(args: List[str]) -> None:
    """Atomically claim the next ready card in hub.db and create a worker lease."""
    timeout_seconds = 5400
    for arg in args:
        if arg.startswith("--worker-timeout-seconds="):
            try:
                timeout_seconds = int(arg.split("=", 1)[1])
            except ValueError:
                die(f"invalid timeout: {arg!r}")
    now = _now_iso()
    timeout_at = (datetime.now() + timedelta(seconds=timeout_seconds)).isoformat(timespec="seconds")
    lease_id = uuid.uuid4().hex

    try:
        result = _card_store().claim_next(timeout_seconds, lease_id, now, timeout_at)
    except card_store.CardStoreError as e:
        die(str(e))
    if result["kind"] == "none":
        print("0")
        return
    snapshot = result["snapshot"]
    _best_effort_pending_cache_update(result["card_id"], result["updates"], snapshot)
    if result["kind"] == "inline":
        print(f"inline card_id={result['card_id']} moved_to=needs_human")
        return
    print(f"card_id={snapshot['id']} lease_id={result['lease_id']} dispatch_mode={result.get('dispatch_mode')}")


def cmd_worker_heartbeat(args: List[str]) -> None:
    if len(args) < 2:
        die("用法: worker-heartbeat <card_id> <lease_id> [--pid=<pid>]")
    try:
        card_id = int(args[0])
    except ValueError:
        die(f"card_id 必須是整數，收到: {args[0]!r}")
    lease_id = args[1]
    pid = None
    for arg in args[2:]:
        if arg.startswith("--pid="):
            try:
                pid = int(arg.split("=", 1)[1])
            except ValueError:
                die(f"pid 必須是整數，收到: {arg!r}")
    now = _now_iso()
    try:
        _card_store().worker_heartbeat(card_id, lease_id, pid, now)
    except card_store.CardStoreError as e:
        die(str(e))


def cmd_worker_finish(args: List[str]) -> None:
    if len(args) < 4:
        die("用法: worker-finish <card_id> <lease_id> <card_status> <summary>")
    try:
        card_id = int(args[0])
    except ValueError:
        die(f"card_id 必須是整數，收到: {args[0]!r}")
    lease_id = args[1]
    card_status = args[2]
    summary = args[3]
    if card_status not in WORKER_TERMINAL_STATUS_BY_CARD_STATUS:
        die("card_status 必須是 done/failed_retry/needs_human")
    worker_status = WORKER_TERMINAL_STATUS_BY_CARD_STATUS[card_status]
    now = _now_iso()

    try:
        snapshot = _card_store().finish_worker(card_id, lease_id, card_status, summary, worker_status, now)
    except card_store.CardStoreError as e:
        die(str(e))

    _best_effort_pending_cache_update(
        card_id,
        {"status": card_status, "result_log": summary, "result_log_full_path": None},
        snapshot,
    )

    discord_sync.sync_after_worker_finish(
        _card_store(),
        card_id,
        card_status,
        snapshot,
        edit_discord=edit_discord,
        card_markdown=card_markdown,
        notify=_notify,
    )
    print(f"✅ Task #{card_id} → {card_status}")


def _pid_alive(pid: Optional[int]) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def cmd_worker_reconcile_stale(args: List[str]) -> None:
    stale_after_seconds = 300
    for arg in args:
        if arg.startswith("--stale-after-seconds="):
            try:
                stale_after_seconds = int(arg.split("=", 1)[1])
            except ValueError:
                die(f"invalid stale-after: {arg!r}")
    cutoff = datetime.now() - timedelta(seconds=stale_after_seconds)
    now = _now_iso()
    try:
        reconciled = _card_store().reconcile_stale_workers(
            cutoff,
            now,
            _pid_alive,
            notify_warning=lambda message: _notify("stderr", f"⚠️ {message}"),
        )
    except card_store.CardStoreError as e:
        die(str(e))

    for item in reconciled:
        card_id = item["card_id"]
        card_status = item["card_status"]
        summary = item["summary"]
        snapshot = item.get("snapshot") or _hub_fetch_cache_card(card_id) or {}
        _best_effort_pending_cache_update(
            card_id,
            {"status": card_status, "result_log": summary, "result_log_full_path": None},
            snapshot,
        )
        if not discord_sync.sync_after_update(
            _card_store(),
            card_id,
            card_status,
            snapshot,
            edit_discord=edit_discord,
            card_markdown=card_markdown,
            notify=_notify,
        ):
            print(f"✅ Task #{card_id} → {card_status}")
    print(f"reconciled={len(reconciled)}")


def cmd_worker_status(args: List[str]) -> None:
    limit = 20
    if args:
        try:
            limit = int(args[0])
        except ValueError:
            die(f"limit 必須是整數，收到: {args[0]!r}")
    rows = _hub_query_all(
        """
        SELECT id, card_id, lease_id, dispatch_mode, status, pid, started_at,
               heartbeat_at, timeout_at, finished_at, log_path, result_summary, error_summary
        FROM worker_runs
        ORDER BY id DESC
        LIMIT ?
        """,
        (limit,),
    )
    for r in rows:
        print(
            f"#{r['id']} card={r['card_id']} status={r['status']} "
            f"mode={r['dispatch_mode']} pid={r['pid'] or '-'} "
            f"heartbeat={r['heartbeat_at'] or '-'} lease={r['lease_id']}"
        )


def cmd_sync_report(args: List[str]) -> None:
    try:
        discord_sync.sync_report(_card_store(), args, notify=_notify)
    except card_store.CardStoreError as e:
        die(str(e))


def cmd_sync_retry(args: List[str]) -> None:
    try:
        discord_sync.sync_retry(
            _card_store(),
            args,
            post_discord=post_discord,
            edit_discord=edit_discord,
            card_markdown=card_markdown,
            notify=_notify,
        )
    except card_store.CardStoreError as e:
        die(str(e))


def _hub_query_one(sql: str, params: Tuple[Any, ...] = ()) -> Optional[sqlite3.Row]:
    conn = _hub_open_db()
    if conn is None:
        return None
    try:
        conn.row_factory = sqlite3.Row
        return conn.execute(sql, params).fetchone()
    finally:
        conn.close()


def _hub_query_all(sql: str, params: Tuple[Any, ...] = ()) -> List[sqlite3.Row]:
    conn = _hub_open_db()
    if conn is None:
        return []
    try:
        conn.row_factory = sqlite3.Row
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def cmd_show(args: List[str]) -> None:
    """印單卡完整資料。預設人類可讀，--json 印機讀 JSON。"""
    if not args:
        die("用法: show <id> [--json]")
    try:
        cid = int(args[0])
    except ValueError:
        die(f"id 必須是整數，收到: {args[0]!r}")
    as_json = "--json" in args
    row = _hub_query_one("SELECT * FROM cards WHERE id = ?", (cid,))
    if row is None:
        die(f"Task #{cid} 不存在 (hub.db)")
    deps = [r["depends_on"] for r in _hub_query_all(
        "SELECT depends_on FROM card_dependencies WHERE card_id = ? ORDER BY depends_on", (cid,)
    )]
    card = dict(row)
    card["depends_on"] = deps
    if as_json:
        print(json.dumps(card, ensure_ascii=False, indent=2))
        return
    emoji = STATUS_EMOJI.get(card.get("status",""), "❓")
    print(f"{emoji} #{card['id']} [{card['project_slug']}] {card['title']}")
    print(f"  type={card['type']}  status={card['status']}  priority={card['priority']}")
    if card.get("suggested_model") or card.get("dispatch_mode"):
        print(f"  model={card.get('suggested_model','-')}  dispatch={card.get('dispatch_mode','-')}")
    if deps:
        print(f"  depends_on: {', '.join('#'+str(d) for d in deps)}")
    if card.get("context"):
        print(f"\n--- context ---\n{card['context']}")
    if card.get("acceptance"):
        print(f"\n--- acceptance ---\n{card['acceptance']}")
    if card.get("refs"):
        print(f"\n--- refs ---\n{card['refs']}")
    if card.get("spec"):
        print(f"\n--- spec ---\n{card['spec']}")
    if card.get("trigger_context"):
        print(f"\n--- trigger ---\n{card['trigger_context']}")
    if card.get("result_log"):
        print(f"\n--- result_log ---\n{card['result_log']}")


def cmd_project(args: List[str]) -> None:
    """列出 project 下的卡。`--rich` 帶上 project memo + 最近 decisions（給 agent 接手用）。"""
    if not args:
        slugs = [r["slug"] for r in _hub_query_all("SELECT slug FROM projects ORDER BY slug")]
        if not slugs:
            print("(no projects)")
            return
        for slug in slugs:
            n = _hub_query_one("SELECT COUNT(*) AS n FROM cards WHERE project_slug = ?", (slug,))["n"]
            print(f"  {slug}: {n} cards")
        return
    slug = args[0]
    rich = "--rich" in args
    proj = _hub_query_one("SELECT * FROM projects WHERE slug = ?", (slug,))
    if proj is None:
        die(f"Project '{slug}' 不存在")
    print(f"# {proj['name']} ({proj['slug']})")
    if proj["description"]:
        print(proj["description"])
    if rich and proj["memo"]:
        print(f"\n--- memo ---\n{proj['memo']}\n")
    if rich:
        decisions = _hub_query_all("""
            SELECT d.ts, d.author, d.content, d.card_id
            FROM card_discussion d JOIN cards c ON c.id = d.card_id
            WHERE c.project_slug = ? AND d.type = 'decision'
            ORDER BY d.ts DESC LIMIT 10
        """, (slug,))
        if decisions:
            print("--- recent decisions ---")
            for d in decisions:
                content = d["content"]
                if len(content) > 140:
                    content = content[:137] + "..."
                print(f"  [{d['ts']}] #{d['card_id']} {d['author']}: {content}")
            print()
    rows = _hub_query_all("""
        SELECT id, status, type, title FROM cards
        WHERE project_slug = ? ORDER BY
          CASE status WHEN 'running' THEN 0 WHEN 'ready' THEN 1
                      WHEN 'needs_human' THEN 2 WHEN 'failed_retry' THEN 3
                      WHEN 'done' THEN 4 ELSE 5 END,
          id DESC
    """, (slug,))
    print(f"--- cards ({len(rows)}) ---")
    for r in rows:
        emoji = STATUS_EMOJI.get(r["status"], "❓")
        title = r["title"]
        if len(title) > 90:
            title = title[:87] + "..."
        print(f"  {emoji} #{r['id']} [{r['type']}] {title}")


def cmd_thread(args: List[str]) -> None:
    """印某卡的整條 discussion thread。"""
    if not args:
        die("用法: thread <id>")
    try:
        cid = int(args[0])
    except ValueError:
        die(f"id 必須是整數，收到: {args[0]!r}")
    card = _hub_query_one("SELECT id, title FROM cards WHERE id = ?", (cid,))
    if card is None:
        die(f"Task #{cid} 不存在")
    rows = _hub_query_all(
        "SELECT id, ts, author, session, type, content, refs FROM card_discussion WHERE card_id = ? ORDER BY ts, id",
        (cid,),
    )
    print(f"# Thread on #{cid} {card['title']}")
    if not rows:
        print("(no discussion yet)")
        return
    for seq, r in enumerate(rows, start=1):
        meta = []
        if r["session"]:
            meta.append(f"session={r['session']}")
        if r["refs"]:
            meta.append(f"refs={r['refs']}")
        suffix = f" [{' · '.join(meta)}]" if meta else ""
        print(f"\n#{seq} (global #{r['id']}) [{r['ts']}] {r['author']} ({r['type']}){suffix}:\n{r['content']}")


def cmd_discuss(args: List[str]) -> None:
    """append 一條 discussion。
    用法: discuss <card_id> <author> <type> [--session=<id>] [--refs=<json>] <content...>
    flags 必須在 content 前；content 內含 -- 開頭文字時，先加 `--` 再開始 content。
    type ∈ {question, opinion, decision, fact, disagreement, status}"""
    if len(args) < 4:
        die(
            "用法: discuss <card_id> <author> <type> [--session=<id>] [--refs=<json>] <content...>  "
            "(type ∈ question/opinion/decision/fact/disagreement/status)"
        )
    try:
        cid = int(args[0])
    except ValueError:
        die(f"card_id 必須是整數，收到: {args[0]!r}")
    author = args[1]
    dtype = args[2]
    valid_types = {"question", "opinion", "decision", "fact", "disagreement", "status"}
    if dtype not in valid_types:
        die(f"type 不合法 ({dtype}). 合法: {sorted(valid_types)}")

    session: Optional[str] = None
    refs: Optional[str] = None
    content_parts: List[str] = []
    # Flags first, then content. Once we hit the first non-flag (or `--`),
    # everything remaining is content verbatim — including `--foo` strings.
    flags_done = False
    for arg in args[3:]:
        if flags_done:
            content_parts.append(arg)
            continue
        if arg == "--":
            flags_done = True
            continue
        if arg.startswith("--session="):
            session = arg.split("=", 1)[1]
            continue
        if arg.startswith("--refs="):
            raw = arg.split("=", 1)[1]
            try:
                json.loads(raw)
            except json.JSONDecodeError as e:
                die(f"--refs 必須是合法 JSON: {e}")
            refs = raw
            continue
        if arg.startswith("--"):
            die(f"unknown flag: {arg} (put flags before content; use `--` to start content explicitly)")
        # First non-flag arg → end of flag parsing.
        flags_done = True
        content_parts.append(arg)
    content = " ".join(content_parts)
    if not content.strip():
        die("content 不可為空")
    try:
        added = _card_store().add_discussion(cid, author, dtype, content, session, refs)
    except card_store.CardStoreError as e:
        die(str(e))
    print(f"✅ Discussion #{added['per_card_seq']} of card #{cid} added (global #{added['global_id']})")


def cmd_search(args: List[str]) -> None:
    """Search hub.db cards, discussions, and worker-run log summaries."""
    query_parts: List[str] = []
    status: Optional[str] = None
    card_type: Optional[str] = None
    project: Optional[str] = None
    parent_id: Optional[int] = None
    chain_id: Optional[str] = None
    created_from: Optional[str] = None
    created_to: Optional[str] = None
    limit = 20
    as_json = False

    for arg in args:
        if arg == "--json":
            as_json = True
        elif arg.startswith("--status="):
            status = arg.split("=", 1)[1]
        elif arg.startswith("--type="):
            card_type = arg.split("=", 1)[1]
        elif arg.startswith("--project="):
            project = arg.split("=", 1)[1]
        elif arg.startswith("--parent=") or arg.startswith("--parent-id="):
            raw = arg.split("=", 1)[1]
            try:
                parent_id = int(raw)
            except ValueError:
                die(f"--parent 必須是整數 card id，收到: {raw!r}")
        elif arg.startswith("--chain=") or arg.startswith("--chain-id="):
            chain_id = arg.split("=", 1)[1]
        elif arg.startswith("--from="):
            created_from = arg.split("=", 1)[1]
        elif arg.startswith("--to="):
            created_to = arg.split("=", 1)[1]
        elif arg.startswith("--limit="):
            raw = arg.split("=", 1)[1]
            try:
                limit = int(raw)
            except ValueError:
                die(f"--limit 必須是整數，收到: {raw!r}")
        elif arg.startswith("--"):
            die(f"unknown flag: {arg}")
        else:
            query_parts.append(arg)

    if status and status not in VALID_STATUSES:
        die(f"--status 必須是 {sorted(VALID_STATUSES)}")
    if card_type and card_type not in VALID_TYPES:
        die(f"--type 必須是 {sorted(VALID_TYPES)}")
    if limit < 1:
        die("--limit 必須大於 0")

    conn = _hub_open_db()
    if conn is None:
        die("hub.db 無法開啟")
    try:
        _search_rebuild_index(conn)
        results = _search_cards(
            conn,
            SearchOptions(
                query=" ".join(query_parts),
                status=status,
                card_type=card_type,
                project=project,
                parent_id=parent_id,
                chain_id=chain_id,
                created_from=created_from,
                created_to=created_to,
                limit=limit,
            ),
        )
    finally:
        conn.close()

    if as_json:
        print(json.dumps([result.to_json() for result in results], ensure_ascii=False, indent=2))
        return
    print(_search_format_human(results), end="")


COMMANDS = {
    "create": cmd_create,
    "list": cmd_list,
    "update": cmd_update,
    "provenance": cmd_provenance,
    "ready-next": cmd_ready_next,
    "claim-next": cmd_claim_next,
    "worker-heartbeat": cmd_worker_heartbeat,
    "worker-finish": cmd_worker_finish,
    "worker-reconcile-stale": cmd_worker_reconcile_stale,
    "worker-status": cmd_worker_status,
    "sync-report": cmd_sync_report,
    "sync-retry": cmd_sync_retry,
    "show": cmd_show,
    "project": cmd_project,
    "thread": cmd_thread,
    "discuss": cmd_discuss,
    "search": cmd_search,
}


def main(argv: List[str]) -> None:
    if len(argv) == 2 and argv[1] in {"-h", "--help", "help"}:
        print(usage(argv[0]))
        return
    if len(argv) < 2 or argv[1] not in COMMANDS:
        die(usage(argv[0]))
    COMMANDS[argv[1]](argv[2:])


if __name__ == "__main__":
    main(sys.argv)
