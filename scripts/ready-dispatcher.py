#!/usr/bin/env python3
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
AGENT_BOARD_CLI = SCRIPT_DIR / "agent-board.py"
TASK_CARD_COMMAND = [sys.executable, str(AGENT_BOARD_CLI), "task-card"]
TASK_WORKER_COMMAND = [sys.executable, str(AGENT_BOARD_CLI), "task-worker"]
MAX_CLAIMS_PER_RUN = int(os.environ.get("READY_DISPATCH_MAX_CLAIMS", "4"))


def parse_claim_output(text: str) -> dict[str, str]:
    text = text.strip()
    if not text or text == "0":
        return {"kind": "none"}
    result: dict[str, str] = {}
    parts = text.split()
    if parts[0] == "inline":
        result["kind"] = "inline"
        parts = parts[1:]
    else:
        result["kind"] = "worker"
    for part in parts:
        if "=" in part:
            key, value = part.split("=", 1)
            result[key] = value
    return result


def usage() -> str:
    return (
        "usage: ready-dispatcher.py [--receipt] [--help]\n\n"
        "Claim and spawn up to READY_DISPATCH_MAX_CLAIMS ready task cards.\n"
        "Use --receipt for foreground/manual calls that need a DISPATCH_RECEIPT\n"
        "to reply to Discord and stop further status/log checks.\n"
    )


def dispatch_receipt_block(
    *,
    state: str,
    card_id: str = "",
    lease_id: str = "",
    mode: str | None = "",
    message: str,
) -> str:
    return (
        "[DISPATCH_RECEIPT]\n"
        f"state={state}\n"
        f"card_id={card_id}\n"
        f"lease_id={lease_id}\n"
        f"mode={mode or '-'}\n"
        f"message={message}\n"
        "[/DISPATCH_RECEIPT]"
    )


def main(argv: list[str] | None = None) -> int:
    argv = [] if argv is None else argv
    if any(arg in ("-h", "--help") for arg in argv):
        print(usage(), end="")
        return 0
    receipt_enabled = False
    if "--receipt" in argv:
        receipt_enabled = True
        argv = [arg for arg in argv if arg != "--receipt"]
    if argv:
        print(usage(), file=sys.stderr, end="")
        return 2

    stale = subprocess.run(
        [*TASK_CARD_COMMAND, "worker-reconcile-stale", "--stale-after-seconds=300"],
        text=True,
        capture_output=True,
        timeout=120,
    )
    if stale.returncode != 0:
        print(stale.stderr or stale.stdout, file=sys.stderr)
        return stale.returncode

    spawned = 0
    inline_claims = 0
    for _ in range(MAX_CLAIMS_PER_RUN):
        proc = subprocess.run(
            [*TASK_CARD_COMMAND, "claim-next", "--worker-timeout-seconds=5400"],
            text=True,
            capture_output=True,
            timeout=120,
        )
        if proc.returncode != 0:
            print(proc.stderr or proc.stdout, file=sys.stderr)
            return proc.returncode
        claim = parse_claim_output(proc.stdout)
        if claim["kind"] == "none":
            break
        if claim["kind"] == "inline":
            inline_claims += 1
            print(
                f"inline card_id={claim.get('card_id', '')} "
                f"moved_to={claim.get('moved_to', '-')}"
            )
            if receipt_enabled:
                print(
                    dispatch_receipt_block(
                        state="inline",
                        card_id=claim.get("card_id", ""),
                        mode="inline",
                        message="已收件，inline 卡已移交人工處理，dispatcher 會繼續派出其他 ready 卡。",
                    )
                )
            continue
        subprocess.Popen(
            [*TASK_WORKER_COMMAND, claim["card_id"], claim["lease_id"]],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        spawned += 1
        print(
            f"spawned card_id={claim['card_id']} "
            f"lease_id={claim['lease_id']} mode={claim.get('dispatch_mode')}"
        )
        if receipt_enabled:
            print(
                dispatch_receipt_block(
                    state="spawned",
                    card_id=claim["card_id"],
                    lease_id=claim["lease_id"],
                    mode=claim.get("dispatch_mode"),
                    message="已收件，已派工，背景作業中。",
                )
            )
    if receipt_enabled and spawned == 0 and inline_claims == 0:
        print(
            dispatch_receipt_block(
                state="noop",
                message="已收件，目前沒有可派出的背景作業；ready 卡會等待後續 dispatcher/cron。",
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
