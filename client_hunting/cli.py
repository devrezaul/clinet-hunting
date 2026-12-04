"""Command-line interface for the Client Hunting standalone project."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import sys
from typing import Sequence

from .config import DB_PATH


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="client_hunting",
        description="Facebook Ad Library Client Hunting tool.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run", help="Run the client hunting pipeline")
    run_p.add_argument("--max-runtime", type=int, default=None, dest="max_runtime_seconds")

    sub.add_parser("report", help="Print a JSON summary report")
    sub.add_parser("validate", help="Validate environment/config/data files")
    return parser


def _cmd_validate() -> int:
    from .utils import validate_data_files

    errors = validate_data_files()
    required_env = ["NOTION_TOKEN", "NOTION_CLIENTS_HUNTING_DB", "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"]
    missing = [k for k in required_env if not os.getenv(k)]
    if missing:
        errors.append(f"Missing env vars: {', '.join(missing)}")
    if errors:
        print(json.dumps({"ok": False, "errors": errors}, indent=2))
        return 1
    print(json.dumps({"ok": True}, indent=2))
    return 0


def _cmd_report() -> int:
    from .database import ClientHuntingDB

    db = ClientHuntingDB(db_path=str(DB_PATH))
    try:
        sessions = db._conn.execute(
            "SELECT session_id, status, started_at, updated_at FROM sessions ORDER BY rowid DESC LIMIT 5"
        ).fetchall()
        latest = dict(sessions[0]) if sessions else None
        summary = db.get_session_summary(latest["session_id"]) if latest else None
        print(json.dumps({"latest_session": latest, "summary": summary}, indent=2, default=str))
        return 0
    finally:
        db.close()


async def _cmd_run(*, max_runtime_seconds: int | None = None) -> int:
    from .orchestrator import ClientHuntingOrchestrator

    orch = ClientHuntingOrchestrator()
    await orch.start(max_runtime_seconds=max_runtime_seconds)
    reason = getattr(orch, "_last_run_reason", "unknown")
    completed = reason == "all_complete"
    reason_path = Path(os.getenv("CLIENT_HUNTING_RUN_REASON_FILE", "data/client_hunting/run_reason.txt"))
    try:
        reason_path.parent.mkdir(parents=True, exist_ok=True)
        reason_path.write_text(reason + "\n", encoding="utf-8")
    except Exception:
        pass
    print(json.dumps({"completed": completed, "reason": reason}))
    return 0


def _configure_logging() -> None:
    import logging
    level = os.getenv("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        force=True,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging()

    if args.command == "validate":
        return _cmd_validate()
    if args.command == "report":
        return _cmd_report()
    if args.command == "run":
        return asyncio.run(_cmd_run(max_runtime_seconds=args.max_runtime_seconds))
    parser.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
