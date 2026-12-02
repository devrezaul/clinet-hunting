"""Ported/smoke tests for client_hunting standalone package (Task 11)."""
from __future__ import annotations

import asyncio

from client_hunting.database import ClientHuntingDB
from client_hunting.orchestrator import ClientHuntingOrchestrator
from client_hunting import cli


class _DummyNotifier:
    async def send_message(self, text: str) -> bool:
        return True


def test_package_imports_and_db_smoke(tmp_path):
    db = ClientHuntingDB(db_path=str(tmp_path / "t.db"))
    try:
        assert db.get_unfinished_sessions() == []
    finally:
        db.close()


def test_orchestrator_constructs(tmp_path):
    db = ClientHuntingDB(db_path=str(tmp_path / "t.db"))
    orch = ClientHuntingOrchestrator(notifier=_DummyNotifier(), db=db)
    assert orch.is_running() is False
    db.close()


def test_cli_parser_smoke():
    parser = cli.build_parser()
    args = parser.parse_args(["run", "--max-runtime", "5"])
    assert args.command == "run"
    assert args.max_runtime_seconds == 5
