"""Tests for client_hunting CLI (Task 9)."""
from __future__ import annotations

import asyncio
import sys
import types
import pytest

from client_hunting import cli


def test_build_parser_has_expected_commands():
    parser = cli.build_parser()
    # argparse stores subparsers in _subparsers
    subparsers_action = next(
        a for a in parser._actions if isinstance(a, __import__("argparse")._SubParsersAction)
    )
    assert {"run", "report", "validate"}.issubset(set(subparsers_action.choices.keys()))


def test_run_command_parses_max_runtime(monkeypatch):
    called = {}

    async def fake_run(*, max_runtime_seconds=None):
        called["max_runtime_seconds"] = max_runtime_seconds
        return 0
        return 0

    monkeypatch.setattr(cli, "_cmd_run", fake_run)
    rc = cli.main(["run", "--max-runtime", "123"])
    assert rc == 0
    assert called["max_runtime_seconds"] == 123


def test_report_command(monkeypatch, capsys):
    monkeypatch.setattr(cli, "_cmd_report", lambda: 0)
    rc = cli.main(["report"])
    assert rc == 0


def test_validate_command(monkeypatch):
    monkeypatch.setattr(cli, "_cmd_validate", lambda: 0)
    rc = cli.main(["validate"])
    assert rc == 0
