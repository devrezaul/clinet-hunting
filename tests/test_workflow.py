"""Workflow contract tests for GitHub Actions (Task 10)."""
from __future__ import annotations

from pathlib import Path

import yaml


def test_client_hunting_workflow_contract():
    wf = Path(".github/workflows/client-hunting.yml")
    assert wf.exists(), "workflow file missing"
    data = yaml.safe_load(wf.read_text())

    # manual dispatch only (no cron); no time limit, no self-dispatched chaining
    on = data.get("on") or data.get(True) or {}
    assert "workflow_dispatch" in on
    assert "schedule" not in on

    # concurrency
    conc = data.get("concurrency", {})
    assert conc.get("cancel-in-progress") is False

    text = wf.read_text()
    # secrets
    for s in ["NOTION_TOKEN","NOTION_CLIENTS_HUNTING_DB","TELEGRAM_BOT_TOKEN","TELEGRAM_CHAT_ID","STATE_REPO","STATE_REPO_TOKEN"]:
        assert s in text
    # checkout/setup/python/playwright
    assert "actions/checkout@v4" in text
    assert "actions/setup-python@v5" in text
    assert "playwright install" in text
    # state restore/save/hash ledger
    assert "restore" in text.lower()
    assert "save" in text.lower()
    assert "store_key_hashes" in text
    assert "client_hunting.db" in text
    # GitHub-hosted runners hard-limit jobs at 6h. Use a safe app budget and
    # auto-dispatch next run if the session is still incomplete.
    assert "--max-runtime 19800" in text
    assert "timeout-minutes: 350" in text
    assert "Dispatch next run if incomplete or group boundary" in text
    assert "run_reason" in text
    assert "client_hunting run --max-runtime 19800" in text
