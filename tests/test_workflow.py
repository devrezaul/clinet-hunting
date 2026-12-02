"""Workflow contract tests for GitHub Actions (Task 10)."""
from __future__ import annotations

from pathlib import Path

import yaml


def test_client_hunting_workflow_contract():
    wf = Path(".github/workflows/client-hunting.yml")
    assert wf.exists(), "workflow file missing"
    data = yaml.safe_load(wf.read_text())

    # manual dispatch only (no cron); next run is self-dispatched near end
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
    # state restore/save/hash ledger/self-dispatch
    assert "restore" in text.lower()
    assert "save" in text.lower()
    assert "store_key_hashes" in text
    assert "client_hunting.db" in text
    assert "dispatches the next" in text.lower() or "gh workflow run" in text or "workflow_dispatch" in text
    assert "Dispatch next run if incomplete" in text
    # run command / max runtime
    assert "client_hunting run --max-runtime 6000" in text
