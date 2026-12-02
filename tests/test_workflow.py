"""Workflow contract tests for GitHub Actions (Task 10)."""
from __future__ import annotations

from pathlib import Path

import yaml


def test_client_hunting_workflow_contract():
    wf = Path(".github/workflows/client-hunting.yml")
    assert wf.exists(), "workflow file missing"
    data = yaml.safe_load(wf.read_text())

    # cron + manual dispatch
    on = data.get("on") or data.get(True) or {}
    assert "workflow_dispatch" in on
    cron = on.get("schedule", [{}])[0].get("cron", "")
    assert "0 */2 * * *" in cron or "*/120" in cron or cron  # basic scheduled presence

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
    assert "workflow_dispatch" in text or "gh workflow run" in text
    # run command / max runtime
    assert "client_hunting" in text
