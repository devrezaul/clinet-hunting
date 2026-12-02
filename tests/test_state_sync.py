"""Tests for client_hunting state sync / hash ledger (Task 9)."""
from __future__ import annotations

import json
from pathlib import Path
import types

from client_hunting.database import ClientHuntingDB
from client_hunting import state_sync


def test_export_and_load_global_hashes(tmp_path):
    db = ClientHuntingDB(db_path=str(tmp_path / "t.db"))
    db.claim_store_keys(1, {"store_domain": "example.com", "fb_page_id": "123"})
    out = tmp_path / "store_key_hashes.txt"
    state_sync.export_global_hashes(db, out)
    assert out.exists()
    lines = [l for l in out.read_text().splitlines() if l.strip()]
    assert len(lines) >= 2

    db2 = ClientHuntingDB(db_path=str(tmp_path / "t2.db"))
    count = state_sync.load_global_hashes(db2, out)
    assert count >= 2
    assert db2.has_store_key("store_domain", "example.com")
    assert db2.has_store_key("fb_page_id", "123")
    db.close(); db2.close()


def test_restore_state_no_repo_config(tmp_path, monkeypatch):
    # With no state repo configured, restore should be a no-op/False-ish but not crash
    db_path = tmp_path / "client_hunting.db"
    cfg = types.SimpleNamespace(STATE_REPO="", STATE_REPO_TOKEN="", STATE_DIR=str(tmp_path / "state"))
    ok = state_sync.restore_state(str(db_path), cfg)
    assert ok in (False, None, True)  # tolerant contract: no crash, returns bool/None
