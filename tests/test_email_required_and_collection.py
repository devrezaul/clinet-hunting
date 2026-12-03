"""Email-required Notion gating + aggressive email collection regressions."""
from __future__ import annotations

import os
import tempfile
from unittest.mock import AsyncMock, MagicMock

import pytest

import client_hunting.orchestrator as orch_module
from client_hunting.database import ClientHuntingDB
from client_hunting.orchestrator import ClientHuntingOrchestrator
from client_hunting.store_analyzer import _ALWAYS_PROBE_PATHS, _EMAIL_PAGES


def test_always_probe_contact_paths_and_email_pages_include_contact():
    assert "/contact" in _ALWAYS_PROBE_PATHS
    assert "/pages/contact" in _ALWAYS_PROBE_PATHS
    assert "/pages/contact-us" in _ALWAYS_PROBE_PATHS
    assert "/contact" in _EMAIL_PAGES


def test_skip_email_domains_still_filters_noreply_but_not_generic_business():
    from client_hunting.store_analyzer import _HARD_SKIP_LOCALPARTS
    assert "noreply" in _HARD_SKIP_LOCALPARTS
    assert "test" in _HARD_SKIP_LOCALPARTS
    assert "info" not in _HARD_SKIP_LOCALPARTS
    assert "support" not in _HARD_SKIP_LOCALPARTS


def test_store_analyzer_dom_attribute_email_extraction():
    from bs4 import BeautifulSoup
    from client_hunting.store_analyzer import StoreAnalyzer
    html = '<html><body><a class="btn" data-email="info@example-shop.com">Email</a></body></html>'
    emails = StoreAnalyzer._extract_emails_from_html(html, BeautifulSoup(html, "lxml"))
    assert "info@example-shop.com" in emails


@pytest.fixture
def db():
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    database = ClientHuntingDB(db_path=path)
    yield database
    database.close()
    for suffix in ("", "-wal", "-shm"):
        try:
            os.unlink(path + suffix)
        except FileNotFoundError:
            pass


@pytest.mark.asyncio
async def test_no_notion_sync_without_email(db, monkeypatch):
    created = AsyncMock()
    existing = AsyncMock(return_value=None)
    class FakeNotion:
        def __init__(self, *a, **k): pass
        create_record = created
        find_existing = existing
        async def close(self): return None
    monkeypatch.setattr(orch_module, "NotionClient", FakeNotion)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "t")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "db")

    orch = ClientHuntingOrchestrator(db=db, notifier=MagicMock())
    record = {
        "id": 1,
        "store_root_url": "https://example.com",
        "country": "US",
        "niche": "fashion",
        "status": "Analyzed",
        "emails": "",
        "primary_email": "",
        "fb_page_url": "https://www.facebook.com/x",
        "total_products": 1,
    }
    await orch._sync_to_notion(record)
    created.assert_not_awaited()
    existing.assert_not_awaited()


def test_store_record_restore_does_not_wipe_emails(db):
    db.store_record("s", "n1", {"store_root_url": "https://example.com", "status": "Analyzed", "emails": "a@example.com", "niche": "n1"})
    # Re-store raw scraper data in overlapping niche with no email
    db.store_record("s", "n2", {"store_root_url": "https://example.com", "status": "New", "niche": "n2"})
    row = db._conn.execute("SELECT emails,niche FROM records WHERE store_root_url=?", ("https://example.com",)).fetchone()
    assert row["emails"] == "a@example.com"
