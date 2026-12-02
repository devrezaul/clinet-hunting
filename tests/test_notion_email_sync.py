"""Regression tests: emails found (Facebook + Shopify) must reach Notion cards.

Root cause: ``_sync_to_notion`` short-circuits on ``confirmed`` /
``find_existing`` / ambiguous-resolved pages without ever updating the
``Emails`` property, and ``_qualify_and_enrich_store`` merges Facebook +
store emails into ``emails`` but leaves ``primary_email`` store-only.
"""
from __future__ import annotations

import os
import tempfile
from unittest.mock import AsyncMock, MagicMock

import pytest

import client_hunting.orchestrator as orch_module
from client_hunting.database import ClientHuntingDB
from client_hunting.orchestrator import ClientHuntingOrchestrator


class _FakeNotionClient:
    """Notion double exposing create/update/find/get + close."""

    def __init__(self, token=None, database_id=None, rate_limiter=None) -> None:
        self.token = token
        self.database_id = database_id
        self.find_existing = AsyncMock(return_value=None)
        self.create_record = AsyncMock(return_value={"id": "new-page", "archived": False})
        self.update_record = AsyncMock(return_value={"id": "page-123"})
        self.get_page = AsyncMock(return_value={"properties": {"Emails": {"rich_text": []}}})
        self.close = AsyncMock()

    async def close(self) -> None:
        return None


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


def _make_orchestrator(db: ClientHuntingDB) -> ClientHuntingOrchestrator:
    return ClientHuntingOrchestrator(db=db, notifier=MagicMock())


def _wire(monkeypatch, fake: _FakeNotionClient) -> None:
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")


def _analyzed_record(db: ClientHuntingDB, store_url: str = "https://example.com", emails: str = "sales@example.com") -> dict:
    db.store_record(
        "s-email", "fashion",
        {
            "fb_page_url": "https://www.facebook.com/teststore",
            "store_root_url": store_url,
            "country": "US",
            "niche": "fashion",
            "status": "Analyzed",
            "emails": emails,
        },
    )
    db.update_record_status("s-email", store_url, status="Analyzed", emails=emails, total_products=1)
    rows = db.get_records_by_niche("s-email", "fashion", status="Analyzed")
    return dict(rows[0])


# ------------------------------------------------------------------
# confirmed outbox: update Emails on existing card when it's empty
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_confirmed_page_updates_missing_email(db, monkeypatch):
    fake = _FakeNotionClient()
    _wire(monkeypatch, fake)
    orch = _make_orchestrator(db)
    record = _analyzed_record(db, emails="sales@example.com")
    db.upsert_outbox(record["id"], page_id="page-123", status="confirmed")
    # existing Notion card has NO email
    fake.get_page.return_value = {"properties": {"Emails": {"rich_text": []}}}

    await orch._sync_to_notion(record)

    fake.create_record.assert_not_awaited()  # never re-create
    fake.update_record.assert_awaited_once()
    args, kwargs = fake.update_record.await_args
    assert args[0] == "page-123"
    payload = args[1] if len(args) > 1 else kwargs
    assert payload.get("emails") == "sales@example.com"


# ------------------------------------------------------------------
# existing page found: update Emails instead of just adopting
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_existing_page_updates_missing_email(db, monkeypatch):
    fake = _FakeNotionClient()
    _wire(monkeypatch, fake)
    fake.find_existing.return_value = "page-123"
    fake.get_page.return_value = {"properties": {"Emails": {"rich_text": []}}}
    orch = _make_orchestrator(db)
    record = _analyzed_record(db, emails="hello@example.com")

    await orch._sync_to_notion(record)

    fake.create_record.assert_not_awaited()
    fake.update_record.assert_awaited_once()
    args, kwargs = fake.update_record.await_args
    assert args[0] == "page-123"
    payload = args[1] if len(args) > 1 else kwargs
    assert payload.get("emails") == "hello@example.com"


# ------------------------------------------------------------------
# don't overwrite an existing email on the card
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_existing_email_on_card_not_overwritten(db, monkeypatch):
    fake = _FakeNotionClient()
    _wire(monkeypatch, fake)
    orch = _make_orchestrator(db)
    record = _analyzed_record(db, emails="sales@example.com")
    db.upsert_outbox(record["id"], page_id="page-123", status="confirmed")
    fake.get_page.return_value = {
        "properties": {"Emails": {"rich_text": [{"plain_text": "keep@example.com", "text": {"content": "keep@example.com"}}]}}
    }

    await orch._sync_to_notion(record)

    fake.update_record.assert_not_awaited()


# ------------------------------------------------------------------
# no email found -> nothing to update
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_confirmed_page_no_update_when_no_email(db, monkeypatch):
    fake = _FakeNotionClient()
    _wire(monkeypatch, fake)
    orch = _make_orchestrator(db)
    record = _analyzed_record(db, emails="")
    db.upsert_outbox(record["id"], page_id="page-123", status="confirmed")

    await orch._sync_to_notion(record)

    fake.create_record.assert_not_awaited()
    fake.update_record.assert_not_awaited()


# ------------------------------------------------------------------
# Phase 5: Facebook-only email merges into emails + sets primary_email
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_facebook_only_email_merges_and_sets_primary_email(db):
    orch = _make_orchestrator(db)
    sid = "s-email"
    store_url = "https://example.com"
    db.store_record(
        sid, "fashion",
        {
            "fb_page_url": "https://www.facebook.com/teststore",
            "store_root_url": store_url,
            "country": "US", "niche": "fashion", "status": "fb_checked",
            "emails": "hello.frank@relaxrich.com",  # from Facebook page (Phase 4)
        },
    )
    record = db.get_records_by_niche(sid, "fashion", status="fb_checked")[0]

    class _NoStoreEmailAnalyzer:
        async def analyze(self, url, should_stop=None):
            return {"total_products": 3, "emails": "", "phones": "", "primary_email": "", "all_emails_ranked": []}

    orch._store_analyzer = _NoStoreEmailAnalyzer()
    await orch._qualify_and_enrich_store(sid, record)

    analyzed = db.get_records_by_niche(sid, "fashion", status="Analyzed")[0]
    assert "hello.frank@relaxrich.com" in (analyzed.get("emails") or "")
    assert analyzed.get("primary_email") == "hello.frank@relaxrich.com"


# ------------------------------------------------------------------
# Phase 5: Facebook + Shopify emails both kept (two methods)
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_facebook_and_shopify_emails_both_kept(db):
    orch = _make_orchestrator(db)
    sid = "s-email"
    store_url = "https://example.com"
    db.store_record(
        sid, "fashion",
        {
            "fb_page_url": "https://www.facebook.com/teststore",
            "store_root_url": store_url,
            "country": "US", "niche": "fashion", "status": "fb_checked",
            "emails": "hello.frank@relaxrich.com",  # Facebook page email
        },
    )
    record = db.get_records_by_niche(sid, "fashion", status="fb_checked")[0]

    class _StoreEmailAnalyzer:
        async def analyze(self, url, should_stop=None):
            return {"total_products": 3, "emails": "sales@example.com", "phones": "",
                    "primary_email": "sales@example.com", "all_emails_ranked": ["sales@example.com"]}

    orch._store_analyzer = _StoreEmailAnalyzer()
    await orch._qualify_and_enrich_store(sid, record)

    analyzed = db.get_records_by_niche(sid, "fashion", status="Analyzed")[0]
    merged = analyzed.get("emails") or ""
    assert "hello.frank@relaxrich.com" in merged  # Facebook page email kept
    assert "sales@example.com" in merged          # Shopify store email added
    assert analyzed.get("primary_email")  # a primary email is set


# ------------------------------------------------------------------
# backfill: update ALL Notion cards lacking email
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_backfill_updates_all_cards_without_email(db, monkeypatch):
    fake = _FakeNotionClient()
    _wire(monkeypatch, fake)
    orch = _make_orchestrator(db)

    store_url = "https://example.com"
    db.store_record(
        "s-email", "fashion",
        {
            "fb_page_url": "https://www.facebook.com/teststore",
            "store_root_url": store_url,
            "country": "US", "niche": "fashion", "status": "Done",
            "emails": "hello.frank@relaxrich.com, sales@example.com",
        },
    )

    pages = [
        {  # no email -> should be updated
            "id": "page-empty",
            "created_time": _today_iso(),
            "archived": False,
            "properties": {
                "Status": {"status": {"name": "New Leads"}},
                "Store": {"url": store_url},
                "Emails": {"rich_text": []},
            },
        },
        {  # already has email -> skipped
            "id": "page-filled",
            "created_time": _today_iso(),
            "archived": False,
            "properties": {
                "Status": {"status": {"name": "New Leads"}},
                "Store": {"url": store_url},
                "Emails": {"rich_text": [{"plain_text": "keep@example.com", "text": {"content": "keep@example.com"}}]},
            },
        },
        {  # no known emails in SQLite -> skipped
            "id": "page-unknown",
            "created_time": _today_iso(),
            "archived": False,
            "properties": {"Status": {"status": {"name": "New Leads"}}, "Store": {"url": "https://unknown.example"}, "Emails": {"rich_text": []}},
        },
    ]
    fake.query_by_status = AsyncMock(return_value=pages)
    fake.get_page = AsyncMock(return_value={"properties": {"Emails": {"rich_text": []}}})

    class _NoEmailAnalyzer:
        async def analyze(self, url, should_stop=None):
            return {"total_products": 0, "emails": "", "phones": "", "primary_email": "", "all_emails_ranked": []}
    orch._store_analyzer = _NoEmailAnalyzer()

    updated = await orch.backfill_notion_emails(notion=fake)

    assert updated == 1
    fake.update_record.assert_awaited_once()
    args, kwargs = fake.update_record.await_args
    assert args[0] == "page-empty"
    payload = args[1] if len(args) > 1 else kwargs
    assert "hello.frank@relaxrich.com" in payload.get("emails", "")
    assert "sales@example.com" in payload.get("emails", "")
    fake.create_record.assert_not_awaited()


# ------------------------------------------------------------------
# NEW REQUIREMENT: only TODAY's newly added New Leads cards;
# backfill email; remove cards that still have no email.
# ------------------------------------------------------------------

def _today_iso() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


def _yesterday_iso() -> str:
    from datetime import datetime, timedelta, timezone
    return (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()


@pytest.mark.asyncio
async def test_today_backfill_only_today_new_leads(db, monkeypatch):
    fake = _FakeNotionClient()
    fake.delete_record = AsyncMock(return_value=True)
    _wire(monkeypatch, fake)
    orch = _make_orchestrator(db)

    store_url = "https://example.com"
    db.store_record(
        "s-email", "fashion",
        {"fb_page_url": "https://www.facebook.com/teststore", "store_root_url": store_url,
         "country": "US", "niche": "fashion", "status": "Done", "emails": "sales@example.com"},
    )

    pages = [
        {"id": "today-empty", "created_time": _today_iso(), "archived": False,
         "properties": {"Status": {"status": {"name": "New Leads"}}, "Store": {"url": store_url}, "Emails": {"rich_text": []}}},
        {"id": "yesterday-empty", "created_time": _yesterday_iso(), "archived": False,
         "properties": {"Status": {"status": {"name": "New Leads"}}, "Store": {"url": store_url}, "Emails": {"rich_text": []}}},
        {"id": "today-has-email", "created_time": _today_iso(), "archived": False,
         "properties": {"Status": {"status": {"name": "New Leads"}}, "Store": {"url": store_url},
                        "Emails": {"rich_text": [{"plain_text": "keep@example.com", "text": {"content": "keep@example.com"}}]}}},
        {"id": "today-not-new-leads", "created_time": _today_iso(), "archived": False,
         "properties": {"Status": {"status": {"name": "Not Fit Requirements"}}, "Store": {"url": store_url}, "Emails": {"rich_text": []}}},
    ]
    fake.query_by_status = AsyncMock(return_value=pages)
    fake.get_page = AsyncMock(return_value={"properties": {"Emails": {"rich_text": []}}})

    await orch.backfill_notion_emails(notion=fake)

    # only today's New Leads empty card is updated...
    assert fake.update_record.await_count == 1
    args, kwargs = fake.update_record.await_args
    assert args[0] == "today-empty"
    payload = args[1] if len(args) > 1 else kwargs
    assert payload.get("emails") == "sales@example.com"
    # ...and old / filled / non-New-Leads cards are NOT touched (no update, no delete)
    touched = {c.args[0] for c in fake.update_record.await_args_list} | {c.args[0] for c in fake.delete_record.await_args_list}
    assert "yesterday-empty" not in touched
    assert "today-has-email" not in touched
    assert "today-not-new-leads" not in touched


@pytest.mark.asyncio
async def test_today_no_email_card_is_removed(db, monkeypatch):
    fake = _FakeNotionClient()
    fake.delete_record = AsyncMock(return_value=True)
    _wire(monkeypatch, fake)
    orch = _make_orchestrator(db)

    store_url = "https://no-email.example"
    db.store_record(
        "s-email", "fashion",
        {"fb_page_url": "https://www.facebook.com/teststore", "store_root_url": store_url,
         "country": "US", "niche": "fashion", "status": "Analyzed", "emails": ""},
    )
    rec = db.get_records_by_niche("s-email", "fashion", status="Analyzed")[0]
    rec_id = rec["id"]

    pages = [
        {"id": "today-no-email", "created_time": _today_iso(), "archived": False,
         "properties": {"Status": {"status": {"name": "New Leads"}}, "Store": {"url": store_url}, "Emails": {"rich_text": []}}},
    ]
    fake.query_by_status = AsyncMock(return_value=pages)
    fake.get_page = AsyncMock(return_value={"properties": {"Emails": {"rich_text": []}}})

    # no email anywhere -> rescrape finds nothing
    class _NoEmailAnalyzer:
        async def analyze(self, url, should_stop=None):
            return {"total_products": 1, "emails": "", "phones": "", "primary_email": "", "all_emails_ranked": []}
    orch._store_analyzer = _NoEmailAnalyzer()

    await orch.backfill_notion_emails(notion=fake)

    fake.update_record.assert_not_awaited()          # nothing to add
    fake.delete_record.assert_awaited_once_with("today-no-email")  # no-email card removed
    # SQLite outbox marked removed, never recreated
    outbox = db.get_outbox(rec_id)
    assert outbox is not None and outbox["status"] == "removed"
    fake.create_record.assert_not_awaited()


@pytest.mark.asyncio
async def test_today_old_no_email_card_not_removed(db, monkeypatch):
    fake = _FakeNotionClient()
    fake.delete_record = AsyncMock(return_value=True)
    _wire(monkeypatch, fake)
    orch = _make_orchestrator(db)

    pages = [
        {"id": "yesterday-no-email", "created_time": _yesterday_iso(), "archived": False,
         "properties": {"Status": {"status": {"name": "New Leads"}}, "Store": {"url": "https://no-email.example"}, "Emails": {"rich_text": []}}},
    ]
    fake.query_by_status = AsyncMock(return_value=pages)
    fake.get_page = AsyncMock(return_value={"properties": {"Emails": {"rich_text": []}}})

    class _NoEmailAnalyzer:
        async def analyze(self, url, should_stop=None):
            return {"total_products": 1, "emails": "", "phones": "", "primary_email": "", "all_emails_ranked": []}
    orch._store_analyzer = _NoEmailAnalyzer()

    await orch.backfill_notion_emails(notion=fake)

    fake.update_record.assert_not_awaited()
    fake.delete_record.assert_not_awaited()  # NOT today -> untouched


@pytest.mark.asyncio
async def test_today_rescrape_finds_email_when_sqlite_empty(db, monkeypatch):
    fake = _FakeNotionClient()
    fake.delete_record = AsyncMock(return_value=True)
    _wire(monkeypatch, fake)
    orch = _make_orchestrator(db)

    store_url = "https://rescrape.example"
    pages = [
        {"id": "today-rescrape", "created_time": _today_iso(), "archived": False,
         "properties": {"Status": {"status": {"name": "New Leads"}}, "Store": {"url": store_url}, "Emails": {"rich_text": []}}},
    ]
    fake.query_by_status = AsyncMock(return_value=pages)
    fake.get_page = AsyncMock(return_value={"properties": {"Emails": {"rich_text": []}}})

    class _FoundEmailAnalyzer:
        async def analyze(self, url, should_stop=None):
            return {"total_products": 1, "emails": "sales@rescrape.example", "phones": "",
                    "primary_email": "sales@rescrape.example", "all_emails_ranked": ["sales@rescrape.example"]}
    orch._store_analyzer = _FoundEmailAnalyzer()

    await orch.backfill_notion_emails(notion=fake)

    fake.update_record.assert_awaited_once()
    args, kwargs = fake.update_record.await_args
    payload = args[1] if len(args) > 1 else kwargs
    assert payload.get("emails") == "sales@rescrape.example"
    fake.delete_record.assert_not_awaited()
