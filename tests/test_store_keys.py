"""Tests for durable store key claiming (Task 7).

Covers the contract that store keys (``store_domain``, ``fb_page_id``,
``primary_email``) must ONLY be claimed after a successful Notion sync, and
that the primary email key is claimed once store analysis makes the email
available.
"""
from __future__ import annotations

import os
import tempfile
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

import client_hunting.orchestrator as orch_module
from client_hunting.database import ClientHuntingDB
from client_hunting.orchestrator import ClientHuntingOrchestrator


class _FakeNotionClient:
    """Minimal NotionClient double used to observe sync behaviour."""

    def __init__(self, token=None, database_id=None, rate_limiter=None) -> None:
        self.token = token
        self.database_id = database_id
        self.find_existing = AsyncMock(return_value=None)
        self.create_record = AsyncMock(
            return_value={"id": "new-page", "archived": False},
        )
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


def _make_analyzed_record(
    db: ClientHuntingDB,
    store_url: str = "https://example.com",
    fb_page_id: str = "9876543210",
    primary_email: str = "hello@example.com",
) -> dict:
    db.store_record(
        "s-notion",
        "fashion",
        {
            "fb_page_url": "https://www.facebook.com/teststore",
            "store_root_url": store_url,
            "country": "US",
            "niche": "fashion",
            "status": "Analyzed",
            "fb_page_id": fb_page_id,
            "emails": primary_email,
        },
    )
    db.update_record_status(
        "s-notion",
        store_url,
        status="Analyzed",
        emails=primary_email,
        primary_email=primary_email,
        total_products=2,
    )
    rows = db.get_records_by_niche("s-notion", "fashion", status="Analyzed")
    record: dict = dict(rows[0]) if rows else {}
    record.setdefault("id", rows[0]["id"] if rows else 1)
    record.setdefault("store_root_url", store_url)
    record.setdefault("country", "US")
    record.setdefault("niche", "fashion")
    record.setdefault("emails", primary_email)
    record.setdefault("primary_email", primary_email)
    record.setdefault("fb_page_url", "https://www.facebook.com/teststore")
    record.setdefault("fb_page_id", fb_page_id)
    record.setdefault("total_products", 2)
    return record


def _make_orchestrator(db: ClientHuntingDB) -> ClientHuntingOrchestrator:
    return ClientHuntingOrchestrator(db=db, notifier=MagicMock())


# ------------------------------------------------------------------
# Task 7 — successful Notion creation → claim durable store keys
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sync_successful_post_claims_store_keys(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    fake.find_existing.return_value = None
    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)

    await orch._sync_to_notion(record)

    fake.create_record.assert_awaited_once()
    # Durable keys must be claimed for the successful sync.
    assert db.has_store_key("store_domain", "example.com")
    assert db.has_store_key("fb_page_id", "9876543210")
    assert db.has_store_key("primary_email", "hello@example.com")


@pytest.mark.asyncio
async def test_sync_adopt_existing_page_claims_store_keys(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    fake.find_existing.return_value = "page-123"
    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)

    await orch._sync_to_notion(record)

    fake.create_record.assert_not_awaited()
    assert db.has_store_key("store_domain", "example.com")
    assert db.has_store_key("fb_page_id", "9876543210")
    assert db.has_store_key("primary_email", "hello@example.com")


# ------------------------------------------------------------------
# Task 7 — keys must NOT be claimed before Notion success
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sync_failure_does_not_claim_store_keys(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    fake.create_record.side_effect = ValueError("Notion API rejected payload")
    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)

    with pytest.raises(ValueError):
        await orch._sync_to_notion(record)

    fake.create_record.assert_awaited_once()
    assert not db.has_store_key("store_domain", "example.com")
    assert not db.has_store_key("fb_page_id", "9876543210")
    assert not db.has_store_key("primary_email", "hello@example.com")


@pytest.mark.asyncio
async def test_sync_timeout_does_not_claim_store_keys(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    fake.create_record.side_effect = httpx.ConnectTimeout("Notion POST timed out")
    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)

    with pytest.raises(httpx.ConnectTimeout):
        await orch._sync_to_notion(record)

    fake.create_record.assert_awaited_once()
    assert not db.has_store_key("store_domain", "example.com")
    assert not db.has_store_key("fb_page_id", "9876543210")
    assert not db.has_store_key("primary_email", "hello@example.com")


# ------------------------------------------------------------------
# Task 7 fix — resolved ambiguity IS a successful Notion creation
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sync_resolved_ambiguity_claims_store_keys(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    fake.find_existing.return_value = "page-123"
    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)
    db.upsert_outbox(record["id"], status="ambiguous")

    await orch._sync_to_notion(record)

    fake.create_record.assert_not_awaited()
    fake.find_existing.assert_awaited_once()
    # Resolved ambiguity == successful Notion creation → durable keys claimed.
    assert db.has_store_key("store_domain", "example.com")
    assert db.has_store_key("fb_page_id", "9876543210")
    assert db.has_store_key("primary_email", "hello@example.com")
    outbox = db.get_outbox(record["id"])
    assert outbox is not None
    assert outbox["status"] == "confirmed"
    assert outbox["page_id"] == "page-123"


# ------------------------------------------------------------------
# Task 7 fix — confirmed outbox rows must claim durable store keys
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sync_confirmed_outbox_claims_store_keys(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)
    db.upsert_outbox(record["id"], status="confirmed")

    await orch._sync_to_notion(record)

    fake.create_record.assert_not_awaited()
    fake.find_existing.assert_not_awaited()
    # Rows confirmed before Task 7 (or via pre-fix resolution) never reached a
    # claiming path — the confirmed short-circuit must claim durable keys.
    assert db.has_store_key("store_domain", "example.com")
    assert db.has_store_key("fb_page_id", "9876543210")
    assert db.has_store_key("primary_email", "hello@example.com")


# ------------------------------------------------------------------
# Task 7 — store analysis: claim primary email key when available
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_store_analysis_claims_primary_email_key_when_available(db, monkeypatch):
    orch = _make_orchestrator(db)
    fake_analyzer = MagicMock()
    fake_analyzer.analyze = AsyncMock(
        return_value={
            "url": "https://example.com",
            "total_products": 4,
            "emails": "sales@example.com",
            "phones": "",
            "primary_email": "sales@example.com",
            "all_emails_ranked": ["sales@example.com"],
            "ranking": "other",
        },
    )
    orch._store_analyzer = fake_analyzer

    record_id = db.store_record(
        "s-phase5",
        "fashion",
        {
            "fb_page_url": "https://www.facebook.com/teststore",
            "store_root_url": "https://example.com",
            "country": "US",
            "niche": "fashion",
            "status": "fb_checked",
        },
    )
    record = {
        "id": record_id,
        "store_root_url": "https://example.com",
        "fb_page_creation_date": "",
        "emails": "",
        "phone": "",
        "primary_email": "",
        "status": "fb_checked",
    }

    await orch._qualify_and_enrich_store("s-phase5", record)

    fake_analyzer.analyze.assert_awaited_once()
    assert db.has_store_key("primary_email", "sales@example.com")
    rows = db.get_records_by_status("s-phase5", "Analyzed")
    assert rows, "record should move to 'Analyzed' after store analysis"
    assert rows[0]["primary_email"] == "sales@example.com"
