"""Tests for the orchestrator Notion sync (Task 6)."""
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


def _make_analyzed_record(db: ClientHuntingDB, store_url: str = "https://example.com") -> dict:
    db.store_record(
        "s-notion",
        "fashion",
        {
            "fb_page_url": "https://www.facebook.com/teststore",
            "store_root_url": store_url,
            "country": "US",
            "niche": "fashion",
            "status": "Analyzed",
        },
    )
    rows = db.get_records_by_niche("s-notion", "fashion", status="Analyzed")
    record: dict = dict(rows[0]) if rows else {}
    record.setdefault("id", rows[0]["id"] if rows else 1)
    record.setdefault("store_root_url", store_url)
    record.setdefault("country", "US")
    record.setdefault("niche", "fashion")
    record.setdefault("emails", "")
    record.setdefault("fb_page_url", "https://www.facebook.com/teststore")
    record.setdefault("total_products", 0)
    return record


def _make_orchestrator(db: ClientHuntingDB) -> ClientHuntingOrchestrator:
    return ClientHuntingOrchestrator(db=db, notifier=MagicMock())


# ------------------------------------------------------------------
# Existing Notion page
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sync_existing_notion_page_skips_post(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    fake.find_existing.return_value = "page-123"
    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)

    await orch._sync_to_notion(record)

    fake.create_record.assert_not_awaited()
    fake.find_existing.assert_awaited_once()
    outbox = db.get_outbox(record["id"])
    assert outbox is not None
    assert outbox["status"] == "confirmed"
    assert outbox["page_id"] == "page-123"


# ------------------------------------------------------------------
# Confirmed outbox
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sync_confirmed_outbox_skips_post(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    db.upsert_outbox(1, page_id="page-123", status="confirmed")
    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)

    await orch._sync_to_notion(record)

    fake.create_record.assert_not_awaited()
    fake.find_existing.assert_not_awaited()


# ------------------------------------------------------------------
# Removed page — never recreate
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sync_removed_outbox_does_not_repost(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)
    db.mark_outbox_removed(record["id"])

    await orch._sync_to_notion(record)

    fake.create_record.assert_not_awaited()
    fake.find_existing.assert_not_awaited()
    outbox = db.get_outbox(record["id"])
    assert outbox is not None
    assert outbox["status"] == "removed"


# ------------------------------------------------------------------
# Ambiguous outbox — no auto-repost
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sync_ambiguous_outbox_does_not_auto_repost(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    db.upsert_outbox(1, status="ambiguous")
    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)
    fake.find_existing.return_value = None

    await orch._sync_to_notion(record)

    fake.create_record.assert_not_awaited()
    outbox = db.get_outbox(record["id"])
    assert outbox is not None
    assert outbox["status"] == "ambiguous"


# ------------------------------------------------------------------
# Successful single POST → confirm
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sync_successful_single_post_confirms(db, monkeypatch):
    fake = _FakeNotionClient()
    monkeypatch.setattr(orch_module, "NotionClient", lambda *a, **k: fake)
    monkeypatch.setattr(orch_module, "NOTION_TOKEN", "test-token")
    monkeypatch.setattr(orch_module, "NOTION_CLIENTS_HUNTING_DB", "test-db")

    fake.find_existing.return_value = None
    orch = _make_orchestrator(db)
    record = _make_analyzed_record(db)

    await orch._sync_to_notion(record)

    fake.create_record.assert_awaited_once()
    args, kwargs = fake.create_record.await_args
    assert args[0]["store_root_url"] == "https://example.com"
    assert kwargs.get("max_retries", args[1] if len(args) > 1 else 0) == 0

    outbox = db.get_outbox(record["id"])
    assert outbox is not None
    assert outbox["status"] == "confirmed"
    assert outbox["page_id"] == "new-page"


# ------------------------------------------------------------------
# Timeout without page id → mark ambiguous, no auto-repost
# ------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sync_timeout_without_page_id_marks_ambiguous(db, monkeypatch):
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
    outbox = db.get_outbox(record["id"])
    assert outbox is not None
    assert outbox["status"] == "ambiguous"
