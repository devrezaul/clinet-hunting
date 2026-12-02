"""Tests for Facebook page enrichment (FB page id + creation date)."""
from __future__ import annotations

import os
import tempfile
from unittest.mock import AsyncMock, MagicMock

import pytest

from client_hunting.database import ClientHuntingDB
from client_hunting.orchestrator import ClientHuntingOrchestrator


class _FakeLocator:
    def __init__(self) -> None:
        self.count = 0

    async def click(self, **kwargs):  # pragma: no cover - not used in these tests
        return None

    async def scroll_into_view_if_needed(self, **kwargs) -> None:
        return None


class _FakeKeyboard:
    async def press(self, *args, **kwargs) -> None:
        return None


class _FakePage:
    def __init__(self, text: str, html: str) -> None:
        self._text = text
        self._html = html

    async def goto(self, *args, **kwargs) -> None:
        return None

    async def wait_for_timeout(self, *args, **kwargs) -> None:
        return None

    def locator(self, *args, **kwargs):
        return _FakeLocator()

    def get_by_role(self, *args, **kwargs):
        return _FakeLocator()

    @property
    def keyboard(self) -> _FakeKeyboard:
        return _FakeKeyboard()

    async def evaluate(self, expr):
        if "document.body.innerText" in expr:
            return self._text
        return self._html

    async def content(self) -> str:
        return self._html


class _FakeContext:
    def __init__(self, page: _FakePage) -> None:
        self._page = page

    async def new_page(self):
        return self._page


class _FakeBrowser:
    def __init__(self, page: _FakePage) -> None:
        self._page = page

    async def new_context(self, **kwargs):
        return _FakeContext(self._page)

    async def close(self) -> None:
        return None


class _FakePlaywright:
    def __init__(self, page: _FakePage) -> None:
        self._page = page

    class _Chromium:
        def __init__(self, page: _FakePage) -> None:
            self._page = page

        async def launch(self, **kwargs):
            return _FakeContext(self._page)

    chromium = _Chromium(None)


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
    notifier = MagicMock()
    notifier.send_message = AsyncMock(return_value=True)
    return ClientHuntingOrchestrator(db=db, notifier=notifier)


def _store_new_record(db: ClientHuntingDB, store_url: str, fb_page_url: str) -> None:
    db.store_record(
        "s-fb-enrich",
        "fashion",
        {
            "fb_page_url": fb_page_url,
            "store_root_url": store_url,
            "country": "US",
            "niche": "fashion",
            "status": "New",
        },
    )


@pytest.mark.asyncio
async def test_enrich_facebook_page_parses_month_first_creation_date(db):
    """FB transparency text with a month-first creation date should be parsed."""
    orch = _make_orchestrator(db)
    store_url = "https://relaxrich.com"
    fb_page_url = "https://www.facebook.com/61553975744811"
    _store_new_record(db, store_url, fb_page_url)

    text = "607751595753589 Page ID\n\nCreation date: March 21, 2025"
    html = "<html></html>"
    page = _FakePage(text=text, html=html)
    browser = _FakeBrowser(page)
    playwright = _FakePlaywright(page)
    orch._shared_pw = playwright
    orch._shared_browser = browser

    result = await orch._enrich_facebook_page("s-fb-enrich", {"store_root_url": store_url, "fb_page_url": fb_page_url})

    records = db.get_records_by_niche("s-fb-enrich", "fashion", status="fb_checked")
    assert records, "expected fb_checked record"
    assert records[0]["fb_page_creation_date"] == "2025-03-21"
    assert result == "fb_checked"
