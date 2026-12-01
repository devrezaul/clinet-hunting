"""Tests for client_hunting.database."""
import os
import tempfile

import pytest

from client_hunting.database import ClientHuntingDB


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


def _record(db, session_id, url, **extra):
    data = {
        "fb_page_url": "https://www.facebook.com/teststore",
        "store_root_url": url,
        "country": "US",
        "niche": "fashion",
        "status": "New",
    }
    data.update(extra)
    return db.store_record(session_id, "fashion", data)


def test_store_record_exact_url(db):
    rid1 = _record(db, "s1", "https://example.com")
    rid2 = _record(db, "s1", "https://example.com")
    assert rid1 == rid2
    assert len(db.get_records_by_status("s1")) == 1


def test_store_record_scheme_difference(db):
    rid1 = _record(db, "s1", "http://example.com")
    rid2 = _record(db, "s1", "https://example.com")
    assert rid1 == rid2
    rows = db.get_records_by_status("s1")
    assert len(rows) == 1
    assert rows[0]["store_root_url"] == "https://example.com"


def test_store_record_www_difference(db):
    rid1 = _record(db, "s1", "https://www.example.com")
    rid2 = _record(db, "s1", "https://example.com")
    assert rid1 == rid2
    assert len(db.get_records_by_status("s1")) == 1


def test_store_record_cross_session_skip(db):
    rid1 = _record(db, "s1", "https://example.com")
    rid2 = _record(db, "s2", "https://example.com")
    assert rid2 == rid1
    assert db.get_records_by_status("s2") == []


def test_store_record_durable_key_skip(db):
    rid1 = _record(db, "s1", "https://example.com/page1")
    db.claim_store_keys(rid1, {"store_domain": "example.com"})
    rid2 = _record(db, "s2", "https://example.com/page2")
    assert rid2 == rid1
    assert db.get_records_by_status("s2") == []


def test_store_record_same_session_update_status(db):
    rid1 = _record(db, "s1", "https://example.com", status="New", total_products=10)
    rid2 = _record(db, "s1", "https://example.com", status="fb_checked", total_products=99)
    assert rid1 == rid2
    rows = db.get_records_by_status("s1", "fb_checked")
    assert len(rows) == 1
    assert rows[0]["total_products"] == 99
