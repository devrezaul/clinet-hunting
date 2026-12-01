"""Tests for client_hunting.utils."""
from client_hunting.utils import canonical_store_url, sanitize_url


def test_canonical_store_url_http_to_https():
    assert canonical_store_url("http://example.com") == "https://example.com"


def test_canonical_store_url_https_preserved():
    assert canonical_store_url("https://example.com") == "https://example.com"


def test_canonical_store_url_strips_www():
    assert canonical_store_url("https://www.example.com") == "https://example.com"
    assert canonical_store_url("http://www.example.com") == "https://example.com"


def test_canonical_store_url_trailing_slash():
    assert canonical_store_url("https://example.com/") == "https://example.com"
    assert canonical_store_url("https://example.com/path/") == "https://example.com/path"


def test_canonical_store_url_uppercase_host():
    assert canonical_store_url("https://EXAMPLE.com") == "https://example.com"
    assert canonical_store_url("HTTPS://Example.COM/Path") == "https://example.com/Path"


def test_canonical_store_url_drops_query():
    assert canonical_store_url("https://example.com/path?foo=bar&baz=1") == "https://example.com/path"


def test_canonical_store_url_drops_fragment():
    assert canonical_store_url("https://example.com/path#section") == "https://example.com/path"


def test_canonical_store_url_combined():
    assert (
        canonical_store_url("http://WWW.Example.com/Store/?x=1#y")
        == "https://example.com/Store"
    )


def test_canonical_store_url_no_scheme():
    assert canonical_store_url("www.example.com/path/") == "https://example.com/path"


def test_canonical_store_url_empty():
    assert canonical_store_url("") == ""
    assert canonical_store_url("   ") == ""
