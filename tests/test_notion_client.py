"""Tests for client_hunting.notion_client."""
from __future__ import annotations

import httpx
import pytest

from client_hunting.notion_client import NotionClient


def _client_with_transport(handler):
    transport = httpx.MockTransport(handler)
    client = httpx.AsyncClient(
        transport=transport, base_url=NotionClient.API_BASE,
    )
    notion = NotionClient(token="test-token", database_id="test-db")
    notion._client = client
    return notion, client


@pytest.mark.asyncio
async def test_get_page_archived():
    def handler(request):
        if request.method == "GET" and request.url.path == "/v1/pages/page-1":
            return httpx.Response(200, json={"id": "page-1", "archived": True})
        return httpx.Response(404, json={"code": "object_not_found"})

    notion, client = _client_with_transport(handler)
    try:
        page = await notion.get_page("page-1")
        assert page is not None
        assert page["id"] == "page-1"
        assert page["archived"] is True
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_get_page_404():
    def handler(request):
        if request.method == "GET" and request.url.path == "/v1/pages/missing":
            return httpx.Response(404, json={"code": "object_not_found"})
        return httpx.Response(200, json={"id": "x"})

    notion, client = _client_with_transport(handler)
    try:
        page = await notion.get_page("missing")
        assert page is None
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_create_record_no_retry_http():
    calls = {"post": 0}

    def handler(request):
        if request.method == "GET" and request.url.path == "/v1/databases/test-db":
            return httpx.Response(200, json={"properties": {}})
        if request.method == "POST" and request.url.path == "/v1/pages":
            calls["post"] += 1
            return httpx.Response(
                429, json={"code": "rate_limited"}, headers={"Retry-After": "0"},
            )
        return httpx.Response(404, json={"code": "not_found"})

    notion, client = _client_with_transport(handler)
    # Bypass schema validation by accepting any properties
    notion.validate_properties = lambda properties: []  # type: ignore[assignment]
    try:
        with pytest.raises(httpx.HTTPStatusError) as exc:
            await notion.create_record({"store_root_url": "https://example.com"})
        assert calls["post"] == 1
        assert exc.value.response is not None
        assert exc.value.response.status_code == 429
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_create_record_passes_max_retries_zero():
    captured = {}

    async def fake_request(method, path, body=None, max_retries=3):
        captured["method"] = method
        captured["path"] = path
        captured["max_retries"] = max_retries
        raise httpx.HTTPStatusError(
            "boom", request=None, response=httpx.Response(429),
        )

    notion = NotionClient(token="test-token", database_id="test-db")
    notion._request_with_retry = fake_request  # type: ignore[assignment]
    notion.validate_properties = lambda properties: []  # type: ignore[assignment]
    with pytest.raises(httpx.HTTPStatusError):
        await notion.create_record({"store_root_url": "https://example.com"})
    assert captured["method"] == "POST"
    assert captured["path"] == "/pages"
    assert captured["max_retries"] == 0


@pytest.mark.asyncio
async def test_create_record_success_single_post():
    calls = {"post": 0}

    def handler(request):
        if request.method == "GET" and request.url.path == "/v1/databases/test-db":
            return httpx.Response(200, json={"properties": {}})
        if request.method == "POST" and request.url.path == "/v1/pages":
            calls["post"] += 1
            return httpx.Response(200, json={"id": "new-page", "archived": False})
        return httpx.Response(404, json={"code": "not_found"})

    notion, client = _client_with_transport(handler)
    notion.validate_properties = lambda properties: []  # type: ignore[assignment]
    try:
        result = await notion.create_record({"store_root_url": "https://example.com"})
        assert result["id"] == "new-page"
        assert calls["post"] == 1
    finally:
        await client.aclose()
