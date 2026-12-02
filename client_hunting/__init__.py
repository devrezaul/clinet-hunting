"""
Client Hunting Tool — Facebook Ad Library scraper, Shopify detector,
store analyzer, SQLite + Notion persister, and weekly scheduler.

Public API is exposed via lazy imports to keep lightweight CLI/workflow
helper steps from pulling heavy runtime dependencies at package import time.
"""

from __future__ import annotations

from importlib import import_module
from typing import Any

__all__ = [
    "ClientHuntingOrchestrator",
    "FacebookScraper",
    "StoreAnalyzer",
    "ShopifyVerifier",
    "Notifier",
    "ClientHuntingDB",
    "NotionClient",
    "settings",
    "TokenBucketRateLimiter",
    "ConnectivityMonitor",
]

_LAZY_ATTRS: dict[str, tuple[str, str]] = {
    "settings": ("client_hunting.config", "settings"),
    "TokenBucketRateLimiter": ("client_hunting.rate_limiter", "TokenBucketRateLimiter"),
    "ClientHuntingDB": ("client_hunting.database", "ClientHuntingDB"),
    "ShopifyVerifier": ("client_hunting.shopify_verifier", "ShopifyVerifier"),
    "FacebookScraper": ("client_hunting.scraper", "FacebookScraper"),
    "StoreAnalyzer": ("client_hunting.store_analyzer", "StoreAnalyzer"),
    "NotionClient": ("client_hunting.notion_client", "NotionClient"),
    "Notifier": ("client_hunting.notifier", "Notifier"),
    "ClientHuntingOrchestrator": ("client_hunting.orchestrator", "ClientHuntingOrchestrator"),
    "ConnectivityMonitor": ("client_hunting.connectivity", "ConnectivityMonitor"),
}


def __getattr__(name: str) -> Any:
    target = _LAZY_ATTRS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = import_module(target[0])
    value = getattr(module, target[1])
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals().keys()) | set(__all__))
