"""
Client Hunting Tool — Facebook Ad Library scraper, Shopify detector,
store analyzer, SQLite + Notion persister, and weekly scheduler.

Exports the primary public API:
    ClientHuntingOrchestrator, FacebookScraper, StoreAnalyzer,
    ShopifyVerifier, Notifier, ClientHuntingDB, NotionClient,
    settings, TokenBucketRateLimiter, ConnectivityMonitor
"""

from __future__ import annotations

from client_hunting.config import settings
from client_hunting.rate_limiter import TokenBucketRateLimiter
from client_hunting.database import ClientHuntingDB
from client_hunting.shopify_verifier import ShopifyVerifier
from client_hunting.scraper import FacebookScraper
from client_hunting.store_analyzer import StoreAnalyzer
from client_hunting.notion_client import NotionClient
from client_hunting.notifier import Notifier
from client_hunting.orchestrator import ClientHuntingOrchestrator
from client_hunting.connectivity import ConnectivityMonitor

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
