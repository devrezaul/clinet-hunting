"""Client hunting configuration from .env."""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
CLIENT_HUNTING_DIR: Path = (
    Path(__file__).resolve().parent.parent / "data" / "client_hunting"
)

# Per spec: database lives under /data/databases/
DB_DIR: Path = (
    Path(__file__).resolve().parent.parent / "data" / "databases"
)

# ---------------------------------------------------------------------------
# Notion
# ---------------------------------------------------------------------------
NOTION_TOKEN: str = os.getenv("NOTION_TOKEN", "")
NOTION_CLIENTS_HUNTING_DB: str = os.getenv("NOTION_CLIENTS_HUNTING_DB", "")

# ---------------------------------------------------------------------------
# Telegram (for proactive notifications)
# ---------------------------------------------------------------------------
TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID: int = int(os.getenv("TELEGRAM_CHAT_ID", "0"))

# ---------------------------------------------------------------------------
# Scheduling
# ---------------------------------------------------------------------------
TIMEZONE: str = os.getenv("TIMEZONE", "Asia/Dhaka")
SCHEDULE_DAY: str = os.getenv("SCHEDULE_DAY", "mon").lower().strip()
SCHEDULE_HOUR: int = int(os.getenv("SCHEDULE_HOUR", "22"))
SCHEDULE_MINUTE: int = int(os.getenv("SCHEDULE_MINUTE", "0"))

# ---------------------------------------------------------------------------
# Browser
# ---------------------------------------------------------------------------
PLAYWRIGHT_HEADLESS: bool = os.getenv("PLAYWRIGHT_HEADLESS", "true").lower() in ("true", "1", "yes")

# ---------------------------------------------------------------------------
# Facebook Ad Library scrape tuning
# ---------------------------------------------------------------------------
FB_ADS_MEDIA_TYPE: str = os.getenv("FB_ADS_MEDIA_TYPE", "all")
FB_ADS_ACTIVE_STATUS: str = os.getenv("FB_ADS_ACTIVE_STATUS", "active")
FB_ADS_SEARCH_TYPE: str = os.getenv("FB_ADS_SEARCH_TYPE", "keyword_unordered")
FB_ADS_SORT_MODE: str = os.getenv("FB_ADS_SORT_MODE", "relevancy_monthly_grouped")
# 0 disables start_date[min/max] filter (broader, catches more cards).
FB_ADS_DATE_RANGE_DAYS: int = int(os.getenv("FB_ADS_DATE_RANGE_DAYS", "0"))
FB_SCRAPE_MAX_CARDS: int = int(os.getenv("FB_SCRAPE_MAX_CARDS", "3000"))
FB_SCRAPE_MAX_SCROLLS: int = int(os.getenv("FB_SCRAPE_MAX_SCROLLS", "800"))
FB_SCRAPE_SCROLL_WAIT_MS: int = int(os.getenv("FB_SCRAPE_SCROLL_WAIT_MS", "1500"))
FB_SCRAPE_STALL_LIMIT: int = int(os.getenv("FB_SCRAPE_STALL_LIMIT", "20"))
FB_SCRAPE_DEADLINE_S: int = int(os.getenv("FB_SCRAPE_DEADLINE_S", "1200"))
FB_SCRAPE_CLICK_SEE_MORE: bool = os.getenv("FB_SCRAPE_CLICK_SEE_MORE", "true").lower() in ("true", "1", "yes")

# ---------------------------------------------------------------------------
# Timeouts
# ---------------------------------------------------------------------------
PAGE_NAV_TIMEOUT: int = int(os.getenv("PAGE_NAV_TIMEOUT", "0"))
PAGE_SCROLL_TIMEOUT: int = int(os.getenv("PAGE_SCROLL_TIMEOUT", "0"))

# ---------------------------------------------------------------------------
# Rate limiting
# ---------------------------------------------------------------------------
NOTION_RATE_LIMIT_RPS: float = 3.0  # Notion max 3 req/s
NOTION_RATE_LIMIT_BURST: int = int(os.getenv("NOTION_RATE_LIMIT_BURST", "1"))

# ---------------------------------------------------------------------------
# Data files
# ---------------------------------------------------------------------------
NICHES_FILE: Path = CLIENT_HUNTING_DIR / "niches.json"
NICHE_GROUPS_FILE: Path = CLIENT_HUNTING_DIR / "niche_groups.json"
COUNTRIES_FILE: Path = CLIENT_HUNTING_DIR / "countries.json"
DB_PATH: Path = DB_DIR / "client_hunting.db"

# ---------------------------------------------------------------------------
# Log file
# ---------------------------------------------------------------------------
LOGS_DIR: Path = (
    Path(__file__).resolve().parent.parent / "logs"
)
CLIENT_HUNTING_LOG_PATH: Path = LOGS_DIR / "client_hunting.log"

# ---------------------------------------------------------------------------
# Convenience namespace
# ---------------------------------------------------------------------------
settings = type(
    "Settings",
    (),
    {
        "CLIENT_HUNTING_DIR": CLIENT_HUNTING_DIR,
        "NOTION_TOKEN": NOTION_TOKEN,
        "NOTION_CLIENTS_HUNTING_DB": NOTION_CLIENTS_HUNTING_DB,
        "TELEGRAM_BOT_TOKEN": TELEGRAM_BOT_TOKEN,
        "TELEGRAM_CHAT_ID": TELEGRAM_CHAT_ID,
        "TIMEZONE": TIMEZONE,
        "SCHEDULE_DAY": SCHEDULE_DAY,
        "SCHEDULE_HOUR": SCHEDULE_HOUR,
        "SCHEDULE_MINUTE": SCHEDULE_MINUTE,
        "PLAYWRIGHT_HEADLESS": PLAYWRIGHT_HEADLESS,
        "PAGE_NAV_TIMEOUT": PAGE_NAV_TIMEOUT,
        "PAGE_SCROLL_TIMEOUT": PAGE_SCROLL_TIMEOUT,
        "NOTION_RATE_LIMIT_RPS": NOTION_RATE_LIMIT_RPS,
        "NOTION_RATE_LIMIT_BURST": NOTION_RATE_LIMIT_BURST,
        "FB_ADS_MEDIA_TYPE": FB_ADS_MEDIA_TYPE,
        "FB_ADS_ACTIVE_STATUS": FB_ADS_ACTIVE_STATUS,
        "FB_ADS_SEARCH_TYPE": FB_ADS_SEARCH_TYPE,
        "FB_ADS_SORT_MODE": FB_ADS_SORT_MODE,
        "FB_ADS_DATE_RANGE_DAYS": FB_ADS_DATE_RANGE_DAYS,
        "FB_SCRAPE_MAX_CARDS": FB_SCRAPE_MAX_CARDS,
        "FB_SCRAPE_MAX_SCROLLS": FB_SCRAPE_MAX_SCROLLS,
        "FB_SCRAPE_SCROLL_WAIT_MS": FB_SCRAPE_SCROLL_WAIT_MS,
        "FB_SCRAPE_STALL_LIMIT": FB_SCRAPE_STALL_LIMIT,
        "FB_SCRAPE_DEADLINE_S": FB_SCRAPE_DEADLINE_S,
        "FB_SCRAPE_CLICK_SEE_MORE": FB_SCRAPE_CLICK_SEE_MORE,
        "NICHES_FILE": NICHES_FILE,
        "NICHE_GROUPS_FILE": NICHE_GROUPS_FILE,
        "COUNTRIES_FILE": COUNTRIES_FILE,
        "DB_PATH": DB_PATH,
        "CLIENT_HUNTING_LOG_PATH": CLIENT_HUNTING_LOG_PATH,
    },
)  # type: ignore
