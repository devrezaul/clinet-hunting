"""Utility helpers for the Client Hunting Tool."""
from __future__ import annotations

import json
import re
import secrets
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse

from client_hunting.config import NICHES_FILE, NICHE_GROUPS_FILE, COUNTRIES_FILE

logger = logging.getLogger(__name__)

def generate_session_id() -> str:
    """Generate a unique session identifier.

    Format: ``ch_YYYYMMDD_HHMMSS_xxxxxx`` where the suffix is a
    cryptographically random hex string.
    """
    now = datetime.now(timezone.utc)
    ts = now.strftime("%Y%m%d_%H%M%S")
    suffix = secrets.token_hex(3)  # 6 hex chars
    return f"ch_{ts}_{suffix}"


def load_niche_groups() -> list[dict[str, Any]]:
    """Load niche groups from ``niche_groups.json``.

    Returns validated groups in order: [{id,name,niches}]. Falls back to a
    single flat group from ``niches.json`` for backward compatibility.
    """
    try:
        data = json.loads(NICHE_GROUPS_FILE.read_text(encoding="utf-8"))
        groups = _validate_niche_groups(data)
        if groups:
            return groups
        logger.warning("niche_groups.json invalid or empty — falling back to niches.json")
    except FileNotFoundError:
        logger.info("niche_groups.json not found — falling back to niches.json")
    except (json.JSONDecodeError, OSError) as exc:
        logger.warning("Failed to load niche_groups.json: %s", exc)

    niches = _load_string_list(NICHES_FILE, "niches")
    if not niches:
        return []
    return [{"id": "default", "name": "Default", "niches": niches}]


def _validate_niche_groups(data: Any) -> list[dict[str, Any]]:
    if not isinstance(data, list):
        return []
    seen_group_ids: set[str] = set()
    seen_niches: set[str] = set()
    groups: list[dict[str, Any]] = []
    for i, item in enumerate(data):
        if not isinstance(item, dict):
            logger.warning("niche_groups[%d] is not an object", i)
            return []
        gid = str(item.get("id", "")).strip()
        name = str(item.get("name", "")).strip()
        niches = item.get("niches")
        if not gid or not name or not isinstance(niches, list):
            logger.warning("niche_groups[%d] missing id/name/niches", i)
            return []
        gid_key = gid.lower()
        if gid_key in seen_group_ids:
            logger.warning("Duplicate niche group id: %s", gid)
            return []
        seen_group_ids.add(gid_key)
        cleaned: list[str] = []
        for n in niches:
            if not isinstance(n, str) or not n.strip():
                logger.warning("niche_groups[%d] contains invalid niche", i)
                return []
            niche = n.strip()
            key = niche.lower()
            if key in seen_niches:
                logger.warning("Duplicate niche across groups: %s", niche)
                return []
            seen_niches.add(key)
            cleaned.append(niche)
        if not cleaned:
            logger.warning("niche_groups[%d] has no niches", i)
            return []
        groups.append({"id": gid, "name": name, "niches": cleaned})
    return groups


def load_niches() -> list[str]:
    """Load niche keywords in execution order.

    Prefers ``niche_groups.json``; falls back to legacy ``niches.json``.
    """
    groups = load_niche_groups()
    niches: list[str] = []
    for g in groups:
        niches.extend(g.get("niches", []))
    return niches


def load_countries() -> list[dict[str, str]]:
    """Load the list of countries from ``countries.json``.

    Expected format: ``[{"code": "US", "name": "United States"}, ...]``

    Returns
    -------
    List of country dicts, or an empty list if the file is missing/invalid.
    """
    try:
        data = json.loads(COUNTRIES_FILE.read_text(encoding="utf-8"))
        if isinstance(data, list):
            validated: list[dict[str, str]] = []
            for item in data:
                if isinstance(item, dict) and "code" in item and "name" in item:
                    validated.append({"code": str(item["code"]), "name": str(item["name"])})
            if not validated:
                logger.warning("countries.json contains no valid country entries")
            return validated
        logger.warning("countries.json is not a list — returning empty")
        return []
    except (FileNotFoundError, json.JSONDecodeError, OSError) as exc:
        logger.warning("Failed to load countries.json: %s", exc)
        return []


def validate_data_files() -> list[str]:
    """Validate required data files exist and have content."""
    errors: list[str] = []
    # Niche groups preferred; niches.json kept for compatibility/fallback.
    if NICHE_GROUPS_FILE.exists():
        try:
            data = json.loads(NICHE_GROUPS_FILE.read_text(encoding="utf-8"))
            groups = _validate_niche_groups(data)
            if not groups:
                errors.append(f"Invalid niche_groups.json: {NICHE_GROUPS_FILE}")
        except (json.JSONDecodeError, OSError) as exc:
            errors.append(f"Invalid niche_groups.json: {exc}")
    elif NICHES_FILE.exists():
        try:
            data = json.loads(NICHES_FILE.read_text(encoding="utf-8"))
            if not isinstance(data, list) or not [x for x in data if isinstance(x, str) and x.strip()]:
                errors.append(f"Invalid niches.json: {NICHES_FILE}")
        except (json.JSONDecodeError, OSError) as exc:
            errors.append(f"Invalid niches.json: {exc}")
    else:
        errors.append(f"Missing niche_groups.json/niches.json in {NICHES_FILE.parent}")

    if not COUNTRIES_FILE.exists():
        errors.append(f"Missing countries.json: {COUNTRIES_FILE}")
    elif COUNTRIES_FILE.stat().st_size == 0:
        errors.append(f"Empty countries.json: {COUNTRIES_FILE}")
    else:
        try:
            data = json.loads(COUNTRIES_FILE.read_text(encoding="utf-8"))
            if not data:
                errors.append("countries.json has no data")
        except (json.JSONDecodeError, OSError) as exc:
            errors.append(f"Invalid countries.json: {exc}")
    return errors


def sanitize_url(url: str) -> str:
    """Normalise and validate a URL.

    * Ensures the URL has a scheme (defaults to ``https://``).
    * Lowercases the netloc.
    * Strips trailing whitespace.
    """
    url = url.strip()
    if not url:
        return ""
    if "://" not in url:
        url = "https://" + url
    parsed = urlparse(url)
    # Rebuild with lowercase netloc and no fragment
    clean = parsed._replace(netloc=parsed.netloc.lower(), fragment="").geturl()
    return clean

def _load_string_list(path: Path, label: str) -> list[str]:
    """Load a JSON file containing a list of strings."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, list):
            strings = [str(item) for item in data if isinstance(item, str)]
            if not strings:
                logger.warning("%s contains no valid string entries", label)
            return strings
        logger.warning("%s is not a list — returning empty", label)
        return []
    except (FileNotFoundError, json.JSONDecodeError, OSError) as exc:
        logger.warning("Failed to load %s: %s", label, exc)
        return []


def canonical_store_url(url: str) -> str:
    """Return a canonical form of a store URL for deduplication.

    Normalises scheme (to ``https``), host (lowercase, strip leading
    ``www.``), trailing slashes, query string, and fragment.
    """
    if not isinstance(url, str):
        url = "" if url is None else str(url)
    url = url.strip()
    if not url:
        return ""
    if not re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", url):
        url = "https://" + url
    parsed = urlparse(url)
    scheme = "https"
    netloc = (parsed.netloc or "").lower()
    if netloc.startswith("www."):
        netloc = netloc[4:]
    path = (parsed.path or "").rstrip("/")
    return urlunparse((scheme, netloc, path, "", "", ""))
