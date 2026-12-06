"""Orchestrator — manages the full 7-phase client hunting pipeline.

Pipeline phases:
    1. Facebook Ad Library Collection
    2. Product URL Filtering (built into the scraper)
    3. Initial Lead Database Storage
    4. Facebook Page Enrichment
    5. Store Qualification & Enrichment
    6. Create Notion Lead
    7. Completion
"""
from __future__ import annotations

import asyncio
import fcntl
import gc
import json
import logging
import os
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
import pytz

from client_hunting.config import (
    NOTION_TOKEN,
    NOTION_CLIENTS_HUNTING_DB,
    TELEGRAM_BOT_TOKEN,
    TELEGRAM_CHAT_ID,
    TIMEZONE,
    SCHEDULE_DAY,
    SCHEDULE_HOUR,
    SCHEDULE_MINUTE,
    NOTION_RATE_LIMIT_RPS,
    NOTION_RATE_LIMIT_BURST,
    CLIENT_HUNTING_LOG_PATH,
    CLIENT_HUNTING_DIR,
)
from client_hunting import config as _config
settings = _config.settings
from client_hunting.connectivity import ConnectivityMonitor
from client_hunting.database import ClientHuntingDB
from client_hunting.scraper import FacebookScraper
from client_hunting.store_analyzer import StoreAnalyzer
from client_hunting.shopify_verifier import ShopifyVerifier
from client_hunting.notion_client import NotionClient
from client_hunting.notifier import Notifier
try:
    from core.tool_coordinator import (
        mark_running_async,
        mark_idle_async,
    )
except Exception:  # pragma: no cover - standalone fallback
    async def mark_running_async(tool_name: str) -> None:
        return None

    async def mark_idle_async() -> None:
        return None

from client_hunting.rate_limiter import TokenBucketRateLimiter
from client_hunting.country_names import COUNTRY_NAMES
from client_hunting.utils import (
    generate_session_id,
    load_niches,
    load_niche_groups,
    load_countries,
    validate_data_files,
    canonical_store_url,
)
try:
    from tools.error_tracker import log as track_error
except Exception:  # pragma: no cover - standalone fallback
    def track_error(*args, **kwargs) -> str:
        return ""

from email_validator import validate_email, EmailNotValidError
from playwright.async_api import async_playwright

logger = logging.getLogger(__name__)

PAGE_AGE_LIMIT_DAYS = 50
_SCRAPE_HELPER = Path(__file__).resolve().parent / "scrape_helper.py"
_HEARTBEAT_INTERVAL_S = 15
_STALE_SESSION_SECONDS = 600
_LOCK_FILE = CLIENT_HUNTING_DIR / "orchestrator.lock"

class ClientHuntingOrchestrator:
    """Orchestrates the full client hunting lifecycle.

    Pipeline phases:
        1. Load niches/countries, create session
        2. For each niche: scrape Facebook Ad Library
        3. Store filtered records with status='New'
        4. Enrich Facebook page info (ID, creation date)
        5. Age-validate stores & run StoreAnalyzer
        6. Sync qualified leads to Notion
        7. Mark niche complete

    Supports start / stop / pause / resume controls and checkpoint
    persistence for graceful interruption.
    """

    def __init__(
        self,
        notifier: Notifier | None = None,
        db: ClientHuntingDB | None = None,
    ) -> None:
        self._notifier = notifier or Notifier(
            bot_token=TELEGRAM_BOT_TOKEN,
            chat_id=TELEGRAM_CHAT_ID,
        )
        self._db = db or ClientHuntingDB()
        self._stop_event = asyncio.Event()
        self._pause_event = asyncio.Event()
        self._pause_event.set()  # Not paused by default
        self._running = False
        self._current_session_id: str | None = None
        self._store_analyzer = StoreAnalyzer()
        self._shopify_verifier = ShopifyVerifier()
        self._scheduler: AsyncIOScheduler | None = None
        self._connectivity = ConnectivityMonitor()
        self._country_start_time: float = 0.0
        self._lock_file: Any | None = None

    # ------------------------------------------------------------------
    # Public helpers
    # ------------------------------------------------------------------

    def get_unfinished_sessions(self) -> list[dict[str, str]]:
        """Return all unfinished (non-completed) sessions for crash recovery."""
        return self._db.get_unfinished_sessions()

    # ------------------------------------------------------------------
    # Lifecycle: start / stop / pause / resume
    # ------------------------------------------------------------------

    async def start(self, max_runtime_seconds: int | None = None) -> None:
        """Begin a full client hunting session (or resume an unfinished one).

        Acquires an exclusive process-level lock (one instance at a time),
        then validates data files, checks Playwright availability, and
        enters the 7-phase pipeline loop.

        Parameters
        ----------
        max_runtime_seconds:
            Optional wall-clock budget. When exceeded, the orchestrator stops
            before starting the next niche/country, preserves the incomplete
            session for resume, and skips full-completion cleanup.
        """
        if self._running:
            logger.warning("Orchestrator start() called while already running — ignoring")
            return

        if not self._try_acquire_lock():
            msg = (
                "Another Client Hunting instance is already running — refusing to start"
            )
            logger.warning(msg)
            await self._notifier.send_message(f"\u26D4 {msg}")
            return

        try:
            await self._start_locked(max_runtime_seconds=max_runtime_seconds)
        finally:
            self._release_lock()

    async def _start_locked(self, max_runtime_seconds: int | None = None) -> None:
        """Run validation and the session pipeline while holding the instance lock."""
        logger.info("Client Hunting orchestrator starting...")
        self._deadline_monotonic: float | None = (
            time.monotonic() + max_runtime_seconds
            if max_runtime_seconds is not None
            else None
        )

        # --- Validate data files ---
        data_errors = validate_data_files()
        if data_errors:
            msg = "Data file validation failed: " + "; ".join(data_errors)
            logger.critical(msg)
            track_error(msg, severity="critical", location="orchestrator.start")
            await self._notifier.send_message(f"\u274C {msg}")
            return

        # --- Validate Playwright browsers ---
        if not await self._check_playwright_browsers():
            msg = (
                "Playwright browsers not installed. "
                "Run: playwright install"
            )
            logger.critical(msg)
            track_error(msg, severity="critical", location="orchestrator.start")
            await self._notifier.send_message(f"\u274C {msg}")
            return

        self._running = True
        self._stop_event.clear()
        self._pause_event.set()

        # --- Start connectivity monitor ---
        await self._connectivity.start()

        # --- Resolve niche groups + countries ---
        groups = load_niche_groups()
        if not groups:
            msg = "No niche groups loaded — cannot start session"
            logger.error(msg)
            await self._notifier.send_message(f"\u274C {msg}")
            return
        niches = [n for g in groups for n in g.get("niches", [])]
        niches_total = len(niches)

        countries = load_countries()
        if not countries:
            countries = [{"code": "US", "name": "United States"}]
            logger.warning("countries.json empty or missing — falling back to US only")

        # --- Find or create session ---
        unfinished = self._db.get_unfinished_sessions()
        if unfinished:
            session = unfinished[0]
            session_id = session["session_id"]
            logger.info("Resuming unfinished session: %s", session_id)
            await self._notifier.send_message(f"\u267B\uFE0F Resuming session {session_id}")
            if session.get("status") == "failed":
                self._db.update_session(session_id, status="running", error=None)
            self._db.update_session(session_id, groups_total=len(groups), countries_total=len(countries))
        else:
            country = countries[0]["code"]
            session_id = generate_session_id()
            self._db.create_session(
                session_id, country, countries_total=len(countries), groups_total=len(groups)
            )
            logger.info(
                "New session: %s countries=%d groups=%d niches=%d",
                session_id, len(countries), len(groups), niches_total,
            )
            group_names = ", ".join(g.get("name", g.get("id", "?")) for g in groups)
            await self._notifier.send_message(
                f"\U0001F680 New client hunting session started: {session_id}\n"
                f"Countries: {len(countries)}\n"
                f"Groups: {len(groups)} ({group_names})\n"
                f"Niches: {niches_total}"
            )

        # --- Mark stale sessions as failed (only one session at a time) ---
        if unfinished:
            self._db.mark_stale_sessions_failed(
                exclude_session_id=session_id,
                stale_after_seconds=_STALE_SESSION_SECONDS,
            )
        else:
            self._db.mark_stale_sessions_failed(stale_after_seconds=_STALE_SESSION_SECONDS)

        self._current_session_id = session_id

        # --- Determine start indices ---
        start_group_idx = 0
        start_country_idx = 0
        start_niche_idx = 0
        if unfinished:
            checkpoint = self._db.get_session_checkpoint(session_id)
            if checkpoint:
                start_group_idx = checkpoint.get("current_group_idx", 0)
                start_country_idx = checkpoint.get("current_country_idx", 0)
                start_niche_idx = checkpoint.get("current_niche_idx", 0)
                logger.info(
                    "Resuming from group=%d country=%d niche=%d",
                    start_group_idx, start_country_idx, start_niche_idx,
                )

        self._last_run_reason = "unknown"

        # --- Pipeline loop ---
        heartbeat_task = asyncio.create_task(self._heartbeat_loop(session_id))
        await mark_running_async("client_hunting")
        pipeline_result: dict[str, Any] = {"completed": False, "reason": "unknown"}
        try:
            pipeline_result = await self._run_pipeline(
                session_id, groups, countries,
                start_group_idx=start_group_idx,
                start_country_idx=start_country_idx,
                start_niche_idx=start_niche_idx,
            )
        except Exception as exc:
            logger.exception("Pipeline crashed: %s", exc)
            track_error(
                f"Pipeline crashed: {exc}",
                severity="critical",
                location="orchestrator._run_pipeline",
            )
            self._db.update_session(session_id, status="failed", error=str(exc))
            await self._notifier.send_message(f"\U0001F4A5 Pipeline crashed: {exc}")
            pipeline_result = {"completed": False, "reason": "crash"}
        finally:
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except asyncio.CancelledError:
                pass
            await mark_idle_async()
            await self._connectivity.stop()
            await self._shopify_verifier.close()
            self._running = False

        self._last_run_reason = str(pipeline_result.get("reason", "unknown"))
        completed = bool(pipeline_result.get("completed"))

        # --- Summary ---
        summary = self._db.get_session_summary(session_id)
        bd = summary["breakdown"]
        status_label = "Session Complete" if completed else "Session Incomplete"
        await self._notifier.send_message(
            f"\U0001F4CA {status_label} ({self._last_run_reason})\n"
            f"\U0001F4CB {session_id}\n"
            f"\U0001F30D Countries: {summary['countries_completed']}/{summary['countries_total']}\n"
            f"\U0001F4DA Niches: {summary['niches_completed']}/{summary['niches_total']}\n"
            f"\U0001F4CA Total Records: {summary['total_records']}\n"
            f"   \u2705 Done: {bd.get('Done', 0)}\n"
            f"   \U0001F50D Analyzed: {bd.get('Analyzed', 0)}\n"
            f"   \U0001F50D fb_checked: {bd.get('fb_checked', 0)}\n"
            f"   \U0001F195 New: {bd.get('New', 0)}\n"
            f"   \u23ED Skip: {bd.get('Skip', 0)}"
        )

        # Full-completion cleanup ONLY when the pipeline actually finished.
        if completed:
            self._db.cleanup_completed_session()
            open(CLIENT_HUNTING_LOG_PATH, "w").close()

                # --- Schedule weekly ---
        self._schedule_weekly()

    def _try_acquire_lock(self) -> bool:
        """Acquire process-level exclusive lock, or refuse if another
        instance already holds it (one orchestrator at a time)."""
        try:
            lock_file = open(_LOCK_FILE, "w")
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            lock_file.write(str(os.getpid()))
            lock_file.flush()
            self._lock_file = lock_file
            logger.info("Instance lock acquired (pid=%d)", os.getpid())
            return True
        except OSError:
            return False

    def _release_lock(self) -> None:
        """Release the instance lock (no-op if never acquired)."""
        if self._lock_file is None:
            return
        try:
            fcntl.flock(self._lock_file, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            self._lock_file.close()
        except OSError:
            pass
        self._lock_file = None
        logger.info("Instance lock released")

    async def _heartbeat_loop(self, session_id: str) -> None:
        """Periodically touch the session's ``updated_at`` to prove liveness."""
        while True:
            await asyncio.sleep(_HEARTBEAT_INTERVAL_S)
            try:
                self._db.heartbeat(session_id)
            except Exception:
                logger.debug(
                    "Heartbeat failed for %s", session_id, exc_info=True,
                )

    async def stop(self) -> None:
        """Gracefully stop the current session."""
        logger.info("Orchestrator: stop requested")
        self._stop_event.set()
        if self._current_session_id:
            self._db.update_session(
                self._current_session_id,
                status="stopped",
                manually_stopped=1,
            )
            await self._notifier.send_message(
                f"\u23F9 Session {self._current_session_id} stopped"
            )
        self._running = False

    async def pause(self) -> None:
        """Pause the session after the current phase completes."""
        logger.info("Orchestrator: pause requested")
        self._pause_event.clear()
        if self._current_session_id:
            await self._notifier.send_message(
                f"\u23F8\uFE0F Session {self._current_session_id} paused"
            )

    async def resume(self) -> None:
        """Resume a paused session."""
        logger.info("Orchestrator: resume requested")
        self._pause_event.set()
        if self._current_session_id:
            await self._notifier.send_message(
                f"\u25B6\uFE0F Session {self._current_session_id} resumed"
            )

    def is_running(self) -> bool:
        """Return ``True`` if a session is currently active."""
        return self._running

    def start_scheduler(self) -> None:
        """Start the weekly scheduler without beginning a session.

        Call this on system boot so that the weekly cron job is active.
        The scheduler will invoke ``start()`` automatically on the
        configured day/time from ``.env``.
        """
        logger.info(
            "Starting client hunting scheduler (env: %s %02d:%02d %s)",
            SCHEDULE_DAY, SCHEDULE_HOUR, SCHEDULE_MINUTE, TIMEZONE,
        )
        self._schedule_weekly()

    # ------------------------------------------------------------------
    # Pipeline
    # ------------------------------------------------------------------

    def _deadline_reached(self) -> bool:
        deadline = getattr(self, "_deadline_monotonic", None)
        return deadline is not None and time.monotonic() >= deadline

    async def _run_pipeline(
        self, session_id: str, groups: list[dict[str, Any]], countries: list[dict[str, str]],
        start_group_idx: int = 0, start_country_idx: int = 0, start_niche_idx: int = 0,
    ) -> dict[str, Any]:
        """Execute pipeline in group -> country -> niche order.

        Returns a result dict: {completed: bool, reason: str}.
        Reasons: all_complete, group_complete, deadline, stopped.
        """
        if not groups or not countries:
            return {"completed": True, "reason": "all_complete"}

        total_groups = len(groups)
        for g_idx, group in enumerate(groups):
            if self._stop_event.is_set():
                logger.info("Pipeline: stop event received — breaking")
                return {"completed": False, "reason": "stopped"}
            if g_idx < start_group_idx:
                continue

            group_id = str(group.get("id", g_idx))
            group_name = str(group.get("name", group_id))
            niches = list(group.get("niches", []))
            if not niches:
                logger.warning("Skipping empty group: %s", group_name)
                continue

            logger.info(
                ">>> [%d/%d] Processing group: %s (%d niches, %d countries)",
                g_idx + 1, total_groups, group_name, len(niches), len(countries),
            )
            self._db.update_session(session_id, current_group_idx=g_idx)

            group_country_start = start_country_idx if g_idx == start_group_idx else 0
            for c_idx, country_data in enumerate(countries):
                if self._stop_event.is_set():
                    logger.info("Pipeline: stop event received — breaking")
                    return {"completed": False, "reason": "stopped"}
                if self._deadline_reached():
                    logger.info("Pipeline: runtime deadline reached before group=%s country=%d", group_name, c_idx + 1)
                    return {"completed": False, "reason": "deadline"}
                if c_idx < group_country_start:
                    continue

                country_code = country_data["code"]
                country_name = country_data.get("name", country_code)
                logger.info(
                    ">>> Group %s [%d/%d] country %s (%s)",
                    group_name, c_idx + 1, len(countries), country_name, country_code,
                )
                self._country_start_time = time.monotonic()

                niche_start = (
                    start_niche_idx
                    if g_idx == start_group_idx and c_idx == group_country_start
                    else 0
                )
                for idx, niche in enumerate(niches):
                    if self._stop_event.is_set():
                        logger.info("Pipeline: stop event received — breaking")
                        return {"completed": False, "reason": "stopped"}
                    if self._deadline_reached():
                        logger.info(
                            "Pipeline: runtime deadline reached before niche %s (%d/%d) group=%s country=%s",
                            niche, idx + 1, len(niches), group_name, country_code,
                        )
                        return {"completed": False, "reason": "deadline"}
                    if idx < niche_start:
                        continue

                    await self._connectivity.wait_for_online()
                    await self._pause_event.wait()

                    progress = self._db.get_niche_progress(
                        session_id, niche, country=country_code, phase="overall",
                    )
                    if progress and progress.get("status") == "completed":
                        logger.info("Niche already completed, skipping: %s", niche)
                        self._db.update_session_checkpoint(session_id, g_idx, c_idx, idx + 1)
                        continue

                    logger.info(
                        ">>> [%d/%d] niche=%s | group=%s | country=%s",
                        idx + 1, len(niches), niche, group_name, country_code,
                    )
                    await self._run_niche_pipeline(session_id, niche, country_code)

                    self._db.update_session_checkpoint(session_id, g_idx, c_idx, idx + 1)
                    gc.collect()
                    await asyncio.sleep(3)
                    logger.info(
                        "<<< [%d/%d] niche complete: %s | group=%s | country=%s",
                        idx + 1, len(niches), niche, group_name, country_code,
                    )

                # Country done for this group
                self._db.update_session_checkpoint(session_id, g_idx, c_idx + 1, 0)
                self._db.update_session(
                    session_id,
                    current_group_idx=g_idx,
                    current_country_idx=c_idx + 1,
                    current_niche_idx=0,
                )
                country_elapsed = time.monotonic() - self._country_start_time
                all_records = self._db.get_records_by_status(session_id)
                country_recs = [r for r in all_records if r.get("country") == country_code]
                group_niche_set = set(niches)
                group_recs = [r for r in country_recs if r.get("niche") in group_niche_set]
                done = sum(1 for r in group_recs if r.get("status") == "Done")
                analyzed = sum(1 for r in group_recs if r.get("status") == "Analyzed")
                fb_checked = sum(1 for r in group_recs if r.get("status") == "fb_checked")
                new_st = sum(1 for r in group_recs if r.get("status") == "New")
                skipped = sum(1 for r in group_recs if r.get("status") == "Skip")
                await self._notifier.send_message(
                    f"\u2705 Group {g_idx + 1}/{total_groups}: {group_name}\n"
                    f"\U0001F30D Country {c_idx + 1}/{len(countries)}: {country_name} ({country_code})\n"
                    f"\u23F1 Duration: {country_elapsed / 60:.1f} min\n"
                    f"\U0001F4CA Group-country records: {len(group_recs)}\n"
                    f"   \u2705 Done: {done}\n"
                    f"   \U0001F50D Analyzed: {analyzed}\n"
                    f"   \U0001F50D fb_checked: {fb_checked}\n"
                    f"   \U0001F195 New: {new_st}\n"
                    f"   \u23ED Skip: {skipped}"
                )

            # Group complete across all countries -> checkpoint next group and exit for fresh dispatch
            next_group_idx = g_idx + 1
            self._db.update_session(
                session_id,
                current_group_idx=next_group_idx,
                current_country_idx=0,
                current_niche_idx=0,
                status="running",
            )
            self._db.update_session_checkpoint(session_id, next_group_idx, 0, 0)
            await self._notifier.send_message(
                f"\U0001F3C1 Group complete: {group_name} ({g_idx + 1}/{total_groups})\n"
                f"Next: {'fresh run for next group' if next_group_idx < total_groups else 'all groups complete'}"
            )
            if next_group_idx < total_groups:
                return {"completed": False, "reason": "group_complete", "group": group_name, "next_group_idx": next_group_idx}

        # All groups/countries done
        self._db.update_session(session_id, status="completed")
        logger.info("Pipeline complete for session %s", session_id)
        try:
            await self.backfill_notion_emails()
        except Exception as exc:
            logger.warning("Notion email backfill failed: %s", exc)
        return {"completed": True, "reason": "all_complete"}

    async def _run_niche_pipeline(
        self, session_id: str, niche: str, country: str
    ) -> None:
        """Run the full 7-phase pipeline for a single niche.

        On resume, if a "stored" checkpoint exists for this niche,
        Phases 1–3.5 are skipped (scraping, storing, Shopify check)
        and the pipeline resumes directly from Phase 4 using the
        records that were already saved to the database.
        """
        logger.info("Processing niche: %s", niche)
        stored_count = 0  # May be populated by Phase 3 or via checkpoint

        # ------------------------------------------------------------------
        # Checkpoint check: was this niche already scraped + stored?
        # ------------------------------------------------------------------
        stored_urls = self._db.get_checkpoint(session_id, niche, "stored", country=country)
        if stored_urls is not None:
            logger.info(
                "Checkpoint found for niche=%s — "
                "%d stores already stored, skipping Phases 1–3.5",
                niche, len(stored_urls),
            )
            self._db.upsert_niche_progress(
                session_id, niche, "scraping", "completed", country=country,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "storing", "completed", country=country,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "shopify_check", "completed", country=country,
            )
        else:
            # ------------------------------------------------------------------
            # Phase 1-2: Facebook Ad Library Collection + Product URL Filtering
            # ------------------------------------------------------------------
            self._db.upsert_niche_progress(
                session_id, niche, "scraping", "running", country=country,
            )
            scraped_stores: list[dict[str, Any]] = []

            scrape_url = FacebookScraper._build_ads_library_url(niche, country)
            date_range_days = int(getattr(settings, "FB_ADS_DATE_RANGE_DAYS", 0) or 0)
            if date_range_days > 0:
                scrape_url = self._add_date_range(scrape_url, days=date_range_days)
            max_cards = int(getattr(settings, "FB_SCRAPE_MAX_CARDS", 3000) or 3000)
            scrape_timeout_s = max(600, int(getattr(settings, "FB_SCRAPE_DEADLINE_S", 1200) or 1200) + 120)
            logger.info("Scrape URL niche=%s country=%s max_cards=%s timeout_s=%s url=%s", niche, country, max_cards, scrape_timeout_s, scrape_url)

            max_attempts = 3
            for attempt in range(1, max_attempts + 1):
                if self._stop_event.is_set():
                    break
                stderr_text = ""
                try:
                    proc = await asyncio.create_subprocess_exec(
                        sys.executable, str(_SCRAPE_HELPER),
                        "--niche", niche,
                        "--country", country,
                        "--url", scrape_url,
                        "--max-cards", str(max_cards),
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
                    try:
                        stdout, stderr = await asyncio.wait_for(
                            proc.communicate(), timeout=scrape_timeout_s,
                        )
                        raw_stderr = (stderr or b"").decode("utf-8", errors="replace")
                        stderr_text = raw_stderr[:500]
                        # Forward scroll progress from subprocess to main log
                        for line in raw_stderr.splitlines():
                            if line.strip():
                                logger.info("[scrape_helper] %s", line.strip())
                    except asyncio.TimeoutError:
                        logger.warning(
                            "Scrape subprocess timed out after 600s "
                            "(attempt %d/%d) for niche=%s — killing...",
                            attempt, max_attempts, niche,
                        )
                        proc.kill()
                        await proc.wait()
                        raise TimeoutError("Scrape subprocess timed out")

                    if proc.returncode != 0:
                        raise RuntimeError(
                            f"Scrape helper exit code {proc.returncode}: {stderr_text}"
                        )

                    stores_data = json.loads(stdout.decode("utf-8"))
                    if not isinstance(stores_data, list):
                        raise RuntimeError(
                            f"Invalid output from scrape helper: "
                            f"expected list, got {type(stores_data).__name__}"
                        )
                    scraped_stores.extend(stores_data)
                    break
                except Exception as exc:
                    exc_str = str(exc)
                    full_msg = f"{exc_str} | {stderr_text}" if stderr_text else exc_str
                    is_retryable = (
                        "ERR_NAME_NOT_RESOLVED" in exc_str
                        or "ERR_NAME_NOT_RESOLVED" in stderr_text
                        or "TargetClosedError" in exc_str
                        or "TargetClosedError" in stderr_text
                        or "browser has been closed" in exc_str
                        or "BrokenPipeError" in exc_str
                        or "Broken pipe" in exc_str
                        or "timed out" in exc_str
                    )
                    if attempt < max_attempts and is_retryable:
                        logger.warning(
                            "Scrape attempt %d failed for niche=%s: %s "
                            "— retrying...",
                            attempt, niche, full_msg,
                        )
                        await asyncio.sleep(10)
                        continue
                    logger.exception(
                        "Scrape failed for niche=%s: %s", niche, full_msg,
                    )
                    track_error(
                        f"Scrape failed: {full_msg}", severity="high",
                        location=f"orchestrator.scrape({niche})",
                    )
                    self._db.upsert_niche_progress(
                        session_id, niche, "scraping", "failed",
                        country=country, error=full_msg,
                    )
                    return

            if not scraped_stores:
                logger.info("No stores found for niche: %s", niche)
                self._db.upsert_niche_progress(
                    session_id, niche, "scraping", "completed", country=country,
                )
                self._db.upsert_niche_progress(
                    session_id, niche, "overall", "completed", country=country,
                )
                return

            logger.info(
                "Scraped %d raw stores for niche=%s", len(scraped_stores), niche,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "scraping", "completed", country=country,
            )

            # ------------------------------------------------------------------
            # Phase 3: Initial Lead Database Storage
            # ------------------------------------------------------------------
            self._db.upsert_niche_progress(
                session_id, niche, "storing", "running", country=country,
            )
            stored_count = 0
            for store_data in scraped_stores:
                if self._stop_event.is_set():
                    break
                store_url = store_data.get("store_root_url", "")
                if not store_url:
                    continue
                self._db.store_record(session_id, niche, store_data)
                stored_count += 1

            logger.info("Stored %d records for niche=%s", stored_count, niche)
            self._db.upsert_niche_progress(
                session_id, niche, "storing", "completed", country=country,
            )

            # Persist checkpoint so future resumes skip Phases 1-3
            stored_url_list = [
                s["store_root_url"] for s in scraped_stores
                if s.get("store_root_url")
            ]
            self._db.save_checkpoint(
                session_id, niche, "stored", stored_url_list, country=country,
            )

            # ------------------------------------------------------------------
            # Phase 3.5: Shopify Verification — skip non-Shopify stores
            # ------------------------------------------------------------------
            self._db.upsert_niche_progress(
                session_id, niche, "shopify_check", "running", country=country,
            )
            new_records = self._db.get_records_by_niche(
                session_id, niche, status="New",
            )
            shopify_skipped = 0
            for record in new_records:
                if self._stop_event.is_set():
                    break
                store_url = record.get("store_root_url", "")
                if not store_url:
                    continue
                is_shopify = await self._shopify_verifier.verify(store_url)
                if not is_shopify:
                    self._db.update_record_status(
                        session_id, store_url, status="Skip",
                        error_log="Not a Shopify store",
                    )
                    shopify_skipped += 1
            if shopify_skipped:
                logger.info(
                    "Skipped %d non-Shopify stores for niche=%s",
                    shopify_skipped, niche,
                )
            self._db.upsert_niche_progress(
                session_id, niche, "shopify_check", "completed", country=country,
            )

        # ------------------------------------------------------------------
        # Phase 4: Facebook Page Enrichment
        # ------------------------------------------------------------------
        phase4_progress = self._db.get_niche_progress(
            session_id, niche, country=country, phase="fb_enrichment",
        )
        if phase4_progress and phase4_progress.get("status") == "completed":
            logger.info(
                "Phase 4 already completed for niche=%s — skipping", niche,
            )
            enriched_count = 0
            new_records: list[dict[str, Any]] = []
        else:
            self._db.upsert_niche_progress(
                session_id, niche, "fb_enrichment", "running", country=country,
            )
            new_records = self._db.get_records_by_niche(
                session_id, niche, status="New",
            )

            # Resume: skip records already enriched (checkpoint consulted),
            # so a mid-phase crash doesn't re-run expensive FB enrichment.
            skip_urls = set(
                self._db.get_checkpoint(
                    session_id, niche, "fb_enrichment", country=country,
                ) or []
            )
            if skip_urls:
                before = len(new_records)
                new_records = [
                    r for r in new_records
                    if r.get("store_root_url") not in skip_urls
                ]
                if len(new_records) != before:
                    logger.info(
                        "Resume: skipping %d already-enriched records "
                        "for niche=%s",
                        before - len(new_records), niche,
                    )

            # Phase 4 optimisation: one browser per niche instead of per record
            self._shared_pw = None
            self._shared_browser = None
            try:
                if new_records:
                    self._shared_pw = await async_playwright().start()
                    self._shared_browser = await self._shared_pw.chromium.launch(
                        headless=True,
                        args=[
                            "--no-sandbox",
                            "--disable-setuid-sandbox",
                            "--disable-dev-shm-usage",
                        ],
                    )

                enriched_count = 0
                completed_urls: list[str] = []
                for record in new_records:
                    if self._stop_event.is_set():
                        break
                    await self._connectivity.wait_for_online()
                    await self._pause_event.wait()
                    await asyncio.sleep(0.5)
                    try:
                        result_status = await self._enrich_facebook_page(
                            session_id, record,
                        )
                        enriched_count += 1
                        # Checkpoint only records that left the "New" state —
                        # a transient failure stays "New" and must be retried
                        # on resume, never silently skipped.
                        if result_status in ("fb_checked", "Skip"):
                            if record.get("store_root_url"):
                                completed_urls.append(record["store_root_url"])
                                self._db.save_checkpoint(
                                    session_id, niche, "fb_enrichment",
                                    completed_urls, country=country,
                                )
                    except Exception as exc:
                        logger.exception(
                            "Phase 4 failed for %s: %s",
                            record.get("fb_page_url", ""), exc,
                        )
                        track_error(
                            f"FB enrichment failed: {exc}",
                            severity="medium",
                            location=(
                                f"orchestrator.phase4({record.get('fb_page_url', '')})"
                            ),
                        )
            finally:
                if self._shared_browser is not None:
                    try:
                        await self._shared_browser.close()
                    except Exception:
                        pass
                    self._shared_browser = None
                if self._shared_pw is not None:
                    try:
                        await self._shared_pw.stop()
                    except Exception:
                        pass
                    self._shared_pw = None
                gc.collect()

            logger.info(
                "Enriched %d/%d FB pages for niche=%s",
                enriched_count, len(new_records), niche,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "fb_enrichment", "completed", country=country,
            )
            # Checkpoint for Phase 4 (incremental saves above already keep the
            # running list; refresh once more with the completed set).
            if completed_urls:
                self._db.save_checkpoint(
                    session_id, niche, "fb_enrichment", completed_urls, country=country,
                )

        # ------------------------------------------------------------------
        # Phase 5: Store Qualification & Enrichment
        # ------------------------------------------------------------------
        phase5_progress = self._db.get_niche_progress(
            session_id, niche, country=country, phase="analysis",
        )
        if phase5_progress and phase5_progress.get("status") == "completed":
            logger.info(
                "Phase 5 already completed for niche=%s — skipping", niche,
            )
            analyzed_count = 0
            fb_checked_records: list[dict[str, Any]] = []
        else:
            self._db.upsert_niche_progress(
                session_id, niche, "analysis", "running", country=country,
            )
            fb_checked_records = self._db.get_records_by_niche(
                session_id, niche, status="fb_checked",
            )

            # Resume: skip stores already analyzed (checkpoint consulted) so a
            # mid-phase crash doesn't re-scan stores (requests hit rate limits).
            skip_urls = set(
                self._db.get_checkpoint(
                    session_id, niche, "analysis", country=country,
                ) or []
            )
            if skip_urls:
                before = len(fb_checked_records)
                fb_checked_records = [
                    r for r in fb_checked_records
                    if r.get("store_root_url") not in skip_urls
                ]
                if len(fb_checked_records) != before:
                    logger.info(
                        "Resume: skipping %d already-analyzed stores "
                        "for niche=%s",
                        before - len(fb_checked_records), niche,
                    )

            analyzed_count = 0
            analyzed_urls: list[str] = []
            for record in fb_checked_records:
                if self._stop_event.is_set():
                    break
                await self._connectivity.wait_for_online()
                await self._pause_event.wait()
                await asyncio.sleep(0.3)  # rate-limit store scanning
                try:
                    await self._qualify_and_enrich_store(session_id, record)
                    analyzed_count += 1
                    # Incremental checkpoint so a resume skips this store.
                    if record.get("store_root_url"):
                        analyzed_urls.append(record["store_root_url"])
                        self._db.save_checkpoint(
                            session_id, niche, "analysis",
                            analyzed_urls, country=country,
                        )
                except Exception as exc:
                    logger.exception(
                        "Phase 5 failed for %s: %s",
                        record.get("store_root_url", ""), exc,
                    )
                    track_error(
                        f"Store qualification failed: {exc}",
                        severity="medium",
                        location=(
                            f"orchestrator.phase5("
                            f"{record.get('store_root_url', '')})"
                        ),
                    )

            logger.info(
                "Analyzed %d/%d stores for niche=%s",
                analyzed_count, len(fb_checked_records), niche,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "analysis", "completed", country=country,
            )
            # Checkpoint for Phase 5 (incremental saves keep the running list).
            if analyzed_urls:
                self._db.save_checkpoint(
                    session_id, niche, "analysis", analyzed_urls, country=country,
                )

        # ------------------------------------------------------------------
        # Phase 6: Create Notion Lead (spec lines 260-276)
        # ------------------------------------------------------------------
        phase6_progress = self._db.get_niche_progress(
            session_id, niche, country=country, phase="notion_sync",
        )
        if phase6_progress and phase6_progress.get("status") == "completed":
            logger.info(
                "Phase 6 already completed for niche=%s — skipping", niche,
            )
            notion_count = 0
            analyzed_records: list[dict[str, Any]] = []
        else:
            self._db.upsert_niche_progress(
                session_id, niche, "notion_sync", "running", country=country,
            )
            # Redesign: Phase 5 sets "Analyzed", Phase 6 syncs them to Notion
            analyzed_records = self._db.get_records_by_niche(
                session_id, niche, status="Analyzed",
            )

            # Requirement: leads without email have no value. Only sync records
            # with collected Facebook + store email; leave no-email records
            # out of Notion until exhaustive email collection succeeds.
            before_email_filter = len(analyzed_records)
            analyzed_records = [
                r for r in analyzed_records
                if (str(r.get("emails") or "").strip() or str(r.get("primary_email") or "").strip())
            ]
            if len(analyzed_records) != before_email_filter:
                logger.info(
                    "Skipping %d no-email records for Notion niche=%s",
                    before_email_filter - len(analyzed_records), niche,
                )

            # Resume: skip records already synced (checkpoint consulted) so a
            # mid-phase crash doesn't create duplicate Notion pages.
            skip_urls = set(
                self._db.get_checkpoint(
                    session_id, niche, "notion_sync", country=country,
                ) or []
            )
            if skip_urls:
                before = len(analyzed_records)
                analyzed_records = [
                    r for r in analyzed_records
                    if r.get("store_root_url") not in skip_urls
                ]
                if len(analyzed_records) != before:
                    logger.info(
                        "Resume: skipping %d already-synced records "
                        "for niche=%s",
                        before - len(analyzed_records), niche,
                    )

            notion_count = 0
            notion_urls: list[str] = []
            for record in analyzed_records:
                if self._stop_event.is_set():
                    break
                await self._connectivity.wait_for_online()
                await self._pause_event.wait()
                await asyncio.sleep(0.3)  # rate-limit Notion API calls
                try:
                    await self._sync_to_notion(record)
                    # Per spec Phase 7: fb_checked → Done after Notion creation
                    self._db.update_record_status(
                        session_id, record["store_root_url"], "Done",
                    )
                    notion_count += 1
                    # Incremental checkpoint so a resume skips this record.
                    if record.get("store_root_url"):
                        notion_urls.append(record["store_root_url"])
                        self._db.save_checkpoint(
                            session_id, niche, "notion_sync",
                            notion_urls, country=country,
                        )
                except Exception as exc:
                    logger.exception(
                        "Notion sync failed for %s: %s",
                        record.get("store_root_url", ""), exc,
                    )
                    track_error(
                        f"Notion sync failed: {exc}",
                        severity="medium",
                        location=(
                            f"orchestrator.phase6("
                            f"{record.get('store_root_url', '')})"
                        ),
                    )

            logger.info(
                "Synced %d/%d records to Notion for niche=%s",
                notion_count, len(analyzed_records), niche,
            )
            self._db.upsert_niche_progress(
                session_id, niche, "notion_sync", "completed", country=country,
            )
            if notion_urls:
                self._db.save_checkpoint(
                    session_id, niche, "notion_sync", notion_urls, country=country,
                )

        # ------------------------------------------------------------------
        # Phase 7: Completion
        # ------------------------------------------------------------------
        # Per spec: niche overview logged — no Telegram per-niche to avoid spam
        new_records_count = len(new_records) if new_records else 0
        logger.info(
            "Niche %s completed: stored=%d, fb_enriched=%d/%d, "
            "analyzed=%d/%d, notion_synced=%d",
            niche, stored_count, enriched_count, new_records_count,
            analyzed_count, len(fb_checked_records), notion_count,
        )
        self._db.upsert_niche_progress(
            session_id, niche, "overall", "completed", country=country,
        )

    # ------------------------------------------------------------------
    # Phase 4 — Facebook Page Enrichment
    # ------------------------------------------------------------------

    async def _enrich_facebook_page(
        self, session_id: str, record: dict[str, Any]
    ) -> str:
        """Extract ``fb_page_id`` and ``fb_page_creation_date`` from the
        Facebook page transparency view.

        Opens ``{fb_page_url}?sk=about_profile_transparency`` with
        Playwright, closes the login modal if it appears, then parses
        the page text for the page ID and creation date.

        Returns the record's resulting status: ``"fb_checked"``/``"Skip"``
        (terminal) or ``"New"`` (transient failure, record must be retried)
        or ``""`` when there is nothing to enrich.
        """
        fb_page_url = record.get("fb_page_url", "")
        if not fb_page_url:
            return ""

        # Candidate numeric ID from URL (profile.php?id=... or /<digits>).
        # Not trusted as authoritative Page ID; transparency-parsed Page ID wins.
        url_path_id = ""
        try:
            m_profile = re.search(r"facebook\.com/profile\.php\?id=(\d{10,})", fb_page_url)
            m_digits = re.search(r"facebook\.com/(\d{10,})(?:[/?#]|$)", fb_page_url)
            if m_profile:
                url_path_id = m_profile.group(1)
            elif m_digits:
                url_path_id = m_digits.group(1)
        except Exception:
            pass

        trans_url = fb_page_url.rstrip("/") + "?sk=about_profile_transparency"

        # Suppress TargetClosedError during Phase 4 (same as scraper)
        loop = asyncio.get_running_loop()
        orig_handler = loop.get_exception_handler()

        def _suppress_target_closed(l: Any, ctx: dict[str, Any]) -> None:
            exc = ctx.get("exception")
            if exc is not None and (
                "TargetClosedError" in type(exc).__name__
                or "Target closed" in str(exc)
            ):
                return
            if orig_handler:
                orig_handler(l, ctx)
            else:
                l.default_exception_handler(ctx)

        loop.set_exception_handler(_suppress_target_closed)

        fb_page_id = ""
        fb_page_creation_date = ""
        fb_ad_library_link = ""
        fb_phones = ""
        fb_emails_set: set[str] = set()
        enrichment_error = ""

        # Use shared browser from Phase 4 wrapper if available, else create own
        p = getattr(self, '_shared_pw', None)
        browser = getattr(self, '_shared_browser', None)
        _own_browser = False
        if browser is None:
            _own_browser = True
            p = await async_playwright().start()
            browser = await p.chromium.launch(
                headless=True,
                args=[
                    "--no-sandbox",
                    "--disable-setuid-sandbox",
                    "--disable-dev-shm-usage",
                ],
            )
        async def _dismiss_fb_dialogs(pg: Any) -> None:
            selectors = [
                '[aria-label="Close"]',
                '[aria-label="Decline optional cookies"]',
                '[aria-label="Allow essential and optional cookies"]',
                '[aria-label="Allow all cookies"]',
                'div[role="dialog"] [aria-label="Close"]',
                'div[role="dialog"] [role="button"][aria-label="Close"]',
            ]
            for sel in selectors:
                try:
                    loc = pg.locator(sel)
                    if await loc.count() > 0:
                        await loc.first.click(timeout=1500)
                        await pg.wait_for_timeout(800)
                except Exception:
                    pass
            try:
                await pg.keyboard.press("Escape")
                await pg.wait_for_timeout(500)
            except Exception:
                pass
            # Some login modals have "Not now" / "Close" text buttons
            for txt in ["Close", "Not now", "Not Now"]:
                try:
                    btn = pg.get_by_role("button", name=txt, exact=True)
                    if await btn.count() > 0:
                        await btn.first.click(timeout=1500)
                        await pg.wait_for_timeout(800)
                except Exception:
                    pass

        async def _click_tab(pg: Any, names: list[str]) -> bool:
            for name in names:
                try:
                    # role=tab or role=link or generic clickable text
                    for role in ("tab", "link", "button"):
                        loc = pg.get_by_role(role, name=re.compile(name, re.I))
                        if await loc.count() > 0:
                            await loc.first.scroll_into_view_if_needed(timeout=2000)
                            await loc.first.click(timeout=2500)
                            await pg.wait_for_timeout(1500)
                            return True
                except Exception:
                    pass
                try:
                    loc = pg.locator(f'a:has-text("{name}")')
                    if await loc.count() > 0:
                        await loc.first.click(timeout=2500)
                        await pg.wait_for_timeout(1500)
                        return True
                except Exception:
                    pass
            return False

        def _extract_id_from_text(text: str, html: str = "") -> str:
            patterns = [
                r"(\d{10,})\s*Page\s*ID",
                r"Page\s*ID\s*[:#]?\s*(\d{10,})",
                r'"pageID"\s*:\s*"(\d{10,})"',
                r'"page_id"\s*:\s*"(\d{10,})"',
                r'delegate_page\[\"id\"\]\s*=\s*\"(\d{10,})\"',
                r'profile_id=(\d{10,})',
                r'view_all_page_id=(\d{10,})',
                r'"associated_page_id"\s*:\s*"(\d{10,})"',
            ]
            for src in (text or "", html or ""):
                if not src:
                    continue
                for pat in patterns:
                    m = re.search(pat, src, re.IGNORECASE)
                    if m:
                        return m.group(1)
            return ""

        def _extract_creation_date(text: str, html: str = "") -> str:
            date_patterns = [
                # "21 March 2025\nCreation date" — date BEFORE label
                r"(\d{1,2}(?:st|nd|rd|th)?\s+[A-Za-z]+\.?\s+\d{4})\s*\n?\s*Creation\s*date",
                # "Creation date: 21 March 2025" — label BEFORE numeric-first date
                r"Creation\s*date\s*[:\-]?\s*\n?\s*(\d{1,2}(?:st|nd|rd|th)?\s+[A-Za-z]+\.?\s+\d{4}|\d{4}-\d{2}-\d{2})",
                # "Creation date: March 21, 2025" — label BEFORE month-first date
                r"Creation\s*date\s*[:\-]?\s*\n?\s*([A-Za-z]+\.?\s+\d{1,2}(?:st|nd|rd|th)?,?\s*\d{4})",
                # "Page created 21 March 2025" / "Page created: March 21, 2025"
                r"[Pp]age\s+created\s*[:\-]?\s*(\d{1,2}(?:st|nd|rd|th)?\s+[A-Za-z]+\.?\s+\d{4}|[A-Za-z]+\s+\d{1,2}(?:st|nd|rd|th)?,?\s*\d{4})",
                # "Created on 21 March 2025"
                r"[Cc]reated\s+on\s*[:\-]?\s*(\d{1,2}(?:st|nd|rd|th)?\s+[A-Za-z]+\.?\s+\d{4}|[A-Za-z]+\s+\d{1,2}(?:st|nd|rd|th)?,?\s*\d{4})",
                # ISO: "2025-03-21\nCreation date"
                r"(\d{4}-\d{2}-\d{2})\s*\n?\s*Creation\s*date",
            ]
            for src in (text or "", html or ""):
                if not src:
                    continue
                for pat in date_patterns:
                    m = re.search(pat, src, re.IGNORECASE)
                    if m:
                        raw = m.group(1).strip()
                        parsed = self._parse_facebook_date(raw)
                        if parsed:
                            return parsed
                        try:
                            dt = datetime.strptime(raw, "%Y-%m-%d")
                            return dt.strftime("%Y-%m-%d")
                        except Exception:
                            pass
            # Generic fallback: find "Creation date" and look nearby for date
            for src in (text or "", html or ""):
                if not src or "creation" not in src.lower():
                    continue
                idx = src.lower().find("creation date")
                if idx == -1:
                    idx = src.lower().find("page created")
                if idx == -1:
                    continue
                window = src[max(0, idx - 120): idx + 160]
                m2 = re.search(r"(\d{1,2}\s+[A-Za-z]+(?:\s+\d{4})?)", window)
                if m2:
                    parsed = self._parse_facebook_date(m2.group(1).strip())
                    if parsed:
                        return parsed
            return ""

        async def _read_page_text(pg: Any) -> tuple[str, str]:
            try:
                text = await pg.evaluate("() => document.body.innerText || ''")
            except Exception:
                text = ""
            try:
                html = await pg.content()
            except Exception:
                html = ""
            return text or "", html or ""

        try:
            context = await browser.new_context(
                viewport={"width": 1280, "height": 900},
                user_agent=(
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/125.0.0.0 Safari/537.36"
                ),
            )
            page = await context.new_page()
            await page.goto(
                trans_url,
                wait_until="domcontentloaded",
                timeout=30000,
            )
            await page.wait_for_timeout(2500)
            await _dismiss_fb_dialogs(page)

            # Strategy 1: direct transparency URL - read as-is
            text, html = await _read_page_text(page)
            fb_page_id = _extract_id_from_text(text, html)

            # Strategy 2: user-reported flow: close popup -> About tab -> Page transparency tab
            if not fb_page_id:
                try:
                    base_url = fb_page_url.rstrip("/")
                    await page.goto(base_url, wait_until="domcontentloaded", timeout=30000)
                    await page.wait_for_timeout(2500)
                    await _dismiss_fb_dialogs(page)
                    await _click_tab(page, ["About"])
                    await _dismiss_fb_dialogs(page)
                    await _click_tab(page, ["Page transparency", "Transparency"])
                    await page.wait_for_timeout(2000)
                    await _dismiss_fb_dialogs(page)
                    text, html = await _read_page_text(page)
                    fb_page_id = _extract_id_from_text(text, html)
                except Exception as nav_exc:
                    logger.debug("FB tab navigation failed for %s: %s", fb_page_url, nav_exc)

            # Strategy 3: go directly to transparency URL again after modal dismiss
            if not fb_page_id:
                try:
                    await page.goto(trans_url, wait_until="domcontentloaded", timeout=30000)
                    await page.wait_for_timeout(2500)
                    await _dismiss_fb_dialogs(page)
                    # try clicking Page transparency if present
                    await _click_tab(page, ["Page transparency", "Transparency"])
                    await page.wait_for_timeout(1500)
                    text, html = await _read_page_text(page)
                    fb_page_id = _extract_id_from_text(text, html)
                except Exception:
                    pass

            # --- Extract fb_page_creation_date ---
            fb_page_creation_date = _extract_creation_date(text, html)

            async def _try_transparency_flow() -> tuple[str, str, str]:
                # Follow user-confirmed flow: close popup -> About -> Page transparency
                base_url = fb_page_url.rstrip("/")
                await page.goto(base_url, wait_until="domcontentloaded", timeout=30000)
                await page.wait_for_timeout(2500)
                await _dismiss_fb_dialogs(page)
                await _click_tab(page, ["About"])
                await _dismiss_fb_dialogs(page)
                clicked = await _click_tab(page, ["Page transparency", "Transparency"])
                await page.wait_for_timeout(2500)
                await _dismiss_fb_dialogs(page)
                # also try scrolling the transparency section into view
                if not clicked:
                    try:
                        await page.evaluate("""() => {
                          const el = Array.from(document.querySelectorAll('span,a,div'))
                            .find(e => /page transparency/i.test(e.textContent||''));
                          if (el) el.scrollIntoView({block:'center'});
                        }""")
                        await page.wait_for_timeout(1000)
                    except Exception:
                        pass
                t, h = await _read_page_text(page)
                return _extract_id_from_text(t, h), _extract_creation_date(t, h), (t or "")

            # If date missing, force the UI flow even when page_id is known.
            if not fb_page_creation_date:
                try:
                    pid2, c2, t2 = await _try_transparency_flow()
                    if not fb_page_id and pid2:
                        fb_page_id = pid2
                    if c2:
                        fb_page_creation_date = c2
                    text, html = t2, html
                except Exception:
                    pass

            # Direct transparency URL attempt (after dismiss/click) if still missing.
            if not fb_page_creation_date:
                try:
                    await page.goto(trans_url, wait_until="domcontentloaded", timeout=30000)
                    await page.wait_for_timeout(2500)
                    await _dismiss_fb_dialogs(page)
                    await _click_tab(page, ["Page transparency", "Transparency"])
                    await page.wait_for_timeout(2000)
                    text3, html3 = await _read_page_text(page)
                    if not fb_page_id:
                        fb_page_id = _extract_id_from_text(text3, html3)
                    fb_page_creation_date = _extract_creation_date(text3, html3) or fb_page_creation_date
                    text, html = text3, html3
                except Exception:
                    pass

            # --- Build fb_ad_library_link ---
            if fb_page_id:
                fb_ad_library_link = (
                    "https://www.facebook.com/ads/library/"
                    f"?ad_type=all&country=ALL"
                    f"&source=page-transparency-widget"
                    f"&view_all_page_id={fb_page_id}"
                )

            # --- Extract emails from Facebook About page ---
            try:
                about_page_url = fb_page_url.rstrip("/") + "/about"
                await page.goto(
                    about_page_url,
                    wait_until="domcontentloaded",
                    timeout=15000,
                )
                await page.wait_for_timeout(2000)
                await _dismiss_fb_dialogs(page)
                about_text = await page.evaluate(
                    "() => document.body.innerText"
                )
                # Also extract JSON-LD structured data
                try:
                    jsonld_texts = await page.evaluate(
                        """() => {
                            const scripts = document.querySelectorAll(
                                'script[type="application/ld+json"]'
                            );
                            return Array.from(scripts).map(s => s.textContent);
                        }"""
                    )
                    about_text += "\n" + "\n".join(jsonld_texts)
                except Exception:
                    pass

                fb_emails_set = self._extract_fb_page_emails(about_text)

                # --- Extract phone numbers from Facebook About page ---
                try:
                    import phonenumbers
                    fb_phone_matches = phonenumbers.PhoneNumberMatcher(about_text, "US")
                    fb_phone_numbers: set[str] = set()
                    for match in fb_phone_matches:
                        phone = phonenumbers.format_number(
                            match.number,
                            phonenumbers.PhoneNumberFormat.E164,
                        )
                        fb_phone_numbers.add(phone)
                    fb_phones = ", ".join(sorted(fb_phone_numbers))
                except ImportError:
                    # Fallback: simple regex for phone numbers
                    phone_pattern = re.compile(
                        r'(?:\+?\d{1,3}[-.\s]?)?\(?\d{2,4}\)?[-.\s]?\d{3,4}[-.\s]?\d{3,4}'
                    )
                    fb_phones = ", ".join(set(phone_pattern.findall(about_text)))
                except Exception as exc:
                    logger.debug("FB phone extraction failed: %s", exc)
            except Exception as exc:
                logger.debug(
                    "FB page email extraction failed for %s: %s",
                    fb_page_url, exc,
                )

        except Exception as exc:
            enrichment_error = str(exc)
            logger.warning(
                "FB enrichment failed for %s: %s", fb_page_url, exc,
            )

        finally:
            # Restore original asyncio exception handler
            try:
                loop.set_exception_handler(orig_handler)
            except Exception:
                pass
            if _own_browser:
                if browser is not None:
                    try:
                        await browser.close()
                    except Exception:
                        pass
                if p is not None:
                    try:
                        await p.stop()
                    except Exception:
                        pass
            # If shared browser, don't close it — Phase 4 wrapper handles it

        # ---- Validation gate: require at least fb_page_id to advance ----
        extra: dict[str, Any] = {
            "fb_page_id": fb_page_id or None,
            "fb_page_creation_date": fb_page_creation_date or None,
            "fb_ad_library_link": fb_ad_library_link or None,
        }
        if fb_emails_set:
            extra["emails"] = ", ".join(sorted(fb_emails_set))
        if fb_phones:
            extra["phone"] = fb_phones
        extra = {k: v for k, v in extra.items() if v is not None}

        if enrichment_error:
            self._db.update_record_status(
                session_id,
                record["store_root_url"],
                status="New",
                error_log=f"FB enrichment failed: {enrichment_error}",
            )
            return "New"
        elif not fb_page_id:
            unavailable = any(
                x in (text or "").lower()
                for x in [
                    "content isn't available",
                    "this page isn't available",
                    "page not found",
                    "you must log in",
                ]
            )
            if url_path_id and not unavailable:
                reason = (
                    "No fb_page_id found — transparency parse failed; "
                    "URL numeric id not trusted"
                )
                logger.warning(
                    "FB enrichment: no page_id parsed for %s (url_id=%s) — skipping",
                    fb_page_url,
                    url_path_id,
                )
            else:
                reason = (
                    "No fb_page_id found — page not available"
                    if unavailable
                    else "No fb_page_id found — enrichment could not parse page"
                )
                logger.warning(
                    "FB enrichment: no page_id found for %s — %s",
                    fb_page_url,
                    "page not available, skipping"
                    if unavailable
                    else "could not parse page_id, skipping",
                )
            self._db.update_record_status(
                session_id,
                record["store_root_url"],
                status="Skip",
                error_log=reason,
            )
            return "Skip"
        else:
            self._db.update_record_status(
                session_id,
                record["store_root_url"],
                status="fb_checked",
                **extra,
            )
            if not fb_page_creation_date:
                logger.info(
                    "FB enrichment: %s → page_id=%s created=? (creation date not parsed)",
                    fb_page_url, fb_page_id,
                )
            else:
                logger.info(
                    "FB enrichment: %s → page_id=%s created=%s",
                    fb_page_url, fb_page_id, fb_page_creation_date,
                )

            return "fb_checked"

    @staticmethod
    def _extract_fb_page_emails(text: str) -> set[str]:
        """Extract and validate email addresses from Facebook page text.

        Uses regex + ``email-validator`` for validation.
        Returns a set of validated, normalised emails.
        """
        from client_hunting.store_analyzer import _EMAIL_RE, _HARD_SKIP_LOCALPARTS, _SKIP_EMAIL_DOMAINS

        found: set[str] = set()
        for match in _EMAIL_RE.finditer(text):
            raw_email = match.group(0)
            local = raw_email.split("@")[0].lower()
            domain = raw_email.split("@")[1].lower()
            if local in _HARD_SKIP_LOCALPARTS:
                continue
            if domain in _SKIP_EMAIL_DOMAINS:
                continue
            try:
                email_info = validate_email(raw_email, check_deliverability=False)
                found.add(email_info.normalized)
            except EmailNotValidError:
                continue
        return found

    # ------------------------------------------------------------------
    # Phase 5 — Store Qualification & Enrichment
    # ------------------------------------------------------------------

    @staticmethod
    def _canonical_domain(store_url: str) -> str:
        """Return the bare canonical domain for a store URL (www stripped)."""
        parsed = urlparse(store_url or "")
        domain = (parsed.netloc or "").lower()
        if domain.startswith("www."):
            domain = domain[4:]
        return domain

    def _claim_durable_store_keys(
        self, record: dict[str, Any], store_url: str,
    ) -> None:
        """Claim durable store keys for *record* after a successful sync.

        Keys claimed (key_type → key_value):
            * ``store_domain`` → canonical bare domain of the store URL
            * ``fb_page_id``   → Facebook page ID
            * ``primary_email`` → primary lead email

        MUST only be called on success paths (new Notion page created, or an
        existing page adopted + confirmed).  Never before Notion confirms —
        failed or ambiguous syncs must not claim keys.
        """
        keys: dict[str, Any] = {}
        domain = self._canonical_domain(store_url)
        if domain:
            keys["store_domain"] = domain
        fb_page_id = str(record.get("fb_page_id") or "").strip()
        if fb_page_id:
            keys["fb_page_id"] = fb_page_id
        primary_email = str(record.get("primary_email") or "").strip()
        if primary_email:
            keys["primary_email"] = primary_email
        if not keys:
            return
        logger.info(
            "Claiming durable store keys after successful Notion sync: %s",
            sorted(keys),
        )
        self._db.claim_store_keys(record.get("id"), keys)

    def _emails_for_store_url(self, store_url: str) -> str:
        """Best available comma-separated emails for a store from SQLite."""
        canonical = canonical_store_url(store_url or "")
        if not canonical:
            return ""
        try:
            row = self._db._conn.execute(
                "SELECT emails, primary_email FROM records WHERE store_root_url = ? LIMIT 1",
                (canonical,),
            ).fetchone()
        except Exception:
            return ""
        if not row:
            return ""
        emails = (row["emails"] or "").strip()
        if emails:
            return emails
        primary = (row["primary_email"] or "").strip() if row["primary_email"] is not None else ""
        return primary

    def _record_id_for_store_url(self, store_url: str) -> int | None:
        """SQLite record id for a canonical store URL, if known."""
        canonical = canonical_store_url(store_url or "")
        if not canonical:
            return None
        try:
            row = self._db._conn.execute(
                "SELECT id FROM records WHERE store_root_url = ? LIMIT 1",
                (canonical,),
            ).fetchone()
            return int(row["id"]) if row else None
        except Exception:
            return None

    @staticmethod
    def _notion_status_name(page: dict[str, Any]) -> str:
        props = page.get("properties", {}) or {}
        status = props.get("Status") or {}
        stype = status.get("type")
        if stype == "status":
            return ((status.get("status") or {}).get("name") or "").strip()
        if stype == "select":
            return ((status.get("select") or {}).get("name") or "").strip()
        # tolerate minimal test / API shapes
        if isinstance(status.get("status"), dict):
            return ((status.get("status") or {}).get("name") or "").strip()
        if isinstance(status.get("select"), dict):
            return ((status.get("select") or {}).get("name") or "").strip()
        return ""

    @staticmethod
    def _is_new_today(page: dict[str, Any]) -> bool:
        """True when Notion ``created_time`` is today in configured TIMEZONE."""
        created_raw = (page.get("created_time") or "").strip()
        if not created_raw:
            return False
        try:
            tz = pytz.timezone(TIMEZONE)
        except Exception:
            tz = pytz.UTC
        try:
            created = datetime.fromisoformat(created_raw.replace("Z", "+00:00"))
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
            return created.astimezone(tz).date() == datetime.now(tz).date()
        except Exception:
            return False

    def _page_outbox_removed(self, page_id: str | None, store_url: str) -> bool:
        """True if this Notion page / store is marked removed; never recreate."""
        canonical = canonical_store_url(store_url or "")
        try:
            row = self._db._conn.execute(
                """SELECT o.status
                   FROM notion_outbox o
                   LEFT JOIN records r ON r.id = o.record_id
                   WHERE o.status = 'removed'
                     AND (o.page_id = ? OR r.store_root_url = ?)
                   LIMIT 1""",
                (page_id or "", canonical),
            ).fetchone()
            return bool(row)
        except Exception:
            return False

    async def _recover_store_emails(self, store_url: str) -> str:
        """Rescan the Shopify/store site for emails when SQLite has none."""
        if not store_url:
            return ""
        try:
            analysis = await self._store_analyzer.analyze(
                store_url,
                should_stop=self._stop_event.is_set,
            )
        except Exception as exc:
            logger.debug("Email rescrape failed for %s: %s", store_url, exc)
            return ""
        emails = (analysis.get("emails") or "").strip()
        primary = (analysis.get("primary_email") or "").strip()
        merged = {e.strip() for e in emails.split(",") if e.strip()}
        if primary:
            merged.add(primary)
        for e in analysis.get("all_emails_ranked") or []:
            if str(e).strip():
                merged.add(str(e).strip())
        return ", ".join(sorted(merged))

    async def backfill_notion_emails(self, notion: Any = None) -> int:
        """Backfill missing ``Emails`` on Notion ``New Leads`` cards.

        Scope (nothing else is touched):

        * ``Status == "New Leads"``
        * non-archived
        * not marked ``notion_outbox`` ``removed``
        * ``Emails`` rich-text is currently empty

        Emails come from SQLite (``records.emails`` / ``primary_email``,
        Facebook-page + Shopify merged by Phase 5) and, if missing, a
        fresh store/Shopify rescan.  ``Emails`` is filled via
        ``update_record``; never overwrites existing email; never
        re-creates a page.

        **Without email we don't need a card:** a *today-only* ``New Leads``
        card that still has no email after rescan is archived
        (``NotionClient.delete_record``) and, when SQLite knows it, marked
        ``notion_outbox removed`` so it is never re-added. Old no-email
        cards are not deleted automatically (safer); they are left for
        manual review / next rescan.

        Returns the number of cards updated with email.
        """
        if not NOTION_TOKEN or not NOTION_CLIENTS_HUNTING_DB:
            return 0

        own = notion is None
        if own:
            notion = NotionClient(
                token=NOTION_TOKEN,
                database_id=NOTION_CLIENTS_HUNTING_DB,
                rate_limiter=TokenBucketRateLimiter(
                    rate=NOTION_RATE_LIMIT_RPS, burst=NOTION_RATE_LIMIT_BURST,
                ),
            )

        updated = 0
        try:
            query_by_status = getattr(notion, "query_by_status", None)
            if query_by_status is None:
                return 0
            pages = await query_by_status("New Leads", page_size=100)
            for page in pages or []:
                if not isinstance(page, dict):
                    continue
                if page.get("archived"):
                    continue
                if self._notion_status_name(page) != "New Leads":
                    continue
                page_id = page.get("id")
                props = page.get("properties", {}) or {}
                eprop = props.get("Emails") or {}
                rich = eprop.get("rich_text") or []
                existing = " ".join(
                    (seg.get("plain_text") or seg.get("text", {}).get("content") or "")
                    for seg in rich
                ).strip()
                if existing:
                    continue  # already has an email; don't overwrite

                store_prop = props.get("Store") or {}
                store_url = store_prop.get("url") or ""
                if self._page_outbox_removed(page_id, store_url):
                    continue

                emails_str = self._emails_for_store_url(store_url)
                if not emails_str:
                    emails_str = await self._recover_store_emails(store_url)

                if emails_str:
                    # Persist recovered email to SQLite when record exists but has none
                    record_id = self._record_id_for_store_url(store_url)
                    if record_id is not None:
                        try:
                            row = self._db._conn.execute(
                                "SELECT session_id, emails, primary_email FROM records WHERE id = ? LIMIT 1",
                                (record_id,),
                            ).fetchone()
                            existing_db = (row["emails"] or "").strip() if row and row["emails"] else ""
                            existing_primary = (row["primary_email"] or "").strip() if row and row["primary_email"] else ""
                            if not existing_db and row:
                                merged = {e.strip() for e in emails_str.split(",") if e.strip()}
                                if existing_primary:
                                    merged.add(existing_primary)
                                final_emails = ", ".join(sorted(merged))
                                final_primary = existing_primary or (sorted(merged)[0] if merged else "")
                                self._db.update_record_status(
                                    row["session_id"],
                                    canonical_store_url(store_url),
                                    emails=final_emails,
                                    primary_email=final_primary,
                                )
                        except Exception as exc:
                            logger.debug("Could not persist recovered email for %s: %s", store_url, exc)
                    await self._ensure_notion_emails(notion, page_id, emails_str)
                    updated += 1
                    continue

                # Without email we don't need a card — remove TODAY-only cards.
                # Keep old cards untouched to avoid destructive cleanup.
                if not self._is_new_today(page):
                    continue
                delete_record = getattr(notion, "delete_record", None)
                if page_id and delete_record is not None:
                    try:
                        removed_ok = await delete_record(page_id)
                    except Exception as exc:
                        logger.warning("Notion remove no-email card failed for %s: %s", page_id, exc)
                        removed_ok = False
                    if removed_ok:
                        record_id = self._record_id_for_store_url(store_url)
                        if record_id is not None:
                            self._db.mark_outbox_removed(record_id, page_id=page_id)
                        logger.info("Removed no-email Notion card %s", page_id)
        finally:
            if own and notion is not None:
                await notion.close()
        return updated

    async def _ensure_notion_emails(
        self, notion: Any, page_id: str | None, emails_str: str,
    ) -> None:
        """Fill ``Emails`` on an existing Notion card when it has none.

        Used on existing / already-confirmed / ambiguous-resolved pages so a
        card created without email (or before any email was found) is updated
        once emails are collected from Facebook + Shopify.  Never overwrites
        an email already present on the card; never re-creates a page; no-op
        when there is no email to add.
        """
        emails_str = (emails_str or "").strip()
        if not page_id or not emails_str:
            return

        existing = ""
        try:
            get_page = getattr(notion, "get_page", None)
            if get_page is not None:
                page = await get_page(page_id)
                if isinstance(page, dict) and page.get("archived"):
                    return  # archived/deleted card — never update or recreate
                props = (page or {}).get("properties", {}) if isinstance(page, dict) else {}
                eprop = props.get("Emails") or {}
                rich = eprop.get("rich_text") or []
                existing = " ".join(
                    (seg.get("plain_text") or seg.get("text", {}).get("content") or "")
                    for seg in rich
                ).strip()
        except Exception as exc:
            logger.debug("Could not read existing Emails for %s: %s", page_id, exc)

        if existing:
            return  # don't overwrite an email already on the card

        try:
            await notion.update_record(page_id, {"emails": emails_str})
            logger.info("Notion Emails backfilled on %s", page_id)
        except Exception as exc:
            logger.warning("Notion Emails backfill failed for %s: %s", page_id, exc)

    async def _qualify_and_enrich_store(
        self, session_id: str, record: dict[str, Any]
    ) -> None:
        """Age-validate the Facebook page, then run ``StoreAnalyzer``.

        Per spec:
        * If ``fb_page_creation_date`` is set and page age > 50 days
          → status = 'Skip' + error_log.
        * Otherwise run ``StoreAnalyzer.analyze()`` and store results.
        * Status changes to ``Analyzed`` (Phase 6 advances to ``Done``).
        """
        store_root_url = record.get("store_root_url", "")
        if not store_root_url:
            return

        creation_date_str = record.get("fb_page_creation_date", "")

        # ---- Age Validation (spec lines 210-218) ----
        if creation_date_str:
            try:
                created = datetime.strptime(
                    creation_date_str, "%Y-%m-%d",
                ).date()
                age_days = (date.today() - created).days
                if age_days > PAGE_AGE_LIMIT_DAYS:
                    logger.info(
                        "Store %s: page age %d days > %d → Skip",
                        store_root_url, age_days, PAGE_AGE_LIMIT_DAYS,
                    )
                    self._db.update_record_status(
                        session_id,
                        store_root_url,
                        status="Skip",
                        error_log=(
                            f"Facebook page age {age_days} days "
                            f"exceeds {PAGE_AGE_LIMIT_DAYS}-day limit"
                        ),
                    )
                    return
            except (ValueError, TypeError):
                logger.warning(
                    "Could not parse creation date '%s' for %s "
                    "— proceeding with analysis",
                    creation_date_str, store_root_url,
                )
        else:
            logger.warning(
                "Store %s (fb=%s): no Facebook creation date available "
                "— proceeding without age validation",
                store_root_url, record.get("fb_page_url", ""),
            )

        # ---- Store Analysis (spec lines 220-258) ----
        try:
            analysis = await self._store_analyzer.analyze(
                store_root_url,
                should_stop=self._stop_event.is_set,
            )
        except Exception as exc:
            logger.warning(
                "Store analysis failed for %s: %s", store_root_url, exc,
            )
            self._db.update_record_status(
                session_id,
                store_root_url,
                status="Skip",
                error_log=f"Store analysis failed: {exc}",
            )
            return

        total_products = analysis.get("total_products", 0)
        emails = analysis.get("emails", "")
        phones = analysis.get("phones", "")
        primary_email = analysis.get("primary_email", "")
        fb_page_emails = record.get("emails", "")
        fb_page_phones = record.get("phone", "")

        # Merge Facebook emails if website didn't give enough
        if fb_page_emails:
            existing_set = set(
                e.strip() for e in emails.split(",") if e.strip()
            ) if emails else set()
            for e in fb_page_emails.split(","):
                e = e.strip()
                if e:
                    existing_set.add(e)
            emails = ", ".join(sorted(existing_set))

        # --- Merge phone numbers ---
        if fb_page_phones:
            existing_set = set(
                p.strip() for p in phones.split(",") if p.strip()
            ) if phones else set()
            for p in fb_page_phones.split(","):
                p = p.strip()
                if p:
                    existing_set.add(p)
            phones = ", ".join(sorted(existing_set))

        # A lead without email has no value. Before finalizing, run one
        # exhaustive rescan when neither store nor Facebook yielded email.
        if not emails.strip():
            recovered = await self._recover_store_emails(store_root_url)
            if recovered:
                emails = recovered
                # Re-merge Facebook email if present.
                if fb_page_emails:
                    existing_set = {e.strip() for e in emails.split(",") if e.strip()}
                    for e in fb_page_emails.split(","):
                        if e.strip():
                            existing_set.add(e.strip())
                    emails = ", ".join(sorted(existing_set))

        # Recompute primary email from the merged (Facebook + Shopify) set so a
        # Facebook-page-only email still yields a primary when the store site
        # itself exposes no address. Store-ranked primary wins when present.
        if not primary_email:
            merged = [e.strip() for e in emails.split(",") if e.strip()]
            if merged:
                primary_email = merged[0]

        # Phase 5 sets "Analyzed" after successful store analysis
        self._db.update_record_status(
            session_id,
            store_root_url,
            status="Analyzed",
            total_products=total_products,
            emails=emails,
            phone=phones,
            primary_email=primary_email,
        )

        # Task 7: when store analysis yields a primary email that is newly
        # available (previously unknown/empty), claim the durable email key so
        # later Notion syncs and cross-session dedupe use it.
        existing_primary = str(record.get("primary_email") or "").strip()
        if primary_email and primary_email != existing_primary:
            logger.info(
                "Primary email now available for %s — claiming email key",
                store_root_url,
            )
            self._db.claim_store_keys(record.get("id"), {"primary_email": primary_email})

        logger.info(
            "Store analysis: %s → products=%d emails=%s",
            store_root_url,
            total_products,
            emails[:60] if emails else "",
        )

    # ------------------------------------------------------------------
    # Phase 6 — Notion Lead Sync
    # ------------------------------------------------------------------

    async def _sync_to_notion(self, record: dict[str, Any]) -> None:
        """Create a Notion lead record from a qualified store record.

        Deletion-safe, exactly-once Notion sync backed by the durable SQLite
        outbox (``notion_outbox``).  Notion is treated as a disposable
        projection — SQLite is the authoritative dedupe source of truth.

        * Outbox statuses (``pending`` / ``confirmed`` / ``ambiguous`` /
          ``removed``) drive reconciliation before any POST.
        * A single POST is attempted with ``max_retries=0``; on success the
          outbox row is marked ``confirmed`` (with the new page id).
        * On POST failure (e.g. timeout) with no page id, the outbox row is
          marked ``ambiguous`` and the POST is never retried automatically.

        On any successful outcome (new page created, or an existing page
        adopted + confirmed) the durable store keys for the record
        (``store_domain``, ``fb_page_id``, ``primary_email``) are claimed via
        ``ClientHuntingDB.claim_store_keys`` — keys are never claimed before
        Notion confirms.

        Fields mapped to Notion DB schema:
            Task (title): {store_root_url} | {country_full_name}
            Status:      New Leads
            Country:     Full country name (with country code prefix)
            Store:       store_root_url
            Proposal Type: Winning Product Research
            Keyword/Niche: niche
            Emails:      emails
            Facebook Page: fb_page_url
            Total Products: total_products
            Ad Library:  fb_ad_library_link
        """
        if not NOTION_TOKEN or not NOTION_CLIENTS_HUNTING_DB:
            logger.debug("Notion not configured — skipping sync")
            return

        store_url = record.get("store_root_url", "")
        country_code = record.get("country", "")
        country_name = COUNTRY_NAMES.get(country_code, country_code)
        country_full_name = f"{country_code} - {country_name}" if country_code else country_name
        title = (
            f"{record.get('store_root_url', '')} | {country_full_name}"
        )

        # A lead without email has no value. Never create/empty-sync a Notion
        # card; Phase 5 must first collect Facebook + store emails. SQLite is
        # authoritative; Notion is a projection.
        emails_str = str(record.get("emails") or "").strip()
        if not emails_str:
            emails_str = str(record.get("primary_email") or "").strip()
        if not emails_str:
            logger.warning(
                "Skipping Notion sync for %s: no email after exhaustive collection",
                store_url,
            )
            return

        notion_data: dict[str, Any] = {
            "lead_title": title,
            "status_select": "New Leads",
            "country_full_name": country_full_name,
            "store_root_url": record.get("store_root_url", ""),
            "proposal_type": "Winning Product Research",
            "keyword_niche": (
                ", ".join(self._db.get_record_niches(record.get("id", 0)))
                if record.get("id")
                else record.get("niche", "")
            ),
            "emails": emails_str or record.get("emails", ""),
            "primary_email": record.get("primary_email", "") or emails_str,
            "fb_page_url": record.get("fb_page_url", ""),
            "total_products": record.get("total_products", 0),
            "fb_ad_library_link": record.get("fb_ad_library_link", ""),
            "phone": record.get("phone", ""),
        }

        notion = NotionClient(
            token=NOTION_TOKEN,
            database_id=NOTION_CLIENTS_HUNTING_DB,
            rate_limiter=TokenBucketRateLimiter(
                rate=NOTION_RATE_LIMIT_RPS, burst=NOTION_RATE_LIMIT_BURST,
            ),
        )
        try:
            record_id = record.get("id")

            # --- Outbox reconciliation before POST ---
            outbox = self._db.get_outbox(record_id) if record_id is not None else None
            status = outbox.get("status") if outbox else "pending"

            if status == "removed":
                # Notion card deleted — SQLite is authoritative, never recreate.
                logger.info(
                    "Notion outbox status 'removed' for %s — skipping sync (no recreate)",
                    store_url,
                )
                return

            if status == "confirmed":
                # Already created + confirmed in a previous run — nothing to do.
                logger.info(
                    "Notion outbox status 'confirmed' for %s — skipping POST",
                    store_url,
                )
                # Task 7 fix: rows confirmed before this claim wiring (or via
                # pre-fix ambiguity resolution) never reached a claiming path —
                # the confirmed short-circuit is itself a successful Notion
                # creation, so claim durable keys here (idempotent via
                # INSERT OR IGNORE PK semantics from Task 3).
                self._claim_durable_store_keys(record, store_url)
                # Backfill: an already-confirmed card may have been created
                # before any email was found — fill its Emails if it has none.
                await self._ensure_notion_emails(
                    notion, outbox.get("page_id") if outbox else None,
                    str(notion_data.get("emails") or ""),
                )
                return

            page_id: str | None = outbox.get("page_id") if outbox else None

            if status == "ambiguous":
                # Timed-out POST with no page id — never auto-repost; resolve
                # from the Notion page lookup (archive fallback is manual).
                resolved_page_id = page_id or await notion.find_existing(store_url)
                if resolved_page_id:
                    if record_id is not None:
                        self._db.upsert_outbox(
                            record_id, page_id=resolved_page_id, status="confirmed",
                        )
                    # Resolved ambiguity == successful Notion creation (the page
                    # was found) — claim durable store keys on this success path.
                    self._claim_durable_store_keys(record, store_url)
                    await self._ensure_notion_emails(
                        notion, resolved_page_id, str(notion_data.get("emails") or ""),
                    )
                    return
                logger.info(
                    "Notion outbox status 'ambiguous' for %s — no page resolved, not reposting",
                    store_url,
                )
                # Unresolved ambiguity is a sync FAILURE, not a success: propagate
                # so the Phase 6 caller routes through its except-branch (error
                # tracking, no 'Done' mark, no checkpoint save). The next run retries
                # resolution via the Notion page lookup (find_existing).
                raise RuntimeError(
                    f"Notion outbox status 'ambiguous' for {store_url} — "
                    f"no Notion page could be resolved"
                )

            # Secondary guard: Notion Store URL query before POST.
            if page_id is None:
                page_id = await notion.find_existing(store_url)

            if page_id:
                # Existing live Notion page — dedupe hit; adopt + confirm.
                if record_id is not None:
                    self._db.upsert_outbox(
                        record_id, page_id=page_id, status="confirmed",
                    )
                # Successful sync (page adopted) — claim durable keys.
                self._claim_durable_store_keys(record, store_url)
                logger.info("Notion record already exists for %s — skipping", store_url)
                # Backfill Emails on an existing card that has none.
                await self._ensure_notion_emails(
                    notion, page_id, str(notion_data.get("emails") or ""),
                )
                return

            # POST exactly once (max_retries=0 → single attempt, exactly once).
            # Only transport-level failures (timeouts / network errors) are treated
            # as ambiguity; any other error propagates without marking the outbox
            # so the secondary-guard + pending retry logic governs on the next run.
            try:
                result = await notion.create_record(notion_data, max_retries=0)
            except httpx.TransportError as exc:
                # Ambiguity is a transport-level timeout concept: only timeouts
                # (httpx.TimeoutException) or network transport errors (both
                # surface as httpx.TransportError) with no resolved page id mean
                # the POST outcome is unknown. Mark ambiguous (no auto-repost) and
                # propagate so the Phase 6 caller does not mark the record Done.
                logger.warning("Notion POST timed out for %s: %s", store_url, exc)
                if record_id is not None:
                    self._db.upsert_outbox(record_id, status="ambiguous")
                raise
            new_page_id = result.get("id") if isinstance(result, dict) else None
            if record_id is not None:
                self._db.upsert_outbox(record_id, page_id=new_page_id, status="confirmed")
            # Notion creation succeeded — claim durable store keys.
            self._claim_durable_store_keys(record, store_url)
            logger.info("Notion lead created: %s", title)
            return
        except Exception as exc:
            # Capture Notion API response body for 4xx errors
            extra = ""
            if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
                extra = f" | body={exc.response.text[:500]}"
            logger.warning(
                "Notion sync failed for %s: %s%s",
                store_url, exc, extra,
            )
            raise
        finally:
            await notion.close()

    # ------------------------------------------------------------------
    # Facebook date parser
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_facebook_date(date_str: str) -> str:
        """Parse a Facebook page creation date string into ``YYYY-MM-DD``.

        Handles:
        * ``"16 December 2020"`` → ``"2020-12-16"``
        * ``"19 March"`` → current year (or previous year if the date
          would be in the future).
        """
        now = datetime.now(timezone.utc).replace(tzinfo=None)

        day_first_formats = ("%d %B %Y", "%d %b %Y")
        month_first_formats = (
            "%B %d, %Y", "%B %d %Y", "%b %d, %Y", "%b %d %Y",
        )
        for fmt in day_first_formats + month_first_formats:
            try:
                dt = datetime.strptime(date_str, fmt)
                return dt.strftime("%Y-%m-%d")
            except ValueError:
                continue

        # Try without year — use current year, stepping back if future
        year_optional_formats = day_first_formats + month_first_formats
        for fmt in year_optional_formats:
            try:
                dt = datetime.strptime(
                    f"{date_str} {now.year}", fmt,
                )
                if dt > now:
                    dt = dt.replace(year=dt.year - 1)
                return dt.strftime("%Y-%m-%d")
            except ValueError:
                continue

        logger.warning("Could not parse Facebook date: %s", date_str)
        return ""

    # ------------------------------------------------------------------
    # URL helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _add_date_range(url: str, *, days: int = 1) -> str:
        """Append ``start_date[min]`` and ``start_date[max]`` lookback.

        ``days=1`` keeps the previous yesterday-to-today behavior.
        Larger values widen the window; callers can skip this entirely
        for the broadest possible capture.
        """
        from urllib.parse import urlencode, urlparse, urlunparse, parse_qs

        days = max(1, int(days or 1))
        today = date.today()
        start = today - timedelta(days=days)
        parsed = urlparse(url)
        params = parse_qs(parsed.query, keep_blank_values=True)
        params["start_date[min]"] = [start.isoformat()]
        params["start_date[max]"] = [today.isoformat()]
        new_qs = urlencode(params, doseq=True)
        parsed = parsed._replace(query=new_qs)
        return urlunparse(parsed)

    # ------------------------------------------------------------------
    # Playwright check
    # ------------------------------------------------------------------

    @staticmethod
    async def _check_playwright_browsers() -> bool:
        """Verify Playwright browsers are installed.

        Returns ``True`` if chromium is available.
        """
        try:
            from playwright._impl._driver import compute_driver_executable  # noqa: F401
            # Try launching a quick browser to verify
            p = await async_playwright().start()
            try:
                chromium = p.chromium
                if chromium:
                    return True
                return False
            finally:
                await p.stop()
        except Exception as exc:
            logger.warning("Playwright browser check failed: %s", exc)
            return False

    # ------------------------------------------------------------------
    # Scheduling
    # ------------------------------------------------------------------

    def _schedule_weekly(self) -> None:
        """Schedule the next run using .env config.

        Configure via ``.env``::

            SCHEDULE_DAY=mon      # mon, tue, wed, thu, fri, sat, sun (or int 0-6)
            SCHEDULE_HOUR=22      # 0-23
            SCHEDULE_MINUTE=0     # 0-59
            TIMEZONE=Asia/Dhaka
        """
        if self._scheduler and self._scheduler.running:
            return  # Already scheduled

        self._scheduler = AsyncIOScheduler()
        try:
            tz = pytz.timezone(TIMEZONE)
        except Exception:
            logger.warning(
                "Invalid timezone %s, falling back to UTC", TIMEZONE,
            )
            tz = pytz.UTC

        day = SCHEDULE_DAY
        hour = max(0, min(23, SCHEDULE_HOUR))
        minute = max(0, min(59, SCHEDULE_MINUTE))

        self._scheduler.add_job(
            self.start,
            trigger="cron",
            day_of_week=day,
            hour=hour,
            minute=minute,
            timezone=tz,
            id="daily_client_hunting",
            replace_existing=True,
        )
        self._scheduler.start()
        logger.info(
            "Daily client hunting scheduled: %s %02d:%02d (%s)",
            day if day != "*" else "every day", hour, minute, TIMEZONE,
        )
