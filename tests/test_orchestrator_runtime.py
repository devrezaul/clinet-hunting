"""Tests for runtime deadline behavior in ClientHuntingOrchestrator (Task 8)."""
from __future__ import annotations

import asyncio
import pytest

from client_hunting.orchestrator import ClientHuntingOrchestrator
from client_hunting.database import ClientHuntingDB


class _DummyNotifier:
    async def send_message(self, text: str) -> bool:
        return True


@pytest.mark.asyncio
async def test_start_accepts_max_runtime_seconds_kwarg(tmp_path):
    db = ClientHuntingDB(db_path=str(tmp_path / "t.db"))
    orch = ClientHuntingOrchestrator(notifier=_DummyNotifier(), db=db)

    # Mock heavy setup to avoid real env/browser side effects
    async def _noop_start_locked(max_runtime_seconds=None):
        orch._running = False

    orch._start_locked = _noop_start_locked  # type: ignore[assignment]
    # Should not raise TypeError when passed max_runtime_seconds
    await orch.start(max_runtime_seconds=1)
    db.close()


@pytest.mark.asyncio
async def test_deadline_stops_before_next_niche_and_preserves_session(tmp_path, monkeypatch):
    db = ClientHuntingDB(db_path=str(tmp_path / "t.db"))
    orch = ClientHuntingOrchestrator(notifier=_DummyNotifier(), db=db)

    # Minimal data: 1 country, 3 niches
    monkeypatch.setattr("client_hunting.orchestrator.load_niche_groups", lambda: [{"id":"g1","name":"G1","niches":["n1","n2","n3"]}])
    monkeypatch.setattr("client_hunting.orchestrator.load_niches", lambda: ["n1", "n2", "n3"])
    monkeypatch.setattr("client_hunting.orchestrator.load_countries", lambda: [{"code": "US", "name": "United States"}])
    monkeypatch.setattr("client_hunting.orchestrator.validate_data_files", lambda: [])
    async def _ok_pw():
        return True
    orch._check_playwright_browsers = _ok_pw  # type: ignore[assignment]
    # Avoid scheduler/side effects
    orch._schedule_weekly = lambda: None  # type: ignore[assignment]

    processed: list[str] = []

    async def _fake_niche(session_id, niche, country_code):
        processed.append(niche)
        # simulate work so deadline expires
        await asyncio.sleep(0.05)

    orch._run_niche_pipeline = _fake_niche  # type: ignore[assignment]

    # Deadline is very short; should process only first niche
    await orch.start(max_runtime_seconds=0.01)

    assert processed == ["n1"]

    # Session should remain resumable/incomplete (not marked completed/cleaned as full completion)
    sessions = db.get_unfinished_sessions()
    # At least the created session should still exist as unfinished (running/stopped/paused) or not completed
    # and cleanup_completed_session should not have wiped everything.
    summary = db.get_session_summary(orch._current_session_id) if orch._current_session_id else {"total_records": 0}
    # The key assertion: we did not process all niches, so we did not complete.
    # Session status should not be 'completed'.
    # Read directly from DB
    row = db._conn.execute("SELECT status FROM sessions ORDER BY rowid DESC LIMIT 1").fetchone()
    assert row is not None
    assert row["status"] != "completed"
    db.close()


@pytest.mark.asyncio
async def test_full_completion_runs_cleanup(tmp_path, monkeypatch):
    db = ClientHuntingDB(db_path=str(tmp_path / "t.db"))
    orch = ClientHuntingOrchestrator(notifier=_DummyNotifier(), db=db)

    monkeypatch.setattr("client_hunting.orchestrator.load_niche_groups", lambda: [{"id":"g1","name":"G1","niches":["n1"]}])
    monkeypatch.setattr("client_hunting.orchestrator.load_niches", lambda: ["n1"])
    monkeypatch.setattr("client_hunting.orchestrator.load_countries", lambda: [{"code": "US", "name": "United States"}])
    monkeypatch.setattr("client_hunting.orchestrator.validate_data_files", lambda: [])
    async def _ok_pw():
        return True
    orch._check_playwright_browsers = _ok_pw  # type: ignore[assignment]
    orch._schedule_weekly = lambda: None  # type: ignore[assignment]

    async def _fake_niche(session_id, niche, country_code):
        return None

    orch._run_niche_pipeline = _fake_niche  # type: ignore[assignment]

    cleanup_called = {"count": 0, "status_at_cleanup": None}
    real_cleanup = db.cleanup_completed_session

    def _cleanup():
        row = db._conn.execute("SELECT status FROM sessions ORDER BY rowid DESC LIMIT 1").fetchone()
        cleanup_called["status_at_cleanup"] = row["status"] if row else None
        cleanup_called["count"] += 1
        return real_cleanup()

    db.cleanup_completed_session = _cleanup  # type: ignore[assignment]

    await orch.start()  # no deadline, should complete fully

    assert cleanup_called["count"] == 1
    assert cleanup_called["status_at_cleanup"] == "completed"
    db.close()


@pytest.mark.asyncio
async def test_group_boundary_returns_reason(tmp_path, monkeypatch):
    db = ClientHuntingDB(db_path=str(tmp_path / "t.db"))
    orch = ClientHuntingOrchestrator(notifier=_DummyNotifier(), db=db)

    monkeypatch.setattr("client_hunting.orchestrator.load_niche_groups", lambda: [
        {"id": "g1", "name": "G1", "niches": ["n1"]},
        {"id": "g2", "name": "G2", "niches": ["n2"]},
    ])
    monkeypatch.setattr("client_hunting.orchestrator.load_niches", lambda: ["n1", "n2"])
    monkeypatch.setattr("client_hunting.orchestrator.load_countries", lambda: [{"code": "US", "name": "United States"}])
    monkeypatch.setattr("client_hunting.orchestrator.validate_data_files", lambda: [])
    async def _ok_pw():
        return True
    orch._check_playwright_browsers = _ok_pw  # type: ignore[assignment]
    orch._schedule_weekly = lambda: None  # type: ignore[assignment]

    processed = []
    async def _fake_niche(session_id, niche, country_code):
        processed.append(niche)
    orch._run_niche_pipeline = _fake_niche  # type: ignore[assignment]

    await orch.start()
    assert processed == ["n1"]
    assert orch._last_run_reason == "group_complete"
    row = db._conn.execute("SELECT status, current_group_idx, current_country_idx, current_niche_idx FROM sessions ORDER BY rowid DESC LIMIT 1").fetchone()
    assert row["status"] == "running"
    assert row["current_group_idx"] == 1
    assert row["current_country_idx"] == 0
    assert row["current_niche_idx"] == 0
    db.close()
