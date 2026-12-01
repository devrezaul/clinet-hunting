# Clinet Hunting GitHub Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Create a standalone GitHub-hosted Facebook Ad Library Client Hunting tool that runs 24/7, updates Notion, reports privately to Telegram, and never duplicates a store or Notion card.

**Architecture:** Copy the existing client hunting package into a standalone repository, convert imports, add a durable SQLite dedupe ledger and Notion outbox, add a runtime deadline for GitHub chunking, add CLI and state synchronization, and add a GitHub Actions workflow with self-dispatch.

**Tech Stack:** Python 3.12, Playwright, httpx, APScheduler, python-telegram-bot, SQLite, pytest, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-01-clinet-hunting-github-design.md`

## Global Constraints

- Do not edit the original `/home/rezaul/Assistant/tools/client_hunting` code.
- All credentials must come from environment variables or GitHub Secrets.
- No `.env` file may be committed.
- No SQLite database or lead PII may be committed to the public code repository.
- The runtime DB must be seeded from the existing 5,641 client hunting records.
- Notion cards may be deleted; SQLite remains authoritative.
- Every POST to Notion must happen exactly once.
- Each GitHub run must complete within a 100-minute runtime budget.
- Tests must run without live credentials.

## Review Focus

- Duplicate store creation after Notion card deletion
- Ambiguous Notion POST after timeout
- Resume correctness across GitHub chunks
- State restore or save failure
- Canonical URL normalization
- Private Telegram report delivery
- Playwright timeout and memory behavior
- Workflow self-dispatch and concurrency
- Secret handling
- Offline test execution

---

### Task 1: Scaffold the standalone repository

**Files:**
- Create: `Client Hunting/.gitignore`
- Create: `Client Hunting/requirements.txt`
- Create: `Client Hunting/.env.example`
- Create: `Client Hunting/README.md`
- Create: `Client Hunting/client_hunting/__init__.py`
- Create: `Client Hunting/client_hunting/__main__.py`
- Create: `Client Hunting/data/client_hunting/niches.json`
- Create: `Client Hunting/data/client_hunting/countries.json`
- Create: `Client Hunting/state/store_key_hashes.txt`

- [ ] **Step 1:** Copy `tools/client_hunting/*.py` into `Client Hunting/client_hunting/`, excluding `__pycache__`.
- [ ] **Step 2:** Copy `niches.json` and `countries.json` into `Client Hunting/data/client_hunting/`.
- [ ] **Step 3:** Convert all absolute imports from `tools.client_hunting` to `client_hunting`.
- [ ] **Step 4:** Add `.gitignore` for `.env`, `*.db`, `*.sqlite`, logs, and pycache.
- [ ] **Step 5:** Add `requirements.txt` with Playwright, httpx, APScheduler, pytz, phonenumbers, email-validator, python-dotenv, python-telegram-bot, pytest.
- [ ] **Step 6:** Add `.env.example` with placeholder values only.
- [ ] **Step 7:** Add `README.md` documenting local tests, GitHub Secrets, state repository, and workflow behavior.
- [ ] **Step 8:** Run `python -m client_hunting --help` and verify imports succeed.

### Task 2: Add canonical store URL normalization

**Files:**
- Modify: `Client Hunting/client_hunting/utils.py`
- Test: `Client Hunting/tests/test_utils.py`

**Interfaces:**
- Produces: `canonical_store_url(url: str) -> str`

- [ ] **Step 1:** Write failing tests for `http://`, `https://`, `www.`, trailing slash, uppercase, query, and fragment normalization.
- [ ] **Step 2:** Run tests and verify failure.
- [ ] **Step 3:** Implement `canonical_store_url()` using `urllib.parse`.
- [ ] **Step 4:** Run tests and verify pass.
- [ ] **Step 5:** Commit.

### Task 3: Add durable SQLite dedupe tables

**Files:**
- Modify: `Client Hunting/client_hunting/database.py`
- Test: `Client Hunting/tests/test_database.py`

**Interfaces:**
- Produces:
  - `store_keys(key_type, key_value, owner_record_id, created_at)`
  - `notion_outbox(record_id, page_id, run_id, status, created_at, confirmed_at, removed_at)`
  - `post_attempts(id, record_id, run_id, state, error, created_at)`
  - `global_key_hashes(key_hash, key_type, created_at)`

- [ ] **Step 1:** Write failing tests for table creation and durable key persistence.
- [ ] **Step 2:** Run tests and verify failure.
- [ ] **Step 3:** Add schema creation and additive migrations.
- [ ] **Step 4:** Add helper methods:
  - `has_store_key(key_type, key_value)`
  - `claim_store_keys(record_id, keys)`
  - `get_outbox(record_id)`
  - `upsert_outbox(...)`
  - `mark_outbox_removed(record_id, page_id)`
- [ ] **Step 5:** Run tests and verify pass.
- [ ] **Step 6:** Commit.

### Task 4: Make store_record canonical and cross-session dedupe aware

**Files:**
- Modify: `Client Hunting/client_hunting/database.py`
- Test: `Client Hunting/tests/test_database.py`

**Interfaces:**
- Consumes: `canonical_store_url()`
- Produces: `store_record(session_id, niche, data) -> int`

- [ ] **Step 1:** Write failing tests for exact URL, scheme difference, www difference, and cross-session skip.
- [ ] **Step 2:** Run tests and verify failure.
- [ ] **Step 3:** Canonicalize `store_root_url` before global lookup.
- [ ] **Step 4:** Check `store_keys` before inserting.
- [ ] **Step 5:** Preserve same-session update behavior.
- [ ] **Step 6:** Run tests and verify pass.
- [ ] **Step 7:** Commit.

### Task 5: Add Notion page lookup and single-attempt POST

**Files:**
- Modify: `Client Hunting/client_hunting/notion_client.py`
- Test: `Client Hunting/tests/test_notion_client.py`

**Interfaces:**
- Produces:
  - `get_page(page_id) -> dict | None`
  - `create_record(data, max_retries=0)`

- [ ] **Step 1:** Write failing tests for archived page lookup, 404 lookup, and no-retry POST.
- [ ] **Step 2:** Run tests and verify failure.
- [ ] **Step 3:** Implement `get_page()`.
- [ ] **Step 4:** Make `create_record()` use `max_retries=0`.
- [ ] **Step 5:** Run tests and verify pass.
- [ ] **Step 6:** Commit.

### Task 6: Implement Notion outbox and deletion-safe sync

**Files:**
- Modify: `Client Hunting/client_hunting/orchestrator.py`
- Test: `Client Hunting/tests/test_orchestrator_notion.py`

**Interfaces:**
- Consumes: `NotionClient.find_existing`, `get_page`, `create_record`
- Produces: `_sync_to_notion(record) -> None`

- [ ] **Step 1:** Write failing tests for:
  - existing Notion page
  - confirmed outbox
  - removed page
  - ambiguous page
  - successful single POST
  - timeout without page ID
- [ ] **Step 2:** Run tests and verify failure.
- [ ] **Step 3:** Implement outbox reconciliation before POST.
- [ ] **Step 4:** POST once and confirm on success.
- [ ] **Step 5:** Mark timeout as ambiguous.
- [ ] **Step 6:** Run tests and verify pass.
- [ ] **Step 7:** Commit.

### Task 7: Claim store keys after successful Notion creation

**Files:**
- Modify: `Client Hunting/client_hunting/orchestrator.py`
- Modify: `Client Hunting/client_hunting/database.py`
- Test: `Client Hunting/tests/test_store_keys.py`

**Interfaces:**
- Consumes: `claim_store_keys(record_id, keys)`
- Produces: durable store keys

- [ ] **Step 1:** Write failing tests proving keys are not claimed before Notion success.
- [ ] **Step 2:** Run tests and verify failure.
- [ ] **Step 3:** Claim `store_domain`, `fb_page_id`, and primary email after successful sync.
- [ ] **Step 4:** Update email key after store analysis when primary email becomes available.
- [ ] **Step 5:** Run tests and verify pass.
- [ ] **Step 6:** Commit.

### Task 8: Add runtime deadline to the orchestrator

**Files:**
- Modify: `Client Hunting/client_hunting/orchestrator.py`
- Test: `Client Hunting/tests/test_orchestrator_runtime.py`

**Interfaces:**
- Produces: `start(max_runtime_seconds: int | None = None)`

- [ ] **Step 1:** Write failing tests for early stop and incomplete session preservation.
- [ ] **Step 2:** Run tests and verify failure.
- [ ] **Step 3:** Add deadline checks in country and niche loops.
- [ ] **Step 4:** Ensure cleanup only runs after full completion.
- [ ] **Step 5:** Run tests and verify pass.
- [ ] **Step 6:** Commit.

### Task 9: Add CLI, state synchronization, and hash ledger

**Files:**
- Create: `Client Hunting/client_hunting/cli.py`
- Create: `Client Hunting/client_hunting/__main__.py`
- Create: `Client Hunting/client_hunting/state_sync.py`
- Create: `Client Hunting/scripts/seed_hashes.py`
- Test: `Client Hunting/tests/test_cli.py`
- Test: `Client Hunting/tests/test_state_sync.py`

**Interfaces:**
- Produces:
  - `python -m client_hunting run --max-runtime SECONDS`
  - `python -m client_hunting report`
  - `python -m client_hunting validate`
  - `restore_state(db_path, config)`
  - `save_state(db_path, config)`
  - `load_global_hashes(db, path)`
  - `export_global_hashes(db, path)`

- [ ] **Step 1:** Write failing tests for CLI argument parsing and state restore/save.
- [ ] **Step 2:** Run tests and verify failure.
- [ ] **Step 3:** Implement CLI.
- [ ] **Step 4:** Implement private state repository sync.
- [ ] **Step 5:** Implement GitHub cache fallback.
- [ ] **Step 6:** Implement durable hash ledger load/export.
- [ ] **Step 7:** Seed `state/store_key_hashes.txt` from the existing database.
- [ ] **Step 8:** Run tests and verify pass.
- [ ] **Step 9:** Commit.

### Task 10: Add GitHub Actions workflow

**Files:**
- Create: `Client Hunting/.github/workflows/client-hunting.yml`
- Test: `Client Hunting/tests/test_workflow.py`

**Interfaces:**
- Produces: 2-hour scheduled, self-dispatching, concurrency-locked workflow

- [ ] **Step 1:** Write failing workflow contract tests for cron, concurrency, secrets, checkout, Python setup, Playwright install, state restore, run step, state save, hash ledger commit, and self-dispatch.
- [ ] **Step 2:** Run tests and verify failure.
- [ ] **Step 3:** Implement workflow.
- [ ] **Step 4:** Run tests and verify pass.
- [ ] **Step 5:** Commit.

### Task 11: Port and update tests

**Files:**
- Create: `Client Hunting/tests/test_client_hunting.py`
- Modify: imported paths in all tests

- [ ] **Step 1:** Copy tests and update imports.
- [ ] **Step 2:** Remove or skip live-credential assertions.
- [ ] **Step 3:** Run `pytest`.
- [ ] **Step 4:** Fix failures.
- [ ] **Step 5:** Commit.

### Task 12: Final verification and documentation

**Files:**
- Modify: `Client Hunting/README.md`
- Modify: `Client Hunting/.env.example`

- [ ] **Step 1:** Run full test suite.
- [ ] **Step 2:** Run `python -m client_hunting validate` if credentials are available.
- [ ] **Step 3:** Verify no secrets or database files are staged.
- [ ] **Step 4:** Verify workflow YAML contract tests pass.
- [ ] **Step 5:** Commit.

### Task 13: Initialize Git and push

**Files:**
- Create: Git repository in `Client Hunting/`

- [ ] **Step 1:** Run `git init`.
- [ ] **Step 2:** Run `git remote add origin https://github.com/devrezaul/clinet-hunting.git`.
- [ ] **Step 3:** Run `git branch -M main`.
- [ ] **Step 4:** Stage all files.
- [ ] **Step 5:** Run `git commit -m "Initial standalone Client Hunting tool for GitHub 24/7 runs"`.
- [ ] **Step 6:** Run `git push -u origin main`.
- [ ] **Step 7:** Verify repository and workflow are visible on GitHub.

---

## Task Right-Sizing Notes

- Each task owns one independently testable deliverable.
- Tasks are ordered so later tasks can rely on earlier interfaces.
- No task implements unrelated LeadFlow behavior.
- No task edits the original `/home/rezaul/Assistant/tools/client_hunting` code.
