# Clinet Hunting

Standalone Facebook Ad Library client-hunting tool. Runs on GitHub Actions (or locally),
updates a Notion board, and sends private Telegram reports. SQLite is the authoritative
dedupe source of truth; Notion is treated as a disposable projection.

## Local development

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
playwright install chromium
cp .env.example .env
# fill in .env values
python -m client_hunting validate
python -m client_hunting run --max-runtime 6000
python -m client_hunting report
pytest -q
```

## Commands

- `python -m client_hunting run --max-runtime SECONDS` — run the pipeline with a wall-clock budget
- `python -m client_hunting report` — print latest session summary JSON
- `python -m client_hunting validate` — validate data files and required env vars

## Tests

Tests run without live credentials. Network/credential-dependent behavior is mocked or skipped.

```bash
pytest -q
```

## GitHub Secrets

Required repository secrets:

- `NOTION_TOKEN`
- `NOTION_CLIENTS_HUNTING_DB`
- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`

Optional (only for external/private-state-repo mode; not needed when using this private repo for state):

- `STATE_REPO` (e.g. `owner/repo`)
- `STATE_REPO_TOKEN` (token with push access to the state repo)

## State and dedupe

- Runtime SQLite DB: `data/databases/client_hunting.db` (committed back to this private repo by Actions)
- Durable hash ledger: `state/store_key_hashes.txt`
- Store keys tracked: `store_domain`, `fb_page_id`, `primary_email`
- Notion outbox statuses: `pending` / `confirmed` / `ambiguous` / `removed`
- Notion create is single-attempt (`max_retries=0`); timeout/transport ambiguity is not auto-reposted

## Workflow behavior

`.github/workflows/client-hunting.yml` runs on `workflow_dispatch` (no cron schedule).
It uses a concurrency lock (`cancel-in-progress: false`), installs Playwright Chromium, loads the hash ledger, and runs
`python -m client_hunting run --max-runtime 6000`. Before the job ends, it checks whether the latest session is incomplete;
if so, it dispatches the next `client-hunting.yml` run (skipping dispatch if another run is already queued/in-progress).
The dispatched run waits in the queue because of the concurrency group and starts immediately once the current run finishes.
The workflow exports the hash ledger and commits runtime state (DB + hash ledger) back to `main` with `[skip ci]`.
No personal PAT is required for same-repo state; the workflow uses the built-in `GITHUB_TOKEN` with `contents: write`.
