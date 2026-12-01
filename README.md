# Clinet Hunting

Standalone Facebook Ad Library client hunting tool. Runs 24/7 on GitHub Actions,
updates Notion, and reports privately to Telegram.

## Local development

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
playwright install chromium
cp .env.example .env
# fill in .env values
python -m client_hunting --help
pytest
```

## Tests

Tests run without live credentials. Network-dependent and credential-dependent
checks are skipped or mocked.

```bash
pytest -q
```

## GitHub Secrets

Configure these repository secrets:

- `NOTION_TOKEN`
- `NOTION_CLIENTS_HUNTING_DB`
- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`
- `STATE_REPO`
- `STATE_REPO_TOKEN`

## State repository

Runtime SQLite state is synced to a private state repository using
`STATE_REPO_TOKEN`. A GitHub Actions cache is used as a fallback. The durable
hash ledger lives at `state/store_key_hashes.txt`.

## Workflow behavior

The workflow runs on a cron schedule every 2 hours and on manual dispatch.
It uses a concurrency group to prevent overlapping runs, installs Playwright
Chromium, restores state, runs the pipeline within a runtime budget, saves
state, commits the hash ledger, and self-dispatches when a run does not finish.
