# Clinet Hunting GitHub Design

## Goal

Run the Facebook Ad Library Client Hunting tool 24/7 on GitHub Actions, with private Telegram reporting every 2 hours, Notion updates, and no duplicate store or Notion card.

## Scope

Included:
- Facebook Ad Library scraping
- niche/country pipeline
- Shopify verification
- Facebook page and store enrichment
- SQLite persistence
- `NOTION_CLIENTS_HUNTING_DB` sync
- private Telegram reporting

Excluded:
- LeadFlow / Shopify LeadFlow
- email pipeline
- local systemd control mailbox

## Architecture

- Public code repository: `clinet-hunting`
- GitHub Actions runs the pipeline in chunks.
- SQLite is the authoritative dedupe ledger.
- Notion is a disposable projection.
- Telegram bot sends private reports to `TELEGRAM_CHAT_ID`.
- A durable hash ledger prevents duplicates even if runtime state is lost.

## GitHub execution model

- Cron every 2 hours plus `workflow_dispatch`.
- Self-dispatch when a run does not complete.
- Concurrency group prevents overlapping runs.
- Each run has a 110-minute timeout and a 100-minute runtime budget.
- Playwright Chromium is installed in the workflow.

## Durable dedupe

SQLite tables:
- `records`
- `store_keys`
- `notion_outbox`
- `post_attempts`
- `global_key_hashes`

Canonical keys:
- `store_domain`
- `fb_page_id`
- primary email

Rules:
- Normalize `store_root_url` before dedupe.
- Claim keys only after Notion page creation succeeds.
- POST to Notion exactly once.
- On timeout, mark `ambiguous` and block repost.
- Query Notion before POST only as a secondary guard.

## State persistence

- Primary: private state repository, synced with `STATE_REPO_TOKEN`.
- Fallback: GitHub Actions cache.
- Durable hash ledger: committed `state/store_key_hashes.txt`.

## Notion deletion handling

Notion cards may be deleted after 3 emails and 3 days. Therefore:
- SQLite remains authoritative.
- Deleted cards are marked `removed` in the outbox.
- The tool never recreates a card for a known store key.

## Credentials

All credentials are stored in GitHub Repository Secrets:
- `NOTION_TOKEN`
- `NOTION_CLIENTS_HUNTING_DB`
- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`
- `STATE_REPO`
- `STATE_REPO_TOKEN`

## Review focus

- Duplicate prevention after Notion card deletion
- POST timeout ambiguity
- Resume correctness across GitHub chunks
- State restore/save failure handling
- Canonical URL normalization
- Private Telegram reporting
- Playwright memory and timeout behavior
- Workflow self-dispatch and concurrency
- Secret handling
- Test coverage for offline GitHub execution
