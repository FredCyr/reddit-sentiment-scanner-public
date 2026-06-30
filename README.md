# Reddit Sentiment Scanner

Date et heure de creation: 2026-06-30 11:45:00 -04:00
Objectif: publier une copie publique et nettoyee du scanner de sentiment Reddit/news/Stocktwits.

This repository contains a read-only market sentiment scanner. It collects public discussion/news items, extracts ticker mentions, stores aggregate research data in PostgreSQL, and prints research alerts. It does not place trades, post to Reddit, comment, vote, send messages, or perform moderation actions.

## What it reads

- Reddit public subreddit listings through OAuth API when configured.
- Optional public RSS/news sources.
- Optional Stocktwits/Yahoo trending data.

## What it does not do

- No Reddit posting, commenting, voting, messaging, reporting, or moderation.
- No private Reddit data access.
- No secrets are stored in this repository.

## Setup

Create local secrets from the example file:

```powershell
Copy-Item .\.env.example .\.env
powershell -NoProfile -ExecutionPolicy Bypass -File .\setup_reddit_oauth_v01.ps1
```

Initialize database tables:

```powershell
python .\sentiment_scanner\sentiment_scanner_v01.py --init-db --dsn "postgresql://postgres:postgres@localhost:5432/algo_monitoring"
```

Run a dry read-only test without DB writes:

```powershell
python .\sentiment_scanner\sentiment_scanner_v01.py --config .\sentiment_scanner\sentiment_config_v02.json --max-items 100 --dry-run --skip-price-refresh --alert-only
```

Run with DB writes:

```powershell
$env:ALGO_MONITORING_DSN="postgresql://postgres:postgres@localhost:5432/algo_monitoring"
python .\sentiment_scanner\sentiment_scanner_v01.py --config .\sentiment_scanner\sentiment_config_v02.json --max-items 300 --alert-only
```

## Files

- `sentiment_scanner/sentiment_scanner_v01.py`: scanner implementation.
- `sentiment_scanner/sentiment_config_v02.json`: public-safe example config.
- `sentiment_scanner/sentiment_schema_v01.sql`: PostgreSQL schema.
- `setup_reddit_oauth_v01.ps1`: local OAuth setup and validation helper.
- `.env.example`: local environment variable template.
