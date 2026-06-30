-- Date et heure de creation: 2026-05-01 12:19:36 -04:00
-- Date et heure de revision: 2026-05-08 16:48:39 -04:00
-- Objectif: creer les tables PostgreSQL du radar de discussions boursieres.
-- Exemple:
--   psql "postgresql://postgres:postgres@localhost:5432/algo_monitoring" -f .\sentiment_scanner\sentiment_schema_v01.sql
--   python .\sentiment_scanner\sentiment_scanner_v01.py --init-db

CREATE TABLE IF NOT EXISTS discussion_posts (
    id bigserial PRIMARY KEY,
    source text NOT NULL,
    source_item_id text NOT NULL,
    ticker text NOT NULL,
    author text,
    title text,
    body text,
    url text,
    created_at timestamptz,
    source_score double precision,
    comment_count integer,
    sentiment_label text,
    sentiment_score double precision,
    risk_score double precision,
    raw jsonb,
    inserted_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source, source_item_id, ticker)
);

CREATE INDEX IF NOT EXISTS idx_discussion_posts_ticker_created
ON discussion_posts (ticker, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_discussion_posts_source_created
ON discussion_posts (source, created_at DESC);

CREATE TABLE IF NOT EXISTS discussion_ticker_scores (
    id bigserial PRIMARY KEY,
    run_ts timestamptz NOT NULL DEFAULT now(),
    ticker text NOT NULL,
    mentions integer NOT NULL,
    positive_mentions integer NOT NULL,
    negative_mentions integer NOT NULL,
    neutral_mentions integer NOT NULL,
    sentiment_score double precision NOT NULL,
    growth_score double precision NOT NULL,
    risk_score double precision NOT NULL,
    alert_score double precision NOT NULL,
    growth_signal_score double precision,
    growth_signal_score_delta double precision,
    growth_signal_score_minutes_since_prev double precision,
    growth_signal_score_slope_per_min double precision,
    summary text,
    top_urls jsonb,
    inserted_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_discussion_ticker_scores_run
ON discussion_ticker_scores (run_ts DESC, alert_score DESC);

ALTER TABLE discussion_ticker_scores
ADD COLUMN IF NOT EXISTS growth_signal_score double precision;

ALTER TABLE discussion_ticker_scores
ADD COLUMN IF NOT EXISTS growth_signal_score_delta double precision;

ALTER TABLE discussion_ticker_scores
ADD COLUMN IF NOT EXISTS growth_signal_score_minutes_since_prev double precision;

ALTER TABLE discussion_ticker_scores
ADD COLUMN IF NOT EXISTS growth_signal_score_slope_per_min double precision;

CREATE INDEX IF NOT EXISTS idx_discussion_ticker_scores_ticker_run
ON discussion_ticker_scores (ticker, run_ts DESC);

CREATE TABLE IF NOT EXISTS discussion_alerts (
    id bigserial PRIMARY KEY,
    alert_ts timestamptz NOT NULL DEFAULT now(),
    ticker text NOT NULL,
    alert_score double precision NOT NULL,
    summary text,
    status text NOT NULL DEFAULT 'new',
    raw jsonb
);

CREATE INDEX IF NOT EXISTS idx_discussion_alerts_ts
ON discussion_alerts (alert_ts DESC, alert_score DESC);

CREATE TABLE IF NOT EXISTS discussion_price_snapshots (
    id bigserial PRIMARY KEY,
    snapshot_ts timestamptz NOT NULL DEFAULT now(),
    ticker text NOT NULL,
    last_price double precision,
    previous_price double precision,
    change_24h_pct double precision,
    volume_12h double precision,
    avg_volume_12h double precision,
    volume_12h_ratio double precision,
    volume_12h_rel double precision,
    market_cap double precision,
    market_cap_source text,
    price_source text,
    raw jsonb
);

CREATE INDEX IF NOT EXISTS idx_discussion_price_snapshots_ticker_ts
ON discussion_price_snapshots (ticker, snapshot_ts DESC);

ALTER TABLE discussion_price_snapshots
ADD COLUMN IF NOT EXISTS volume_12h double precision;

ALTER TABLE discussion_price_snapshots
ADD COLUMN IF NOT EXISTS avg_volume_12h double precision;

ALTER TABLE discussion_price_snapshots
ADD COLUMN IF NOT EXISTS volume_12h_ratio double precision;

ALTER TABLE discussion_price_snapshots
ADD COLUMN IF NOT EXISTS volume_12h_rel double precision;

ALTER TABLE discussion_price_snapshots
ADD COLUMN IF NOT EXISTS market_cap double precision;

ALTER TABLE discussion_price_snapshots
ADD COLUMN IF NOT EXISTS market_cap_source text;

CREATE TABLE IF NOT EXISTS discussion_trigger_bar_backfill_jobs (
    id bigserial PRIMARY KEY,
    ticker text NOT NULL,
    trigger_ts timestamptz NOT NULL,
    trigger_reason text NOT NULL,
    recent_1h_pct double precision,
    growth_signal_score double precision,
    week_start_ts timestamptz NOT NULL,
    week_end_ts timestamptz NOT NULL,
    prior_year_start_ts timestamptz NOT NULL,
    prior_year_end_ts timestamptz NOT NULL,
    minute_backfilled_at timestamptz,
    prior_year_sample_backfilled_at timestamptz,
    status text NOT NULL DEFAULT 'new',
    raw jsonb,
    inserted_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (ticker, trigger_ts, trigger_reason)
);

CREATE INDEX IF NOT EXISTS idx_discussion_trigger_bar_backfill_jobs_status
ON discussion_trigger_bar_backfill_jobs (status, trigger_ts DESC);

CREATE INDEX IF NOT EXISTS idx_discussion_trigger_bar_backfill_jobs_ticker_ts
ON discussion_trigger_bar_backfill_jobs (ticker, trigger_ts DESC);

