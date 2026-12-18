-- Persistence for replay and alert bookkeeping (PostgreSQL).

-- Every normalized market event, for backtests and debugging.
CREATE TABLE IF NOT EXISTS market_events (
    id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ts      BIGINT NOT NULL,
    chain   TEXT NOT NULL,
    address TEXT NOT NULL,
    symbol  TEXT NOT NULL,
    kind    TEXT NOT NULL,
    payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_market_events_coin_ts ON market_events (chain, address, ts);

-- One row per (alert, channel). The unique index IS the dedupe mechanism:
-- ON CONFLICT DO NOTHING + RETURNING id replaces app-level dedupe.
CREATE TABLE IF NOT EXISTS alerts (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ts         BIGINT NOT NULL,
    dedupe_key TEXT NOT NULL,
    channel    TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'pending', -- pending | sent | failed | dead
    attempts   INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    payload    TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_alerts_dedupe ON alerts (dedupe_key, channel);
CREATE INDEX IF NOT EXISTS idx_alerts_status ON alerts (status);
