# Watchtower - Rust coin watchtower

A 24/7 Rust service that watches crypto markets, surfaces **potential coins**, detects **coin movement**, and fans **alerts** out to Discord, Telegram and X.

This is the documentation set. Notes were researched directly in December 2026; rate limits and prices change - treat every number as "as of 2026" and re-check the linked source before relying on it.

- [signals.md](signals.md) - data sources, discovery, movement math, risk gates, scoring
- [alerts.md](alerts.md) - Discord / Telegram / X integration, delivery design
- [operations.md](operations.md) - deploy, observability, secrets, costs, ToS, CI

## Goals and non-goals

Goals:
- Scan many tokens across chains (Solana-first, then EVM) for new or moving coins.
- Score candidates so only alert-worthy events leave the service.
- Deliver to three channels reliably: dedupe, retry, degrade gracefully.
- Run on one small VPS. No Kubernetes, no cluster.

Non-goals: trading, holding keys, order execution, financial advice.

## Architecture

```
            ┌──────────── ingest ────────────┐
 sources    │  DexScreener   Binance WS      │   REST pollers + WS streams
 (REST/WS)  │  Birdeye       Helius RPC      │   per-source task, reconnect
            └───────────────┬───────────────┘
                            │ normalize -> MarketEvent
                    bounded mpsc (backpressure)
                            ▼
            ┌──────────── signal engine ─────┐
            │ rolling windows, z-scores      │   in-memory per symbol
            │ EMA / VWAP / ROC, liquidity    │   (DashMap + periodic sweep)
            └───────────────┬───────────────┘
                            │ candidate Event
            ┌───────────────▼───────────────┐
            │ risk gates + composite score  │   rug/honeypot filters
            └───────────────┬───────────────┘
                            │ Alert { severity, dedupe_key }
            ┌───────────────▼───────────────┐
            │ alert router                  │   per-channel queue,
            │ dedupe · cooldown · retry     │   circuit breaker, DLQ
            └───┬───────────┬───────────┬───┘
                ▼           ▼           ▼
            Discord     Telegram        X
            webhook     Bot API      API v2

            PostgreSQL: market_events, alerts, cooldowns, meta
            axum :8080: /healthz /readyz /metrics
```

Design rules:
- **Ingest never blocks the signal engine.** Bounded channels; when full, coalesce (keep the latest tick per symbol) rather than queue unboundedly.
- **Signal engine is pure.** Input `MarketEvent`, output `Event`. Same function replays recorded ticks for backtests.
- **Alert router is the only writer to channels.** One worker per channel, so a dying X API cannot stall Discord.

## Rust stack

| Crate | Role | Notes |
|---|---|---|
| `tokio` | runtime | `rt-multi-thread`, `macros`, `signal` |
| `tokio-tungstenite` | WS clients | rustls, not native-tls |
| `reqwest` | HTTP | rustls + `json`; one shared `Client` |
| `serde` / `serde_json` | wire types | `#[serde(deny_unknown_fields)]` where stable |
| `rust_decimal` | money | never `f64` for prices/amounts |
| `sqlx` | storage | `postgres`, `runtime-tokio`, migrations baked in |
| `tracing` / `tracing-subscriber` | logs | JSON in prod, `env-filter` |
| `thiserror` / `anyhow` | errors | thiserror in libs, anyhow at binary edges |
| `governor` | rate limits | token buckets per API key/host |
| `dashmap` | symbol state | lock-free map for hot per-symbol state |
| `axum` | internal API | health, metrics, admin |
| `metrics` + `metrics-exporter-prometheus` | metrics | counter/gauge/histogram |
| `config` + `dotenvy` | config | TOML file + env overrides; dotenvy dev only |
| `proptest` (dev) | property tests | indicator invariants |

Backtesting: the [barter](https://github.com/barter-rs/barter-rs) ecosystem (`barter-data`, `barter-execution`, `barter-macro`, `barter-backtest`) is the mature Rust framework for event-driven live/backtest engines. For this project a custom replay harness is enough first: feed recorded ticks into the same signal engine behind a `Clock` trait. Add barter when you simulate execution, not just signals.

Reference projects to read: `barter-rs/barter-rs`, `Niqnil/rustrade` (fork lineage), `amjadjibon/mercury` (event-driven engine with deterministic replay).

## Storage decision

**PostgreSQL** is the store. One small VPS runs it comfortably (or a managed instance), the `alerts` unique index does dedupe atomically, and there is no single-writer ceiling when a dashboard or second instance arrives.

- Dev/test: `docker run -d --name wt-pg -e POSTGRES_PASSWORD=pass -p 5433:5432 postgres:17-alpine`, then `DATABASE_URL=postgres://postgres:pass@localhost:5433/postgres`.
- Tests that need a database read `TEST_DATABASE_URL` and skip when it is unset; each test creates its own throwaway database.
- Migrations are embedded via `sqlx::migrate!("./migrations")` and run at startup.
- SQLite would still be adequate for a single node under hundreds of writes/s - the move to Postgres buys multi-instance, concurrent readers, and replication. If you ever deploy to a tiny box and want one-file backup again, only `store/mod.rs` and the migration dialect change.

## Project layout

```
air-hunt/
  Cargo.toml
  config.toml
  migrations/
    0001_init.sql
  src/
    main.rs          # wiring, shutdown
    config.rs
    model.rs         # Coin, Candle, MarketEvent, Event, Alert
    clock.rs         # Clock trait: real vs replay
    ingest/
      mod.rs         # Source trait, supervisor, reconnect
      dexscreener.rs
      binance.rs
      helius.rs
    store/
      mod.rs
      sqlite.rs
    signal/
      mod.rs         # engine: windows -> events
      indicators.rs  # ema, vwap, zscore, mad
      rules.rs       # event rules
    risk.rs          # rug/honeypot gates
    score.rs         # composite 0-100
    alert/
      mod.rs         # router, dedupe, cooldown, retry
      discord.rs
      telegram.rs
      x.rs
      template.rs
    api.rs           # axum health/metrics/admin
  docs/
```

Single crate with modules first. Split into a workspace (`watchtower-core`, `watchtower-sources`, `watchtower-alerts`) only when compile times or reuse justify it.

## Config sketch

```toml
[general]
chains = ["solana"]
poll_interval_secs = 30
log = "info"

[signals]
volume_z_threshold = 3.0
volume_window = 30           # candles
min_liquidity_usd = 50_000
min_pair_age_mins = 10

[score]
weights = { momentum = 25, volume = 25, liquidity = 20, safety = 20, social = 10 }
alert_threshold = 70

[alerts]
cooldown_secs = 3600
digest_window_secs = 300

[alerts.discord]
webhook_url = "env:DISCORD_WEBHOOK_URL"

[alerts.telegram]
bot_token = "env:TELEGRAM_BOT_TOKEN"
chat_id = "env:TELEGRAM_CHAT_ID"

[alerts.x]
enabled = false
consumer_key = "env:X_API_KEY"
consumer_secret = "env:X_API_SECRET"
access_token = "env:X_ACCESS_TOKEN"
access_secret = "env:X_ACCESS_SECRET"
```

Secrets are always `env:` references - never inline in TOML.

## Testing

- Unit: indicator math (`zscore`, `ema`, `vwap`) against hand-computed cases.
- Property (`proptest`): z-score of a constant series is 0; z-score is scale-invariant; EMA stays inside min/max of inputs.
- Integration: recorded JSON fixtures per source (checked in), replay through ingest -> signal -> fake channel.
- Mock WS: `tokio::io::duplex` or a local `tokio-tungstenite` echo server to test reconnect/resubscribe.
- Router: fake channel trait implementation with programmable failures to test retry, dedupe, DLQ.

## Backtesting loop

1. Persist every normalized `MarketEvent` with timestamp (`market_events` table).
2. Replay: `Clock` returns recorded timestamps; engine processes events in order.
3. Emit `Event`s to a sink, compute precision/recall against a labeled set ("did price move +20% in the next hour?").
4. Tune thresholds and score weights offline, then deploy.

Keep the same code path for live and replay - only the `Clock` and the source differ. That is the whole point.
