//! watchtower - Rust coin watchtower.
//!
//! Milestone 3: live ingest -> signal engine -> SQLite persistence + Discord
//! webhook alerts. `--replay` keeps the offline demo.

// The documented detector/API surface (event taxonomy, indicator helpers,
// replay clock) is ahead of the sources that will use it. Remove once every
// item has a caller.
#![allow(dead_code)]

mod alert;
mod clock;
mod ingest;
mod model;
mod risk;
mod score;
mod signal;
mod store;

use alert::{ChannelKind, ConsoleChannel, DiscordChannel, Pipeline, TelegramChannel};
use clock::{Clock, ReplayClock, SystemClock};
use ingest::{binance::BinanceSpot, dexscreener::DexScreener};
use model::MarketEvent;
use signal::{Engine, SignalConfig};
use store::Store;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const ALERT_COOLDOWN_SECS: i64 = 3600;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_target(false)
        .init();

    let replay = std::env::args().any(|a| a == "--replay");
    let database_url = std::env::var("DATABASE_URL")
        .map_err(|_| "DATABASE_URL not set (postgres://user:pass@host/db)")?;
    let rt = tokio::runtime::Runtime::new()?;
    rt.block_on(async move {
        let store = Store::connect(&database_url).await?;
        if replay { replay_demo(store).await } else { live(store).await }
    })
}

/// Channel set from env: console always, Discord/Telegram when configured.
fn channels() -> Vec<ChannelKind> {
    let mut ch = vec![ChannelKind::Console(ConsoleChannel)];
    match std::env::var("DISCORD_WEBHOOK_URL") {
        Ok(url) if !url.is_empty() => ch.push(ChannelKind::Discord(DiscordChannel::new(url))),
        _ => tracing::info!("DISCORD_WEBHOOK_URL not set - Discord alerts disabled"),
    }
    match (std::env::var("TELEGRAM_BOT_TOKEN"), std::env::var("TELEGRAM_CHAT_ID")) {
        (Ok(token), Ok(chat)) if !token.is_empty() && !chat.is_empty() => {
            ch.push(ChannelKind::Telegram(TelegramChannel::new(token, chat)))
        }
        _ => tracing::info!("TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID not set - Telegram alerts disabled"),
    }
    ch
}

/// Live mode: sources -> bounded channel -> engine -> pipeline.
async fn live(store: Store) -> Result<(), Box<dyn std::error::Error>> {
    let clock: Box<dyn Clock> = Box::new(SystemClock);
    tracing::info!(now = clock.now_secs(), "watchtower starting (live)");

    let cancel = CancellationToken::new();
    let (tx, mut rx) = mpsc::channel::<MarketEvent>(10_000);
    let mut engine = Engine::new(SignalConfig::default());
    // Meme profile for the CEX pair we stream trades for; swap in a
    // discovery-driven list later. Stablecoin example kept here so the
    // preset is wired end-to-end: USDC watched at $1 peg.
    engine.set_profile("binance", "SOLUSDT", SignalConfig::meme());
    engine.set_profile("binance", "USDCUSDT", SignalConfig::stablecoin(1.0));
    let pipeline = Pipeline::new(store.clone(), channels(), ALERT_COOLDOWN_SECS);

    let mut sources: Vec<tokio::task::JoinHandle<()>> = vec![
        ingest::spawn(BinanceSpot::new(), tx.clone(), cancel.child_token()),
        ingest::spawn(
            ingest::binance_trades::BinanceTrades::new("SOLUSDT"),
            tx.clone(),
            cancel.child_token(),
        ),
        ingest::spawn(
            DexScreener::new(std::time::Duration::from_secs(30)),
            tx.clone(),
            cancel.child_token(),
        ),
    ];
    // Airdrop hunter: needs a wallet to watch and a Solana RPC.
    match (std::env::var("WATCH_WALLET"), std::env::var("SOLANA_RPC_URL")) {
        (Ok(wallet), Ok(rpc)) if !wallet.is_empty() && !rpc.is_empty() => {
            sources.push(ingest::spawn(
                ingest::airdrop::AirdropWatcher::new(
                    rpc,
                    wallet,
                    std::time::Duration::from_secs(60),
                ),
                tx.clone(),
                cancel.child_token(),
            ));
        }
        _ => tracing::info!("WATCH_WALLET/SOLANA_RPC_URL not set - airdrop watcher disabled"),
    }
    drop(tx);

    // Ctrl-C (all platforms) / SIGTERM (unix) -> cancel sources, drain, exit.
    {
        let cancel = cancel.clone();
        tokio::spawn(async move {
            let ctrl_c = async {
                if let Err(e) = tokio::signal::ctrl_c().await {
                    tracing::error!(%e, "ctrl-c handler failed");
                }
            };
            #[cfg(unix)]
            let term = async {
                match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                    Ok(mut s) => {
                        s.recv().await;
                    }
                    Err(e) => tracing::error!(%e, "sigterm handler failed"),
                }
            };
            #[cfg(not(unix))]
            let term = std::future::pending::<()>();
            tokio::select! {
                _ = ctrl_c => {}
                _ = term => {}
            }
            tracing::info!("shutdown requested");
            cancel.cancel();
        });
    }

    while let Some(ev) = rx.recv().await {
        if let Err(e) = store.record_market_event(&ev).await {
            tracing::error!(%e, "persist market event failed");
        }
        for e in engine.process(&ev) {
            pipeline.deliver(&e).await;
        }
    }

    for h in sources {
        let _ = h.await;
    }
    tracing::info!(watched = engine.watched(), "watchtower stopped");
    Ok(())
}

/// Offline demo: synthetic feed through the same engine and pipeline.
async fn replay_demo(store: Store) -> Result<(), Box<dyn std::error::Error>> {
    let clock: Box<dyn Clock> = Box::new(ReplayClock::default());
    tracing::info!(now = clock.now_secs(), "watchtower starting (replay)");

    let mut engine = Engine::new(SignalConfig::default());
    let pipeline = Pipeline::new(store, channels(), ALERT_COOLDOWN_SECS);
    let coin = model::Coin { chain: "demo".into(), address: "demo-mint".into(), symbol: "DEMO".into() };
    let mut fired = 0usize;
    for i in 0..60 {
        let volume = if i == 45 { 9_000.0 } else { 100.0 + (i % 7) as f64 };
        let d = |x: f64| rust_decimal::Decimal::from_f64_retain(x).unwrap_or_default();
        let ev = MarketEvent::Candle {
            coin: coin.clone(),
            candle: model::Candle { open: d(2.0), high: d(2.0), low: d(2.0), close: d(2.0), volume: d(volume), ts: i * 60 },
        };
        for e in engine.process(&ev) {
            fired += 1;
            pipeline.deliver(&e).await;
        }
    }
    tracing::info!(watched = engine.watched(), fired, "replay done");
    Ok(())
}
