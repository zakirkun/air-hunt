//! Alert delivery: channels + pipeline with DB-backed dedupe and status.
//!
//! Channels are an enum, not `Box<dyn Channel>`: `send` is async and the set
//! is small. ponytail: switch to a dyn/boxed-future trait when channels
//! multiply beyond ~4 or plugins become a goal.

use crate::model::Event;
use crate::store::{Store, dedupe_key};
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub enum ChannelError {
    #[error("retryable: {0}")]
    Retryable(String),
    #[error("fatal: {0}")]
    Fatal(String),
}

/// A delivery target.
#[derive(Debug)]
pub enum ChannelKind {
    Console(ConsoleChannel),
    Discord(DiscordChannel),
    Telegram(TelegramChannel),
    #[cfg(test)]
    Failing,
}

impl ChannelKind {
    pub fn name(&self) -> &'static str {
        match self {
            ChannelKind::Console(_) => "console",
            ChannelKind::Discord(_) => "discord",
            ChannelKind::Telegram(_) => "telegram",
            #[cfg(test)]
            ChannelKind::Failing => "failing",
        }
    }

    pub async fn send(&self, event: &Event) -> Result<(), ChannelError> {
        match self {
            ChannelKind::Console(c) => c.send(event),
            ChannelKind::Discord(c) => c.send(event).await,
            ChannelKind::Telegram(c) => c.send(event).await,
            #[cfg(test)]
            ChannelKind::Failing => Err(ChannelError::Fatal("test failure".into())),
        }
    }
}

/// Prints rendered alerts to stdout. Dev/test only.
#[derive(Debug, Default)]
pub struct ConsoleChannel;

impl ConsoleChannel {
    fn send(&self, event: &Event) -> Result<(), ChannelError> {
        println!(
            "[{:?}] score={} {} @ {}",
            event.severity, event.score, event.summary, event.ts
        );
        Ok(())
    }
}

/// Delivers alert to Discord webhook.
#[derive(Debug)]
pub struct DiscordChannel {
    client: reqwest::Client,
    webhook_url: String,
}

const EMBED_DESC_MAX: usize = 4096;

impl DiscordChannel {
    pub fn new(webhook_url: String) -> Self {
        Self { client: reqwest::Client::new(), webhook_url }
    }

    /// Webhook JSON body. Pure, so it is testable without network.
    fn payload(event: &Event) -> serde_json::Value {
        let color = match event.severity {
            crate::model::Severity::Info => 0x5865F2,
            crate::model::Severity::Warn => 0xFFAA00,
            crate::model::Severity::Crit => 0xED4245,
        };
        let desc: String = event.summary.chars().take(EMBED_DESC_MAX).collect();
        let timestamp = chrono::DateTime::from_timestamp(event.ts, 0)
            .map(|d| d.to_rfc3339())
            .unwrap_or_default();
        serde_json::json!({
            "username": "Watchtower",
            "allowed_mentions": { "parse": [] },
            "embeds": [{
                "title": format!("{} - {}", event.coin.symbol, event.kind.as_str()),
                "description": desc,
                "color": color,
                "timestamp": timestamp,
                "footer": { "text": format!("chain: {} | score: {}/100", event.coin.chain, event.score) }
            }]
        })
    }

    async fn send(&self, event: &Event) -> Result<(), ChannelError> {
        let body = Self::payload(event);
        for attempt in 0..2 {
            let resp = self
                .client
                .post(&self.webhook_url)
                .json(&body)
                .send()
                .await
                .map_err(|e| ChannelError::Retryable(e.to_string()))?;
            let status = resp.status();
            if status.is_success() {
                return Ok(());
            }
            if status.as_u16() == 429 && attempt == 0 {
                // Discord says read Retry-After, never hardcode.
                let wait = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<f64>().ok())
                    .map(Duration::from_secs_f64)
                    .unwrap_or(Duration::from_secs(1))
                    .min(Duration::from_secs(30));
                tracing::warn!(wait = ?wait, "discord rate limited");
                tokio::time::sleep(wait).await;
                continue;
            }
            let text = resp.text().await.unwrap_or_default();
            return Err(if status.is_server_error() || status.as_u16() == 429 {
                ChannelError::Retryable(format!("{status}: {text}"))
            } else {
                ChannelError::Fatal(format!("{status}: {text}"))
            });
        }
        Err(ChannelError::Retryable("rate limited twice".into()))
    }
}

/// Delivers alert to Telegram Bot API.
///
/// HTML parse mode deliberately: MarkdownV2 requires escaping 18 characters
/// (`_ * [ ] ( ) ~ ` > # + - = | { } . !`) and one missed `-` in a symbol
/// kills the whole message. HTML only needs `<`, `>`, `&` escaped.
#[derive(Debug)]
pub struct TelegramChannel {
    client: reqwest::Client,
    bot_token: String,
    chat_id: String,
}

/// Telegram hard-caps message text at 4096 chars.
const TG_TEXT_MAX: usize = 4096;

impl TelegramChannel {
    pub fn new(bot_token: String, chat_id: String) -> Self {
        Self { client: reqwest::Client::new(), bot_token, chat_id }
    }

    fn url(&self) -> String {
        format!("https://api.telegram.org/bot{}/sendMessage", self.bot_token)
    }

    /// Request body. Pure, so it is testable without network.
    fn payload(&self, event: &Event) -> serde_json::Value {
        let text = render_html(event);
        serde_json::json!({
            "chat_id": self.chat_id,
            "text": text,
            "parse_mode": "HTML",
            "link_preview_options": { "is_disabled": true }
        })
    }

    async fn send(&self, event: &Event) -> Result<(), ChannelError> {
        let resp = self
            .client
            .post(self.url())
            .json(&self.payload(event))
            .send()
            .await
            .map_err(|e| ChannelError::Retryable(e.to_string()))?;
        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }
        let body = resp.text().await.unwrap_or_default();
        if status.as_u16() == 429 {
            // Bot API returns retry_after in the JSON body; the pipeline
            // records the failure and retries on the next pass.
            return Err(ChannelError::Retryable(format!("429: {body}")));
        }
        Err(if status.is_server_error() {
            ChannelError::Retryable(format!("{status}: {body}"))
        } else {
            ChannelError::Fatal(format!("{status}: {body}"))
        })
    }
}

/// Escape the three HTML-significant characters.
pub fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '&' => out.push_str("&amp;"),
            c => out.push(c),
        }
    }
    out
}

/// Message text: symbol bold, kind, summary, score footer - escaped.
fn render_html(event: &Event) -> String {
    let text = format!(
        "<b>{}</b> {}\n{}\nscore: {}/100",
        html_escape(&event.coin.symbol),
        html_escape(event.kind.as_str()),
        html_escape(&event.summary),
        event.score
    );
    text.chars().take(TG_TEXT_MAX).collect()
}

/// Delivers events to every channel, tracking per-channel outcome in the DB.
#[derive(Debug)]
pub struct Pipeline {
    store: Store,
    channels: Vec<ChannelKind>,
    cooldown_secs: i64,
}

impl Pipeline {
    pub fn new(store: Store, channels: Vec<ChannelKind>, cooldown_secs: i64) -> Self {
        Self { store, channels, cooldown_secs }
    }

    /// Deliver one event to all channels. Never fails the caller: channel and
    /// DB errors are logged and recorded per channel.
    pub async fn deliver(&self, event: &Event) {
        let key = dedupe_key(event, self.cooldown_secs);
        for ch in &self.channels {
            let claimed = self
                .store
                .claim_alert(event.ts, &key, ch.name(), &event.summary)
                .await;
            let id = match claimed {
                Ok(Some(id)) => id,
                Ok(None) => {
                    tracing::debug!(channel = ch.name(), "duplicate alert skipped");
                    continue;
                }
                Err(e) => {
                    tracing::error!(%e, channel = ch.name(), "claim failed");
                    continue;
                }
            };
            match ch.send(event).await {
                Ok(()) => {
                    if let Err(e) = self.store.mark_sent(id).await {
                        tracing::error!(%e, "mark sent failed");
                    }
                }
                Err(ChannelError::Retryable(e)) => {
                    tracing::warn!(channel = ch.name(), %e, "retryable failure");
                    let _ = self.store.mark_failed(id, &e.to_string()).await;
                }
                Err(ChannelError::Fatal(e)) => {
                    tracing::error!(channel = ch.name(), %e, "fatal failure, dead-lettering");
                    let _ = self.store.mark_dead(id, &e.to_string()).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Coin, EventKind, Severity};
    use sqlx::Row;

    fn ev(ts: i64) -> Event {
        Event {
            coin: Coin { chain: "solana".into(), address: "a".into(), symbol: "A".into() },
            kind: EventKind::VolumeSpike,
            severity: Severity::Warn,
            summary: "A volume spike".into(),
            score: 70,
            ts,
        }
    }

    #[tokio::test]
    async fn delivers_once_per_cooldown_then_skips() {
        let Some(s) = crate::store::test_store().await else { return };
        let p = Pipeline::new(s.clone(), vec![ChannelKind::Console(ConsoleChannel)], 3600);
        p.deliver(&ev(100)).await;
        p.deliver(&ev(200)).await; // same bucket -> deduped
        assert_eq!(s.count("alerts").await.unwrap(), 1);
        p.deliver(&ev(3700)).await; // next bucket -> new
        assert_eq!(s.count("alerts").await.unwrap(), 2);
    }

    #[tokio::test]
    async fn failing_channel_dead_letters_but_does_not_block_others() {
        let Some(s) = crate::store::test_store().await else { return };
        let p = Pipeline::new(
            s.clone(),
            vec![ChannelKind::Failing, ChannelKind::Console(ConsoleChannel)],
            3600,
        );
        p.deliver(&ev(100)).await;
        let dead: i64 = sqlx::query("SELECT COUNT(*) AS n FROM alerts WHERE status = 'dead'")
            .fetch_one(s.pool())
            .await
            .unwrap()
            .get("n");
        assert_eq!(dead, 1);
        let n: i64 = sqlx::query("SELECT COUNT(*) AS n FROM alerts")
            .fetch_one(s.pool())
            .await
            .unwrap()
            .get("n");
        assert_eq!(n, 2);
    }

    #[test]
    fn discord_payload_contains_embed_and_no_mentions() {
        let e = ev(1_700_000_000);
        let p = DiscordChannel::payload(&e);
        assert_eq!(p["allowed_mentions"]["parse"], serde_json::json!([]));
        assert_eq!(p["embeds"][0]["color"], 0xFFAA00);
        assert!(p["embeds"][0]["description"].as_str().unwrap().contains("volume spike"));
        assert!(p["embeds"][0]["timestamp"].as_str().unwrap().starts_with("20"));
    }

    #[test]
    fn discord_payload_truncates_long_summary() {
        let mut e = ev(0);
        e.summary = "x".repeat(10_000);
        let p = DiscordChannel::payload(&e);
        let desc = p["embeds"][0]["description"].as_str().unwrap();
        assert_eq!(desc.chars().count(), EMBED_DESC_MAX);
    }

    #[test]
    fn telegram_payload_is_html_escaped() {
        let tg = TelegramChannel::new("tok".into(), "42".into());
        let mut e = ev(0);
        e.coin.symbol = "A<B>&C".into();
        e.summary = "drop -25.0% (x < y)".into();
        let p = tg.payload(&e);
        assert_eq!(p["chat_id"], "42");
        assert_eq!(p["parse_mode"], "HTML");
        let text = p["text"].as_str().unwrap();
        assert!(text.contains("A&lt;B&gt;&amp;C"), "{text}");
        assert!(text.contains("(x &lt; y)"));
        assert!(!text.contains("A<B>"));
    }

    #[test]
    fn telegram_payload_truncates_to_4096() {
        let tg = TelegramChannel::new("tok".into(), "42".into());
        let mut e = ev(0);
        e.summary = "é".repeat(10_000);
        let p = tg.payload(&e);
        assert_eq!(p["text"].as_str().unwrap().chars().count(), TG_TEXT_MAX);
    }

    #[test]
    fn html_escape_handles_all_special() {
        assert_eq!(html_escape("<a & b>"), "&lt;a &amp; b&gt;");
    }
}
