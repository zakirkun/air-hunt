# Alerts - Discord, Telegram, X

One router, three channel workers. Each worker owns its queue, rate budget, retry policy and circuit breaker; a broken channel never blocks the others.

## Delivery pipeline

```
Event -> score/severity -> template per channel -> dedupe (key + TTL)
      -> per-channel bounded queue -> worker -> HTTP -> ok | retry | DLQ
```

- Severity: `INFO` (digest only), `WARN` (send, batched if busy), `CRIT` (send now, bypass digest, still respects rate limits).
- Dedupe: `sha256(event_type | chain | symbol | time_bucket)` stored in SQLite with TTL = cooldown.
- Retry: exponential backoff + jitter, max 5 attempts: `min(30s, 500ms * 2^n) + rand(0..250ms)`. Honor `Retry-After` on 429. After 5 fails -> dead-letter table with payload and last error.
- Circuit breaker per channel: 5 consecutive failures -> open 60s -> one half-open probe -> close on success.
- Idempotency: one row per alert in `alerts(id, channel, dedupe_key, status, attempts, last_error)`; status transitions `pending -> sent | dead`.
- Never log tokens or webhook URLs. Log channel name, status code, retry-after.

```rust
#[async_trait]
trait Channel: Send + Sync {
    fn name(&self) -> &'static str;
    async fn send(&self, alert: &Alert) -> Result<(), ChannelError>; // retryable vs fatal
}
```

## Discord

Webhook is enough - no bot needed for one-way alerts.

- Endpoint: `POST https://discord.com/api/webhooks/{webhook_id}/{webhook_token}` with JSON body.
- Prefer `embeds` (max 10 per message, 6000 chars total across embeds, title 256, description 4096, field value 1024, 25 fields) over plain `content` (2000 chars).
- Rate limits: roughly 30 requests/min per webhook and ~50 req/s global. Discord explicitly says do not hardcode - read `X-RateLimit-Limit/Remaining/Reset-After` from every response and on 429 sleep `Retry-After`.
- Disable mentions: `"allowed_mentions": { "parse": [] }` so a token name can never ping `@everyone`.
- Rust: plain `reqwest` is fine; `discord-webhook` crate wraps embeds; `twilight`/`serenity` only if you want a real bot with slash commands.

```rust
#[derive(serde::Serialize)]
struct Embed { title: String, description: String, color: u32, timestamp: String }
let body = serde_json::json!({
    "username": "Watchtower",
    "allowed_mentions": { "parse": [] },
    "embeds": [Embed { title: ev.symbol.clone(), description: ev.summary(), color: 0xFFAA00, timestamp: ev.ts_rfc3339() }]
});
```

## Telegram

- Endpoint: `POST https://api.telegram.org/bot{token}/sendMessage` with `chat_id`, `text`, `parse_mode`.
- Use **HTML** for anything containing market data: escape only `<`, `>`, `&`. MarkdownV2 requires escaping 18 characters (`_ * [ ] ( ) ~ ` > # + - = | { } . !`) - one missed `-` in a symbol name and the whole message fails.
- Limits: ~30 messages/s across the bot (higher available for Stars), ~1 msg/s per chat, ~20 msg/min per group. Back off on 429 `retry_after` from the response body.
- Topics/threads: pass `message_thread_id`. Disable previews: `link_preview_options: { is_disabled: true }`.
- Rust: `frankenstein` (thin full Bot API client, tracks API 10.x) or `teloxide` (framework - heavier than needed for one-way sending). `reqwest` alone is honestly enough.

```rust
let html = format!("<b>{}</b>\n{}", html_escape(&ev.symbol), html_escape(&ev.summary()));
client.post(format!("https://api.telegram.org/bot{token}/sendMessage"))
    .json(&serde_json::json!({
        "chat_id": chat_id, "text": html, "parse_mode": "HTML",
        "link_preview_options": { "is_disabled": true }
    })).send().await?;
```

## X (Twitter)

- Endpoint: `POST https://api.x.com/2/tweets` `{ "text": "..." }`.
- Auth: **OAuth 2.0** is the future - OAuth 1.0a is disabled for newly created apps and scheduled for retirement 2027-03-31. OAuth 1.0a user context still works for older apps; implement OAuth 2.0 (Authorization Code + PKCE) for new ones. Crates: `oauth1-request`, `reqwest-oauth1` for 1.0a; plain reqwest + a small PKCE flow for 2.0.
- Pricing (2026): pay-per-use is default for new devs - **$0.015 per post, $0.20 if the post contains a URL**. Legacy subscription tiers: Basic ~$100/mo up to 50k posts, Pro ~$5k/mo 1M posts. Free tier for posting is effectively gone.
- Rate limits: `POST /2/tweets` 100 per 15 min per user, 10,000 per 24h per app. Media upload separate.
- Policy: X automation rules allow automated informational posts, ban spam, unsolicited automated replies, aggressive bulk reposting and identical content across many accounts. Keep posts unique (symbol, price, score, timestamp) and low volume. Read docs.x.com/developer-terms/policy before enabling.
- Practical advice: make X opt-in per event severity (`CRIT` only) - at $0.015-0.20 a post, an unthrottled watchtower is expensive fast.

## Comparison

| | Discord | Telegram | X |
|---|---|---|---|
| Effort | low (webhook) | low (bot token) | medium (OAuth, policy) |
| Cost | $0 | $0 | $0.015/post ($0.20 with URL) or $100+/mo |
| Rate pain | per-webhook headers | per-chat 1/s | 100/15min user |
| Formatting | embeds | HTML (escape 3 chars) | plain text, 280 |
| Best for | team feed, rich embeds | phone push, groups | public broadcast |

## Templating

Per channel, per severity. Keep one `template.rs` with functions `render_discord(&Event)`, `render_telegram(&Event)`, `render_x(&Event)`. Shared core `summary()` on the event so channels only differ in markup and truncation. Truncate by chars with an ellipsis, never split a UTF-8 boundary (use `char_indices`).

## Test hooks

- `--dry-run`: render every channel to stdout, send nothing.
- `watchtower test-alert --channel discord`: sends one synthetic alert.
- Fake `Channel` impl in tests with programmable failure sequences (assert retries, DLQ, breaker transitions).
