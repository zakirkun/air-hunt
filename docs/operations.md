# Operations - deploy, observe, secure, budget

Not legal advice. Jurisdiction-neutral notes only.

## Deployment

Single small VPS is right for this workload (Rust, one process, SQLite).

- **Systemd** (simplest): `Restart=always`, `RestartSec=5`, `EnvironmentFile=/etc/watchtower/env`, `User=watchtower`, `NoNewPrivileges=true`, `ProtectSystem=strict`, `ReadWritePaths=/var/lib/watchtower`.
- **Docker**: multi-stage build (`rust:1.x` builder -> `debian:bookworm-slim` or `gcr.io/distroless/cc`), non-root user, read-only root fs.
- Sizing: 1-2 vCPU, 1-2 GB RAM is plenty for the watcher; PostgreSQL alongside wants ~1 GB more. Hetzner CX22-class ~$5/mo for the watcher, or a managed Postgres if you do not want to run one.
- Graceful shutdown: `tokio::signal::ctrl_c()` + `SIGTERM` -> `watch` channel -> tasks drain queues, close the Postgres pool, exit 0.

```rust
let mut shutdown = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
let (tx, rx) = tokio::sync::watch::channel(false);
tokio::select! {
    _ = shutdown.recv() => { tx.send(true)?; }
    _ = tokio::signal::ctrl_c() => { tx.send(true)?; }
}
```

## Observability

- Logs: `tracing-subscriber` with `json()` in prod, `EnvFilter` from `RUST_LOG`. Redirect to journald (`journalctl -u watchtower -o json`) or `tracing-appender` daily rotation.
- Metrics: `metrics` crate + `metrics-exporter-prometheus` served on the axum endpoint `/metrics`. Key metrics: `market_events_total{source}`, `signals_fired_total{event_type}`, `alerts_sent_total{channel,status}`, `alert_latency_seconds`, `channel_breaker_open{channel}`, `source_last_update_age_seconds{source}`, `dlq_size`.
- Health: `/healthz` (process up), `/readyz` (all sources fed within timeout AND DB writable).
- Dead-man's switch: ping an external monitor (healthchecks.io or a cron `curl` to your own endpoint) every minute; alert YOU when the watchtower dies. A watchtower that silently stops is the default failure mode.
- Errors: `sentry` crate with a redacted `before_send` (strip tokens/webhook URLs).
- Grafana dashboards: one row per concern - sources, signals, alerts, resources.

## Secrets

- Prod: systemd `EnvironmentFile` (chmod 600, owned by service user) or Docker secrets. `.env` is for dev only.
- Never inline secrets in `config.toml`; config references `env:NAME`.
- Redact in logs: never `Debug`-print the config struct with secrets - wrap them in a `SecretString` type whose `Debug` prints `***`.
- Rotate: webhook URLs (regenerate in Discord), bot tokens (BotFather `/revoke`), X tokens (regenerate in portal). Quarterly, or immediately on suspicion.

## Security

Threat model is modest but real: you hold channel tokens and post public content.

- `cargo-audit` (RustSec advisories) and `cargo-deny` (`advisories`, `bans`, `licenses`, `sources`) in CI, deny warnings.
- Lockfile committed, `cargo update --dry-run` reviewed; no random crates for one function.
- Container: non-root, cap-drop ALL, no host network; systemd hardening as above.
- Egress allowlist (if easy): only the API hosts you call. Blocks SSRF if a URL ever comes from data.
- Webhook URL is a bearer secret - anyone with it can post to your channel. Treat like a password.
- No inbound admin endpoints bound to 0.0.0.0 - axum on 127.0.0.1 or behind the firewall; no auth'd write endpoints without a token.

## Costs (rough, monthly, 2026)

| Item | Cheap setup | Comfortable setup |
|---|---|---|
| VPS | $5 (Hetzner CX22) | $20 |
| Market data | $0 (DexScreener, Binance WS, Helius free, Jupiter free) | Birdeye Lite $39 + Helius Dev $49 |
| X API | $0 (disabled) | pay-per-use ~$5-20 or Basic $100 |
| Telegram/Discord | $0 | $0 |
| **Total** | **~$5** | **~$100-190** |

Start at $5: free sources cover discovery + movement + Solana safety. Pay for holder history (Birdeye) and X posting only when you actually use them.

## Legal / ToS notes

- X: automation allowed for informational posts; spam, unsolicited replies, bulk reposts and duplicate content across accounts are prohibited (docs.x.com/developer-terms/policy, help.x.com automation rules).
- Telegram: bot must comply with Bot API terms; no bulk unsolicited messaging to users who did not start the bot.
- Discord: API ToS applies to webhooks/bots; no abuse or scraping beyond rate limits.
- Market data: CoinGecko/Binance/DexScreener terms limit redistribution of raw data - you may post derived alerts, not resell feeds. Check each provider's terms.
- Always label output "not financial advice" in the channel description or message footer. Crypto alerts can be construed as investment communication in some jurisdictions - consult a lawyer if you monetize.

## Reliability runbook

1. **No alerts for 30 min?** Check `/readyz`, `source_last_update_age_seconds`, `channel_breaker_open`. Likely: source API changed shape (logs show serde errors) or rate-limited (429s).
2. **429 storm:** confirm governor buckets match documented limits; read `Retry-After`; reduce poll frequency; check if another process shares the IP/key.
3. **DLQ growing:** inspect `dlq` table payloads; usually channel token expired or message too long.
4. **DB errors:** check `DATABASE_URL`, `pg_isready`, connection limit; migrations run at startup so a failed migration appears in the first log lines.
5. **Upgrade:** stop -> `pg_dump` backup -> deploy -> check `/readyz` -> confirm first alert path with `test-alert` -> monitor 1h.

Backups: `pg_dump` nightly to object storage (rotate 7), or managed Postgres automated backups. Alert history is cheap to keep forever.

## CI/CD (GitHub Actions)

```yaml
jobs:
  ci:
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
        with: { components: "rustfmt, clippy" }
      - run: cargo fmt --check
      - run: cargo clippy --all-targets -- -D warnings
      - run: cargo test --all
      - run: cargo install cargo-deny cargo-audit && cargo deny check && cargo audit
  release:
    if: startsWith(github.ref, 'refs/tags/')
    # cross-compile to x86_64-unknown-linux-gnu, upload artifact, optional docker push
```

Version with SemVer tags; keep a changelog; artifacts per release.

## Roadmap order

1. Ingest DexScreener + Binance WS, SQLite, log events (no alerts).
2. Signal engine + replay harness; tune thresholds on recorded data.
3. Discord webhook (simplest channel) + router with dedupe/retry/DLQ.
4. Telegram.
5. Solana safety gates (Helius/Jupiter).
6. X posting (CRIT only), opt-in.
7. Holder/smart-money features when Birdeye budget exists.
