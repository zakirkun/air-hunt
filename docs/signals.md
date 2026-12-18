# Signals - finding coins and detecting movement

Two questions, one engine:
1. **Potential coin** - should this token be on the watchlist at all?
2. **Movement** - is something happening to a watched token right now?

As of 2026. Rate limits and prices change; verify against the linked docs.

## Data sources

| Source | Gives | Limits / cost (2026) |
|---|---|---|
| [DexScreener](https://docs.dexscreener.com/api/reference) | pairs, prices, liquidity, volume, txns, new token profiles | pairs/tokens/search 300 rpm, profiles/boosts 60 rpm, no key |
| [CoinGecko](https://www.coingecko.com) | market list, trending, metadata | Demo key free: 10k calls/mo, 100 rpm; keyless ~10-30 rpm shared IP |
| [Birdeye](https://birdeye.so/data-api/pricing) | Solana token stats, trades, holders | Free 1 rps / 30k CU/mo; Lite $39 15 rps |
| [Jupiter](https://developers.jup.ag/docs/portal/rate-limits) | price/quote, swap simulation (honeypot sell test) | keyless 0.5 rps; Free 1 rps; Developer $25 10 rps |
| [Helius](https://www.helius.dev/pricing) | Solana RPC, token metadata, holder data | Free 10 rps / 1M credits; Developer $49 50 rps |
| [Binance WS](https://developers.binance.com/en/docs/products/spot/web-socket-streams) | CEX klines/tickers/trades, real-time | 5 inbound msgs/s per conn; 300 connections per 5 min per IP |
| [DefiLlama](https://defillama.com) | TVL, stablecoins, yields, hacks | generous free tier |
| Pump.fun / Raydium | new launches, pools | public endpoints, no SLA |
| EVM RPC (Alchemy/Infura/Ankr) | Ethereum/Base/Arbitrum pairs, holders, contract checks | free tiers differ, keys required |

Practical tiers: start free = DexScreener + Binance WS + CoinGecko Demo + Helius free + Jupiter free. That covers discovery, movement and a honeypot check for Solana at $0. Add Birdeye Lite when you want holder history, X API when you want to post.

## Discovery - "potential coin"

Sources of candidates:
- New pairs: DexScreener `GET /token-profiles/latest/v1` and `/token-profiles/recent-updates/v1` (60 rpm), plus pair search.
- Trending: CoinGecko trending, DexScreener boosts.
- Momentum of known tokens: tokens already on the watchlist that start moving.

Entry gates (all must pass before a token joins the watchlist):
- Liquidity >= `min_liquidity_usd` (default 50k for alerts, 10k for "watch").
- Pair age >= `min_pair_age_mins` (default 10) - skips sniper bait.
- At least one side of the pool burned or locked (Solana: LP burned).
- 24h volume >= 3x liquidity floor, and txns > 0 in both directions.
- Safety gates below pass.

Holder growth, smart-money wallets and unlock calendars are phase 2: they need history you do not have on day one.

## Movement detection

Per symbol, keep rolling windows (e.g. 30 one-minute candles) in memory. On each new candle/tick compute:

**Volume anomaly** - z-score against the trailing window:
```
z = (v_t - mean(v_w)) / std(v_w)        alert when z >= 3
```
Robust variant (outliers in the window poison std):
```
z_robust = 0.6745 * (x - median(v_w)) / MAD(v_w)   MAD = median(|v_i - median|)
```
Use the robust form for alerting; plain z for display. A spike entering the window raises the baseline - that is expected; use a fixed lookback and hysteresis (below) to avoid re-firing.

**Momentum**
```
ROC(n)     = (p_t / p_{t-n} - 1) * 100
EMA fast   = ema(price, 12), EMA slow = ema(price, 26)
breakout   = p_t > rolling_high(p_w) && vol_ok
VWAP dev   = (p_t - vwap_w) / vwap_w
```

**Liquidity changes**
```
liq_delta = (liq_t - liq_{t-w}) / liq_{t-w}      LIQUIDITY_DROP when <= -20%
```

**Buy/sell pressure** - from DexScreener txns or trade stream:
```
pressure = buys / (buys + sells)                  BUY_SURGE when >= 0.65 and trades > 50
```

**Whale trades** - single trade notional > 5x median trade notional in window -> WHALE_BUY/SELL.

**Holder concentration shift** - top-10 share rising while price rises = distribution risk; falling = healthier.

## Safety gates (run before any alert)

Solana:
- Mint authority == null.
- Freeze authority == null (freeze = honeypot lever).
- LP burned or locked.
- Top-10 holder share < 50% (excluding pooled/burned accounts).
- Honeypot check: Jupiter quote sell of a small amount succeeds, or simulate via a quote round-trip.
- Token metadata present (name/symbol/logo), creator not serial rugger if you track that.

EVM:
- Contract verified, no owner-only pause/blacklist on transfer (GoPlus-style check), buy/sell tax sane (< 10%).
- Mint function absent or renounced, no proxy upgrade pending.

Any failed gate: drop with reason logged, never alert. A watchtower that screams about rugs is worse than no watchtower.

## Composite score

0-100, weighted (weights configurable, default):
```
score = 0.25*momentum + 0.25*volume + 0.20*liquidity + 0.20*safety + 0.10*social
```
- momentum: clamp(ROC(15m) / 20 * 50 + breakout*50, 0, 100)
- volume: clamp(z_robust / 5 * 100, 0, 100)
- liquidity: growth of liquidity and absolute size, bucketed
- safety: 100 if all gates pass with margin, else 0 (gates are binary)
- social: placeholder until LunarCrush/X metrics exist; default 50

Alert when `score >= alert_threshold` (default 70) AND at least one movement event fired.

Calibrate with the replay harness: for each fired event, label outcome ("+20% within 1h"). Tune weights to maximize precision at a recall floor you care about. Log every threshold change with the backtest result.

## Event taxonomy

| Event | Trigger | Severity |
|---|---|---|
| `NEW_COIN` | new pair passes entry gates | INFO |
| `VOLUME_SPIKE` | robust z >= 3 | WARN |
| `PRICE_BREAKOUT` | price > rolling high with volume | WARN |
| `LIQUIDITY_DROP` | liquidity <= -20% in window | CRIT |
| `WHALE_BUY` | trade notional >= 5x rolling median AND >= $1000 | INFO |
| `WHALE_SELL` | same, taker sold | WARN |
| `AIRDROP_FOUND` | new or increased token amount in a watched wallet | INFO |
| `STABLECOIN_DEPEG` | price drifts >= 2% from peg | CRIT |
| `HOLDER_SHIFT` | top-10 share delta > 10pp | WARN |
| `HONEYPOT_RISK` | sell simulation fails after earlier pass | CRIT |

Whale baseline is the **median**, not the mean, of the last 100 trades per coin: one whale must not raise the baseline enough to hide the next one. The absolute floor ($1000) stops dust markets with a dust median from alerting on every trade. Both are `SignalConfig` fields (`whale_multiplier`, `trade_window`, `min_trades`, `whale_min_usd`).

## Suppression - no alert spam

- **Cooldown per (symbol, event_type)**: default 1h.
- **Hysteresis**: after firing, require the metric to fall below `threshold - delta` (e.g. z < 2) before it can fire again.
- **Dedupe key**: `sha256(event_type | chain | symbol | floor(ts / cooldown))` - identical alerts collapse.
- **Digest mode**: low-severity events batch into one message every `digest_window_secs` (default 300s); CRIT sends immediately.
- **Global budget**: max N alerts/hour across all channels; overflow goes to digest, not the bin.
