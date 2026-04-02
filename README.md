# Solana Memecoin Whale Tracker

A real-time Solana trading bot that monitors profitable wallet activity on PumpFun, detects high-conviction buying patterns, and executes paper trades with automated multi-layer risk management.

Built independently as a personal project to understand how systematic signal generation and real-time risk management work in practice on a high-velocity, adversarial market.

---

## System Architecture
```
PumpPortal WebSocket (wss://pumpportal.fun/api/data)
         │  All PumpFun trades — pre-parsed, no RPC decoding needed
         ▼
TransactionParser ──► WhaleTracker (wallet win-rate + PnL scoring)
         │                      │
         ▼                      ▼
NewTokenDetector          MarketMetrics
(graduation events)       (flow, convergence, wallet clusters)
         │                      │
         └──────────┬───────────┘
                    ▼
             SignalGenerator
             (whale + momentum + graduation signals)
                    │
         ┌──────────┴───────────┐
         ▼                      ▼
    PaperTrader            EventBus (pub/sub)
    (execute trades,            │
     TP/SL/trailing stop)       ▼
         │                 Dashboard
         ▼                 (FastAPI + WebSocket)
     Database
     (SQLite — trades, positions, equity snapshots, signal grades)
```

**Three execution loops run concurrently:**

| Loop | Interval | Responsibility |
|------|----------|---------------|
| Fast cycle | 250 ms | Position checks, emergency exits, price updates, whale signal processing |
| Momentum scan | ~5 s (every 20 fast cycles) | Organic demand detection independent of whale activity |
| Slow cycle | ~30 s (every 120 fast cycles) | Reddit sentiment collection, signal strength decay checks |

---

## Design Decisions

**Why whale on-chain signals at ~90% weight vs social sentiment at ~5–10%?**
Reddit discussions of a memecoin lag its price action by minutes — by the time a token trends on r/SolanaMemeCoins, the move has already happened. On-chain wallet activity is ground truth: a tracked wallet with a 70% win rate deploying 0.5+ SOL is a harder signal than any number of Reddit mentions. Sentiment is kept as a secondary confirmation metric, not a primary trigger.

**Why a 250ms fast cycle?**
Memecoins can lose 90% of liquidity in under 30 seconds during a rug pull. Exit checks that run every second or two are too slow to protect capital. At 250ms, the bot checks stop-loss and emergency conditions four times per second — faster than human reaction time, which is the baseline it needs to beat.

**Why different entry delays for whale signals (5s) vs momentum signals (20s)?**
Whale buys on PumpFun are one-shot events — a tracked wallet buys once, the price spikes, and the entry window closes within ~30 seconds. Waiting 60s (the general default) means missing the trade entirely. But momentum signals are more sustained; 20 seconds filters instant rug pulls (tokens that collapse within 10s of appearing) without missing the broader move.

**Why 3 consecutive price-fetch failures trigger a forced exit?**
The Solana API is unreliable enough that 1–2 failures are normal noise. But 3 consecutive failures means the bot has been unable to price a position for 750ms+ of fast-cycle time. On a rug pull or dead token, that's enough time to go from -30% to -90%. The conservative assumption is: if a token has no price, it no longer has a market.

**Why dev wallet sold = instant reject on buy, and emergency exit on dev sell of a held position?**
Dev selling while users are still buying is the canonical PumpFun rug setup. No wallet quality score or convergence signal justifies holding a token whose creator is exiting. This check runs on every incoming transaction, not just at signal generation time.

**Why a progressive trailing stop (4% / 7% / 12%) instead of a flat percentage?**
A flat 5% trailing stop exits a 30% gainer on normal memecoin volatility — the token bounces 5% and the position closes just before continuing higher. The progressive tiers (4% below 15% gain, 7% at 15–30%, 12% above 30%) give big runners room to continue while still locking in gains. The breakeven lock (SL moved to entry once +5%) ensures the progressive trail never produces a loss on a position that was once profitable.

**Why a circuit breaker that pauses momentum scanning after 5 emergency exits?**
Five emergency exits in a short window (rug pulls, dev sells, LP removals) is not bad luck — it signals a bad market environment where rug-pull activity is elevated. Pausing momentum scanning for 15 minutes avoids buying into new tokens during a coordinated rug cycle, when the base rate of rugs is temporarily much higher than normal.

**Why multi-wallet convergence detection with a 5-minute window?**
A single whale buy could be a test transaction, a mistake, or a coordinated pump where the same entity controls multiple wallets. When 2+ independently-tracked wallets with ≥60% win rates buy the same token within 300 seconds, it's substantially harder to attribute to noise — that's the condition the convergence signal requires.

**Why time-of-day throttling during UTC 4–8?**
These hours fall between US market close and Asian session open, a low-liquidity window where PumpFun memecoin activity drops and historical win rates in this bot's trade log are measurably lower. The momentum signal threshold is raised from 50 to 65 during these hours, not to stop trading entirely but to require higher-quality signals when the environment is weaker.

---

## Signal Engine

Signals are scored 0–100. A trade executes only when `strength ≥ 45` (configurable).

### Whale Signal
Triggered when a tracked wallet (≥60% win rate, ≥5 observed trades) buys a token.

| Component | Weight | Source |
|-----------|--------|--------|
| Wallet quality (win rate × avg multiplier) | 25% | `WhaleTracker` win/loss history |
| Multi-wallet convergence (2+ tracked wallets, same token, 5-min window) | 20% | `MarketMetrics.get_convergence()` |
| Liquidity depth | 15% | PumpFun bonding curve reserve |
| Buy size relative to threshold | 15% | Transaction SOL amount |
| Token flow (buy/sell pressure ratio, 5-min window) | 10% | `MarketMetrics` flow tracker |
| Volume momentum | 10% | Recent trade volume velocity |
| Social sentiment (Reddit/VADER) | 5% | `SentimentAnalyzer` |
| Graduation sniping bonus | +8 pts flat | PumpFun → Raydium migration event |
| Dev wallet sold | Instant reject | `MarketMetrics.is_dev_wallet()` |

### Momentum Signal
Detects organic demand surges independent of tracked whale wallets. Runs every ~5 seconds and picks the top candidate per scan.

Scores: unique buyer count, buy volume, buy/sell ratio, volume velocity, token age bonus (early entry), wallet quality of top buyers.

Penalises: >95% buy ratio (wash trading pattern), >50 SOL on tokens <30s old, any dev sell activity.

---

## Risk Management (v4)

Every condition below triggers an immediate position close, checked on every 250ms fast cycle.

| Condition | Threshold | Rationale |
|-----------|-----------|-----------|
| Hard stop | −12% from entry | Simulation on 107 trades: biggest single improvement (+0.57 SOL) |
| Time-based loss cut | >2.5 min held AND >5% down | 3–10 min hold bucket had 17% win rate in backtests |
| Price-fetch failure | 3 consecutive `None` prices | Assume rug; can't manage a position with no price |
| Emergency rug threshold | −30% from entry | Catastrophic drop, bypass all other logic |
| Stale position | >10 min old + no recent price data | Force close rather than hold an unmanageable position |
| Dev wallet sold | Any % | Creator exit = rug setup |
| LP removal | Any | Liquidity pulled = no exit market |

**Progressive trailing stop** (activates once peak gain ≥ 5%):

| Peak gain from entry | Trailing distance |
|---------------------|------------------|
| 5% – 15% | 4% from peak |
| 15% – 30% | 7% from peak |
| > 30% | 12% from peak |

**Additional safeguards:**
- **Breakeven lock**: once a position reaches +5%, stop-loss is ratcheted to entry price — the progressive trail can never produce a net loss from that point
- **Dynamic SL tightening**: stop-loss tightens 1% per hour held, capped at 5% tighter than the original level
- **Adaptive position sizing**: after 3 consecutive losses → 50% of normal size; after 4+ → 30%
- **Sell cooldown**: 30-minute lockout before re-entering any recently sold token
- **Correlated exposure limit**: tracks recent entry timestamps to avoid stacking positions that opened at the same time (correlated rug risk)
- **Circuit breaker**: 5 emergency exits in a short window → momentum scanning paused 15 minutes

---

## Project Structure
```
├── main.py                      # Bot orchestrator (WhaleTrackerBot) + CLI
├── config/
│   ├── settings.py              # Typed config dataclasses
│   └── config.yaml              # All thresholds, weights, risk limits
├── core/
│   └── event_bus.py             # Pub/sub event system (max 2s event age)
├── onchain/
│   ├── whale_tracker.py         # WalletScore, win-rate scoring, auto-discovery
│   ├── market_metrics.py        # TokenFlow, convergence, wallet cluster detection
│   ├── new_token_detector.py    # New token + graduation (PumpFun → Raydium) events
│   └── transaction_parser.py   # Solana transaction decoding
├── analysis/
│   ├── signals.py               # Signal generation (whale, momentum, graduation)
│   ├── sentiment.py             # VADER sentiment scoring
│   └── trending.py              # Velocity and trend detection
├── trading/
│   ├── paper.py                 # Paper trading simulator (1% slippage, 0.3% fee)
│   ├── pumpfun.py               # PumpFun price API + PumpPortal WebSocket
│   └── base.py                  # Trading interface
├── storage/
│   └── database.py              # SQLite — trades, positions, equity, signal grades
├── dashboard/
│   ├── app.py                   # FastAPI server + WebSocket push
│   ├── data_collector.py        # Dashboard state aggregation
│   └── static/index.html        # Frontend (live positions, equity chart, trade history)
├── collectors/
│   ├── reddit.py                # Reddit PRAW collector
│   └── twitter.py               # Twitter placeholder (requires paid API)
├── tests/
│   ├── test_database.py
│   ├── test_event_bus.py
│   └── test_paper_trader.py
├── requirements.txt
├── .env.example
└── backtest.py                  # Historical replay against current signal parameters
```

---

## Quick Start

### 1. Install dependencies
```bash
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Configure environment variables
```bash
cp .env.example .env
```

Edit `.env` — Reddit API credentials are the only required keys for paper trading:
```env
REDDIT_CLIENT_ID=your_client_id
REDDIT_CLIENT_SECRET=your_client_secret
REDDIT_USER_AGENT=WhaleTrackerBot/1.0
```

### 3. Run
```bash
python main.py              # paper trading mode (default)
python main.py --status     # show live positions and portfolio summary
python main.py --reset      # reset paper trading state and start a new session
```

The dashboard starts automatically at `http://127.0.0.1:8080`.

### 4. Run tests
```bash
python -m pytest tests/ -v
```

---

## Dashboard

The web dashboard provides a live view of bot activity via WebSocket push every 2 seconds:

- **Live positions** — entry price, current price, unrealised P&L, hold time, entry reasons
- **Equity chart** — portfolio value over time, persisted across restarts in SQLite
- **Trade history** — full log with exit reason, P&L%, hold time, strategy, signal breakdown
- **Token links** — each token links directly to its PumpFun or Raydium trading page

---

## Key Configuration Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `cycle_interval_ms` | 250 | Fast cycle interval (ms) |
| `whale.signal_weight` | 0.9 | On-chain vs sentiment weight |
| `whale.min_win_rate` | 0.6 | Min wallet win rate to track |
| `whale.large_buy_threshold_sol` | 0.5 | Min SOL buy to register as a whale trade |
| `whale.convergence_window_s` | 300 | Multi-wallet convergence detection window |
| `whale.entry_delay_seconds` | 60 | General entry delay (overridden per strategy) |
| `whale.whale_entry_delay_seconds` | 5 | Entry delay for whale signals specifically |
| `whale.momentum_entry_delay_seconds` | 20 | Entry delay for momentum signals |
| `risk.max_position_size_sol` | 0.1 | Max SOL per trade |
| `risk.max_positions` | 3 | Max concurrent open positions |
| `risk.min_signal_strength` | 45 | Minimum score to execute a trade |
| `risk.sell_cooldown_minutes` | 30 | Re-entry lockout after selling a token |

---

## Data Sources

| Source | Used For |
|--------|---------|
| PumpPortal WebSocket | Real-time PumpFun trades (pre-parsed, no RPC needed) |
| Solana RPC WebSocket | Raydium transactions, graduation events |
| Reddit (PRAW) | Sentiment analysis via VADER |
| PumpFun HTTP API | Token price lookups for position valuation |

---

## Development Status

- [x] Solana WebSocket transaction streaming
- [x] Whale wallet tracking and win-rate scoring
- [x] Auto-discovery of profitable wallets from live activity
- [x] Multi-wallet convergence detection
- [x] Token graduation sniping (PumpFun → Raydium)
- [x] Dev wallet monitoring and emergency exits
- [x] Momentum scanner
- [x] Paper trading with realistic fees and slippage
- [x] Progressive trailing stop + breakeven lock
- [x] Circuit breaker (emergency exit clustering detection)
- [x] Adaptive position sizing (loss-streak detection)
- [x] Time-of-day throttling
- [x] Event bus (pub/sub)
- [x] Web dashboard with live equity chart
- [x] Signal grading (tracks which entry reasons correlate with wins)
- [x] Backtesting framework
- [x] Unit tests
- [ ] Twitter collector (requires paid API)
- [ ] Live trading (wallet signing not yet implemented)

---

## Disclaimer

This project is for educational purposes only. Paper trading results do not guarantee live performance. Memecoin markets are extremely high risk — prices can drop to zero instantly. Never trade with funds you cannot afford to lose.
