# Whale Tracker Bot

A real-time Solana memecoin trading bot that monitors whale wallet activity on PumpFun, detects high-conviction buying patterns, and executes paper trades with automated risk management.

## How It Works

1. **WebSocket connection** to Solana streams every PumpFun transaction in real time
2. **Whale tracker** scores wallets by win rate, profit history, and buy size
3. **Signal generator** combines whale activity, multi-wallet convergence, token flow, liquidity depth, and social sentiment into a weighted score
4. **Paper trader** executes simulated trades with realistic fees/slippage and manages exits (TP, SL, trailing stop, time-based)
5. **Dashboard** shows live positions, trade history, portfolio equity chart, and links to each token

## Features

### Whale Signal Engine (v3)
- Wallet quality scoring (win rate, avg multiplier): 25%
- Multi-wallet convergence detection: 20%
- Liquidity depth analysis: 15%
- Buy size weighting: 15%
- Token flow (buy/sell ratio): 10%
- Volume momentum: 10%
- Social sentiment (Reddit): 5%
- Graduation sniping bonus (+8 pts)
- Dev wallet sold = instant reject

### Momentum Scanner (v3)
- Detects organic demand surges independent of whale activity
- Scores unique buyers, buy volume, buy ratio, volume velocity, and token maturity
- Penalizes wash trading patterns (>95% buy ratio, >50 SOL on young tokens)
- Penalizes brand-new tokens (<30s old)
- Runs every ~5 seconds, picks top 1 candidate per scan

### Strategy Features
1. Multi-wallet convergence detection
2. Token graduation sniping (PumpFun -> Raydium migration)
3. Dev wallet monitoring + emergency exits
4. Sell pressure / buy-sell flow tracking
5. Wallet cluster detection (co-occurrence analysis)
6. Liquidity event tracking (LP removal detection)
7. Token age tracking (early entry bonus)
8. Repeat-winner wallet prioritization
9. Emergency exit on dev sell or LP removal

### Risk Management (v4)
- Price-fetch failure forced exit (3 consecutive None prices = assume rug)
- Emergency rug threshold: 30% drop from entry = instant exit
- Stale position exit: >10 min old + no price data = force close
- Dynamic stop-loss tightening: 1%/hr, max 5%
- Never buy at simulated price (reject if API returns None)
- Sell cooldown prevents re-buying recently sold tokens

### Dashboard
- Real-time WebSocket updates (positions, trades, equity)
- Token names link to PumpFun/Raydium trading pages
- PnL% and hold time displayed per trade
- Full trade history log with pagination
- Strategy and entry reasons shown per trade
- Portfolio equity chart persists across bot restarts (stored in DB)

### Backtesting
- Replay historical trade data against current signal parameters
- Compare strategy versions with win rate, total PnL, and trade count

## Installation

1. Create a virtual environment:
```bash
cd crypto-sentiment-bot
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

3. Copy the environment template and add your API keys:
```bash
cp .env.example .env
```

4. Configure `config/config.yaml` with your preferred thresholds, risk limits, and subreddits.

## Usage

### Run the Bot (Paper Trading)
```bash
python main.py
```

### Open the Dashboard
The dashboard starts automatically at `http://127.0.0.1:8080` when the bot runs.

### Check Status
```bash
python main.py --status
```

### Reset Paper Trading
```bash
python main.py --reset
```

### Run Tests
```bash
python -m pytest tests/ -v
```

## Project Structure

```
crypto-sentiment-bot/
├── config/
│   ├── settings.py          # Settings + WhaleConfig
│   └── config.yaml          # User configuration
├── core/
│   └── event_bus.py         # Pub/sub event system
├── onchain/
│   ├── whale_tracker.py     # WalletScore + whale detection
│   ├── market_metrics.py    # TokenFlow, convergence, clusters
│   ├── new_token_detector.py # New token + graduation detection
│   └── transaction_parser.py # Solana TX parsing
├── analysis/
│   ├── signals.py           # Signal generation (whale + momentum)
│   ├── sentiment.py         # VADER sentiment analysis
│   └── trending.py          # Trend/velocity detection
├── trading/
│   ├── paper.py             # Paper trading simulator
│   ├── pumpfun.py           # PumpFun price API
│   └── base.py              # Trading interface
├── storage/
│   └── database.py          # SQLite DB (trades, positions, signals, equity)
├── dashboard/
│   ├── app.py               # FastAPI server + WebSocket
│   ├── data_collector.py    # Dashboard state collection
│   └── static/
│       └── index.html       # Dashboard frontend
├── collectors/
│   ├── reddit.py            # Reddit collector
│   ├── twitter.py           # Twitter collector (placeholder)
│   └── discord.py           # Discord collector (placeholder)
├── utils/
│   ├── logger.py            # Logging
│   └── rate_limiter.py      # API rate limiting
├── tests/
│   ├── conftest.py          # Shared test fixtures
│   ├── test_database.py     # Database CRUD tests
│   ├── test_event_bus.py    # Event bus tests
│   └── test_paper_trader.py # Paper trader logic tests
├── main.py                  # Entry point (WhaleTrackerBot)
└── requirements.txt
```

## Architecture

```
Solana WebSocket
    │
    ▼
TransactionParser ──► WhaleTracker (wallet scoring)
    │                      │
    ▼                      ▼
NewTokenDetector      MarketMetrics (flow, convergence, clusters)
    │                      │
    ▼                      ▼
EventBus ◄──────── SignalGenerator (whale + momentum signals)
    │                      │
    ▼                      ▼
Dashboard ◄─────── PaperTrader (execute, TP/SL/trailing stop)
                           │
                           ▼
                       Database (trades, positions, equity snapshots)
```

- **Fast cycle** (250ms): Check positions, emergency exits, price updates
- **Slow cycle** (every 120 fast cycles = ~30s): Sentiment analysis, signal generation
- **Momentum scan** (every 20 fast cycles = ~5s): Organic demand detection

## Configuration

Key settings in `config/config.yaml`:

| Setting | Default | Description |
|---------|---------|-------------|
| `cycle_interval_ms` | 250 | Fast cycle interval |
| `max_position_size_sol` | 0.1 | Max SOL per trade |
| `max_positions` | 3 | Max concurrent positions |
| `take_profit_percent` | 20 | Take profit target |
| `stop_loss_percent` | 10 | Stop loss threshold |
| `trailing_stop_percent` | 5 | Trailing stop from peak |
| `min_buy_sol` | 0.5 | Min whale buy to track |
| `convergence_window_seconds` | 300 | Window for multi-wallet convergence |
| `min_converging_wallets` | 2 | Wallets needed for convergence signal |

## Development Status

- [x] Solana WebSocket transaction streaming
- [x] Whale wallet tracking and scoring
- [x] Multi-wallet convergence detection
- [x] Token graduation sniping
- [x] Dev wallet monitoring
- [x] Momentum scanner
- [x] Paper trading with realistic fees
- [x] Automated TP/SL/trailing stop exits
- [x] Emergency exit system (rug detection)
- [x] Event bus (pub/sub)
- [x] Web dashboard with trade history
- [x] Persistent equity chart
- [x] Backtesting framework
- [x] Reddit sentiment analysis
- [x] Unit tests
- [ ] Twitter collector (requires paid API)
- [ ] Discord collector
- [ ] Live trading (wallet signing)

## Risk Warnings

1. Memecoins are extremely volatile - prices can drop 99%+ instantly
2. Many tokens are scams/rug pulls - do your own research
3. Paper trading doesn't guarantee live results - slippage and liquidity differ
4. Past signals don't guarantee future results
5. Never invest more than you can afford to lose

## License

MIT License - Use at your own risk.

## Disclaimer

This software is for educational purposes only. The authors are not responsible for any financial losses incurred from using this bot. Cryptocurrency trading carries significant risk.
