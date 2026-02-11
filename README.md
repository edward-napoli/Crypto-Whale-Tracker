# Crypto Sentiment Trading Bot

A Python-based trading bot that monitors social media (Reddit, Twitter, Discord) for memecoin sentiment signals and executes trades on PumpFun (Solana).

## Features

- **Social Media Monitoring**: Collects mentions from Reddit (Twitter and Discord planned)
- **Sentiment Analysis**: Uses VADER sentiment analysis optimized for crypto/social media text
- **Trend Detection**: Tracks mention velocity and detects volume spikes
- **Signal Generation**: Generates BUY/SELL signals based on sentiment and trends
- **Paper Trading**: Simulates trades with real-time prices (no real money at risk)
- **Position Management**: Automatic take-profit, stop-loss, and max hold time exits

## Installation

1. Clone the repository:
```bash
cd crypto-sentiment-bot
```

2. Create a virtual environment:
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. Install dependencies:
```bash
pip install -r requirements.txt
```

4. Copy the environment template:
```bash
cp .env.example .env
```

5. Configure your API credentials in `.env` (see Configuration section)

## Configuration

### Reddit API (Required for Reddit monitoring)

1. Go to https://www.reddit.com/prefs/apps
2. Click "Create App" or "Create Another App"
3. Select "script" as the app type
4. Fill in name and redirect URI (use http://localhost:8080)
5. Note your `client_id` (under the app name) and `client_secret`
6. Add to `.env`:
```
REDDIT_CLIENT_ID=your_client_id
REDDIT_CLIENT_SECRET=your_client_secret
REDDIT_USER_AGENT=CryptoSentimentBot/1.0
```

### Twitter API (Optional - Paid)

Twitter API requires a paid plan ($100+/month). The bot works without it.

### Discord Bot (Optional)

1. Go to https://discord.com/developers/applications
2. Create a new application
3. Create a bot and get the token
4. Add to `.env`:
```
DISCORD_BOT_TOKEN=your_bot_token
```

### Configuration File

Edit `config/config.yaml` to customize:
- Subreddits to monitor
- Sentiment thresholds
- Trading strategies (scalp/swing)
- Risk management parameters
- Take-profit and stop-loss percentages

## Usage

### Run in Paper Trading Mode (Recommended)

```bash
python main.py
```

or explicitly:

```bash
python main.py --paper
```

### Check Status

```bash
python main.py --status
```

### Reset Paper Trading

```bash
python main.py --reset
```

### Custom Config File

```bash
python main.py --config /path/to/config.yaml
```

## Project Structure

```
crypto-sentiment-bot/
├── config/
│   ├── settings.py      # Configuration management
│   └── config.yaml      # User configuration
├── collectors/
│   ├── base.py          # Base collector interface
│   ├── reddit.py        # Reddit collector
│   ├── twitter.py       # Twitter collector (placeholder)
│   └── discord.py       # Discord collector (placeholder)
├── analysis/
│   ├── sentiment.py     # VADER sentiment analysis
│   ├── trending.py      # Trend/velocity detection
│   └── signals.py       # Trading signal generation
├── trading/
│   ├── base.py          # Trading interface
│   ├── paper.py         # Paper trading simulator
│   ├── pumpfun.py       # PumpFun price integration
│   └── wallet.py        # Wallet management (placeholder)
├── storage/
│   └── database.py      # SQLite database
├── utils/
│   ├── logger.py        # Logging utilities
│   └── rate_limiter.py  # API rate limiting
├── main.py              # Main entry point
└── requirements.txt
```

## Trading Strategies

### Scalp Trading
- Quick trades based on sudden sentiment/volume spikes
- Default: 20% take-profit, 10% stop-loss
- Max hold time: 60 minutes

### Swing Trading
- Longer holds based on sustained positive sentiment
- Requires sentiment to remain positive for configurable period
- Default: 50% take-profit, 20% stop-loss
- Max hold time: 48 hours

## Risk Management

- **Max Position Size**: Configurable (default 0.1 SOL)
- **Max Positions**: Limit concurrent positions (default 3)
- **Daily Loss Limit**: Stop trading if exceeded
- **Automatic Exits**: TP/SL/time-based position management

## Risk Warnings

1. **Memecoins are extremely volatile** - prices can drop 99%+ instantly
2. **Many tokens are scams/rug pulls** - do your own research
3. **Paper trading doesn't guarantee live results** - slippage, liquidity differ
4. **Past sentiment signals don't guarantee future results**
5. **Start with very small amounts** if you ever trade live
6. **Never invest more than you can afford to lose**

## Development Status

- [x] Reddit collector
- [x] VADER sentiment analysis
- [x] Trend detection
- [x] Signal generation
- [x] Paper trading
- [x] PumpFun price integration
- [ ] Twitter collector (requires paid API)
- [ ] Discord collector
- [ ] Live trading (wallet signing)
- [ ] Backtesting framework
- [ ] Web dashboard

## License

MIT License - Use at your own risk.

## Disclaimer

This software is for educational purposes only. The authors are not responsible for any financial losses incurred from using this bot. Cryptocurrency trading carries significant risk. Always do your own research and never trade with money you cannot afford to lose.
