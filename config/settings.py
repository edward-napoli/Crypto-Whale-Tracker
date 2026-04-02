"""Configuration management for the crypto sentiment trading bot."""

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml
from dotenv import load_dotenv


@dataclass
class RedditConfig:
    """Reddit collector configuration."""
    enabled: bool = True
    subreddits: list[str] = field(default_factory=lambda: ["solana", "memecoin"])
    post_limit: int = 100
    comment_limit: int = 50
    poll_interval_seconds: int = 60
    client_id: str = ""
    client_secret: str = ""
    user_agent: str = "CryptoSentimentBot/1.0"


@dataclass
class TwitterConfig:
    """Twitter collector configuration."""
    enabled: bool = False
    hashtags: list[str] = field(default_factory=list)
    influencer_accounts: list[str] = field(default_factory=list)
    poll_interval_seconds: int = 60
    api_key: str = ""
    api_secret: str = ""
    bearer_token: str = ""


@dataclass
class DiscordConfig:
    """Discord collector configuration."""
    enabled: bool = False
    server_ids: list[str] = field(default_factory=list)
    channel_ids: list[str] = field(default_factory=list)
    poll_interval_seconds: int = 30
    bot_token: str = ""


@dataclass
class SentimentConfig:
    """Sentiment analysis configuration."""
    positive_threshold: float = 0.3
    negative_threshold: float = -0.3
    min_confidence: float = 0.5
    analyzer: str = "vader"


@dataclass
class TrendingConfig:
    """Trend detection configuration."""
    velocity_window_minutes: int = 15
    spike_multiplier: float = 3.0
    min_mentions: int = 5
    baseline_periods: int = 24


@dataclass
class ScalpConfig:
    """Scalp trading strategy configuration."""
    sentiment_threshold: float = 0.6
    volume_spike_multiplier: float = 3.0
    take_profit_percent: float = 20.0
    stop_loss_percent: float = 10.0
    trailing_stop_percent: float = 5.0  # Trailing stop to lock in gains
    max_hold_minutes: int = 60


@dataclass
class SwingConfig:
    """Swing trading strategy configuration."""
    sentiment_threshold: float = 0.4
    sustained_period_hours: int = 4
    take_profit_percent: float = 50.0
    stop_loss_percent: float = 20.0
    trailing_stop_percent: float = 8.0  # Trailing stop to lock in gains
    max_hold_hours: int = 48


@dataclass
class RiskConfig:
    """Risk management configuration."""
    max_position_size_sol: float = 0.1
    min_position_size_sol: float = 0.05  # Minimum for flexible sizing
    max_positions: int = 3
    max_portfolio_percent: float = 80.0  # Never invest more than this % of balance
    min_reserve_sol: float = 0.1  # Always keep this much available
    daily_loss_limit_sol: float = 0.5
    min_liquidity_sol: float = 1.0
    max_buys_per_cycle: int = 2  # Limit new positions per cycle
    sell_cooldown_minutes: int = 15  # Don't re-buy token within this time after selling
    min_signal_strength: float = 45.0  # Minimum signal strength to consider
    min_signal_persistence: int = 2  # Require N consecutive strong signals before buying
    signal_decay_exit_threshold: float = 35.0  # Exit if signal drops below this for owned positions
    failed_verification_cache_minutes: int = 60  # Don't retry failed token verifications for N minutes


@dataclass
class WhaleConfig:
    """Whale/large wallet tracking configuration."""
    enabled: bool = True
    # Initial wallet addresses to track (known profitable traders)
    initial_wallets: list[str] = field(default_factory=list)
    # Auto-discover profitable wallets from on-chain activity
    auto_discover: bool = True
    # Minimum win rate to keep tracking a discovered wallet
    min_win_rate: float = 0.6
    # Minimum trades before scoring a wallet
    min_trades_for_score: int = 5
    # Minimum profit (SOL) on a sell to consider for discovery
    discovery_profit_threshold: float = 0.2
    # SOL amount threshold to consider a buy "large"
    large_buy_threshold_sol: float = 0.5
    # How heavily whale signals weigh vs sentiment (0-1, higher = more whale influence)
    signal_weight: float = 0.9
    # Minimum wallet win rate for a whale buy to generate a signal
    min_signal_win_rate: float = 0.5
    # Prune underperforming wallets every N cycles
    prune_interval_cycles: int = 50
    # Fast cycle interval in milliseconds (how often to check for whale signals + exits)
    cycle_interval_ms: int = 250
    # How often to run slow sentiment collection (every N fast cycles)
    sentiment_every_n_cycles: int = 120
    # Multi-wallet convergence: time window in seconds
    convergence_window_s: int = 300
    # Multi-wallet convergence: minimum unique wallets to trigger signal boost
    convergence_min_wallets: int = 2
    # Token flow (buy/sell pressure): sliding window in seconds
    flow_window_s: int = 300
    # Wallet cluster detection: minimum co-occurrences to form a cluster
    cluster_min_cooccurrences: int = 3
    # Wallet cluster detection: co-occurrence window in seconds
    cluster_cooccurrence_window_s: int = 60
    # Minimum avg hold time (minutes) for a wallet to count toward convergence
    # Filters out scalper wallets that buy/sell within seconds (pump-and-dump)
    convergence_min_hold_time_minutes: float = 2.0
    # Emergency exit: immediately sell if dev wallet sells
    emergency_exit_on_dev_sell: bool = True
    # Emergency exit: immediately sell if LP is removed
    emergency_exit_on_lp_removal: bool = True
    # Entry delay: wait N seconds after signal before executing (filters quick rug pulls)
    entry_delay_seconds: int = 60
    # Per-strategy entry delays (override entry_delay_seconds)
    whale_entry_delay_seconds: int = 5
    momentum_entry_delay_seconds: int = 20
    # Graduation sniping: auto-buy when PumpFun token graduates to Raydium
    graduation_sniping_enabled: bool = True
    # WebSocket URL for Solana (use paid RPC for reliable streaming)
    ws_url: str = "wss://api.mainnet-beta.solana.com"
    # PumpPortal WebSocket (free, pre-parsed PumpFun events)
    pumpportal_url: str = "wss://pumpportal.fun/api/data"
    pumpportal_enabled: bool = True
    # Keep Solana WS for Raydium-only monitoring (secondary)
    solana_ws_enabled: bool = True
    # Time-of-day throttling: raise momentum threshold during historically bad hours
    tod_throttling_enabled: bool = True
    tod_quiet_hours: list[int] = field(default_factory=lambda: [4, 5, 6, 7, 8])
    tod_quiet_momentum_threshold: int = 65


@dataclass
class TradingConfig:
    """Trading configuration."""
    mode: str = "paper"  # "paper" or "live"
    strategy: str = "both"  # "scalp", "swing", or "both"
    scalp: ScalpConfig = field(default_factory=ScalpConfig)
    swing: SwingConfig = field(default_factory=SwingConfig)
    risk: RiskConfig = field(default_factory=RiskConfig)
    whale: WhaleConfig = field(default_factory=WhaleConfig)


@dataclass
class SolanaConfig:
    """Solana network configuration."""
    rpc_url: str = "https://api.mainnet-beta.solana.com"
    commitment: str = "confirmed"
    max_retries: int = 3
    private_key: str = ""


@dataclass
class LoggingConfig:
    """Logging configuration."""
    level: str = "INFO"
    file_enabled: bool = True
    file_path: str = "logs/bot.log"
    max_file_size_mb: int = 10
    backup_count: int = 5


@dataclass
class DatabaseConfig:
    """Database configuration."""
    path: str = "data/trading_bot.db"
    echo: bool = False


@dataclass
class DashboardConfig:
    """Web dashboard configuration."""
    enabled: bool = True
    host: str = "127.0.0.1"
    port: int = 8080
    ws_push_interval_ms: int = 2000
    max_event_buffer: int = 100
    max_recent_trades: int = 50
    max_new_token_feed: int = 50


@dataclass
class Settings:
    """Main settings container."""
    reddit: RedditConfig = field(default_factory=RedditConfig)
    twitter: TwitterConfig = field(default_factory=TwitterConfig)
    discord: DiscordConfig = field(default_factory=DiscordConfig)
    sentiment: SentimentConfig = field(default_factory=SentimentConfig)
    trending: TrendingConfig = field(default_factory=TrendingConfig)
    trading: TradingConfig = field(default_factory=TradingConfig)
    solana: SolanaConfig = field(default_factory=SolanaConfig)
    logging: LoggingConfig = field(default_factory=LoggingConfig)
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    dashboard: DashboardConfig = field(default_factory=DashboardConfig)


def _merge_dict(base: dict, override: dict) -> dict:
    """Recursively merge override dict into base dict."""
    result = base.copy()
    for key, value in override.items():
        if key in result and isinstance(result[key], dict) and isinstance(value, dict):
            result[key] = _merge_dict(result[key], value)
        else:
            result[key] = value
    return result


def _load_yaml_config(config_path: Path) -> dict:
    """Load configuration from YAML file."""
    if not config_path.exists():
        return {}
    with open(config_path, "r") as f:
        return yaml.safe_load(f) or {}


def _load_env_vars() -> dict:
    """Load configuration from environment variables."""
    load_dotenv()

    return {
        "reddit": {
            "client_id": os.getenv("REDDIT_CLIENT_ID", ""),
            "client_secret": os.getenv("REDDIT_CLIENT_SECRET", ""),
            "user_agent": os.getenv("REDDIT_USER_AGENT", "CryptoSentimentBot/1.0"),
        },
        "twitter": {
            "api_key": os.getenv("TWITTER_API_KEY", ""),
            "api_secret": os.getenv("TWITTER_API_SECRET", ""),
            "bearer_token": os.getenv("TWITTER_BEARER_TOKEN", ""),
        },
        "discord": {
            "bot_token": os.getenv("DISCORD_BOT_TOKEN", ""),
        },
        "solana": {
            "rpc_url": os.getenv("SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com"),
            "private_key": os.getenv("SOLANA_PRIVATE_KEY", ""),
        },
        "database": {
            "path": os.getenv("DATABASE_URL", "").replace("sqlite:///./", "") or "data/trading_bot.db",
        },
    }


def _dict_to_settings(config: dict) -> Settings:
    """Convert configuration dictionary to Settings dataclass."""
    return Settings(
        reddit=RedditConfig(**{k: v for k, v in config.get("reddit", {}).items() if v}),
        twitter=TwitterConfig(**{k: v for k, v in config.get("twitter", {}).items() if v}),
        discord=DiscordConfig(**{k: v for k, v in config.get("discord", {}).items() if v}),
        sentiment=SentimentConfig(**config.get("sentiment", {})),
        trending=TrendingConfig(**config.get("trending", {})),
        trading=TradingConfig(
            mode=config.get("trading", {}).get("mode", "paper"),
            strategy=config.get("trading", {}).get("strategy", "both"),
            scalp=ScalpConfig(**config.get("trading", {}).get("scalp", {})),
            swing=SwingConfig(**config.get("trading", {}).get("swing", {})),
            risk=RiskConfig(**config.get("trading", {}).get("risk", {})),
            whale=WhaleConfig(**config.get("trading", {}).get("whale", {})),
        ),
        solana=SolanaConfig(**{k: v for k, v in config.get("solana", {}).items() if v}),
        logging=LoggingConfig(**config.get("logging", {})),
        database=DatabaseConfig(**{k: v for k, v in config.get("database", {}).items() if v}),
        dashboard=DashboardConfig(**config.get("dashboard", {})),
    )


_settings: Optional[Settings] = None


def get_settings(config_path: Optional[Path] = None) -> Settings:
    """
    Load and return settings from config file and environment variables.

    Priority (highest to lowest):
    1. Environment variables
    2. config.yaml
    3. Default values
    """
    global _settings

    if _settings is not None:
        return _settings

    if config_path is None:
        config_path = Path(__file__).parent / "config.yaml"

    # Load YAML config
    yaml_config = _load_yaml_config(config_path)

    # Load env vars
    env_config = _load_env_vars()

    # Merge configs (env takes precedence)
    merged_config = _merge_dict(yaml_config, env_config)

    # Convert to Settings
    _settings = _dict_to_settings(merged_config)

    return _settings


def reload_settings(config_path: Optional[Path] = None) -> Settings:
    """Force reload settings from config file and environment."""
    global _settings
    _settings = None
    return get_settings(config_path)
