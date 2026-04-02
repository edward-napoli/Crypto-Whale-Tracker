"""Logging utilities for the crypto sentiment trading bot."""

import logging
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional

from rich.console import Console
from rich.logging import RichHandler

# Force stdout to UTF-8 on Windows to avoid cp1252 encoding errors with Rich unicode chars
if sys.platform == "win32" and hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

# Global console for rich output
console = Console(force_terminal=True, legacy_windows=False)

# Store loggers to avoid recreation
_loggers: dict[str, logging.Logger] = {}


def setup_logger(
    name: str = "crypto_bot",
    level: str = "INFO",
    file_path: Optional[str] = None,
    max_file_size_mb: int = 10,
    backup_count: int = 5,
) -> logging.Logger:
    """
    Set up and configure a logger with console and optional file output.

    Args:
        name: Logger name
        level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        file_path: Path to log file (optional)
        max_file_size_mb: Maximum size of each log file in MB
        backup_count: Number of backup files to keep

    Returns:
        Configured logger instance
    """
    if name in _loggers:
        return _loggers[name]

    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))

    # Prevent duplicate handlers
    if logger.handlers:
        return logger

    # Console handler with rich formatting
    console_handler = RichHandler(
        console=console,
        show_time=True,
        show_path=False,
        rich_tracebacks=True,
        tracebacks_show_locals=True,
    )
    console_handler.setLevel(logging.DEBUG)
    console_format = logging.Formatter("%(message)s")
    console_handler.setFormatter(console_format)
    logger.addHandler(console_handler)

    # File handler (if path provided)
    if file_path:
        log_path = Path(file_path)
        log_path.parent.mkdir(parents=True, exist_ok=True)

        file_handler = RotatingFileHandler(
            log_path,
            maxBytes=max_file_size_mb * 1024 * 1024,
            backupCount=backup_count,
            encoding="utf-8",
        )
        file_handler.setLevel(logging.DEBUG)
        file_format = logging.Formatter(
            "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        file_handler.setFormatter(file_format)
        logger.addHandler(file_handler)

    _loggers[name] = logger
    return logger


def get_logger(name: str = "crypto_bot") -> logging.Logger:
    """
    Get an existing logger or create a basic one.

    Args:
        name: Logger name

    Returns:
        Logger instance
    """
    if name in _loggers:
        return _loggers[name]

    # Create basic logger if not set up
    return setup_logger(name)


class BotLogger:
    """Convenience class for structured logging with context."""

    def __init__(self, name: str = "crypto_bot"):
        self.logger = get_logger(name)
        self._context: dict = {}

    def set_context(self, **kwargs) -> None:
        """Set persistent context that will be included in all log messages."""
        self._context.update(kwargs)

    def clear_context(self) -> None:
        """Clear all context."""
        self._context.clear()

    def _format_message(self, message: str, **kwargs) -> str:
        """Format message with context."""
        context = {**self._context, **kwargs}
        if context:
            context_str = " | ".join(f"{k}={v}" for k, v in context.items())
            return f"{message} [{context_str}]"
        return message

    def debug(self, message: str, **kwargs) -> None:
        self.logger.debug(self._format_message(message, **kwargs))

    def info(self, message: str, **kwargs) -> None:
        self.logger.info(self._format_message(message, **kwargs))

    def warning(self, message: str, **kwargs) -> None:
        self.logger.warning(self._format_message(message, **kwargs))

    def error(self, message: str, **kwargs) -> None:
        self.logger.error(self._format_message(message, **kwargs))

    def critical(self, message: str, **kwargs) -> None:
        self.logger.critical(self._format_message(message, **kwargs))

    def trade(self, action: str, token: str, amount: float, price: float, **kwargs) -> None:
        """Log a trade action with standardized format."""
        self.info(
            f"TRADE: {action.upper()} {token}",
            amount=amount,
            price=price,
            **kwargs,
        )

    def signal(self, signal_type: str, token: str, strength: float, **kwargs) -> None:
        """Log a trading signal with standardized format."""
        self.info(
            f"SIGNAL: {signal_type.upper()} {token}",
            strength=strength,
            **kwargs,
        )

    def sentiment(self, token: str, score: float, confidence: float, **kwargs) -> None:
        """Log sentiment analysis with standardized format."""
        self.debug(
            f"SENTIMENT: {token}",
            score=round(score, 3),
            confidence=round(confidence, 3),
            **kwargs,
        )
