"""Shared test fixtures for the whale tracker bot."""

import os
import sys
import pytest

# Add project root to path so imports work
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from storage.database import Database, Base


@pytest.fixture
def db():
    """Create an in-memory SQLite database for testing."""
    database = Database(db_path=":memory:")
    database.create_tables()
    return database


@pytest.fixture
def sample_signal_reasons():
    """Sample signal reasons for testing."""
    return [
        "Elite wallet abc123 (win rate: 80%)",
        "Strong convergence: 3 whales, 2.5 SOL",
        "Deep liquidity: $50,000",
    ]
