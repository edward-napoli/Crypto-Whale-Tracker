"""Tests for the event bus pub/sub system."""

import asyncio

import pytest
import pytest_asyncio

from core.event_bus import Event, EventBus, EventType


@pytest.fixture
def bus():
    """Create a fresh event bus for testing."""
    return EventBus(max_event_age_ms=5000.0)


@pytest.mark.asyncio
async def test_subscribe_and_publish(bus):
    received = []

    async def handler(event):
        received.append(event)

    bus.subscribe(EventType.WHALE_BUY, handler)
    await bus.start()

    await bus.publish_new(EventType.WHALE_BUY, {"sol_amount": 2.5}, source="test")
    await asyncio.sleep(0.1)

    await bus.stop()
    assert len(received) == 1
    assert received[0].data["sol_amount"] == 2.5


@pytest.mark.asyncio
async def test_subscribe_filters_by_type(bus):
    buy_events = []
    sell_events = []

    async def buy_handler(event):
        buy_events.append(event)

    async def sell_handler(event):
        sell_events.append(event)

    bus.subscribe(EventType.WHALE_BUY, buy_handler)
    bus.subscribe(EventType.WHALE_SELL, sell_handler)
    await bus.start()

    await bus.publish_new(EventType.WHALE_BUY, {"token": "BONK"})
    await bus.publish_new(EventType.WHALE_SELL, {"token": "WIF"})
    await bus.publish_new(EventType.WHALE_BUY, {"token": "POPCAT"})
    await asyncio.sleep(0.1)

    await bus.stop()
    assert len(buy_events) == 2
    assert len(sell_events) == 1


@pytest.mark.asyncio
async def test_subscribe_all(bus):
    all_events = []

    async def handler(event):
        all_events.append(event)

    bus.subscribe_all(handler)
    await bus.start()

    await bus.publish_new(EventType.WHALE_BUY, {})
    await bus.publish_new(EventType.NEW_TOKEN_DETECTED, {})
    await bus.publish_new(EventType.DEV_SELL, {})
    await asyncio.sleep(0.1)

    await bus.stop()
    assert len(all_events) == 3


@pytest.mark.asyncio
async def test_multiple_subscribers(bus):
    results_a = []
    results_b = []

    async def handler_a(event):
        results_a.append(event)

    async def handler_b(event):
        results_b.append(event)

    bus.subscribe(EventType.WHALE_BUY, handler_a)
    bus.subscribe(EventType.WHALE_BUY, handler_b)
    await bus.start()

    await bus.publish_new(EventType.WHALE_BUY, {"token": "BONK"})
    await asyncio.sleep(0.1)

    await bus.stop()
    assert len(results_a) == 1
    assert len(results_b) == 1


@pytest.mark.asyncio
async def test_unsubscribe(bus):
    received = []

    async def handler(event):
        received.append(event)

    bus.subscribe(EventType.WHALE_BUY, handler)
    result = bus.unsubscribe(EventType.WHALE_BUY, handler)
    assert result is True

    await bus.start()
    await bus.publish_new(EventType.WHALE_BUY, {})
    await asyncio.sleep(0.1)

    await bus.stop()
    assert len(received) == 0


@pytest.mark.asyncio
async def test_unsubscribe_not_found(bus):
    async def handler(event):
        pass

    result = bus.unsubscribe(EventType.WHALE_BUY, handler)
    assert result is False


@pytest.mark.asyncio
async def test_handler_error_doesnt_crash_bus(bus):
    good_events = []

    async def bad_handler(event):
        raise ValueError("oops")

    async def good_handler(event):
        good_events.append(event)

    bus.subscribe(EventType.WHALE_BUY, bad_handler)
    bus.subscribe(EventType.WHALE_BUY, good_handler)
    await bus.start()

    await bus.publish_new(EventType.WHALE_BUY, {"token": "BONK"})
    await asyncio.sleep(0.1)

    await bus.stop()
    # Good handler still receives the event despite bad handler crashing
    assert len(good_events) == 1
    assert bus.get_stats()["errors"] == 1


@pytest.mark.asyncio
async def test_event_stats(bus):
    async def handler(event):
        pass

    bus.subscribe(EventType.WHALE_BUY, handler)
    await bus.start()

    await bus.publish_new(EventType.WHALE_BUY, {})
    await bus.publish_new(EventType.WHALE_BUY, {})
    await asyncio.sleep(0.1)

    await bus.stop()
    stats = bus.get_stats()
    assert stats["events_published"] == 2
    assert stats["events_processed"] == 2


def test_event_creation():
    event = Event(
        event_type=EventType.WHALE_BUY,
        data={"sol_amount": 1.5, "token": "BONK"},
        source="whale_tracker",
    )
    assert event.event_type == EventType.WHALE_BUY
    assert event.data["sol_amount"] == 1.5
    assert event.source == "whale_tracker"
    assert event.event_id is not None


def test_event_type_values():
    assert EventType.WHALE_BUY.value == "whale_buy"
    assert EventType.DEV_SELL.value == "dev_sell"
    assert EventType.TOKEN_GRADUATED.value == "token_graduated"
