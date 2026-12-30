"""Regression test for the 2026-12-17 Upstox WS permanent-death bug.

MarketDataFeed._ws_consume() clears self._ws_running on a ws_close/ws_error
tick, and _maybe_reconnect_ws() used to return immediately whenever
_ws_running was False — so once the socket closed at market close the feed
never restarted (13 days dead, no quotes, armed strategies blind).

This test drives _maybe_reconnect_ws() against a fake adapter in exactly that
post-close state and asserts the feed restarts and re-subscribes its keys.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from layers.strategies.engine import MarketDataFeed


class _FakeWS:
    """Minimal UpstoxWSV3 stand-in."""

    def __init__(self):
        self._running = False
        self._last_tick_ts = 0.0
        self.start_calls = []
        self.subscribe_calls = []

    def in_cooldown(self):
        return False

    def healthy(self):
        return self._running and (time.time() - self._last_tick_ts) < 45

    async def start(self, instrument_keys, mode="ltpc"):
        self.start_calls.append(list(instrument_keys))
        self._running = True

    async def subscribe(self, instrument_keys, mode="ltpc"):
        self.subscribe_calls.append(list(instrument_keys))

    async def stop(self):
        self._running = False

    async def ticks(self):
        while self._running:
            await asyncio.sleep(0.01)
        if False:  # pragma: no cover - keeps this an async generator
            yield {}


def test_restarts_after_ws_close_cleared_the_feed_flag():
    feed = MarketDataFeed(upstox_ws=_FakeWS())
    feed._ws_running = False  # what _ws_consume sets on a ws_close tick
    feed._ws_subscribed = {"NSE_FO|56562", "NSE_INDEX|NIFTY"}

    asyncio.run(feed._maybe_reconnect_ws())

    ws = feed._upstox_ws
    assert ws.start_calls, "feed did not restart after ws_close"
    started = set(ws.start_calls[0])
    # The previously subscribed keys must be re-requested, plus start()'s
    # index LTP keys (so the option auto-resolver keeps its spot feed).
    assert {"NSE_FO|56562", "NSE_INDEX|NIFTY"} <= started
    assert feed._ws_running is True


def test_restart_is_rate_limited_to_once_a_minute():
    ws = _FakeWS()
    feed = MarketDataFeed(upstox_ws=ws)
    feed._ws_running = False
    feed._ws_subscribed = {"NSE_INDEX|NIFTY"}

    asyncio.run(feed._maybe_reconnect_ws())
    assert len(ws.start_calls) == 1

    # Force the same state again immediately: the 60s spacing must block it.
    feed._ws_running = False
    asyncio.run(feed._maybe_reconnect_ws())
    assert len(ws.start_calls) == 1


def test_no_restart_attempt_without_subscribed_keys():
    ws = _FakeWS()
    feed = MarketDataFeed(upstox_ws=ws)
    feed._ws_running = False
    feed._ws_subscribed = set()

    asyncio.run(feed._maybe_reconnect_ws())
    assert ws.start_calls == []


def test_restart_respects_gateway_cooldown():
    ws = _FakeWS()
    ws.in_cooldown = lambda: True  # type: ignore[assignment]
    feed = MarketDataFeed(upstox_ws=ws)
    feed._ws_running = False
    feed._ws_subscribed = {"NSE_INDEX|NIFTY"}

    asyncio.run(feed._maybe_reconnect_ws())
    assert ws.start_calls == []


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-v"]))
