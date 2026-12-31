"""Regression tests for the 5 live trading blockers fixed on 2026-12-31."""

from __future__ import annotations

import asyncio
import inspect
import time

from catalog.orb_invalidation_strategy_v2 import StrategyPlugin as ORBv2
from catalog.orb_invalidation_strategy_v6e import StrategyPlugin as ORBv6e
from catalog import sensex_slhunt_reversal as sensex_slh
from layers.brokers.dhan_client import DhanClient
from layers.strategies.engine import ExecutionEngine, MarketDataFeed, _index_ltp_cache


def test_orb_v6e_uses_spot_ltp_not_option_ltp():
    p = {
        "auto_enter": True,
        "or_high": "25144.05",
        "or_low": "25046.00",
        "trigger_type": "BREAKOUT",
        "option_type": "CE",
        "qty": "1",
        "min_premium": "5.0",
    }
    plugin = ORBv6e("inst1", p)
    base_state = {"net_qty": 0, "entry_price": 0, "entry_window_open": True, "trade_taken_today": False}

    # Option premium = 150, spot = 25120 (inside OR) -> no entry
    sig = asyncio.run(plugin.evaluate_tick(150.0, {**base_state, "spot_ltp": 25120.0}))
    assert sig is None

    # Option premium = 150, spot = 25200 (> 25144.05 + 0.2*98.05 = 25163.66) -> ENTRY
    sig = asyncio.run(plugin.evaluate_tick(150.0, {**base_state, "spot_ltp": 25200.0}))
    assert sig is not None and sig["action"] == "ENTRY" and sig["side"] == "BUY"

    # Missing spot_ltp (0) even with huge ltp -> must NOT enter
    sig = asyncio.run(plugin.evaluate_tick(30000.0, {**base_state, "spot_ltp": 0.0}))
    assert sig is None


def test_orb_v2_uses_spot_ltp_not_option_ltp():
    from unittest.mock import patch
    from datetime import datetime
    from zoneinfo import ZoneInfo

    p = {
        "auto_enter": True,
        "or_high": "62709.75",
        "or_low": "62343.15",
        "trigger_type": "BREAKOUT",
        "qty": "1",
    }
    plugin = ORBv2("inst2", p)
    base_state = {"net_qty": 0, "entry_price": 0, "trade_taken_today": False}
    fake_now = datetime(2026, 12, 31, 13, 5, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    with patch("datetime.datetime") as mock_dt:
        mock_dt.now.return_value = fake_now
        # Option LTP 180, spot inside OR -> no entry
        assert asyncio.run(plugin.evaluate_tick(180.0, {**base_state, "spot_ltp": 62500.0})) is None
        # Option LTP 180, spot > or_high -> ENTRY
        sig = asyncio.run(plugin.evaluate_tick(180.0, {**base_state, "spot_ltp": 62780.0}))
        assert sig is not None and sig["action"] == "ENTRY"
        # spot_ltp 0 with huge option LTP -> no entry
        assert asyncio.run(plugin.evaluate_tick(99999.0, {**base_state, "spot_ltp": 0.0})) is None


def test_banknifty_yahoo_ticker_is_nsebank():
    assert DhanClient.YAHOO_INDEX["BANKNIFTY"] == "%5ENSEBANK"
    assert DhanClient.YAHOO_INDEX["NIFTY"] == "%5ENSEI"
    assert DhanClient.YAHOO_INDEX["SENSEX"] == "%5EBSESN"


def test_upstox_ws_subscribes_real_index_keys_and_populates_cache():
    class _FakeWS:
        def __init__(self):
            self._running = True
            self.start_keys = []

        async def start(self, keys, mode="ltpc"):
            self.start_keys = list(keys)

        async def ticks(self):
            yield {"type": "tick", "instrument_key": "NSE_INDEX|Nifty 50", "last_price": 25200.5}
            yield {"type": "tick", "instrument_key": "NSE_INDEX|Nifty Bank", "last_price": 62750.25}
            yield {"type": "tick", "instrument_key": "BSE_INDEX|SENSEX", "last_price": 81700.75}
            self._running = False

    ws = _FakeWS()
    feed = MarketDataFeed(upstox_ws=ws)
    asyncio.run(feed.start(["NSE_FO|44000"]))
    assert "NSE_INDEX|Nifty 50" in ws.start_keys
    assert "NSE_INDEX|Nifty Bank" in ws.start_keys
    assert "BSE_INDEX|SENSEX" in ws.start_keys
    assert "NSE_INDEX|NIFTY" not in ws.start_keys
    assert "NSE_INDEX|BANKNIFTY" not in ws.start_keys

    # Drain _ws_consume directly
    _index_ltp_cache.pop("NIFTY", None)
    _index_ltp_cache.pop("BANKNIFTY", None)
    _index_ltp_cache.pop("SENSEX", None)

    async def _run():
        await feed._ws_consume()

    asyncio.run(_run())
    assert _index_ltp_cache["NIFTY"][0] == 25200.5
    assert _index_ltp_cache["BANKNIFTY"][0] == 62750.25
    assert _index_ltp_cache["SENSEX"][0] == 81700.75


def test_sensex_slhunt_accumulates_ws_bars_without_dhan_rest():
    with sensex_slh._sensex_lock:
        sensex_slh._sensex_bars["bars"] = []
        sensex_slh._sensex_bars["poll_ts"] = 0.0

    # Record ticks in a completed 5m bucket (10 min ago)
    t_old = (int(time.time() // 300) - 2) * 300 + 10
    sensex_slh.record_sensex_spot(81600.0, t_old)
    sensex_slh.record_sensex_spot(81650.0, t_old + 60)
    sensex_slh.record_sensex_spot(81580.0, t_old + 120)
    sensex_slh.record_sensex_spot(81620.0, t_old + 180)
    # Record a tick in the in-progress bucket (must be excluded from completed bars)
    sensex_slh.record_sensex_spot(81700.0, time.time())

    bars = sensex_slh._fetch_sensex_5m_candles()
    assert len(bars) == 1
    ts, o, h, l, c = bars[0]
    assert (o, h, l, c) == (81600.0, 81650.0, 81580.0, 81620.0)


def test_engine_refreshes_cached_plugin_params_and_passes_params_to_exec():
    engine = ExecutionEngine(session_factory=None)

    class _Cat:
        id = "NIFTY101"
        plugin_file = "orb_invalidation_strategy_v6e.py"
        default_params = {"legs": ["CE", "PE"]}

    p1 = engine._get_plugin("u_NIFTY101", _Cat(), custom_params={"or_high": "25100"})
    assert p1 is not None and p1.params["or_high"] == "25100"

    p2 = engine._get_plugin("u_NIFTY101", _Cat(), custom_params={"or_high": "25200"})
    assert p2 is p1
    assert p2.params["or_high"] == "25200"

    assert "params" in inspect.signature(engine._execute_entry).parameters
    assert "params" in inspect.signature(engine._execute_exit).parameters
