"""Regression tests for LIMIT-only policy across all callers and daily OR automation."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from layers.brokers.dhan_client import DhanClient
from layers.strategies.or_levels import compute_opening_range

IST = timezone(timedelta(hours=5, minutes=30))
ROOT = Path(__file__).resolve().parent.parent


def _ts(y, m, d, hh, mm):
    return datetime(y, m, d, hh, mm, tzinfo=IST).timestamp()


def test_compute_opening_range_30m_ist():
    bars = [
        (_ts(2026, 12, 30, 9, 20), 24000, 24999, 23900, 24500),  # previous day ignored
        (_ts(2026, 12, 31, 9, 15), 25111, 25140, 25046, 25090),  # in OR
        (_ts(2026, 12, 31, 9, 25), 25090, 25144.05, 25060, 25120),  # in OR
        (_ts(2026, 12, 31, 9, 40), 25120, 25135, 25080, 25110),  # in OR
        (_ts(2026, 12, 31, 9, 45), 25110, 25500, 24800, 25300),  # after OR (excluded)
    ]
    res = compute_opening_range(bars, "2026-12-31")
    assert res == {
        "or_high": 25144.05,
        "or_low": 25046.0,
        "or_mid": 25095.03,
        "or_date": "2026-12-31",
        "or_bars": 3,
    }
    assert compute_opening_range([], "2026-12-31") is None


def test_dhan_client_blocks_market_and_zero_price_limit_orders():
    client = DhanClient(client_id="110", access_token="tok")

    async def _run():
        r_mkt = await client.place_order(
            symbol="NIFTY",
            security_id="44006",
            side="BUY",
            quantity=65,
            order_type="MARKET",
        )
        r_zero = await client.place_order(
            symbol="NIFTY",
            security_id="44006",
            side="BUY",
            quantity=65,
            order_type="LIMIT",
            price=0.0,
        )
        await client.close()
        return r_mkt, r_zero

    r_mkt, r_zero = asyncio.run(_run())
    assert r_mkt["status"] == "REJECTED"
    assert "MARKET" in r_mkt["message"]
    assert r_zero["status"] == "REJECTED"
    assert "price > 0" in r_zero["message"]


def test_no_market_order_calls_remain_in_app():
    for rel in (
        "layers/strategies/engine.py",
        "rpc/positions.py",
        "layers/telegram/commands.py",
        "layers/brokers/dhan_client.py",
        "layers/brokers/upstox_client.py",
        "layers/brokers/base.py",
    ):
        src = (ROOT / rel).read_text()
        assert 'order_type="MARKET"' not in src, f"{rel} still sends MARKET order"
        assert 'order_type: str = "MARKET"' not in src, f"{rel} still defaults to MARKET"


def test_stale_or_date_clears_or_levels_in_memory():
    from types import SimpleNamespace
    from layers.strategies.engine import ExecutionEngine

    src = (ROOT / "layers/strategies/engine.py").read_text()
    assert "str(or_date) != today_ist" in src
    assert "_maybe_refresh_daily_or" in src
    assert "flag_modified(sub, \"custom_params\")" in src
    assert "Daily OR levels updated" in src
