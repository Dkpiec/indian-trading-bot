"""Regression tests for lot-size resolution, affordability gate, and LIMIT-only orders."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
import uuid

from layers.brokers import dhan_scrip_master as sm
from layers.strategies.engine import ExecutionEngine, _calc_limit_price


def test_calc_limit_price_buy_sell_and_invalid():
    assert _calc_limit_price(166.6, "BUY") == 167.45  # 166.6 * 1.005 = 167.433 -> 167.45
    assert _calc_limit_price(166.6, "SELL") == 165.75  # 166.6 * 0.995 = 165.767 -> 165.75
    assert _calc_limit_price(0.05, "SELL") == 0.05
    assert _calc_limit_price(0.0, "BUY") == 0.0
    assert _calc_limit_price(-10.0, "SELL") == 0.0


def test_scrip_master_lot_size_for():
    with patch.object(sm, "_ensure_loaded", return_value=True), patch.object(
        sm, "_lot_by_sid", {"44006": 65, "56551": 30, "831789": 25}
    ), patch.object(
        sm, "_lot_by_underlying", {"NIFTY": 65, "BANKNIFTY": 30, "SENSEX": 25}
    ):
        assert sm.lot_size_for("44006", "NIFTY") == 65
        assert sm.lot_size_for("56551", "BANKNIFTY") == 30
        assert sm.lot_size_for("831789", "SENSEX") == 25
        assert sm.lot_size_for("999999", "NIFTY") == 65
        assert sm.lot_size_for("999999", "UNKNOWN") == 0


def test_resolve_entry_qty_multiples_and_fallback():
    engine = ExecutionEngine(session_factory=None)
    with patch("layers.strategies.engine._dhan_lot_size", side_effect=lambda sid, u: {"NIFTY": 65, "BANKNIFTY": 30, "SENSEX": 25}.get(u, 0)):
        assert asyncio.run(engine._resolve_entry_qty(1, "44006", "NIFTY")) == (65, 65)
        assert asyncio.run(engine._resolve_entry_qty(2, "44006", "NIFTY")) == (130, 65)
        assert asyncio.run(engine._resolve_entry_qty(100, "44006", "NIFTY")) == (65, 65)  # floor, never upsize
        assert asyncio.run(engine._resolve_entry_qty(1, "56551", "BANKNIFTY")) == (30, 30)
        assert asyncio.run(engine._resolve_entry_qty(1, "831789", "SENSEX")) == (25, 25)
        assert asyncio.run(engine._resolve_entry_qty(0, "44006", "NIFTY")) == (0, 0)

    # Fallback when scrip master returns 0
    with patch("layers.strategies.engine._dhan_lot_size", return_value=0):
        assert asyncio.run(engine._resolve_entry_qty(1, "44006", "NIFTY")) == (65, 65)


def test_execute_entry_places_limit_lot_order_and_blocks_unaffordable():
    placed = []

    class _FakeDhan:
        def __init__(self, free_balance: float):
            self._free = free_balance

        async def get_balance(self):
            return SimpleNamespace(total_equity=self._free, free_balance=self._free, used_margin=0.0)

        async def place_order(self, **kwargs):
            placed.append(kwargs)
            return {"status": "REJECTED", "broker_order_id": None, "message": "test stop"}

    uid = uuid.uuid4()
    nifty_cat = SimpleNamespace(
        id="NIFTY101",
        underlying="NIFTY",
        version="6e",
        segment="NSE_FNO",
        display_name="NIFTY ORB v6e",
        default_params={"legs": ["CE", "PE"]},
    )
    bn_cat = SimpleNamespace(
        id="BANKNIFTY101",
        underlying="BANKNIFTY",
        version="2",
        segment="NSE_FNO",
        display_name="BankNifty ORB v2",
        default_params={"legs": ["CE", "PE"]},
    )

    engine = ExecutionEngine(session_factory=None, dhan_client=_FakeDhan(32316.42))
    engine._get_security_id = AsyncMock(return_value="44006")

    with patch("layers.strategies.engine._dhan_lot_size", side_effect=lambda sid, u: {"NIFTY": 65, "BANKNIFTY": 30}[u]):
        # 1. NIFTY affordable: 65 * 167.45 = 10,884.25 <= 32,316.42 -> LIMIT BUY qty=65
        asyncio.run(
            engine._execute_entry(None, "u_NIFTY101", uid, nifty_cat, {"side": "BUY", "qty": 1}, 166.6, params={"legs": ["CE"]})
        )
        assert len(placed) == 1
        assert placed[0]["order_type"] == "LIMIT"
        assert placed[0]["quantity"] == 65
        assert placed[0]["price"] == 167.45

        # 2. Second immediate tick blocked by 60s rejection cooldown
        asyncio.run(
            engine._execute_entry(None, "u_NIFTY101", uid, nifty_cat, {"side": "BUY", "qty": 1}, 166.6, params={"legs": ["CE"]})
        )
        assert len(placed) == 1

        # 3. BANKNIFTY unaffordable: 30 * 1181.50 = 35,445 > 32,316.42 -> skipped before place_order
        asyncio.run(
            engine._execute_entry(None, "u_BN101", uid, bn_cat, {"side": "BUY", "qty": 1}, 1175.6, params={"legs": ["CE"]})
        )
        assert len(placed) == 1
        assert engine.broker_errors["balance_failed"] == 1

        # 4. Invalid LTP (0) -> never sends MARKET order
        asyncio.run(
            engine._execute_entry(None, "u_NIFTY101_ZERO", uid, nifty_cat, {"side": "BUY", "qty": 1}, 0.0, params={"legs": ["CE"]})
        )
        assert len(placed) == 1


def test_execute_exit_places_limit_order_only():
    placed = []

    class _FakeDhan:
        async def place_order(self, **kwargs):
            placed.append(kwargs)
            return {"status": "REJECTED", "broker_order_id": None, "message": "test stop"}

    cat = SimpleNamespace(
        id="NIFTY101",
        underlying="NIFTY",
        version="6e",
        segment="NSE_FNO",
        display_name="NIFTY ORB v6e",
        default_params={"legs": ["CE", "PE"]},
    )
    engine = ExecutionEngine(session_factory=None, dhan_client=_FakeDhan())
    engine._get_security_id = AsyncMock(return_value="44006")

    asyncio.run(
        engine._execute_exit(None, "u_NIFTY101", uuid.uuid4(), cat, {"side": "SELL", "qty": 65}, 180.0, params={"legs": ["CE"]})
    )
    assert len(placed) == 1
    assert placed[0]["order_type"] == "LIMIT"
    assert placed[0]["quantity"] == 65
    assert placed[0]["price"] == 179.1

    # Invalid LTP -> deferred, never MARKET
    asyncio.run(
        engine._execute_exit(None, "u_NIFTY101", uuid.uuid4(), cat, {"side": "SELL", "qty": 65}, 0.0, params={"legs": ["CE"]})
    )
    assert len(placed) == 1
