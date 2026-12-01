"""Audit fix #2: BalanceGate.check_entry_allowed blocks entries on Redis errors."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from layers.strategies.balance_gate import BalanceGate


@pytest.mark.asyncio
async def test_check_entry_allowed_blocks_on_redis_error():
    """Redis SET failure must return False (fail-close) and not raise."""
    broker = MagicMock()
    redis_client = AsyncMock()
    # Simulate a Redis connection error during the entry lock SET call.
    redis_client.set.side_effect = ConnectionError("redis down")

    gate = BalanceGate(broker=broker, redis_client=redis_client)

    # Patch _fetch_fresh_balance so the balance checks pass and we reach
    # the Redis lock step.
    from layers.brokers.base import BalanceSnapshot
    import time

    async def fake_balance(user_id):
        return BalanceSnapshot(
            total_equity=100_000.0,
            free_balance=50_000.0,
            used_margin=50_000.0,
            timestamp=time.time(),
        )

    gate._fetch_fresh_balance = fake_balance  # type: ignore[assignment]

    result = await gate.check_entry_allowed("user-1", required_margin=1000.0)
    assert result is False, "Redis errors must block entries (fail-close)"