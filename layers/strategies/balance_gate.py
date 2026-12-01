"""Shared balance pool gate with 20% floor and entry locking.

Invariants enforced here:
- Balance MUST be fresh (<5s old) before any entry evaluation.
- 20% floor: if available_balance < total_equity * 0.20, block ALL new entries.
- Entry lock via Redis SETNX with 15s TTL to prevent race conditions between
  parallel strategies evaluating the same user simultaneously.

The floor is computed from total_equity (free + used), NOT free_balance alone,
to prevent the death spiral described in plan §7.1.
"""

from __future__ import annotations

import time
import uuid
from typing import Optional

import redis.asyncio as aioredis
import structlog

from core.config import settings
from layers.brokers.base import BalanceSnapshot, BrokerBase

log = structlog.get_logger(__name__)

BALANCE_CACHE_TTL = 5  # seconds — matches plan §7.2 max_age_seconds
ENTRY_LOCK_TTL = 15  # seconds — prevents parallel strategy races
FLOOR_PCT = settings.balance_floor_pct  # 0.20

# audit fix #7: Lua script for atomic compare-and-delete of entry locks.
# Only deletes if the stored value matches the caller's token, preventing
# a slow strategy from releasing a lock it no longer owns.
_RELEASE_LUA = """
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
else
    return 0
end
"""


class BalanceGate:
    """Pre-trade gate: freshness check → 20% floor → margin sufficiency → lock."""

    def __init__(self, broker: BrokerBase, redis_client: aioredis.Redis):
        self._broker = broker
        self._redis = redis_client
        # audit fix #7: per-user ownership tokens for entry locks so
        # release_entry_lock() can compare-and-delete safely.
        self._lock_tokens: dict[str, str] = {}

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def get_available_balance(self, user_id: str) -> float:
        """Return available balance above the 20% floor, or 0.0 if below.

        Always fetches a fresh snapshot; callers that need cached values
        should use the executor-level cache instead.
        """
        snap = await self._fetch_fresh_balance(user_id)
        floor = snap.total_equity * FLOOR_PCT
        return max(0.0, snap.free_balance - floor)

    async def check_entry_allowed(self, user_id: str, required_margin: float) -> bool:
        """Full pre-entry gate. Returns True only if all checks pass.

        Checks in order:
          1. Balance freshness (<5s)
          2. 20% floor not breached
          3. Sufficient margin above floor for this trade
          4. Atomic entry lock acquired (SETNX, 15s TTL)
        """
        # 1. Fresh balance
        snap = await self._fetch_fresh_balance(user_id)
        if snap.age_seconds > BALANCE_CACHE_TTL:
            log.warning(
                "balance_stale",
                user_id=user_id,
                age_s=round(snap.age_seconds, 1),
            )
            return False

        floor = snap.total_equity * FLOOR_PCT

        # 2. 20% floor
        if snap.free_balance <= floor:
            log.info(
                "entry_blocked_floor",
                user_id=user_id,
                free=round(snap.free_balance, 2),
                floor=round(floor, 2),
            )
            return False

        # 3. Margin sufficiency
        available = snap.free_balance - floor
        if required_margin > available:
            log.info(
                "entry_blocked_margin",
                user_id=user_id,
                required=round(required_margin, 2),
                available=round(available, 2),
            )
            return False

        # 4. Atomic entry lock (audit fix #7: ownership token + Lua release)
        # The token makes release_entry_lock() safe to call by anyone: only
        # the holder of the token that ACQUIRED the lock may delete it, so a
        # slow strategy A cannot delete strategy B's lock (unconditional
        # delete also freed a lock A no longer owned → parallel-entry race).
        # audit fix #2: wrap Redis calls in try/except so a Redis outage
        # blocks entries (fail-close) instead of crashing the tick loop.
        # The caller (engine._execute_entry) catches the False return and
        # increments broker_errors['balance_failed'].
        try:
            token = uuid.uuid4().hex
            lock_key = f"entry_lock:{user_id}"
            acquired = await self._redis.set(
                lock_key, token, nx=True, ex=ENTRY_LOCK_TTL
            )
            if not acquired:
                log.info("entry_blocked_lock", user_id=user_id)
                return False

            self._lock_tokens[user_id] = token
        except Exception as exc:
            log.error(
                "entry_blocked_redis_error",
                user_id=user_id,
                error=str(exc),
            )
            return False

        log.debug(
            "entry_allowed",
            user_id=user_id,
            required=round(required_margin, 2),
            available=round(available, 2),
        )
        return True

    async def release_entry_lock(self, user_id: str) -> None:
        """Release the entry lock ONLY if this process still owns it.

        Compare-and-delete via Lua: GET == token then DEL, atomically. An
        expired-and-reacquired lock (different token) is left untouched.
        """
        token = self._lock_tokens.pop(user_id, None)
        if not token:
            return
        lock_key = f"entry_lock:{user_id}"
        try:
            await self._redis.eval(_RELEASE_LUA, 1, lock_key, token)
        except Exception as exc:
            log.warning("entry_lock_release_failed", user_id=user_id, error=str(exc))

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _fetch_fresh_balance(self, user_id: str) -> BalanceSnapshot:
        """Fetch balance directly from broker — always fresh, never cached here."""
        try:
            return await self._broker.get_balance()
        except Exception as exc:
            log.error("balance_fetch_failed", user_id=user_id, error=str(exc))
            # Return a zeroed snapshot with current timestamp so the freshness
            # check passes but the floor check blocks (safe failure mode).
            return BalanceSnapshot(
                total_equity=0.0,
                free_balance=0.0,
                used_margin=0.0,
                timestamp=time.time(),
            )
