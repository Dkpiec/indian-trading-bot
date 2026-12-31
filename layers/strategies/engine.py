"""Strategy execution engine — the missing piece.

Wires armed subscriptions → strategy plugins → market data → order execution.

Data sources:
  1. Upstox WS V3 (primary) — real-time LTP ticks via protobuf stream
  2. Dhan REST polling (fallback) — option chain + LTP when WS is down

Flow:
  _supervisor_loop() tick (1s)
    → query armed subscriptions
    → for each: load plugin, build state, call evaluate_tick()
    → if ENTRY: check balance gate, place Dhan order, create StrategyInstance
    → if EXIT: close position, update P&L, log to TradeOrderLedger
    → update /trades, /profit, /status from live data
"""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import re
import time
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional

import structlog

log = structlog.get_logger(__name__)


# Dhan securityId resolution via the public scrip master (free instrument
# metadata — NOT market data). Market data stays Upstox WS only per the
# account rule ("for data, always use upstox ws").
from layers.brokers.dhan_scrip_master import (
    lot_size_for as _dhan_lot_size,
    security_id as _dhan_security_id,
)

# Verified Dhan OPTIDX lot-size fallbacks (used ONLY if scrip master CSV is
# unavailable during a transient download failure). Primary source is always
# dhan_scrip_master.lot_size_for().
_FALLBACK_LOT_SIZES: Dict[str, int] = {
    "NIFTY": 65,
    "BANKNIFTY": 30,
    "SENSEX": 25,
}
_LIMIT_BUFFER_PCT = 0.005  # 0.5% marketable-limit slippage cap
_LIMIT_TICK = 0.05
_ENTRY_RETRY_COOLDOWN_S = 60.0


def _calc_limit_price(
    ltp: float,
    side: str,
    buffer_pct: float = _LIMIT_BUFFER_PCT,
    tick: float = _LIMIT_TICK,
) -> float:
    """Compute a tick-rounded marketable LIMIT price from live option LTP.

    BUY:  ltp * (1 + buffer_pct) — caps upward fill slippage at +0.5%.
    SELL: ltp * (1 - buffer_pct) — floors downward fill slippage at -0.5%
          so exits fill promptly without unbounded slippage.
    Returns 0.0 when ltp <= 0 (caller must skip rather than send MARKET).
    """
    try:
        px = float(ltp)
    except (TypeError, ValueError):
        return 0.0
    if px <= 0:
        return 0.0
    if side.upper() == "BUY":
        raw = px * (1.0 + buffer_pct)
    else:
        raw = px * (1.0 - buffer_pct)
    rounded = round(round(raw / tick) * tick, 2)
    return max(rounded, tick)


# Rate-limited logging: max 1 log per key per 30s (prevents per-tick spam)
_log_throttle: Dict[str, float] = {}
_LOG_THROTTLE_S = 30.0


def _log_throttled(key: str, level: str, msg: str, **kwargs) -> None:
    now = time.time()
    last = _log_throttle.get(key, 0.0)
    if now - last < _LOG_THROTTLE_S:
        return
    _log_throttle[key] = now
    if level == "warning":
        log.warning(msg, **kwargs)
    elif level == "debug":
        log.debug(msg, **kwargs)
    else:
        log.info(msg, **kwargs)


IST = timezone(timedelta(hours=5, minutes=30))

# ---------------------------------------------------------------------------
# Market Data
# ---------------------------------------------------------------------------


class MarketDataFeed:
    """Aggregated LTP feed: Upstox WS V3 primary, Dhan REST fallback.

    Maintains a dict of instrument_key → latest tick so the engine can
    query LTP for any option contract.
    """

    def __init__(self, *, dhan_client=None, upstox_ws=None):
        self._dhan = dhan_client
        self._upstox_ws = upstox_ws
        # instrument_key → {"ltp": float, "ts": float, "src": str}
        self._ticks: Dict[str, Dict[str, Any]] = {}
        self._ws_running = False
        self._ws_task: Optional[asyncio.Task] = None
        self._last_poll_ts = 0.0
        self._ws_subscribed: set = set()  # keys already subscribed to the WS
        self._last_ws_reconnect_ts = 0.0
        self._ws_unhealthy_ts = 0.0

    async def _maybe_reconnect_ws(self) -> None:
        """Drive a WS reconnect when the feed is running but has gone stale
        (the 'socket is already closed' flap). Reconnect at most once every
        60s and only if the socket was unhealthy for >= 30s, so we don't
        hammer the endpoint on a persistent network outage.

        Also recovers from ws_close/ws_error events: when the Upstox WS
        adapter sets _running=False (close/error), _ws_running here still
        says the feed is up — we re-issue start() to get a fresh socket +
        subscription, which restores the WS as the primary LTP source
        within one tick cycle (~5s) instead of falling back to Dhan."""
        ws = self._upstox_ws
        if not ws:
            return
        # Case 0: the feed's own consume loop cleared _ws_running on a
        # ws_close/ws_error tick while the adapter still holds subscribed
        # keys. Without this branch the `if not self._ws_running: return`
        # below parks the WS dead forever — the feed died at market close on
        # 2026-12-17 and stayed dead for 13 days. Restart with the keys that
        # are already subscribed, honouring the Upstox gateway cooldown and a
        # 60s spacing between attempts (the same limits as Case 1/2).
        if not self._ws_running and self._ws_subscribed:
            if getattr(ws, "in_cooldown", lambda: False)():
                log.debug(
                    "Upstox WS stopped (feed flag cleared) but in gateway cooldown — waiting",
                    instruments=len(self._ws_subscribed),
                )
                return
            now = time.time()
            if now - self._last_ws_reconnect_ts < 60.0:
                return
            self._last_ws_reconnect_ts = now
            log.warning(
                "Upstox WS feed stopped with instruments subscribed — restarting feed",
                instruments=len(self._ws_subscribed),
            )
            await self.start(sorted(self._ws_subscribed))
            return
        # Case 1: the WS adapter itself reports it is no longer running
        # (socket closed or errored out). Re-start immediately — BUT
        # respect the Upstox gateway cooldown. A failed handshake
        # (403/401) consumes a connection slot; the gateway 403s new
        # tokens until the slots clear (5-30 min). Reconnecting during
        # the cooldown creates a 403 storm and further delays recovery.
        if self._ws_running and not getattr(ws, "_running", False):
            if getattr(ws, "in_cooldown", lambda: False)():
                log.debug(
                    "Upstox WS stopped but in gateway cooldown — waiting",
                    instruments=len(self._ws_subscribed),
                )
                self._ws_running = False
                self._ws_unhealthy_ts = 0.0
                return
            log.warning(
                "Upstox WS adapter stopped — restarting feed", instruments=len(self._ws_subscribed)
            )
            self._ws_running = False
            self._ws_unhealthy_ts = 0.0
            await self.start(list(self._ws_subscribed))
            return
        if not self._ws_running:
            return
        if getattr(ws, "healthy", None) and ws.healthy():
            self._ws_unhealthy_ts = 0.0
            return
        # Feed is running but unhealthy. Wait 30s of continuous unhealthiness
        # before reconnecting, and space reconnects by >= 60s.
        now = time.time()
        if not self._ws_unhealthy_ts:
            self._ws_unhealthy_ts = now
            return
        if now - self._ws_unhealthy_ts < 30.0:
            return
        if now - self._last_ws_reconnect_ts < 60.0:
            return
        log.warning(
            "Upstox WS stale (no ticks >= 45s) — reconnecting",
            last_tick_age=(now - getattr(ws, "_last_tick_ts", 0)) or "never",
        )
        self._last_ws_reconnect_ts = now
        try:
            await ws.reconnect(self._ws_subscribed or list(self._ws_subscribed))
            self._ws_unhealthy_ts = 0.0
            _log_throttled(
                "ws_reconnect",
                "info",
                "Upstox WS reconnect issued",
                instruments=len(self._ws_subscribed),
            )
        except Exception as e:
            log.error("Upstox WS reconnect error", error=str(e))

    async def start(self, instrument_keys: List[str]) -> None:
        """Start the Upstox WS feed (or subscribe new keys if already running).

        Idempotent: on a second call with the WS already running, only the
        NEW keys are subscribed. A no-key call is a no-op when the WS is
        already running (nothing new to add).
        """
        if not self._upstox_ws:
            if not self._ws_running:
                log.info("WS feed disabled — all LTP via Dhan poll")
            return
        new_keys = [k for k in instrument_keys if k and k not in self._ws_subscribed]
        # Also subscribe the index LTP keys so the WS is the primary source
        # for BOTH option and index LTPs (the option auto-resolver reads
        # index LTPs from this same feed).
        index_keys = [
            "NSE_INDEX|Nifty 50",
            "BSE_INDEX|SENSEX",
            "NSE_INDEX|Nifty Bank",
        ]
        new_keys.extend(
            k for k in index_keys if k not in self._ws_subscribed and k not in instrument_keys
        )
        if self._ws_running:
            if new_keys:
                try:
                    await self._upstox_ws.subscribe(new_keys, mode="ltpc")
                    self._ws_subscribed.update(new_keys)
                    log.info(
                        "Upstox WS: subscribed new instruments",
                        count=len(new_keys),
                        keys=new_keys[:5],
                    )
                except Exception as e:
                    log.warning("Upstox WS subscribe failed", error=str(e))
            return
        # First start
        all_keys = list(instrument_keys) + [k for k in index_keys if k not in instrument_keys]
        if not all_keys:
            log.info("WS feed has no instrument keys — all LTP via Dhan poll")
            return
        try:
            await self._upstox_ws.start(all_keys, mode="ltpc")
            self._ws_running = True
            self._ws_subscribed.update(all_keys)
            # A restart must not leave the previous consumer alive on the same
            # adapter: UpstoxWSV3.start() installs a fresh queue, so two live
            # consumers would split the tick stream between them.
            if self._ws_task and not self._ws_task.done():
                self._ws_task.cancel()
            self._ws_task = asyncio.create_task(self._ws_consume())
            log.info("Upstox WS started", instruments=len(all_keys), sample=all_keys[:4])
        except Exception as e:
            log.warning("Upstox WS failed to start, using Dhan fallback", error=str(e))
            self._ws_running = False

    async def stop(self) -> None:
        if self._ws_task:
            self._ws_task.cancel()
            try:
                await self._ws_task
            except asyncio.CancelledError:
                pass
        if self._upstox_ws:
            await self._upstox_ws.stop()
        self._ws_running = False

    async def _ws_consume(self) -> None:
        """Consume ticks from the Upstox WS queue into _ticks.

        Each tick is a dict shaped like:
            {type, instrument_key, last_price, change_percent, ts}
        produced by UpstoxWSV3._on_message.

        Index ticks (NSE_INDEX|NIFTY, BSE_INDEX|SENSEX, ...) are also
        routed into _index_ltp_cache so the option auto-resolver has a
        spot to compute strikes — this makes the WS the primary source
        for BOTH option LTPs and index LTPs, as intended.
        """
        # Map Upstox index instrument keys -> underlying code for the cache.
        # Real Upstox V3 keys (verified against NSE.json.gz) are "Nifty 50"
        # and "Nifty Bank"; keep legacy aliases for backwards compatibility
        # with unit tests / older mocks.
        index_key_map = {
            "NSE_INDEX|Nifty 50": "NIFTY",
            "NSE_INDEX|NIFTY": "NIFTY",
            "BSE_INDEX|SENSEX": "SENSEX",
            "NSE_INDEX|Nifty Bank": "BANKNIFTY",
            "NSE_INDEX|BANKNIFTY": "BANKNIFTY",
        }
        try:
            async for tick in self._upstox_ws.ticks():
                ttype = tick.get("type", "tick")
                if ttype in ("ws_close", "ws_error"):
                    # The socket closed or errored. The UpstoxWSV3 adapter
                    # sets _running=False in its close/error callback. The
                    # next _maybe_reconnect_ws() call (every tick cycle)
                    # sees the adapter stopped and re-issues start() for a
                    # fresh socket + re-subscription — keeping the WS as the
                    # primary LTP source instead of parking on the Dhan poll.
                    _log_throttled(
                        "ws_closed",
                        "warning",
                        "Upstox WS closed/error — restart on next tick",
                        code=tick.get("code"),
                        error=tick.get("error"),
                    )
                    self._ws_running = False
                    self._ws_unhealthy_ts = 0.0
                    continue
                if ttype == "ws_open":
                    continue
                key = tick.get("instrument_key", "")
                ltp = tick.get("last_price")
                if key and ltp:
                    self._ticks[key] = {
                        "ltp": float(ltp),
                        "ts": tick.get("ts", time.time()),
                        "src": "upstox_ws",
                    }
                    # Index tick → populate the index LTP cache for the
                    # option auto-resolver (WS is now the primary index source).
                    underlying_code = index_key_map.get(key)
                    if underlying_code:
                        tick_ts = time.time()
                        _index_ltp_cache[underlying_code] = (float(ltp), tick_ts)
                        if underlying_code == "SENSEX":
                            try:
                                from catalog.sensex_slhunt_reversal import record_sensex_spot

                                record_sensex_spot(float(ltp), tick_ts)
                            except Exception:  # noqa: BLE001
                                pass
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("Upstox WS consume error", error=str(e))

    async def get_ltp(
        self,
        instrument_key: str,
        security_id: str = "",
        symbol: str = "",
        segment: str = "",
        expiry: str = "",
        strike: float = 0.0,
        option_type: str = "",
    ) -> Optional[float]:
        """Return the latest Upstox WS tick for an instrument.

        Data rule: Upstox WS only — no Dhan REST quote calls are made here
        (the account's data plan is inactive and its quote endpoints are
        chargeable). If the key isn't subscribed or no fresh tick exists,
        return None — callers treat it as "no data yet", never as zero.
        """
        # 1. Fresh WS tick (< 5s)
        cached = self._ticks.get(instrument_key)
        if cached and (time.time() - cached["ts"]) < 5.0:
            return cached["ltp"]

        # 1b. WS running and subscribed — wait for the first tick
        if self._ws_running and instrument_key in getattr(self, "_ws_subscribed", set()):
            for _ in range(6):
                await asyncio.sleep(0.5)
                cached = self._ticks.get(instrument_key)
                if cached and (time.time() - cached["ts"]) < 5.0:
                    return cached["ltp"]

        _log_throttled(
            f"no_ltp:{instrument_key}",
            "debug",
            "No Upstox WS tick available for instrument key",
            instrument_key=instrument_key,
            symbol=symbol,
        )
        return None

    @property
    def source(self) -> str:
        """Current primary data source label."""
        if self._ws_running:
            return "upstox_ws"
        if self._dhan:
            return "dhan_poll"
        return "none"


# ---------------------------------------------------------------------------
# Instrument Resolution
# ---------------------------------------------------------------------------


# Upstox instruments JSON (cached). Keys are always "SEGMENT|numeric_id"
# (e.g. NSE_FO|49492, NSE_INDEX|399001) — see the Upstox V3 docs: the REST
# /v3/market-quote/quotes endpoint and the WS v3 feed both use this exact
# format. A formatted string like "NSE_FNO|25000_25DEC26_CE_NIFTY" is NOT a
# valid Upstox key and the WS server silently drops such subscriptions.
_UPSTOX_INSTRUMENTS_URL = (
    "https://assets.upstox.com/market-quote/instruments/exchange/complete.json.gz"
)
_instruments_index: Dict[tuple, str] = {}
_instruments_loaded_at: float = 0.0
# Secondary index: (segment, underlying, option_type) -> list of (expiry_iso, strike, instrument_key)
# Used by the auto-resolver to pick the nearest real OTM contract when the
# computed expiry/strike isn't in the primary index.
_instruments_by_underlying: Dict[tuple, list] = {}
# Cached auto-resolved option keys: (segment, underlying, option_type) -> instrument_key
_auto_key_cache: Dict[tuple, str] = {}
# Cached auto-resolved option contracts: (segment, underlying, option_type, date) -> (strike, expiry)
_auto_contract_cache: Dict[tuple, tuple] = {}

_index_ltp_cache: Dict[str, tuple] = {}

# Process-local cache of Dhan option-chain security_id resolutions,
# keyed by (segment, expiry, strike, option_type). Populated by the
# engine's async resolver when the arm script has not stored the id.
_security_id_cache: Dict[tuple, str] = {}


def _strike_interval(underlying: str) -> float:
    """Option strike spacing per underlying (NIFTY 50, SENSEX 100, BANKNIFTY 100)."""
    u = (underlying or "").upper()
    if u.startswith("SENSEX"):
        return 100.0
    if u.startswith("BANKNIFTY") or u.startswith("BANK"):
        return 100.0
    return 50.0


def _next_weekly_expiry(underlying: str, dte_days: int = 5) -> str:
    """Compute the next weekly expiry ISO date.

    Kept as a fallback only (today the feed builds expiries from the live
    Upstox instruments index via `_expiry_from_index`). NSE weeklies now
    expire Tuesday and BSE SENSEX Thursday — the old hardcoded weekday guess
    (NSE Thursday / BSE Friday) missed the real contract and produced label
    keys the WS silently drops.
    """
    from datetime import date, timedelta

    today = date.today()
    u = (underlying or "NIFTY").upper()
    target_weekday = 4 if u.startswith("SENSEX") else 3  # BSE=Fri, NSE=Thu
    offset = max(dte_days - 5, 0)
    target = today + timedelta(days=offset)
    while target.weekday() != target_weekday:
        target += timedelta(days=1)
    return target.isoformat()


def _expiry_from_index(segment: str, underlying: str, option_type: str, min_dte: int = 2) -> Optional[str]:
    """Earliest expiry *present in the live Upstox instruments index* for
    (segment, underlying, option_type) with dte >= min_dte days.

    Uses the index loaded by `_load_upstox_instruments()` instead of guessing
    a weekday, so the auto-resolved key matches a real tradable contract.
    Falls back to the index's earliest future expiry when nothing meets
    min_dte, so a DTE-1 weekly is still tradable rather than broken.
    """
    from datetime import date

    today = date.today()
    cands = _instruments_by_underlying.get((segment, (underlying or "").upper(), (option_type or "CE").upper()), [])
    if not cands:
        return None
    expiries = sorted({e for e, _s, _k in cands})
    for e in expiries:
        dte = (date.fromisoformat(e) - today).days
        if dte >= min_dte:
            return e
    return expiries[0] if expiries else None


def _find_nearest_option_key(
    segment: str,
    underlying: str,
    option_type: str,
    target_strike: float,
    target_expiry: str,
) -> Optional[str]:
    """Pick the real 'SEG|numeric_id' option contract closest to
    (target_strike, target_expiry) from the instruments JSON.

    Tries the exact (segment, expiry, strike, opt_type) first; on a miss it
    scans the same underlying+segment for the strike nearest target_strike
    (prefer expiry within 2 days of target, else the nearest expiry that has
    that strike). Returns None when the underlying has no options at all
    (e.g. SENSEX, which has no Upstox options contract).
    """
    global _instruments_index
    opt = option_type.upper()
    u = (underlying or "").upper()
    # 1. Exact hit.
    exact = _instruments_index.get((segment, target_expiry, float(target_strike), opt))
    if exact:
        return exact
    # 2. Nearest strike in the same underlying + segment.
    cands = _instruments_by_underlying.get((segment, u, opt), [])
    if not cands:
        return None
    # Prefer strikes within 2 days of target_expiry, else all.
    import datetime as _dt

    target_date = _dt.date.fromisoformat(target_expiry)
    near = [
        (exp, st, k)
        for (exp, st, k) in cands
        if abs((_dt.date.fromisoformat(exp) - target_date).days) <= 2
    ]
    pool = near or cands

    # Among the pool, pick the strike closest to target_strike; tie-break to
    # the most OTM side (CE -> strike >= spot, PE -> strike <= spot).
    def _score(triple):
        exp, st, k = triple
        st = float(st)
        if opt == "PE":
            # Prefer strikes <= target; penalty grows as we go OTM (below).
            diff = target_strike - st
            return (abs(diff), st)
        # CE: prefer strikes >= target; penalty grows as we go ITM (above).
        diff = st - target_strike
        return (abs(diff), st)

    pool.sort(key=lambda t: _score(t))
    return pool[0][2]


def _compute_option_strike(index_ltp: float, underlying: str, option_type: str) -> int:
    """Nearest OTM option strike to the index LTP.

    CE: strike at/just above spot (first OTM call).
    PE: strike at/just below spot (first OTM put).
    """
    step = _strike_interval(underlying)
    spot = float(index_ltp)
    atm = int(round(spot / step)) * step
    opt = option_type.upper()
    if opt == "PE":
        # First OTM put: strike below spot.
        return int(atm if atm < spot else atm - step)
    # CE: first OTM call: strike above spot.
    return int(atm if atm > spot else atm + step)


def _resolve_option_key(
    underlying: str,
    segment: str,
    option_type: str,
    strike: float,
    expiry: str,
    index_ltp: Optional[float] = None,
) -> str:
    """Resolve an Upstox option instrument key.

    If strike/expiry are missing, compute them from the index LTP, then look
    up the real "SEG|numeric_id". If the exact (expiry, strike) isn't in the
    index, fall back to the nearest real OTM contract for the same
    underlying+segment+option_type. Returns a readable label only when the
    underlying has no Upstox options at all (e.g. SENSEX).
    """
    u = (underlying or "NIFTY").upper()
    if not strike or strike <= 0:
        strike = _compute_option_strike(index_ltp, u, option_type) if index_ltp else 0
    if not expiry:
        expiry = _next_weekly_expiry(u, 5)
    # 1. Try the exact key, then the nearest real contract.
    resolved = _find_nearest_option_key(segment, u, option_type, strike, expiry)
    if resolved:
        return resolved
    # 2. No options for this underlying on this segment — readable label.
    log.warning(
        "No Upstox option found for underlying — key will be dropped by WS",
        underlying=u,
        segment=segment,
        option_type=option_type,
        strike=strike,
        expiry=expiry,
    )
    return f"{segment}|{int(strike)}_{u}_{option_type.upper()}"


def _load_upstox_instruments(force: bool = False) -> bool:
    """Fetch + index the Upstox complete instruments JSON (gzip, ~60MB).

    The index maps (segment, expiry, strike, option_type) -> instrument_key
    (the full "SEGMENT|exchange_token" string, e.g. "NSE_FO|12345").
    Cached for 1 hour — the file refreshes daily at ~6 AM IST.
    """
    global _instruments_index, _instruments_loaded_at, _instruments_by_underlying
    import time as _time

    now = _time.time()
    if not force and _instruments_index and (now - _instruments_loaded_at) < 3600:
        return True
    try:
        import urllib.request, gzip

        req = urllib.request.Request(
            _UPSTOX_INSTRUMENTS_URL,
            headers={
                "User-Agent": "Mozilla/5.0",
                "Accept": "*/*",
                "Referer": "https://upstox.com/",
            },
        )
        with urllib.request.urlopen(req, timeout=60) as resp:
            data = json.loads(gzip.decompress(resp.read()).decode())
        _instruments_loaded_at = now
        _instruments_index.clear()
        _instruments_by_underlying.clear()
        from datetime import datetime as _dt, timezone as _tz

        for entry in data:
            seg = entry.get("segment", "")
            if seg not in ("NSE_FO", "BSE_FO"):
                continue
            instrument_key = entry.get("instrument_key", "")  # e.g. NSE_FO|12345
            # expiry is epoch MILLISECONDS in the JSON — convert to ISO date (UTC).
            expiry_ms = entry.get("expiry", 0)
            if not expiry_ms:
                continue
            expiry_iso = _dt.fromtimestamp(expiry_ms / 1000, tz=_tz.utc).strftime("%Y-%m-%d")
            strike = entry.get("strike_price", 0.0)
            opt_type = str(entry.get("instrument_type", "")).upper()  # CE / PE / FUT
            underlying = str(entry.get("asset_symbol", "")).upper()
            if not instrument_key or opt_type not in ("CE", "PE"):
                continue
            _instruments_index[(seg, expiry_iso, float(strike or 0), opt_type)] = instrument_key
            # Secondary index for the nearest-option fallback.
            _instruments_by_underlying.setdefault((seg, underlying, opt_type), []).append(
                (expiry_iso, float(strike or 0), instrument_key)
            )
        log.info("Upstox instruments indexed", count=len(_instruments_index))
        return True
    except Exception as e:
        log.warning("Upstox instruments fetch failed — using stale index", error=str(e))
        return len(_instruments_index) > 0


def resolve_instrument_key(
    underlying: str,
    strike: float,
    expiry: str,
    option_type: str,
    segment: str = "NSE_FO",
) -> str:
    """Resolve a real Upstox instrument key: SEGMENT|numeric_id.

    Looks up the instrument in the Upstox instruments JSON (cached 5 min).
    The Upstox WS V3 feed and the REST /v3/market-quote/quotes endpoint both
    use the "SEGMENT|numeric_id" format (e.g. NSE_FO|49492). SENSEX options
    live on BSE_FO.

    Falls back to a clearly-marked readable label when the instrument is not
    in the JSON — that label is valid for Dhan-facing code but NOT for an
    Upstox WS subscription (the server will drop it).
    """
    if not _load_upstox_instruments():
        return f"{segment}|{int(strike)}_{underlying}_{option_type.upper()}"  # label fallback
    opt_type = option_type.upper()
    from datetime import datetime as _dt, timezone as _tz

    # Normalize expiry to ISO date (params may pass ISO or epoch ms).
    exp_raw = expiry
    if isinstance(exp_raw, (int, float)) and exp_raw > 1e12:
        expiry_iso = _dt.fromtimestamp(exp_raw / 1000, tz=_tz.utc).strftime("%Y-%m-%d")
    elif isinstance(exp_raw, str) and exp_raw.isdigit() and len(exp_raw) > 10:
        expiry_iso = _dt.fromtimestamp(int(exp_raw) / 1000, tz=_tz.utc).strftime("%Y-%m-%d")
    else:
        expiry_iso = str(exp_raw)  # already ISO or short date
    resolved = _instruments_index.get((segment, expiry_iso, float(strike), opt_type))
    if resolved:
        return resolved
    log.warning(
        "Upstox instrument not in JSON — WS subscription will be dropped",
        segment=segment,
        expiry=expiry_iso,
        strike=strike,
        opt_type=opt_type,
    )
    return f"{segment}|{int(strike)}_{underlying}_{opt_type}"


def _format_expiry(date_str: str) -> str:
    """Convert '2026-12-25' → '25DEC26' for Upstox instrument keys."""
    try:
        d = datetime.strptime(date_str, "%Y-%m-%d")
        return d.strftime("%d%b%y").upper()
    except (ValueError, TypeError):
        return date_str


# ---------------------------------------------------------------------------
# Execution Engine
# ---------------------------------------------------------------------------


class ExecutionEngine:
    """Core strategy execution loop.

    Manages the full lifecycle:
      armed subscription → plugin load → market data → evaluate_tick()
      → order placement → position tracking → P&L → /trades /profit
    """

    def __init__(
        self,
        session_factory,
        dhan_client=None,
        upstox_ws=None,
        balance_floor_pct: float = 0.20,
    ):
        self._session_factory = session_factory
        self._degraded = False
        self._dhan = dhan_client
        self._upstox_ws = upstox_ws
        self._floor_pct = balance_floor_pct

        self._feed = MarketDataFeed(dhan_client=dhan_client, upstox_ws=upstox_ws)
        self._plugins: Dict[str, Any] = {}  # instance_id → StrategyPlugin
        self._running = False
        self._last_tick_log = 0.0
        # catalog_id -> last resolved instrument key; used to re-subscribe the
        # WS feed when a key upgrades from a stale label to a real key.
        self._cat_keys: Dict[str, str] = {}
        # audit fix #9: broker error counters surfaced via /api/v1/status
        self.broker_errors = {"entry_failed": 0, "exit_failed": 0, "balance_failed": 0, "rejected": 0}
        # Per-subscription cooldown after a rejected/unaffordable entry so a
        # failing signal does not hammer Dhan every 1s tick.
        self._entry_cooldown_until: Dict[str, float] = {}
        # Daily OR (09:15–09:45 IST) auto-refresh tracking.
        self._or_refreshed_date: Optional[str] = None
        self._or_last_attempt_ts: float = 0.0

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        # audit fix #5: guard against missing session_factory so the engine
        # degrades gracefully instead of crashing on the first tick. The
        # /api/v1/status endpoint reads this flag to report degraded mode.
        if not self._session_factory:
            log.warning(
                "ExecutionEngine running in DEGRADED mode: no session_factory configured"
            )
            self._degraded = True
            return
        self._degraded = False
        self._running = True
        # Pre-fetch the Upstox instruments JSON so resolve_instrument_key()
        # can map (segment, expiry, strike, opt_type) -> "SEG|numeric_id"
        # before we collect armed keys. Without this the index is empty and
        # every option key falls back to a readable label the WS server drops.
        # Run in a worker thread: the ~60MB download with a 60s timeout must
        # not block the event loop (which would stall the whole 1s tick).
        await asyncio.to_thread(_load_upstox_instruments)
        # Start the WS feed with the instrument keys for all currently armed
        # subscriptions. New keys are re-subscribed on each tick (the
        # _ws_subscribed set in tick() below), so keys that arm later are
        # picked up within one second.
        keys = await self._collect_armed_keys()
        await self._feed.start(keys)
        log.info(
            "ExecutionEngine started",
            feed_source=self._feed.source,
            ws_instruments=len(keys),
            sample_keys=keys[:4],
        )

    async def stop(self) -> None:
        self._running = False
        await self._feed.stop()
        self._plugins.clear()
        log.info("ExecutionEngine stopped")

    # ------------------------------------------------------------------
    # Main tick
    # ------------------------------------------------------------------

    async def tick(self) -> None:
        """One execution cycle. Called by _supervisor_loop() every second."""
        if not self._running:
            return

        if not self._in_market_hours():
            return

        from layers.state.models import UserSubscription, StrategyCatalog

        # 1. Find all armed subscriptions
        from sqlalchemy import select

        async with self._session_factory() as session:
            result = await session.execute(
                select(UserSubscription)
                .join(
                    StrategyCatalog,
                    UserSubscription.catalog_id == StrategyCatalog.id,
                )
                .where(
                    UserSubscription.is_armed == True,
                    StrategyCatalog.is_active == True,
                )
            )
            armed_subs = result.scalars().all()

        if not armed_subs:
            return

        # 1a. audit fix: reconcile PENDING ledger rows against the broker
        # (free /orders/history endpoint), at most once per 60s.
        await self._reconcile_pending_orders()

        # 1b. Drive WS liveness/reconnect: if the WS feed is running but the
        #     socket flapped (the 'socket is already closed' race), force a
        #     fresh streamer + socket so option LTPs flow again. This runs
        #     every tick so a stale feed self-heals within ~60s.
        await self._feed._maybe_reconnect_ws()

        # 1c. Periodic index LTP re-prime: if any underlying's cached spot is
        #     missing or >120s stale, re-prime via WS/Yahoo (at most every 60s)
        #     so auto-contract resolution and ORB spot checks never starve.
        now_t = time.time()
        if now_t - getattr(self, "_last_index_prime_ts", 0.0) >= 60.0:
            if any(
                not _index_ltp_cache.get(u) or (now_t - _index_ltp_cache[u][1]) > 120.0
                for u in ("NIFTY", "BANKNIFTY", "SENSEX")
            ):
                self._last_index_prime_ts = now_t
                await self._prime_index_ltps(["NIFTY", "BANKNIFTY", "SENSEX"])

        # 1d. Auto-compute and persist today's 30m Opening Range (09:15–09:45 IST)
        #     once 09:45 IST passes, retrying every 60s until all armed underlyings
        #     succeed. Prevents stale yesterday OR levels from triggering entries.
        await self._maybe_refresh_daily_or(armed_subs)

        # 2. Process each armed subscription
        for sub in armed_subs:
            try:
                await self._process_subscription(sub)
            except Exception as e:
                log.error(
                    "Strategy execution error",
                    catalog_id=sub.catalog_id,
                    error_type=type(e).__name__,
                    error=str(e),
                    traceback=__import__("traceback").format_exc(),
                )

    # ------------------------------------------------------------------
    # Per-subscription processing
    # ------------------------------------------------------------------

    async def _process_subscription(self, sub) -> None:
        from layers.state.models import StrategyInstance, StrategyCatalog
        from sqlalchemy import select

        # sub is a UserSubscription; its catalog is joined in the query
        cat = sub  # The sub already has catalog data via the join
        # Actually, sub is a UserSubscription row. We need the StrategyCatalog.
        # Let me re-query the catalog separately since the join returns UserSubscription objects.
        async with self._session_factory() as session:
            result = await session.execute(
                select(StrategyCatalog).where(StrategyCatalog.id == sub.catalog_id)
            )
            cat = result.scalar_one_or_none()
            if not cat:
                return

        uid = sub.user_id

        # Merge catalog default_params with subscription custom_params
        # so that OR levels, strike, expiry, etc. from custom_params are used
        # by all helper methods (_get_instrument_key, _get_security_id, etc.)
        merged_params = dict(cat.default_params or {})
        if getattr(sub, "custom_params", None):
            merged_params.update(sub.custom_params)
        # Guard against stale OR levels from a previous trading day.
        today_ist = datetime.now(IST).date().isoformat()
        or_date = merged_params.get("or_date")
        if or_date and str(or_date) != today_ist:
            merged_params["or_high"] = 0.0
            merged_params["or_low"] = 0.0
            merged_params["or_mid"] = 0.0

        # Re-subscribe this key to the WS feed if it's new (armed after
        # engine start). feed.start() is idempotent: it only subscribes
        # keys not already in _ws_subscribed.
        key = await self._get_instrument_key(cat, merged_params)
        prev_key = self._cat_keys.get(cat.id)
        if key != prev_key:
            self._cat_keys[cat.id] = key
            if prev_key is not None:
                log.info(
                    "Re-subscribing catalog to resolved instrument key",
                    catalog_id=cat.id,
                    old_key=prev_key,
                    new_key=key,
                )
                try:
                    await self._feed.start([key])
                except Exception as e:  # noqa: BLE001
                    log.warning("Re-subscribe failed", catalog_id=cat.id, error=str(e)[:200])
        if key not in getattr(self._feed, "_ws_subscribed", set()):
            await self._feed.start([key])

        # Load or create the strategy instance
        instance_id = f"{uid.hex[:8]}_{cat.id}"
        plugin = self._get_plugin(instance_id, cat, custom_params=merged_params)
        if not plugin:
            log.warning("Failed to load plugin", catalog_id=cat.id)
            return

        # Build state for evaluate_tick
        state = await self._build_state(instance_id, uid, cat, merged_params)

        # Get LTP
        symbol = self._get_symbol(cat, merged_params)
        security_id = await self._get_security_id(cat, merged_params)
        underlying = (cat.underlying or "NIFTY").upper()
        instrument_key = await self._get_instrument_key(cat, merged_params)
        ltp = await self._feed.get_ltp(instrument_key, security_id=security_id, symbol=underlying)
        if ltp is None:
            return

        # Call the strategy plugin
        signal = await plugin.evaluate_tick(ltp, state)
        if signal is None:
            return

        action = signal.get("action", "")
        log.info(
            "Strategy signal",
            catalog_id=cat.id,
            action=action,
            side=signal.get("side"),
            qty=signal.get("qty"),
            ltp=ltp,
        )

        if action == "ENTRY":
            await self._execute_entry(
                plugin, instance_id, uid, cat, signal, ltp, params=merged_params
            )
        elif action == "EXIT":
            await self._execute_exit(
                plugin, instance_id, uid, cat, signal, ltp, params=merged_params
            )

    # ------------------------------------------------------------------
    # State building
    # ------------------------------------------------------------------

    async def _build_state(self, instance_id: str, uid, cat, params: Optional[dict] = None) -> Dict[str, Any]:
        """Build the state dict passed to evaluate_tick()."""
        if params is None:
            params = cat.default_params or {}
        from layers.state.models import StrategyInstance, TradeOrderLedger
        from sqlalchemy import select

        state: Dict[str, Any] = {
            "net_qty": 0.0,
            "entry_price": 0.0,
            "unrealized_pnl": 0.0,
            "spot_ltp": 0.0,
            "trade_taken_today": False,
            "entry_window_open": self._entry_window_open(),
        }

        # Live index LTP (the spot proxy for OR-range / sweep logic). The old
        # code left spot_ltp at 0 forever, which silently disabled the ORB
        # v6e midpoint-invalidation exit and the slhunt spot fallback.
        underlying_code = (cat.underlying or "NIFTY").upper()
        spot_cached = _index_ltp_cache.get(underlying_code)
        if spot_cached:
            spot_ltp, spot_ts = spot_cached
            # Use the cached value only while it is fresh (<60s); the index
            # poll refreshes it every second via the Dhan/Yahoo feed.
            if time.time() - spot_ts < 60:
                state["spot_ltp"] = spot_ltp

        async with self._session_factory() as session:
            # Load instance if it exists
            result = await session.execute(
                select(StrategyInstance).where(
                    StrategyInstance.instance_id == instance_id,
                    StrategyInstance.status == "RUNNING",
                )
            )
            inst = result.scalar_one_or_none()
            if inst:
                state["net_qty"] = inst.net_qty
                state["entry_price"] = inst.entry_price or 0.0
                state["unrealized_pnl"] = inst.unrealized_pnl or 0.0
                # audit fix: expose persisted parameters (tp1_hit, _bars_held)
                # to the plugin and mirror tp1_hit as a top-level state key
                # — the SLHUNT plugins read both forms.
                inst_params = dict(inst.parameters or {})
                state["_params"] = inst_params
                state["tp1_hit"] = bool(inst_params.get("tp1_hit"))

            # Check if a trade was taken today.
            # TradeOrderLedger.created_at is stored in UTC (Postgres
            # timestamptz via asyncpg). Compare against IST midnight converted
            # to UTC — the old code used an IST-aware boundary, so the
            # "one trade per day" guard misfired 00:00-05:30 IST.
            from sqlalchemy import func as _func

            today_start_utc = (
                datetime.now(IST)
                .replace(hour=0, minute=0, second=0, microsecond=0)
                .astimezone(timezone.utc)
            )
            result = await session.execute(
                select(_func.count()).where(
                    TradeOrderLedger.instance_id == instance_id,
                    TradeOrderLedger.created_at >= today_start_utc,
                    TradeOrderLedger.status == "FILLED",
                    TradeOrderLedger.side == "BUY",
                )
            )
            state["trade_taken_today"] = (result.scalar() or 0) > 0

        # Auto-enter flag: armed strategies are expected to take entries
        # automatically when a valid signal fires. The catalog plugins
        # (ORB v6e, ORB v2, universal_momentum_straddle) gate their entry
        # branches on this flag — it was never set, making entry unreachable.
        state["auto_enter"] = True
        state["regime_filter_failed"] = False

        # OR range parameters (from merged params: default_params + custom_params)
        state["or_high"] = params.get("or_high", 0)
        state["or_low"] = params.get("or_low", 0)
        state["or_mid"] = params.get("or_mid", 0)

        return state

    async def _collect_armed_keys(self) -> List[str]:
        """Collect Upstox instrument keys for all armed subscriptions.

        Arming is the is_armed boolean on user_subscriptions (there is no
        status column). Mirrors the join in tick().

        On the first call, fetch index LTPs so _get_instrument_key() can
        auto-resolve option strikes (the index LTP cache starts empty; the
        Dhan poll may already be disabled for this process if it 404'd
        during a prior window).
        """
        from layers.state.models import UserSubscription, StrategyCatalog
        from sqlalchemy import select, distinct

        # Distinct underlyings among armed catalogs — used to prime the index
        # LTP cache and re-prime when the spot goes stale.
        try:
            async with self._session_factory() as session:
                result = await session.execute(select(distinct(StrategyCatalog.underlying)))
                underlyings = [u for (u,) in result.all() if u]
        except Exception as e:  # noqa: BLE001
            log.debug("Catalog underlying list failed", error=str(e))
            underlyings = []

        # Prime (or re-prime) the index LTP cache so that
        # _get_instrument_key() can auto-resolve OTM option strikes. Prime on
        # first call, then again whenever the cached spot goes stale (>5 min)
        # — this lets keys upgrade from a stale label to a real
        # SEG|numeric_id key as soon as WS index ticks or fresh Yahoo quotes
        # are available, without a restart.
        need_prime = not getattr(self, "_index_ltp_primed", False)
        now = time.time()
        for u in underlyings:
            c = _index_ltp_cache.get(u.upper())
            if not c or (now - c[1]) > 300:
                need_prime = True
                break
        if need_prime:
            self._index_ltp_primed = True
            await self._prime_index_ltps(underlyings)

        keys: List[str] = []
        async with self._session_factory() as session:
            result = await session.execute(
                select(UserSubscription)
                .join(
                    StrategyCatalog,
                    UserSubscription.catalog_id == StrategyCatalog.id,
                )
                .where(
                    UserSubscription.is_armed == True,  # noqa: E712
                    StrategyCatalog.is_active == True,  # noqa: E712
                )
            )
            subs = result.scalars().all()
            for sub in subs:
                cat_res = await session.execute(
                    select(StrategyCatalog).where(StrategyCatalog.id == sub.catalog_id)
                )
                cat = cat_res.scalar_one_or_none()
                if not cat:
                    continue
                keys.append(await self._get_instrument_key(cat))
        return keys

    async def _maybe_refresh_daily_or(self, armed_subs) -> None:
        """Fetch and persist today's 30m OR (09:15–09:45 IST) into custom_params."""
        now_ist = datetime.now(IST)
        if (now_ist.hour, now_ist.minute) < (9, 45):
            return
        today_str = now_ist.date().isoformat()
        if self._or_refreshed_date == today_str:
            return
        now_t = time.time()
        if now_t - self._or_last_attempt_ts < 60.0:
            return
        self._or_last_attempt_ts = now_t

        from layers.state.models import StrategyCatalog, UserSubscription
        from layers.strategies.or_levels import fetch_all_opening_ranges
        from sqlalchemy import select
        from sqlalchemy.orm.attributes import flag_modified

        async with self._session_factory() as session:
            cat_rows = (await session.execute(select(StrategyCatalog))).scalars().all()
            cat_by_id = {c.id: c for c in cat_rows}
            underlyings = sorted(
                {
                    (cat_by_id[s.catalog_id].underlying or "").upper()
                    for s in armed_subs
                    if s.catalog_id in cat_by_id and cat_by_id[s.catalog_id].underlying
                }
            )
            if not underlyings:
                return
            or_map = await asyncio.to_thread(fetch_all_opening_ranges, underlyings, today_str)
            if not or_map:
                log.warning("Daily OR refresh returned no data", trade_date=today_str)
                return

            updated = 0
            sub_ids = [s.id for s in armed_subs]
            db_subs = (
                await session.execute(
                    select(UserSubscription).where(UserSubscription.id.in_(sub_ids))
                )
            ).scalars().all()
            for sub in db_subs:
                cat = cat_by_id.get(sub.catalog_id)
                if not cat:
                    continue
                u = (cat.underlying or "").upper()
                info = or_map.get(u)
                if not info:
                    continue
                params = dict(sub.custom_params or {})
                params["or_high"] = str(info["or_high"])
                params["or_low"] = str(info["or_low"])
                params["or_mid"] = str(info["or_mid"])
                params["or_date"] = today_str
                sub.custom_params = params
                flag_modified(sub, "custom_params")
                updated += 1
            if updated:
                await session.commit()
            for u, info in sorted(or_map.items()):
                log.info(
                    "Daily OR levels updated",
                    underlying=u,
                    or_date=today_str,
                    or_high=info["or_high"],
                    or_low=info["or_low"],
                    or_mid=info["or_mid"],
                    bars=info["or_bars"],
                )
            if set(underlyings) <= set(or_map.keys()):
                self._or_refreshed_date = today_str

    async def _prime_index_ltps(self, underlyings: Optional[List[str]] = None) -> None:
        """Fetch index LTPs for all distinct underlyings (NIFTY, SENSEX, ...)
        so the option auto-resolver has a spot to compute strikes.

        Uses the Upstox WS cache first (index keys are subscribed at startup;
        fresh ticks arrive even after the close), then the free Yahoo
        bootstrap. Never Dhan REST. Failures are non-fatal.
        """
        if underlyings is None:
            from layers.state.models import StrategyCatalog
            from sqlalchemy import select, distinct

            try:
                async with self._session_factory() as session:
                    result = await session.execute(select(distinct(StrategyCatalog.underlying)))
                    underlyings = [u for (u,) in result.all() if u]
            except Exception as e:  # noqa: BLE001
                log.debug("Index LTP priming failed", error=str(e))
                return
        for u in underlyings:
            spot = await self._fetch_index_ltp(u.upper())
            if spot:
                _index_ltp_cache[u.upper()] = (float(spot), time.time())
                log.debug("Index LTP primed for option auto-resolve", underlying=u, ltp=spot)

    async def _fetch_index_ltp(self, underlying: str) -> Optional[float]:
        """Index LTP: Upstox WS cache first (index keys are subscribed at
        startup), then the free Yahoo bootstrap. Never Dhan REST — market
        data in this app is Upstox WS only."""
        u = underlying.upper()
        try:
            # 1. WS cache — fresh tick?
            if getattr(self._feed, "_ws_running", False) and u in _index_ltp_cache:
                spot, ts = _index_ltp_cache[u]
                if spot and (time.time() - ts) < 300:
                    return spot
            # 2. Yahoo bootstrap (free) — until WS ticks land.
            if u in ("NIFTY", "SENSEX", "BANKNIFTY") and self._dhan:
                spot = await self._dhan._yahoo_index_ltp(u)
                if spot:
                    return spot
        except Exception as e:  # noqa: BLE001
            log.debug("Index LTP fetch failed", underlying=u, error=str(e))
        return None

    def _entry_window_open(self) -> bool:
        """True only inside the 09:45:05-13:15:00 IST weekday entry window."""
        now_ist = datetime.now(IST)
        if now_ist.weekday() >= 5:
            return False
        t = now_ist.time()
        from datetime import time as _t

        return _t(9, 45, 5) <= t <= _t(13, 15, 0)

    # ------------------------------------------------------------------
    # Entry execution
    # ------------------------------------------------------------------

    async def _execute_entry(
        self,
        plugin,
        instance_id: str,
        uid,
        cat,
        signal: Dict[str, Any],
        ltp: float,
        params: Optional[dict] = None,
    ) -> None:
        """Place an entry order and create the StrategyInstance."""
        from layers.state.models import StrategyInstance, TradeOrderLedger
        from sqlalchemy import select

        # Avoid hammering Dhan every 1s tick after a rejection / margin block.
        if time.time() < self._entry_cooldown_until.get(instance_id, 0.0):
            return

        free_balance: Optional[float] = None
        # Balance gate: keep >= floor_pct of TOTAL EQUITY (free + used) as a
        # margin buffer. The buffer protects against margin-call death
        # spirals, so it is a fraction of total_equity, not of free_balance
        # (free < free*0.2 was unreachable and never blocked anything).
        if self._dhan:
            try:
                balance = await self._dhan.get_balance()
                total_equity = balance.total_equity
                free_balance = balance.free_balance
                floor = total_equity * self._floor_pct
                if total_equity > 0 and free_balance < floor:
                    # Insufficient margin buffer above the floor — block the
                    # entry and let the operator /telegram adjust.
                    log.warning(
                        "Entry blocked: free balance below margin floor",
                        free=round(free_balance, 2),
                        floor=round(floor, 2),
                        total=round(total_equity, 2),
                        floor_pct=self._floor_pct,
                        catalog_id=cat.id,
                    )
                    # audit fix #2: count balance-gate blocks for /api/v1/status
                    self.broker_errors["balance_failed"] += 1
                    return
                log.debug(
                    "Balance gate passed",
                    free=free_balance,
                    floor=floor,
                    catalog_id=cat.id,
                )
            except Exception as e:
                # Fail-CLOSE: if we can't read the balance, do NOT place the
                # order. The old code logged 'proceeding' (fail-open) which
                # allowed unvalidated entries.
                # audit fix #2: count balance-gate failures for /api/v1/status
                self.broker_errors["balance_failed"] += 1
                log.error(
                    "Balance gate check failed — blocking entry (fail-close)",
                    error=str(e),
                    catalog_id=cat.id,
                )
                return

        # Place the order via Dhan (using merged default_params + custom_params)
        symbol = self._get_symbol(cat, params)
        security_id = await self._get_security_id(cat, params)
        if not security_id:
            # Dhan rejects orders with an empty securityId, so never send
            # one. The id is resolved from the option chain on the next
            # tick once the async resolver lands (or the arm script sets
            # it explicitly via /api/v1/strategies/upsert).
            log.warning(
                "Entry deferred: security_id unresolved",
                catalog_id=cat.id,
                symbol=symbol,
                hint="arm the strategy with security_id + strike + expiry",
            )
            return
        side = str(signal.get("side", "BUY") or "BUY").upper()
        underlying = (cat.underlying or "NIFTY").upper()
        raw_qty = int(float(signal.get("qty", 1) or 1))
        qty, lot_size = await self._resolve_entry_qty(raw_qty, security_id, underlying)
        if qty <= 0:
            log.warning(
                "Entry skipped: invalid lot-adjusted quantity",
                catalog_id=cat.id,
                raw_qty=raw_qty,
                lot_size=lot_size,
            )
            self._entry_cooldown_until[instance_id] = time.time() + _ENTRY_RETRY_COOLDOWN_S
            return

        limit_price = _calc_limit_price(ltp, side)
        if limit_price <= 0:
            log.warning(
                "Entry deferred: cannot compute LIMIT price (invalid LTP)",
                catalog_id=cat.id,
                symbol=symbol,
                ltp=ltp,
            )
            return

        # Affordability guard for option BUY entries: skip cleanly instead of
        # spamming broker rejections when 1 lot exceeds available free balance.
        if side == "BUY" and free_balance is not None and free_balance > 0:
            est_cost = limit_price * qty
            if est_cost > free_balance:
                self.broker_errors["balance_failed"] += 1
                self._entry_cooldown_until[instance_id] = time.time() + _ENTRY_RETRY_COOLDOWN_S
                log.warning(
                    "Entry blocked: estimated cost exceeds free balance",
                    catalog_id=cat.id,
                    symbol=symbol,
                    qty=qty,
                    lot_size=lot_size,
                    limit_price=limit_price,
                    est_cost=round(est_cost, 2),
                    free_balance=round(free_balance, 2),
                )
                return

        if not self._dhan:
            log.warning("No Dhan client, cannot place order")
            return

        try:
            segment = self._get_segment(cat)
            order_result = await self._dhan.place_order(
                symbol=symbol,
                security_id=security_id,
                side=side,
                quantity=qty,
                order_type="LIMIT",
                price=limit_price,
                product_type="INTRADAY",
                exchange_segment=segment,
            )
            broker_order_id = order_result.get("broker_order_id", "")
            if order_result.get("status") == "REJECTED":
                self.broker_errors["rejected"] += 1
                self._entry_cooldown_until[instance_id] = time.time() + _ENTRY_RETRY_COOLDOWN_S
                log.warning(
                    "Entry order rejected",
                    symbol=symbol,
                    segment=segment,
                    qty=qty,
                    lot_size=lot_size,
                    limit_price=limit_price,
                    message=order_result.get("message"),
                )
                return
            log.info(
                "Entry LIMIT order placed",
                symbol=symbol,
                side=side,
                qty=qty,
                lot_size=lot_size,
                limit_price=limit_price,
                order_id=broker_order_id,
                catalog_id=cat.id,
            )
        except Exception as e:
            # audit fix #9: broker failures logged at WARNING (they are
            # operationally expected — token expiry, margin, market closed)
            # and counted for /api/v1/status instead of lost in ERROR noise.
            self.broker_errors["entry_failed"] += 1
            log.warning("Entry order failed", symbol=symbol, error=str(e))
            return

        # Confirm the fill from the broker before recording it. The old
        # code wrote status=FILLED with price=ltp immediately after the
        # order call, so partial fills / async rejections were booked as
        # complete fills at a made-up price. Poll the free /orders/history
        # endpoint until a terminal state (bounded, ~10s).
        fill = await self._confirm_fill(broker_order_id)
        fill_price = fill.get("price") or ltp
        fill_qty = fill.get("filled_qty") or qty
        if fill["status"] == "REJECTED":
            self.broker_errors["rejected"] += 1
            log.warning(
                "Entry order rejected at broker (post-confirmation)",
                order_id=broker_order_id,
            )
            return
        if fill["status"] not in ("FILLED", "PARTIAL"):
            # Not terminal — record PENDING so the next tick can reconcile
            # instead of pretending the fill happened.
            log.warning(
                "Entry order not terminal after polling — recording PENDING",
                order_id=broker_order_id,
                status=fill["status"],
            )

        # Create/update StrategyInstance
        async with self._session_factory() as session:
            result = await session.execute(
                select(StrategyInstance).where(StrategyInstance.instance_id == instance_id)
            )
            inst = result.scalar_one_or_none()
            if inst is None:
                inst = StrategyInstance(
                    instance_id=instance_id,
                    user_id=uid,
                    catalog_id=cat.id,
                    status="RUNNING",
                    execution_mode="LIVE",
                    parameters={},
                )
                session.add(inst)

            inst.status = "RUNNING"
            inst.entry_price = fill_price
            inst.last_ltp = ltp
            inst.net_qty = fill_qty if side == "BUY" else -fill_qty
            inst.unrealized_pnl = 0.0

            # Log the trade with the broker-confirmed fill, not the tick LTP.
            ledger = TradeOrderLedger(
                user_id=uid,
                instance_id=instance_id,
                broker="dhan",
                order_id=broker_order_id,
                symbol=symbol,
                side=side,
                quantity=fill_qty,
                price=fill_price,
                order_type="LIMIT",
                status="PENDING" if fill["status"] == "OPEN" else "FILLED",
                filled_quantity=fill_qty,
                average_price=fill_price,
            )
            session.add(ledger)
            await session.commit()

        # Notify via Telegram
        await self._notify(
            uid,
            f"🟢 ENTRY {cat.display_name}\n"
            f"Side: {side} | Qty: {fill_qty}\n"
            f"Price: ₹{fill_price:,.2f} | Symbol: {symbol}\n"
            f"Order: {broker_order_id}",
        )

    # ------------------------------------------------------------------
    # Exit execution
    # ------------------------------------------------------------------

    async def _execute_exit(
        self,
        plugin,
        instance_id: str,
        uid,
        cat,
        signal: Dict[str, Any],
        ltp: float,
        params: Optional[dict] = None,
    ) -> None:
        """Close the position and update P&L."""
        from layers.state.models import StrategyInstance, TradeOrderLedger
        from sqlalchemy import select

        # Full exits: qty resolved from the instance's live net_qty so a 40-unit
        # SENSEX position closes in one order, not 1. Staged (TP1 50%) exits
        # pass an explicit qty and keep the remainder open.
        side = signal.get("side", "SELL")
        qty = int(signal.get("qty", 0))
        if qty <= 0:
            async with self._session_factory() as _pre:
                _r = await _pre.execute(
                    select(StrategyInstance).where(
                        StrategyInstance.instance_id == instance_id,
                        StrategyInstance.status == "RUNNING",
                    )
                )
                _inst = _r.scalar_one_or_none()
                if _inst is not None and _inst.net_qty:
                    qty = abs(int(_inst.net_qty))
        if qty <= 0:
            log.warning("Exit skipped: no position qty resolved", instance_id=instance_id)
            return
        symbol = self._get_symbol(cat, params)
        security_id = await self._get_security_id(cat, params)
        if not security_id:
            # Cannot close a position without the contract id; the next tick
            # retries once the option-chain resolver has populated it.
            log.warning(
                "Exit deferred: security_id unresolved", instance_id=instance_id, catalog_id=cat.id
            )
            return

        if not self._dhan:
            log.warning("No Dhan client, cannot place exit order")
            return

        limit_price = _calc_limit_price(ltp, side)
        if limit_price <= 0:
            log.warning(
                "Exit deferred: cannot compute LIMIT price (invalid LTP)",
                instance_id=instance_id,
                catalog_id=cat.id,
                ltp=ltp,
            )
            return

        try:
            segment = self._get_segment(cat)
            order_result = await self._dhan.place_order(
                symbol=symbol,
                security_id=security_id,
                side=side,
                quantity=qty,
                order_type="LIMIT",
                price=limit_price,
                product_type="INTRADAY",
                exchange_segment=segment,
            )
            broker_order_id = order_result.get("broker_order_id", "")
            if order_result.get("status") == "REJECTED":
                self.broker_errors["rejected"] += 1
                log.warning(
                    "Exit order rejected",
                    symbol=symbol,
                    segment=segment,
                    qty=qty,
                    limit_price=limit_price,
                    message=order_result.get("message"),
                )
                return
            log.info(
                "Exit LIMIT order placed",
                symbol=symbol,
                side=side,
                qty=qty,
                limit_price=limit_price,
                order_id=broker_order_id,
                catalog_id=cat.id,
            )
        except Exception as e:
            self.broker_errors["exit_failed"] += 1
            log.warning("Exit order failed", symbol=symbol, error=str(e))
            return

        # Confirm the fill from the broker before recording P&L. Same rule
        # as the entry path: never book P&L at the tick LTP when the real
        # fill price is available from the free /orders/history endpoint.
        fill = await self._confirm_fill(broker_order_id)
        fill_price = fill.get("price") or ltp
        fill_qty = fill.get("filled_qty") or qty
        if fill["status"] == "REJECTED":
            self.broker_errors["exit_failed"] += 1
            log.warning(
                "Exit order rejected at broker (post-confirmation) — position still open",
                order_id=broker_order_id,
            )
            return

        # Update instance P&L
        async with self._session_factory() as session:
            result = await session.execute(
                select(StrategyInstance).where(StrategyInstance.instance_id == instance_id)
            )
            inst = result.scalar_one_or_none()
            if inst:
                entry_px = inst.entry_price or 0.0
                if entry_px > 0:
                    if side == "SELL":
                        pnl = (fill_price - entry_px) * fill_qty
                    else:
                        pnl = (entry_px - fill_price) * fill_qty
                    inst.realized_pnl = (inst.realized_pnl or 0.0) + pnl
                    remaining = abs(inst.net_qty or 0.0) - fill_qty
                    if remaining <= 0:
                        # Full close: reset the instance
                        inst.net_qty = 0.0
                        inst.unrealized_pnl = 0.0
                        inst.status = "IDLE"
                    else:
                        # Staged exit (e.g. TP1 50%): keep the remainder open.
                        # The remainder keeps its direction: selling part of a
                        # LONG leaves a smaller LONG (still +); buying back
                        # part of a SHORT leaves a smaller SHORT (still -).
                        # The old code inverted the sign (-remaining), so the
                        # next tick saw a long remainder as short and a later
                        # "full exit" placed the wrong-side order.
                        inst.net_qty = remaining if (inst.net_qty or 0.0) > 0 else -remaining
                    inst.last_ltp = ltp

                    # audit fix #1: persist tp1_hit into parameters so the next
                    # tick sees the staged-exit state. Without this merge+commit
                    # the plugin re-evaluates TP1 on every tick and either
                    # double-exits or never advances to TP2.
                    params = dict(inst.parameters or {})
                    if signal.get("tp1_hit"):
                        params["tp1_hit"] = True
                    if remaining <= 0:
                        params.pop("tp1_hit", None)
                    inst.parameters = params

                    # Log the trade with the broker-confirmed fill price/qty.
                    ledger = TradeOrderLedger(
                        user_id=uid,
                        instance_id=instance_id,
                        broker="dhan",
                        order_id=broker_order_id,
                        symbol=symbol,
                        side=side,
                        quantity=fill_qty,
                        price=fill_price,
                        order_type="LIMIT",
                        status="PENDING" if fill["status"] == "OPEN" else "FILLED",
                        filled_quantity=fill_qty,
                        average_price=fill_price,
                        pnl=pnl,
                    )
                    session.add(ledger)
                    await session.commit()

                    # Notify
                    emoji = "✅" if pnl >= 0 else "❌"
                    await self._notify(
                        uid,
                        f"{emoji} EXIT {cat.display_name}\n"
                        f"Side: {side} | Qty: {fill_qty}\n"
                        f"Price: ₹{fill_price:,.2f} | P&L: {pnl:+,.2f}\n"
                        f"Order: {broker_order_id}",
                    )

    # ------------------------------------------------------------------
    # PENDING order reconciliation
    # ------------------------------------------------------------------

    _RECONCILE_INTERVAL_S = 60.0

    async def _reconcile_pending_orders(self) -> None:
        """Resolve TradeOrderLedger rows stuck in PENDING.

        Polls the free Dhan /orders/history endpoint for each open PENDING
        row at most once per interval and finalizes it: FILLED rows update
        price/qty and instance P&L; REJECTED/CANCELLED rows mark the ledger
        and clear the instance position so a later tick can retry safely.
        """
        now = time.time()
        if now - getattr(self, "_last_reconcile_ts", 0.0) < self._RECONCILE_INTERVAL_S:
            return
        self._last_reconcile_ts = now

        if not self._dhan:
            return
        from layers.state.models import StrategyInstance, TradeOrderLedger
        from sqlalchemy import select

        try:
            async with self._session_factory() as session:
                result = await session.execute(
                    select(TradeOrderLedger).where(TradeOrderLedger.status == "PENDING")
                )
                pending = result.scalars().all()
                for row in pending:
                    try:
                        st = await self._dhan.get_order_status(row.order_id)
                        state = str(st.get("status") or "").upper()
                        raw = st.get("raw") or {}
                    except Exception as e:
                        log.debug("Reconcile poll failed", order_id=row.order_id, error=str(e))
                        continue

                    if state == "CLOSED":
                        try:
                            price = float(raw.get("averageTradedPrice") or raw.get("averagePrice") or 0)
                            filled = int(float(raw.get("tradedQuantity") or 0))
                        except (TypeError, ValueError):
                            price, filled = 0.0, 0
                        if not (price and filled):
                            continue
                        row.status = "FILLED"
                        row.filled_quantity = filled
                        row.average_price = price
                        row.price = price
                        await self._finalize_pending_fill(session, row, price, filled)
                    elif state in ("CANCELLED", "REJECTED"):
                        row.status = "CANCELLED" if state == "CANCELLED" else "REJECTED"
                        await self._clear_pending_instance(session, row)
                        log.info(
                            "Reconciled dead PENDING order",
                            order_id=row.order_id,
                            status=state,
                        )
                await session.commit()
        except Exception as e:
            log.warning("PENDING reconciliation failed", error=str(e))

    async def _finalize_pending_fill(self, session, row, price: float, filled: int) -> None:
        """Book P&L and instance state for a late-confirmed fill."""
        from layers.state.models import StrategyInstance
        from sqlalchemy import select

        result = await session.execute(
            select(StrategyInstance).where(StrategyInstance.instance_id == row.instance_id)
        )
        inst = result.scalar_one_or_none()
        if not inst:
            return
        entry_px = inst.entry_price or 0.0
        if entry_px > 0:
            pnl = (price - entry_px) * filled if row.side == "SELL" else (entry_px - price) * filled
            inst.realized_pnl = (inst.realized_pnl or 0.0) + pnl
            row.pnl = pnl
        if row.side == "BUY":
            inst.net_qty = (inst.net_qty or 0.0) + filled
            inst.entry_price = price
            inst.status = "RUNNING"
        else:
            remaining = abs(inst.net_qty or 0.0) - filled
            if remaining <= 0:
                inst.net_qty = 0.0
                inst.unrealized_pnl = 0.0
                inst.status = "IDLE"
                params = dict(inst.parameters or {})
                params.pop("tp1_hit", None)
                inst.parameters = params
            else:
                inst.net_qty = remaining if (inst.net_qty or 0.0) > 0 else -remaining
        log.info("Reconciled late fill", order_id=row.order_id, price=price, filled=filled)

    async def _clear_pending_instance(self, session, row) -> None:
        """Clear instance position after a dead order (safe retry)."""
        from layers.state.models import StrategyInstance
        from sqlalchemy import select

        result = await session.execute(
            select(StrategyInstance).where(StrategyInstance.instance_id == row.instance_id)
        )
        inst = result.scalar_one_or_none()
        if not inst:
            return
        if row.side == "BUY" and inst.status == "RUNNING" and not inst.realized_pnl:
            inst.net_qty = 0.0
            inst.status = "IDLE"
            inst.entry_price = 0.0

    # ------------------------------------------------------------------
    # Plugin loading
    # ------------------------------------------------------------------
    # Maps catalog strategy IDs to their actual plugin file in catalog/
    _PLUGIN_MAP = {
        "NIFTY101": "orb_invalidation_strategy_v6e",
        "NIFTY102": "nifty_slhunt_reversal",
        "BANKNIFTY101": "orb_invalidation_strategy_v2",
        "SENSEX101": "orb_invalidation_strategy_v2",
        "SENSEX102": "sensex_slhunt_reversal",
    }

    def _get_plugin(
        self, instance_id: str, cat, custom_params: Optional[dict] = None
    ) -> Optional[Any]:
        """Load or return a cached StrategyPlugin instance.

        Per-user subscription custom_params are merged ON TOP of catalog
        default_params (they were silently ignored before).
        """
        merged = dict(cat.default_params or {})
        if custom_params:
            merged.update(custom_params)
        merged.setdefault("auto_enter", True)
        if instance_id in self._plugins:
            # Refresh live plugin params so PUT /strategies/{id}/params updates
            # take effect on the next tick without requiring a restart.
            cached_plugin = self._plugins[instance_id]
            if hasattr(cached_plugin, "params") and isinstance(cached_plugin.params, dict):
                cached_plugin.params.update(merged)
            return cached_plugin

        # Resolve the plugin module: use _PLUGIN_MAP, fall back to plugin_file column
        module_name = self._PLUGIN_MAP.get(cat.id)
        if not module_name:
            # Fall back to the DB column value (strip .py if present)
            pf = (cat.plugin_file or "").replace(".py", "")
            module_name = pf if pf else None

        if not module_name:
            log.warning("No plugin mapping for catalog entry", catalog_id=cat.id)
            return None

        try:
            module = importlib.import_module(f"catalog.{module_name}")
            # getattr (not direct attr) is intentional: the module is dynamic
            # and StrategyPlugin may be absent on some plugins — handle it in
            # the except below. B009 is a false-positive here.
            plugin_cls = getattr(module, "StrategyPlugin")  # noqa: B009
            # Merge default_params ← per-user subscription overrides.
            params = dict(cat.default_params or {})
            if custom_params:
                params.update(custom_params)
            # Armed strategies are expected to take entries automatically when
            # a valid signal fires. ORB v6e, ORB v2, and universal_momentum_straddle
            # gate their entry branches on this flag — it was never set, making
            # entry unreachable even with a working LTP feed.
            params.setdefault("auto_enter", True)
            self._plugins[instance_id] = plugin_cls(instance_id, params)
            log.info("Plugin loaded", instance_id=instance_id, module=module_name)
            return self._plugins[instance_id]
        except Exception as e:
            log.error(
                "Plugin load failed", instance_id=instance_id, module=module_name, error=str(e)
            )
            return None

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _get_symbol(self, cat, params: Optional[dict] = None) -> str:
        """Derive a Dhan symbol string from the catalog entry."""
        if params is None:
            params = cat.default_params or {}
        underlying = cat.underlying or "NIFTY"
        version = cat.version or ""
        legs = params.get("legs", ["CE"])
        leg_str = "_".join(legs)
        return f"{underlying}_{version}_{leg_str}"

    async def _resolve_entry_qty(
        self, raw_qty: int, security_id: str, underlying: str
    ) -> tuple[int, int]:
        """Convert strategy qty into a Dhan-valid lot-multiple quantity.

        - Looks up exact contract lot size via dhan_scrip_master.lot_size_for().
        - Falls back to verified OPTIDX lot sizes only if scrip master fails.
        - If raw_qty < lot_size, treats raw_qty as lot count (e.g. qty=1 -> 1 lot).
        - If raw_qty >= lot_size, floors down to a whole multiple of lot_size
          so risk is never rounded up.
        """
        if raw_qty <= 0:
            return 0, 0
        lot = 0
        try:
            lot = int(await asyncio.to_thread(_dhan_lot_size, security_id, underlying) or 0)
        except Exception as e:  # noqa: BLE001
            log.warning("lot_size lookup failed", security_id=security_id, error=str(e))
        if lot <= 0:
            lot = _FALLBACK_LOT_SIZES.get((underlying or "").upper(), 0)
        if lot <= 0:
            return 0, 0
        if raw_qty < lot:
            return raw_qty * lot, lot
        return (raw_qty // lot) * lot, lot

    async def _get_security_id(self, cat, params: Optional[dict] = None) -> str:
        """Get the Dhan security_id for the option contract.

        The arm process should resolve and store security_id in
        default_params. If that is missing (the common case for freshly
        seeded catalog rows), fall back to Dhan's free option-chain
        endpoint so orders carry a real contract id instead of "".
        An empty security_id makes Dhan reject every order, which was
        the silent cause of "no trade ever fills".
        """
        if params is None:
            # Work on a COPY: mutating the shared ORM object's default_params
            # without a commit is a latent side-effect bug (audit item #1).
            # The _security_id_cache already persists resolutions in-process.
            params = dict(cat.default_params or {})
        sid = str(params.get("security_id", "") or "")
        if sid:
            return sid
        # Resolve strike/expiry/option_type from the leg params, exactly as
        # _get_instrument_key() does, then ask Dhan's option chain for the
        # contract's numeric security id (free endpoint, not historical).
        strike = params.get("strike", 0)
        expiry = params.get("expiry", "")
        option_type = str(params.get("option_type", "CE") or "CE").upper()
        if (not strike or not expiry) and isinstance(params.get("legs"), list) and params["legs"]:
            first_leg = params["legs"][0]
            if isinstance(first_leg, dict):
                strike = first_leg.get("strike", strike)
                expiry = first_leg.get("expiry", expiry)
                option_type = str(first_leg.get("option_type", option_type) or option_type).upper()
        if not strike or not expiry:
            # Params carry no strike/expiry (freshly seeded catalog rows) —
            # auto-resolve the OTM contract from the live index LTP, then
            # look the Dhan securityId up in the public scrip master.
            auto_strike, auto_expiry, auto_sid = await self._auto_contract(cat, option_type)
            if not auto_strike:
                _log_throttled(
                    f"no_sid:{cat.id}",
                    "warning",
                    "security_id unset and contract could not be auto-resolved (no index LTP yet)",
                    catalog_id=cat.id,
                    params_keys=list(params.keys()),
                )
                return ""
            strike, expiry = auto_strike, auto_expiry
            # Define cache_key here so it's available for the auto_sid caching below
            underlying_code = (cat.underlying or "NIFTY").upper()
            cache_key = (self._get_segment(cat), underlying_code, str(expiry), float(strike), option_type)
            if auto_sid:
                _security_id_cache[cache_key] = auto_sid
                params["security_id"] = auto_sid
                return auto_sid
        else:
            # Cache resolved ids in a process-local dict (keyed by
            # (segment, underlying, expiry, strike, option_type)) — including
            # underlying prevents cross-underlying collisions when two underlyings
            # share the same expiry+strike+type tuple.
            underlying_code = (cat.underlying or "NIFTY").upper()
            cache_key = (self._get_segment(cat), underlying_code, str(expiry), float(strike), option_type)
        if cache_key in _security_id_cache:
            params["security_id"] = _security_id_cache[cache_key]
            return _security_id_cache[cache_key]
        # 1. Public Dhan scrip master — free instrument metadata, no Data API
        #    plan needed, not a quote endpoint. Runs in a thread so the first
        #    ~1-2s CSV download doesn't block the event loop.
        try:
            sec_id = await asyncio.to_thread(
                _dhan_security_id, underlying_code, str(expiry), float(strike), option_type
            )
        except Exception as e:  # noqa: BLE001
            log.warning("security_id scrip-master lookup failed", catalog_id=cat.id, error=str(e))
            sec_id = None
        if sec_id:
            _security_id_cache[cache_key] = sec_id
            params["security_id"] = sec_id
            return sec_id
        # 2. Dhan option-chain REST endpoint (needs an active Data API plan;
        #    fallback only for instruments absent from the scrip master).
        client = self._dhan  # authenticated DhanClient from main.py
        if client is None:
            log.warning("security_id resolve skipped: no Dhan client", catalog_id=cat.id)
            return ""
        try:
            sec_id = await client._resolve_option_security_id(
                self._get_segment(cat), str(expiry), float(strike), option_type
            )
        except Exception as e:
            log.warning("security_id resolve failed", catalog_id=cat.id, error=str(e))
            return ""
        if sec_id:
            _security_id_cache[cache_key] = sec_id
            params["security_id"] = sec_id
        return sec_id

    def _get_segment(self, cat) -> str:
        """Return the Dhan exchange_segment for this catalog entry.

        SENSEX → BSE_FNO; NIFTY / BANKNIFTY → NSE_FNO.
        """
        underlying = (cat.underlying or "NIFTY").upper()
        if underlying.startswith("SENSEX") or underlying.startswith("BSE"):
            return "BSE_FNO"
        return "NSE_FNO"

    def _get_upstox_segment(self, cat) -> str:
        """Upstox segment for the catalog entry (NSE_FO / BSE_FO).

        Mirrors `_get_segment` but uses Upstox's segment codes, which is
        what the WS V3 feed and /v3/market-quote expect.
        """
        seg = (cat.segment or "").replace("_FNO", "_FO")
        if not seg:
            seg = "BSE_FO" if (cat.underlying or "").upper().startswith("SENSEX") else "NSE_FO"
        return seg

    async def _auto_contract(self, cat, option_type: str) -> tuple:
        """Auto-resolve ``(strike, expiry, dhan_security_id)`` for a catalog
        entry whose params carry no strike/expiry, using:

        - the Upstox WS index LTP (primed at startup) for the OTM strike
        - the live Upstox instruments index for a real, tradable expiry
        - the public Dhan scrip master for the numeric securityId

        Returns ``(0.0, "", None)`` when nothing can be resolved yet — the
        caller then hands out a label key that the WS drops until data lands.
        """
        underlying = (cat.underlying or "NIFTY").upper()
        segment = self._get_upstox_segment(cat)
        if not self._auto_resolve_index_ltp(underlying):
            return 0.0, "", None
        index_ltp = _index_ltp_cache.get(underlying, (0.0, 0))[0]
        if index_ltp <= 0:
            return 0.0, "", None
        strike = _compute_option_strike(index_ltp, underlying, option_type)
        expiry = (
            _expiry_from_index(segment, underlying, option_type)
            or _next_weekly_expiry(underlying, 5)
        )
        cache_key = (
            segment,
            underlying,
            option_type.upper(),
            datetime.now(IST).date().isoformat(),
        )
        if cache_key not in _auto_contract_cache:
            sid = None
            try:
                sid = await asyncio.to_thread(
                    _dhan_security_id,
                    underlying,
                    str(expiry),
                    float(strike),
                    option_type.upper(),
                )
            except Exception as e:  # noqa: BLE001
                log.warning(
                    "security_id lookup failed",
                    catalog_id=getattr(cat, "id", None),
                    error=str(e),
                )
            _auto_contract_cache[cache_key] = (float(strike), str(expiry), sid)
        return tuple(_auto_contract_cache[cache_key])

    async def _get_instrument_key(self, cat, params: Optional[dict] = None) -> str:
        """Best-effort Upstox instrument key.

        The Upstox WS V3 and REST quotes endpoints both use "SEGMENT|numeric_id"
        format. For option strategies, the strike/expiry live in the DB
        row's default_params, NOT in the static strategy metadata — so we
        must read cat.default_params for strike/expiry/legs.
        """
        if params is None:
            params = cat.default_params or {}
        underlying = cat.underlying or "NIFTY"
        segment = self._get_upstox_segment(cat)
        # strike may be at top level or inside a nested legs[0] structure.
        strike = params.get("strike", 0)
        if not strike and params.get("legs"):
            first_leg = params["legs"][0]
            if isinstance(first_leg, dict):
                strike = first_leg.get("strike", strike)
        expiry = params.get("expiry", "")
        if not expiry and params.get("legs"):
            first_leg = params["legs"][0]
            if isinstance(first_leg, dict):
                expiry = first_leg.get("expiry", expiry)
        option_type = params.get("option_type", "CE")
        if not option_type and params.get("legs"):
            legs = params["legs"]
            option_type = legs[0].get("option_type", "CE") if isinstance(legs[0], dict) else "CE"
        try:
            strike_f = float(strike)
        except (TypeError, ValueError):
            strike_f = 0.0
        if strike_f > 0 and expiry:
            return resolve_instrument_key(underlying, strike_f, expiry, option_type, segment)
        # No strike/expiry in params — auto-resolve the OTM option strike and
        # weekly expiry from the live index LTP so the Upstox WS gets a real
        # "SEG|numeric_id" key (a readable label would be silently dropped).
        # The index LTP is cached per-underlying (populated in get_ltp()).
        # For SENSEX the index LTP comes from the Dhan poll (Yahoo has no
        # free SENSEX ticker); NIFTY uses the free Yahoo source.
        if self._auto_resolve_index_ltp(underlying):
            today = datetime.now(IST).date().isoformat()
            cache_key = (segment, underlying.upper(), option_type.upper(), today)
            cached_key = _auto_key_cache.get(cache_key)
            if cached_key:
                return cached_key
            auto_strike, auto_expiry, auto_sid = await self._auto_contract(cat, option_type)
            if not auto_strike:
                log.warning(
                    "Index LTP not fresh — option key unresolved for catalog",
                    catalog_id=cat.id,
                    underlying=underlying,
                    segment=segment,
                    option_type=option_type,
                )
                return f"{segment}|{strike}_{underlying}_{option_type}"
            auto_key = _resolve_option_key(underlying, segment, option_type, auto_strike, auto_expiry)
            # Only cache real WS keys — a label is silently dropped by the
            # Upstox WS server, so never hand one out as "resolved".
            if auto_key.startswith(f"{segment}|") and auto_key.split("|")[1].isdigit():
                _auto_key_cache[cache_key] = auto_key
            else:
                log.warning(
                    "Auto-resolved option key is a label — WS will drop it",
                    segment=segment,
                    underlying=underlying,
                    option_type=option_type,
                    key=auto_key,
                )
            log.info(
                "Auto-resolved option key",
                segment=segment,
                underlying=underlying,
                option_type=option_type,
                strike=auto_strike,
                expiry=auto_expiry,
                index_ltp=_index_ltp_cache.get(underlying.upper(), (0, 0))[0],
                instrument_key=auto_key,
            )
            return auto_key
        # No index LTP available yet — fall back to the readable label (WS
        # will drop it until the index LTP lands and we re-resolve).
        _log_throttled(
            f"no_key:{underlying}:{option_type}",
            "warning",
            "Instrument key unresolved (no strike/expiry in params, no index LTP yet)",
            underlying=underlying,
            segment=segment,
            strike=strike,
            expiry=expiry,
            option_type=option_type,
        )
        return f"{segment}|{strike}_{underlying}_{option_type}"

    def _auto_resolve_index_ltp(self, underlying: str) -> bool:
        """Return True when a fresh index LTP is cached for the underlying.

        The actual fetch happens in MarketDataFeed.get_ltp() (async, via
        Dhan/Yahoo index poll). This helper only checks the cache so it can
        be called from the sync _get_instrument_key() without awaiting. The
        cache is populated by the async _process_subscription() path which
        calls get_ltp() for the index symbol each tick.
        """
        u = (underlying or "").upper()
        now = time.time()
        cached = _index_ltp_cache.get(u)
        if cached and (now - cached[1]) < 300:  # 5-min freshness
            return cached[0] > 0
        return False

    def _in_market_hours(self) -> bool:
        """Check if NSE options market is open (09:15-15:30 IST, Mon-Fri)."""
        now_ist = datetime.now(IST)
        if now_ist.weekday() >= 5:
            return False
        return (9, 15) <= (now_ist.hour, now_ist.minute) < (15, 30)

    async def _notify(self, uid, text: str) -> None:
        """Send a Telegram notification for the user."""
        try:
            # The notification goes through the BotManager if available
            # For now, log it; the /trades command will show the trade
            log.info("Trade notification", user_id=str(uid), text=text[:200])
        except Exception as e:
            log.warning("Notification failed", error=str(e))

    # ------------------------------------------------------------------
    # Fill confirmation (broker-verified fills)
    # ------------------------------------------------------------------

    _FILL_POLL_ATTEMPTS = 10
    _FILL_POLL_INTERVAL_S = 1.0
    _DHAN_TERMINAL_STATES = {"CLOSED", "CANCELLED", "REJECTED"}

    async def _confirm_fill(self, broker_order_id: str) -> Dict[str, Any]:
        """Poll the free Dhan /orders/history endpoint until the order
        reaches a terminal state, and return the REAL fill price/qty.

        Returns {"status", "price", "filled_qty"}. Falls back to
        status=UNKNOWN with price=None so callers can record PENDING
        instead of inventing a fill. Never uses a chargeable endpoint.
        """
        if not self._dhan or not broker_order_id:
            return {"status": "UNKNOWN", "price": None, "filled_qty": 0}
        for attempt in range(self._FILL_POLL_ATTEMPTS):
            try:
                st = await self._dhan.get_order_status(broker_order_id)
            except Exception as e:
                log.warning(
                    "Fill confirmation poll failed",
                    order_id=broker_order_id,
                    attempt=attempt + 1,
                    error=str(e),
                )
                st = {"status": "UNKNOWN"}
            state = str(st.get("status") or "").upper()
            raw = st.get("raw") or {}
            if state in self._DHAN_TERMINAL_STATES:
                if state in ("REJECTED", "CANCELLED"):
                    return {"status": "REJECTED", "price": None, "filled_qty": 0}
                try:
                    price = float(
                        raw.get("averageTradedPrice") or raw.get("averagePrice") or 0
                    ) or None
                    filled = int(
                        float(raw.get("tradedQuantity") or raw.get("filledQty") or 0)
                    )
                except (TypeError, ValueError):
                    price, filled = None, 0
                return {
                    "status": "FILLED" if (filled or price) else "UNKNOWN",
                    "price": price,
                    "filled_qty": filled,
                }
            await asyncio.sleep(self._FILL_POLL_INTERVAL_S)
        # Bounded retries exhausted — not terminal yet; report what we know
        # so callers record PENDING and reconcile on a later tick.
        try:
            st = await self._dhan.get_order_status(broker_order_id)
            raw = st.get("raw") or {}
            price = float(raw.get("averageTradedPrice") or 0) or None
            filled = int(float(raw.get("tradedQuantity") or 0))
        except Exception:
            price, filled = None, 0
        return {"status": "OPEN", "price": price, "filled_qty": filled}
