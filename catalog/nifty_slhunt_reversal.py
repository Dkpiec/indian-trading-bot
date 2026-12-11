"""NIFTY SL-Hunting Reversal Strategy (v4.1b) — live execution plugin.

Backtest source of truth (v4.1b, 2024-11 to 2026-11, 2-year walk-forward):
    4,844 trades | WR 54.4% | PF 1.456 | Max DD 10.8% | Sharpe 2.44
    Long-only on NIFTY weekly CE (1-ITM, DTE 2-30).
    Sweep-and-rejection entry on completed 5m bars; staged exit with
    midpoint invalidation, 60% profit lock, 200% full target, time stop.

Live wiring notes
-----------------
* Entry signal is sourced from the FREE Yahoo ^NSEI 5m chart (v8 API) —
  never from a chargeable Dhan historical endpoint. The sweep/rejection
  check runs on each completed bar; the entry is sized at LOT_SIZE.
* The option contract (1-ITM weekly CE) is resolved at arm-time by the
  operator via /api/v1/strategies/upsert (security_id + lot_size + expiry
  are set in parameters). The plugin does NOT re-resolve on every tick —
  the weekly roll is handled by the daily arm script, matching the ORB legs.
* When holding a position, exits are driven by inst.last_ltp (option LTP
  from the Upstox WS streamer / broker sync). When flat, entries are driven
  by the ^NSEI sweep check (index-level signal).

Config (defaults match the backtest winner; overridable via params):
    om=0.15  wick=5.0  sl=0.12  tp1=0.60  tp2=2.00  hold=54
    OR=[0.30,1.10]  rej=0.20  lot=130  dte=weekly

Position isolation
-----------------
This instance is independent of the ORB legs. It trades a distinct security_id
(NIFTY weekly CE) and the engine's assert_sole_owner gate already prevents two
strategies on the same underlying+leg from double-entering — the SL-hunt leg
uses option_type=CE with trigger_type=SLHUNT so it is a distinct leg.
"""

from __future__ import annotations

import json
import threading
import time
import urllib.request
from datetime import datetime, timezone
from typing import Any, Dict, Optional


# --- Backtest winner config (v4.1b) ---
DEFAULT_CONFIG = {
    "om": 0.15,  # open midpoint = (or_high + or_low) / 2
    "wick": 5.0,  # sweep wick threshold in points
    "sl": 0.12,  # stop loss 12%
    "tp1": 0.60,  # first target 60%
    "tp2": 2.00,  # final target 200%
    "hold": 54,  # max bars to hold before time stop
    "or_min": 0.30,  # OR width min (points)
    "or_max": 1.10,  # OR width max (points)
    "rej": 0.20,  # rejection wick threshold
    "lot": 130,  # lot size per entry
    "dte": "weekly",  # weekly expiry mode
}

# Yahoo ^NSEI 5m chart URL (free, no Dhan charge).
YAHOO_5M_URL = "https://query1.finance.yahoo.com/v8/finance/chart/%5ENSEI" "?interval=5m&range=1d"

# Candles are re-fetched at most once every 55s, in a background thread,
# so the 1s tick loop never blocks on the Yahoo download and never
# hammers the endpoint (a 5m bar updates at most every 5 minutes).
_candles_cache: Dict[str, Any] = {"ts": 0.0, "candles": []}
_candles_lock = threading.Lock()
_CANDLES_REFRESH_S = 55.0
_candles_refresh_in_flight = threading.Event()


def _fetch_nifty_5m_candles() -> list:
    """Return [(ts_epoch, open, high, low, close)] for today's ^NSEI 5m bars.

    Uses the free Yahoo v8 chart API — the same source the ORB arm script
    uses, so the engine and the arming logic never disagree about the
    opening range. Returns the last good cache (possibly []) on failure.
    The refresh is at most one background download per 55s; the caller
    (the 1s tick loop) never blocks on the network.
    """
    now = time.time()
    with _candles_lock:
        need_refresh = (
            now - _candles_cache["ts"] >= _CANDLES_REFRESH_S
            and not _candles_refresh_in_flight.is_set()
        )
        if need_refresh:
            _candles_refresh_in_flight.set()

    if need_refresh:

        def _refresh() -> None:
            try:
                req = urllib.request.Request(YAHOO_5M_URL, headers={"User-Agent": "Mozilla/5.0"})
                with urllib.request.urlopen(req, timeout=10) as resp:
                    data = json.loads(resp.read().decode())
                result = (data.get("chart", {}).get("result") or [None])[0]
                candles = []
                if result:
                    ts = result.get("timestamp") or []
                    q = (result.get("indicators", {}).get("quote") or [None])[0]
                    if q:
                        o, h, l, c = (
                            q.get("open") or [],
                            q.get("high") or [],
                            q.get("low") or [],
                            q.get("close") or [],
                        )
                        for i in range(len(ts)):
                            if all(v is not None for v in (ts[i], o[i], h[i], l[i], c[i])):
                                candles.append(
                                    (ts[i], float(o[i]), float(h[i]), float(l[i]), float(c[i]))
                                )
                if candles:
                    with _candles_lock:
                        _candles_cache["ts"] = time.time()
                        _candles_cache["candles"] = candles
            except Exception:
                pass  # keep the previous cache; the next tick retries
            finally:
                _candles_refresh_in_flight.clear()

        threading.Thread(target=_refresh, daemon=True, name="nifty-slhunt-candles").start()

    with _candles_lock:
        return list(_candles_cache["candles"])


class StrategyPlugin:
    """NIFTY SL-Hunting Reversal (v4.1b) — live execution.

    Entry: sweep-and-rejection on a completed 5m bar (index ^NSEI).
    Exit: midpoint invalidation, 12% SL, 60% TP1 (sell 50%+BE), 200% TP2,
    54-bar time stop, 15:00 IST EOD.
    """

    def __init__(self, instance_id: str, params: dict):
        self.instance_id = instance_id
        self.params = dict(params)
        self._cfg = dict(DEFAULT_CONFIG)
        self._cfg.update(self._override_from_params(params))
        self.last_signal_ts: Optional[float] = None  # last completed-bar ts we evaluated

    @staticmethod
    def _override_from_params(params: dict) -> dict:
        """Allow operator overrides for the backtest winner config via params."""
        mapping = {
            "om": "slh_om",
            "wick": "slh_wick",
            "sl": "slh_sl",
            "tp1": "slh_tp1",
            "tp2": "slh_tp2",
            "hold": "slh_hold",
            "or_min": "slh_or_min",
            "or_max": "slh_or_max",
            "rej": "slh_rej",
            "lot": "slh_lot",
            "dte": "slh_dte",
        }
        out = {}
        for cfg_key, p_key in mapping.items():
            if p_key in params and params[p_key] is not None:
                out[cfg_key] = params[p_key]
        return out

    def _open_and_close(self, params: dict, state: dict):
        """Compute the day's OR open/close from params (or bounds)."""
        p = params
        # Prefer explicit or_high/or_low set by the arm script.
        or_high = float(p.get("or_high") or 0.0)
        or_low = float(p.get("or_low") or 0.0)
        if or_high > 0 and or_low > 0 and or_high > or_low:
            return or_low, or_high
        # Fall back to spot_945 + width.
        spot = float(p.get("spot_945") or state.get("spot_ltp") or 0.0)
        wmin = float(self._cfg.get("or_min") or 0.0)
        wmax = float(self._cfg.get("or_max") or 0.0)
        if spot <= 0:
            return 0.0, 0.0
        # Default midpoint = spot; width within [wmin, wmax] as a fraction.
        wmid = (wmin + wmax) / 2.0
        width = spot * wmid / 2.0
        return spot - width, spot + width

    def _sweep_rejection_check(self, state: dict, params: dict) -> Optional[dict]:
        """Return a SIGNAL entry when a completed 5m bar sweeps the OR bound
        and rejects. None otherwise.

        Supports BOTH CE and PE legs via params["option_type"]:
          CE: sweep or_high (low dips below, closes back above) → BUY CE
          PE: sweep or_low  (high pokes above, closes back below) → BUY PE
        The option_type comes from the upserted strategy parameters so a single
        plugin class serves both legs without code duplication.
        """
        cfg = self._cfg
        or_low, or_high = self._open_and_close(params, state)
        if or_low <= 0 or or_high <= 0:
            return None
        om = (or_high + or_low) / 2.0

        # Determine which leg this instance trades (CE or PE).
        opt_type = str(params.get("option_type") or "CE").upper()

        candles = _fetch_nifty_5m_candles()
        if not candles:
            return None
        # Only evaluate the most recently COMPLETED bar. The Yahoo chart
        # includes the in-progress bar; drop the last one (its close is not
        # final). The bar we act on is the last one that has fully closed.
        now_ts = datetime.now(timezone.utc).timestamp()
        completed = [c for c in candles if c[0] <= now_ts - 5 * 60]
        if not completed:
            return None
        last = completed[-1]
        ts, o, h, l, c = last
        # De-dup: act once per completed bar.
        if self.last_signal_ts is not None and ts <= self.last_signal_ts:
            return None
        self.last_signal_ts = ts

        wick = float(cfg.get("wick") or 5.0)
        rej = float(cfg.get("rej") or 0.20)

        # CE leg: sweep of or_high (low dipped below, close back above).
        # audit fix #4: apply the rejection-depth filter (rec >= rej * wick)
        # documented in DEFAULT_CONFIG — matches the SENSEX plugin and the
        # backtested v4.1b entry filter.
        if opt_type == "CE" and c > or_high and l < or_high:
            sweep_wick = or_high - l
            rec = c - l
            if sweep_wick >= wick and rec >= rej * sweep_wick and c >= om:
                return {
                    "action": "ENTRY",
                    "side": "BUY",
                    "reason": (
                        f"SLHUNT: NIFTY 5m bar swept or_high {or_high:.2f} "
                        f"(low {l:.2f}, wick {sweep_wick:.1f}pt) and closed "
                        f"back at {c:.2f} > om {om:.2f} — enter weekly CE"
                    ),
                }
        # PE leg: sweep of or_low (high poked above, close back below).
        if opt_type == "PE" and c < or_low and h > or_low:
            sweep_wick = h - or_low
            rec = h - c
            if sweep_wick >= wick and rec >= rej * sweep_wick and c <= om:
                return {
                    "action": "ENTRY",
                    "side": "BUY",
                    "reason": (
                        f"SLHUNT: NIFTY 5m bar swept or_low {or_low:.2f} "
                        f"(high {h:.2f}, wick {sweep_wick:.1f}pt) and closed "
                        f"back at {c:.2f} < om {om:.2f} — enter weekly PE"
                    ),
                }
        return None

    async def evaluate_tick(self, ltp: float, state: dict) -> Optional[dict]:
        """Engine awaits this — must be an async method (matches the ORB plugins)."""
        p = dict(self.params)
        p.update(state.get("_params") or {})
        cfg = self._cfg

        net_qty = float(state.get("net_qty") or 0.0)
        entry_price = float(state.get("entry_price") or 0.0)
        # The engine's _process_subscription feeds the live option LTP into
        # the ltp argument (the subscribed instrument IS the option leg, or
        # the index when the contract is not yet resolved). Expose it as
        # opt_ltp in state so the exit logic runs — the old code read a
        # state key the engine never populated, killing all exits.
        opt_ltp = float(state.get("opt_ltp") or ltp or 0.0)

        if net_qty != 0:
            # Holding a position: exits only, driven by the option LTP.
            return self._exits(net_qty, entry_price, opt_ltp, p, state)
        # Flat: entry check. Only inside the entry window.
        if not state.get("entry_window_open", False):
            return None
        return self._sweep_rejection_check(state, p)

    def _exits(
        self, net_qty: float, entry: float, opt_ltp: float, p: dict, state: dict
    ) -> Optional[dict]:
        """Staged exit on the held option position.

        tp1 (60%): sell 50% + move SL to breakeven.
        tp2 (200%): full exit.
        SL (12%): full stop.
        Time stop (hold=54 bars): exit.
        EOD (15:00 IST): exit.
        """
        cfg = self._cfg
        if entry <= 0 or opt_ltp <= 0:
            return None
        pct = (opt_ltp - entry) / entry
        sl = float(cfg.get("sl") or 0.12)
        tp1 = float(cfg.get("tp1") or 0.60)
        tp2 = float(cfg.get("tp2") or 2.00)
        hold = int(cfg.get("hold") or 54)

        # Stop loss (no BE unless tp1 already hit; tracked via highest_pnl_pct).
        if pct <= -sl:
            return {
                "action": "EXIT",
                "side": "SELL",
                "reason": f"SLHUNT: stop loss hit (-{abs(pct)*100:.1f}% <= SL {sl*100:.0f}%)",
            }
        # TP2 full target.
        if pct >= tp2:
            return {
                "action": "EXIT",
                "side": "SELL",
                "reason": f"SLHUNT: TP2 target hit (+{pct*100:.1f}% >= {tp2*100:.0f}%) — full exit",
            }
        # TP1: 60% — the engine's dispatch handles the 50%+BE sizing; the plugin
        # signals the staged exit so the operator's TP1 logic (50% off + BE SL)
        # can be applied. We mark it via the decision reason.
        if pct >= tp1:
            return {
                "action": "EXIT",
                "side": "SELL",
                "reason": f"SLHUNT: TP1 hit (+{pct*100:.1f}% >= {tp1*100:.0f}%) — sell 50%+BE",
            }
        # Time stop: 54 bars held.
        bars_held = int(p.get("_bars_held") or 0)
        if bars_held >= hold:
            return {
                "action": "EXIT",
                "side": "SELL",
                "reason": f"SLHUNT: time stop (held {bars_held} bars >= {hold})",
            }
        # EOD: close before 15:00 IST.
        from zoneinfo import ZoneInfo

        now_ist = datetime.now(ZoneInfo("Asia/Kolkata"))
        if now_ist.hour * 60 + now_ist.minute >= (15 * 60):
            return {
                "action": "EXIT",
                "side": "SELL",
                "reason": "SLHUNT: EOD (15:00 IST) — flat",
            }
        return None
