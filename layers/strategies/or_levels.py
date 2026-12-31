"""Automated daily Opening Range (OR) level computation (free Yahoo v8 5m API).

Computes the 30-minute opening range (09:15–09:45 IST) for NSE/BSE index
underlyings so ORB and SL-Hunt strategies always have fresh, same-day
``or_high``, ``or_low``, ``or_mid``, and ``or_date`` values without manual
API updates. Never calls any Dhan historical or quote endpoint.
"""

from __future__ import annotations

import json
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Dict, Iterable, List, Optional, Tuple

IST = timezone(timedelta(hours=5, minutes=30))

# Free Yahoo v8 chart tickers for index 5m candles.
YAHOO_OR_TICKERS: Dict[str, str] = {
    "NIFTY": "%5ENSEI",
    "BANKNIFTY": "%5ENSEBANK",
    "SENSEX": "%5EBSESN",
}

Bar = Tuple[float, float, float, float, float]  # (ts_epoch, open, high, low, close)


def compute_opening_range(
    bars: Iterable[Bar],
    trade_date: str,
    start_hm: Tuple[int, int] = (9, 15),
    end_hm: Tuple[int, int] = (9, 45),
) -> Optional[Dict[str, object]]:
    """Compute OR high/low/mid from 5m bars for ``trade_date`` (IST YYYY-MM-DD)."""
    or_high = 0.0
    or_low = float("inf")
    count = 0
    for bar in bars:
        if len(bar) < 5:
            continue
        ts, _o, h, l, _c = bar[:5]
        if h is None or l is None:
            continue
        dt_ist = datetime.fromtimestamp(float(ts), tz=IST)
        if dt_ist.date().isoformat() != trade_date:
            continue
        hm = (dt_ist.hour, dt_ist.minute)
        if start_hm <= hm < end_hm:
            hf, lf = float(h), float(l)
            if hf > 0 and lf > 0:
                or_high = max(or_high, hf)
                or_low = min(or_low, lf)
                count += 1
    if count == 0 or or_high <= 0 or or_low == float("inf") or or_high <= or_low:
        return None
    return {
        "or_high": round(or_high, 2),
        "or_low": round(or_low, 2),
        "or_mid": round((or_high + or_low) / 2.0, 2),
        "or_date": trade_date,
        "or_bars": count,
    }


def fetch_yahoo_5m_bars(underlying: str, timeout: int = 10) -> List[Bar]:
    """Fetch today's 5m index bars from the free Yahoo v8 chart endpoint."""
    ticker = YAHOO_OR_TICKERS.get((underlying or "").upper())
    if not ticker:
        return []
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?interval=5m&range=1d"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode())
    result = (data.get("chart", {}).get("result") or [None])[0]
    if not result:
        return []
    ts_list = result.get("timestamp") or []
    quote = (result.get("indicators", {}).get("quote") or [{}])[0]
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    bars: List[Bar] = []
    for i, ts in enumerate(ts_list):
        if i >= len(highs) or i >= len(lows):
            continue
        o = opens[i] if i < len(opens) else None
        h = highs[i]
        l = lows[i]
        c = closes[i] if i < len(closes) else None
        if None in (o, h, l, c):
            continue
        bars.append((float(ts), float(o), float(h), float(l), float(c)))
    return bars


def fetch_opening_range(
    underlying: str,
    trade_date: Optional[str] = None,
    start_hm: Tuple[int, int] = (9, 15),
    end_hm: Tuple[int, int] = (9, 45),
) -> Optional[Dict[str, object]]:
    """Fetch and compute the daily opening range for one index underlying."""
    u = (underlying or "").upper()
    if trade_date is None:
        trade_date = datetime.now(IST).date().isoformat()
    try:
        bars = fetch_yahoo_5m_bars(u)
    except Exception:
        bars = []
    or_info = compute_opening_range(bars, trade_date, start_hm=start_hm, end_hm=end_hm)
    if or_info:
        return or_info
    # Fallback for SENSEX: reuse bars accumulated from live Upstox WS ticks.
    if u == "SENSEX":
        try:
            from catalog.sensex_slhunt_reversal import _sensex_bars, _sensex_lock

            with _sensex_lock:
                ws_bars = list(_sensex_bars.get("bars") or [])
            return compute_opening_range(ws_bars, trade_date, start_hm=start_hm, end_hm=end_hm)
        except Exception:
            return None
    return None


def fetch_all_opening_ranges(
    underlyings: Iterable[str],
    trade_date: Optional[str] = None,
    start_hm: Tuple[int, int] = (9, 15),
    end_hm: Tuple[int, int] = (9, 45),
) -> Dict[str, Dict[str, object]]:
    """Compute opening ranges for all requested underlyings (best effort)."""
    if trade_date is None:
        trade_date = datetime.now(IST).date().isoformat()
    out: Dict[str, Dict[str, object]] = {}
    for raw_u in {str(u).upper() for u in underlyings if u}:
        or_info = fetch_opening_range(raw_u, trade_date=trade_date, start_hm=start_hm, end_hm=end_hm)
        if or_info:
            out[raw_u] = or_info
    return out
