"""Dhan securityId resolution from the public scrip master CSV.

Why this exists
---------------
Orders sent to Dhan need a numeric ``securityId`` per contract. The engine used
to get it from Dhan's ``/v2/option-chain`` REST endpoint, which is a Data-API
surface: with the account's data plan inactive (``/v2/profile`` ->
``"dataPlan":"Deactive"``) that endpoint cannot resolve anything, so every
entry was deferred with "security_id unresolved".

The scrip master is a *free, static* file (https://images.dhan.co/api-data/
api-scrip-master.csv) that lists every contract with its securityId, expiry,
strike and option type. It is metadata, not market data — market data in this
app comes from the Upstox WS feed only.

The file is ~28 MB; it is cached on disk for CACHE_MAX_AGE_H hours and parsed
into an in-process index keyed by (underlying, expiry, strike, option_type).
"""

from __future__ import annotations

import csv
import datetime
import os
import time
import urllib.request
from typing import Dict, List, Optional, Tuple

SCRIP_URL = "https://images.dhan.co/api-data/api-scrip-master.csv"
CACHE_MAX_AGE_H = 12

# (underlying, expiry_iso, strike_float, option_type) -> (security_id, symbol, lot)
Index = Dict[Tuple[str, str, float, str], Tuple[str, str, int]]

_index: Optional[Index] = None
_lot_by_sid: Optional[Dict[str, int]] = None
_lot_by_underlying: Optional[Dict[str, int]] = None
_expiries: Optional[Dict[Tuple[str, str], List[str]]] = None
_loaded_at: float = 0.0


def _cache_path() -> str:
    cache_dir = os.environ.get("ITB_CACHE_DIR") or "/tmp"
    return os.path.join(cache_dir, "dhan_scrip_master.csv")


def _download(path: str) -> str:
    fresh = (
        os.path.exists(path)
        and os.path.getsize(path) > 1_000_000
        and (time.time() - os.path.getmtime(path)) < CACHE_MAX_AGE_H * 3600
    )
    if fresh:
        return path
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    req = urllib.request.Request(SCRIP_URL, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=120) as resp, open(tmp, "wb") as fh:
        fh.write(resp.read())
    if os.path.getsize(tmp) < 1_000_000:
        raise RuntimeError(f"scrip master download too small: {os.path.getsize(tmp)} bytes")
    os.replace(tmp, path)
    return path


def _parse_date(value: str) -> str:
    """'2027-01-05 14:30:00' -> '2027-01-05'."""
    return (value or "").strip()[:10]


def _ensure_loaded(force: bool = False) -> bool:
    global _index, _lot_by_sid, _lot_by_underlying, _expiries, _loaded_at
    now = time.time()
    if not force and _index and (now - _loaded_at) < 3600:
        return True
    try:
        path = _download(_cache_path())
    except Exception:
        return _index is not None
    idx: Index = {}
    lot_by_sid: Dict[str, int] = {}
    lot_by_underlying: Dict[str, int] = {}
    expiries: Dict[Tuple[str, str], List[str]] = {}
    try:
        with open(path, newline="", encoding="utf-8", errors="replace") as fh:
            for row in csv.DictReader(fh):
                if (row.get("SEM_INSTRUMENT_NAME") or "") != "OPTIDX":
                    continue
                if (row.get("SEM_EXM_EXCH_ID") or "") not in ("NSE", "BSE"):
                    continue
                opt_type = (row.get("SEM_OPTION_TYPE") or "").upper()
                if opt_type not in ("CE", "PE"):
                    continue
                symbol = (row.get("SEM_TRADING_SYMBOL") or "").strip().upper()
                underlying = symbol.split("-")[0]
                expiry = _parse_date(row.get("SEM_EXPIRY_DATE") or "")
                if not underlying or not expiry:
                    continue
                try:
                    strike = float(row.get("SEM_STRIKE_PRICE") or 0)
                    lot = int(float(row.get("SEM_LOT_UNITS") or 0))
                except ValueError:
                    continue
                sec_id = (row.get("SEM_SMST_SECURITY_ID") or "").strip()
                if not sec_id or strike <= 0:
                    continue
                idx[(underlying, expiry, strike, opt_type)] = (sec_id, symbol, lot)
                if lot > 0:
                    lot_by_sid[sec_id] = lot
                    lot_by_underlying.setdefault(underlying, lot)
                expiries.setdefault((underlying, opt_type), set()).add(expiry)
    except OSError:
        return _index is not None
    _index = idx
    _lot_by_sid = lot_by_sid
    _lot_by_underlying = lot_by_underlying
    _expiries = {k: sorted(v) for k, v in expiries.items()}
    _loaded_at = now
    return True


def expiries(underlying: str, option_type: str) -> List[str]:
    """Sorted ISO expiries available for (underlying, CE/PE)."""
    if not _ensure_loaded():
        return []
    return list((_expiries or {}).get((underlying.upper(), option_type.upper()), []))


def lookup(
    underlying: str, expiry_iso: str, strike: float, option_type: str
) -> Optional[Dict[str, object]]:
    """Exact contract lookup -> {security_id, symbol, lot, expiry, strike}.

    Returns None when the exact contract is absent (caller decides whether to
    fall back to a neighbouring expiry).
    """
    if not _ensure_loaded():
        return None
    key = (underlying.upper(), str(expiry_iso)[:10], round(float(strike), 2), option_type.upper())
    hit = (_index or {}).get(key)
    if not hit:
        return None
    sec_id, symbol, lot = hit
    return {
        "security_id": sec_id,
        "symbol": symbol,
        "lot": lot,
        "expiry": key[1],
        "strike": key[2],
    }


def nearest_expiry(underlying: str, option_type: str, target_iso: str, max_days: int = 10) -> Optional[str]:
    """Closest available expiry to target_iso (for cross-venue expiry drift)."""
    target = datetime.date.fromisoformat(str(target_iso)[:10])
    best = None
    for iso in expiries(underlying, option_type):
        d = abs((datetime.date.fromisoformat(iso) - target).days)
        if d <= max_days and (best is None or d < best[0]):
            best = (d, iso)
    return best[1] if best else None


def security_id(
    underlying: str, expiry_iso: str, strike: float, option_type: str
) -> Optional[str]:
    """Dhan securityId for (underlying, expiry, strike, option_type).

    Tries the exact expiry, then a nearby expiry (same venue contract list can
    drift a day between Upstox and Dhan feeds).
    """
    hit = lookup(underlying, expiry_iso, strike, option_type)
    if hit:
        return str(hit["security_id"])
    alt = nearest_expiry(underlying, option_type, expiry_iso)
    if alt:
        hit = lookup(underlying, alt, strike, option_type)
        if hit:
            return str(hit["security_id"])
    return None


def lot_size_for(security_id: str, underlying: str = "") -> int:
    """Return contract lot size from Dhan scrip master (0 if unknown)."""
    if not _ensure_loaded():
        return 0
    if security_id and _lot_by_sid:
        hit = _lot_by_sid.get(str(security_id).strip())
        if hit and hit > 0:
            return int(hit)
    if underlying and _lot_by_underlying:
        hit = _lot_by_underlying.get(underlying.upper())
        if hit and hit > 0:
            return int(hit)
    return 0
