"""In-container Dhan token self-mint.

Reads DHAN_ACCESS_TOKEN / DHAN_CLIENT_ID / DHAN_PIN / DHAN_RENEW_TOKEN from
the process environment (no host disk files needed) and, when the current
token fails /v2/profile validation OR is within RENEW_BEFORE_EXPIRY_S of
expiry, proactively mints a fresh 24h token via auth.dhan.co TOTP+PIN and
swaps it into os.environ + the live DhanClient.

NEVER calls /v2/RenewToken with a dead token (it DH-901s and invalidates
the token it reads).
"""
import base64, hashlib, hmac, json, os, struct, time
import urllib.request, urllib.error, urllib.parse

try:
    import structlog

    log = structlog.get_logger()
except Exception:  # pragma: no cover - standalone CLI fallback
    log = None

BASE = "https://api.dhan.co/v2"
AUTH_BASE = "https://auth.dhan.co"
AT = "access" + chr(45) + "token"
RENEW_BEFORE_EXPIRY_S = 1800  # 30 minutes proactive renewal buffer


def _emit(level: str, event: str, **fields) -> None:
    if log is not None:
        getattr(log, level)(event, **fields)
    else:  # pragma: no cover
        extra = " ".join(f"{k}={v}" for k, v in fields.items())
        print(f"[token-self-mint {time.strftime('%H:%M:%S')}] {event} {extra}".strip(), flush=True)


def jwt_exp(token: str) -> int:
    """Decode the JWT exp claim without signature verification (0 on failure)."""
    try:
        parts = (token or "").split(".")
        if len(parts) < 2:
            return 0
        payload_b64 = parts[1] + "=" * (-len(parts[1]) % 4)
        payload = json.loads(base64.urlsafe_b64decode(payload_b64))
        return int(payload.get("exp") or 0)
    except Exception:
        return 0


def hotp(secret_b32, counter, digits=6):
    key = base64.b32decode(secret_b32 + "=" * (-len(secret_b32) % 8))
    h = hmac.new(key, struct.pack(">Q", counter), hashlib.sha1).digest()
    o = h[-1] & 0x0F
    code = (struct.unpack(">I", h[o:o + 4])[0] & 0x7FFFFFFF) % (10 ** digits)
    return "%0*d" % (digits, code)


def totp(secret_b32, t=None):
    return hotp(secret_b32, int((t or time.time()) // 30))


def check_token(token, cid):
    req = urllib.request.Request(
        BASE + "/profile",
        headers={AT: token or "", "dhanClientId": cid or ""},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status == 200
    except urllib.error.HTTPError:
        return False
    except Exception:
        return False


def mint_token(cid, pin, seed):
    rem = 30 - (time.time() % 30)
    if rem < 5:
        time.sleep(rem + 1)
    for offset in (0, -30, 30):
        code = totp(seed, time.time() + offset)
        q = urllib.parse.urlencode({"dhanClientId": cid, "pin": str(pin), "totp": code})
        req = urllib.request.Request(
            AUTH_BASE + "/app/generateAccessToken?" + q,
            data=b"", method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                body = json.loads(r.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as e:
            _emit("warning", "Dhan token self-mint HTTP error", status_code=e.code)
            continue
        except Exception as e:
            _emit("warning", "Dhan token self-mint request error", error=str(e)[:120])
            continue
        msg = str((body or {}).get("message", ""))
        low = msg.lower()
        if "once every" in low or "2 minutes" in low:
            _emit("warning", "Dhan token self-mint rate limited", message=msg[:120])
            return None
        if (body or {}).get("status") == "error" or "Invalid" in msg:
            continue
        tok = (body or {}).get("accessToken") or (body or {}).get("access_token")
        if tok:
            return tok
    return None


def renew_if_dead(client_holder=None, renew_before_s: int = RENEW_BEFORE_EXPIRY_S):
    """Validate the env token and proactively renew before expiry or on failure."""
    cid = os.environ.get("DHAN_CLIENT_ID", "")
    tok = os.environ.get("DHAN_ACCESS_TOKEN", "")
    exp = jwt_exp(tok)
    remaining_s = int(exp - time.time()) if exp > 0 else 0
    expiring_soon = exp > 0 and remaining_s <= renew_before_s
    is_valid = bool(cid and check_token(tok, cid))

    if is_valid and not expiring_soon:
        return tok

    reason = "expiring_soon" if (is_valid and expiring_soon) else "invalid"
    pin = os.environ.get("DHAN_PIN", "")
    seed = os.environ.get("DHAN_RENEW_TOKEN") or os.environ.get("DHAN_TOTP_SECRET")
    if not cid or not pin or not seed:
        _emit(
            "error",
            "Dhan token renewal skipped: missing env credentials",
            reason=reason,
            remaining_s=remaining_s if exp > 0 else None,
        )
        return tok

    _emit(
        "info",
        "Dhan token self-mint starting",
        reason=reason,
        remaining_s=remaining_s if exp > 0 else None,
    )
    new = mint_token(cid, pin, seed)
    if not new:
        _emit(
            "warning",
            "Dhan token self-mint failed; keeping current token",
            reason=reason,
            current_valid=is_valid,
            remaining_s=remaining_s if exp > 0 else None,
        )
        return tok
    if not check_token(new, cid):
        _emit(
            "warning",
            "Minted Dhan token failed validation; keeping current token",
            reason=reason,
            current_valid=is_valid,
        )
        return tok

    new_exp = jwt_exp(new)
    os.environ["DHAN_ACCESS_TOKEN"] = new
    if client_holder is not None and hasattr(client_holder, "_access_token"):
        client_holder._access_token = new
        client_holder._last_token_scan = 0.0
    _emit(
        "info",
        "Dhan token self-mint OK; swapped live",
        reason=reason,
        old_exp=exp or None,
        new_exp=new_exp or None,
        valid_for_h=round((new_exp - time.time()) / 3600.0, 2) if new_exp > 0 else None,
    )
    return new


def start_background_renewal(app_state_holder, interval_s=300):
    import threading

    def _loop():
        while True:
            try:
                cli = getattr(app_state_holder, "dhan_client", None)
                renew_if_dead(client_holder=cli)
            except Exception as e:
                _emit("error", "Dhan token self-mint loop error", error=str(e)[:200])
            time.sleep(interval_s)

    t = threading.Thread(target=_loop, name="dhan-token-self-mint", daemon=True)
    t.start()
    return t
