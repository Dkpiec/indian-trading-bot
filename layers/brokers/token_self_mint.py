"""In-container Dhan token self-mint.

Reads DHAN_ACCESS_TOKEN / DHAN_CLIENT_ID / DHAN_PIN / DHAN_RENEW_TOKEN from
the process environment (no host disk files needed) and, when the current
token fails /v2/profile validation, mints a fresh 24h token via
auth.dhan.co TOTP+PIN and swaps it into os.environ + the live DhanClient.

NEVER calls /v2/RenewToken with a dead token (it DH-901s and invalidates
the token it reads).
"""
import base64, hashlib, hmac, json, os, struct, time
import urllib.request, urllib.error, urllib.parse

BASE = "https://api.dhan.co/v2"
AUTH_BASE = "https://auth.dhan.co"
AT = "access" + chr(45) + "token"


def _log(msg):
    print("[token-self-mint %s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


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
            _log("mint HTTP %s" % e.code)
            continue
        except Exception as e:
            _log("mint error: %s" % str(e)[:120])
            continue
        msg = str((body or {}).get("message", ""))
        low = msg.lower()
        if "once every" in low or "2 minutes" in low:
            _log("rate limited: %s" % msg[:120])
            return None
        if (body or {}).get("status") == "error" or "Invalid" in msg:
            continue
        tok = (body or {}).get("accessToken") or (body or {}).get("access_token")
        if tok:
            return tok
    return None


def renew_if_dead(client_holder=None):
    cid = os.environ.get("DHAN_CLIENT_ID", "")
    tok = os.environ.get("DHAN_ACCESS_TOKEN", "")
    if cid and check_token(tok, cid):
        return tok
    pin = os.environ.get("DHAN_PIN", "")
    seed = os.environ.get("DHAN_RENEW_TOKEN") or os.environ.get("DHAN_TOTP_SECRET")
    if not cid or not pin or not seed:
        _log("token invalid but DHAN_PIN/DHAN_RENEW_TOKEN missing in env; cannot self-mint")
        return tok
    _log("env token invalid; attempting TOTP+PIN self-mint")
    new = mint_token(cid, pin, seed)
    if not new:
        _log("self-mint failed (rate limit or rejection)")
        return tok
    if not check_token(new, cid):
        _log("minted token failed validation; keeping old token")
        return tok
    os.environ["DHAN_ACCESS_TOKEN"] = new
    if client_holder is not None and hasattr(client_holder, "_access_token"):
        client_holder._access_token = new
        client_holder._last_token_scan = 0.0
    _log("self-mint OK; token swapped live (env + DhanClient)")
    return new


def start_background_renewal(app_state_holder, interval_s=600):
    import threading

    def _loop():
        while True:
            try:
                cli = getattr(app_state_holder, "dhan_client", None)
                renew_if_dead(client_holder=cli)
            except Exception as e:
                _log("loop error: %s" % str(e)[:200])
            time.sleep(interval_s)

    t = threading.Thread(target=_loop, name="dhan-token-self-mint", daemon=True)
    t.start()
    return t
