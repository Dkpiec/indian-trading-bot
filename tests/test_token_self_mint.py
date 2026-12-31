"""Tests for proactive Dhan token self-mint and structlog logging."""

from __future__ import annotations

import base64
import json
import os
import time
from types import SimpleNamespace
from unittest.mock import patch

from layers.brokers import token_self_mint as tsm


def _make_jwt(exp: int) -> str:
    h = base64.urlsafe_b64encode(json.dumps({"alg": "HS256"}).encode()).decode().rstrip("=")
    p = base64.urlsafe_b64encode(json.dumps({"exp": exp}).encode()).decode().rstrip("=")
    return f"{h}.{p}.sig"


def test_jwt_exp_parses_valid_and_invalid():
    assert tsm.jwt_exp(_make_jwt(1800000000)) == 1800000000
    assert tsm.jwt_exp("") == 0
    assert tsm.jwt_exp("not-a-jwt") == 0


def test_fresh_valid_token_does_not_mint():
    fresh = _make_jwt(int(time.time()) + 7200)
    with patch.dict(
        os.environ,
        {"DHAN_CLIENT_ID": "110", "DHAN_ACCESS_TOKEN": fresh, "DHAN_PIN": "123456", "DHAN_RENEW_TOKEN": "A" * 32},
        clear=False,
    ), patch.object(tsm, "check_token", return_value=True), patch.object(tsm, "mint_token") as mock_mint:
        assert tsm.renew_if_dead() == fresh
        mock_mint.assert_not_called()


def test_expiring_soon_token_proactively_renews_and_logs():
    soon = _make_jwt(int(time.time()) + 600)  # 10 min left <= 30 min buffer
    renewed = _make_jwt(int(time.time()) + 86400)
    holder = SimpleNamespace(_access_token=soon, _last_token_scan=99.0)
    events = []

    with patch.dict(
        os.environ,
        {"DHAN_CLIENT_ID": "110", "DHAN_ACCESS_TOKEN": soon, "DHAN_PIN": "123456", "DHAN_RENEW_TOKEN": "A" * 32},
        clear=False,
    ), patch.object(tsm, "check_token", return_value=True), patch.object(
        tsm, "mint_token", return_value=renewed
    ) as mock_mint, patch.object(tsm, "_emit", side_effect=lambda lvl, ev, **kw: events.append((lvl, ev, kw))):
        out = tsm.renew_if_dead(client_holder=holder)
        assert os.environ["DHAN_ACCESS_TOKEN"] == renewed

    assert out == renewed
    assert holder._access_token == renewed
    assert holder._last_token_scan == 0.0
    mock_mint.assert_called_once()
    assert any(ev == "Dhan token self-mint OK; swapped live" and kw["reason"] == "expiring_soon" for _, ev, kw in events)
    # Never log raw token, PIN, or seed
    rendered = json.dumps(events)
    assert renewed not in rendered and soon not in rendered and "123456" not in rendered and ("A" * 32) not in rendered


def test_expiring_soon_mint_failure_keeps_current_valid_token():
    soon = _make_jwt(int(time.time()) + 600)
    holder = SimpleNamespace(_access_token=soon, _last_token_scan=50.0)
    with patch.dict(
        os.environ,
        {"DHAN_CLIENT_ID": "110", "DHAN_ACCESS_TOKEN": soon, "DHAN_PIN": "123456", "DHAN_RENEW_TOKEN": "A" * 32},
        clear=False,
    ), patch.object(tsm, "check_token", return_value=True), patch.object(
        tsm, "mint_token", return_value=None
    ):
        assert tsm.renew_if_dead(client_holder=holder) == soon
        assert holder._access_token == soon
        assert holder._last_token_scan == 50.0


def test_dead_token_renews_and_swaps():
    dead = _make_jwt(int(time.time()) - 100)
    renewed = _make_jwt(int(time.time()) + 86400)
    holder = SimpleNamespace(_access_token=dead, _last_token_scan=10.0)
    with patch.dict(
        os.environ,
        {"DHAN_CLIENT_ID": "110", "DHAN_ACCESS_TOKEN": dead, "DHAN_PIN": "123456", "DHAN_RENEW_TOKEN": "A" * 32},
        clear=False,
    ), patch.object(tsm, "check_token", side_effect=[False, True]), patch.object(
        tsm, "mint_token", return_value=renewed
    ):
        assert tsm.renew_if_dead(client_holder=holder) == renewed
        assert holder._access_token == renewed
