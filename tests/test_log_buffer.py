"""Tests for the in-memory log ring buffer behind GET /api/v1/logs.

Coolify's logs API returns only the entrypoint tail for the ITB app, so the
ring buffer installed by core.main._install_log_buffer() is the only runtime
log visibility an operator has.
"""

from __future__ import annotations

import structlog


def test_log_buffer_captures_structlog_records():
    from core.main import _install_log_buffer

    class _State:
        pass

    class _App:
        state = _State()

    app = _App()
    _install_log_buffer(app, maxlen=50)
    try:
        structlog.get_logger("test").warning("hello buffer", code="ETEST")
        assert app.state.log_buffer, "no record captured"
        line = list(app.state.log_buffer)[-1]
        assert "hello buffer" in line and "code=ETEST" in line
    finally:
        # Restore the default structlog chain so other tests are unaffected.
        structlog.reset_defaults()


def test_log_buffer_is_bounded():
    from core.main import _install_log_buffer

    class _State:
        pass

    class _App:
        state = _State()

    app = _App()
    _install_log_buffer(app, maxlen=5)
    try:
        lg = structlog.get_logger("test")
        for i in range(20):
            lg.info("line", n=i)
        assert len(app.state.log_buffer) == 5
        assert "n=19" in list(app.state.log_buffer)[-1]
    finally:
        structlog.reset_defaults()
