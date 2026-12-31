"""Ensure the registered broker refresh path has a single implementation."""
import ast
from pathlib import Path


def test_only_registered_broker_refresh_implementation_remains():
    source = (Path(__file__).resolve().parents[1] / 'layers/telegram/commands.py').read_text()
    tree = ast.parse(source)
    names = [node.name for node in tree.body if isinstance(node, ast.AsyncFunctionDef)]
    assert 'cmd_refresh_token' not in names
    assert names.count('cmd_refresh_token_async') == 1
    assert names.count('_run_refresh_in_background') == 1
    assert '"refreshtoken": cmd_refresh_token_async' in source
    assert (
        "asyncio.create_task(_run_refresh_in_background(broker, creds, query, bot_mgr=bot_mgr))"
        in source
    )


def test_run_refresh_in_background_reloads_dhan_token():
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from layers.telegram.commands import _run_refresh_in_background

    exps = iter([1000, 2000])

    class _FakeDhan:
        _access_token = "tok"

        def _jwt_exp(self, _tok):
            return next(exps)

        def _maybe_reload_token(self, force=False):
            assert force is True

    query = SimpleNamespace(edit_message_text=AsyncMock())
    bot_mgr = SimpleNamespace(_app_state_dhan_client=_FakeDhan())
    asyncio.run(_run_refresh_in_background("dhan", {}, query, bot_mgr=bot_mgr))
    query.edit_message_text.assert_awaited_once()
    assert "hot-reloaded" in query.edit_message_text.call_args.args[0]

    # No dhan client -> clean error message, no NameError
    query2 = SimpleNamespace(edit_message_text=AsyncMock())
    asyncio.run(_run_refresh_in_background("dhan", {}, query2, bot_mgr=None))
    query2.edit_message_text.assert_awaited_once()
    assert "not initialized" in query2.edit_message_text.call_args.args[0]
