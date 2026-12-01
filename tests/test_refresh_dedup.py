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
    assert 'asyncio.create_task(_run_refresh_in_background(broker, creds, query))' in source
