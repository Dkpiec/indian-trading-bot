from pathlib import Path


def test_dhan_client_does_not_log_token_fragments():
    text = Path('layers/brokers/dhan_client.py').read_text()
    assert 'token_prefix=' not in text
    assert 'old_prefix=' not in text


def test_telegram_debug_handler_does_not_log_message_content():
    text = Path('layers/telegram/commands.py').read_text()
    debug = text.split('async def _debug_catch_all', 1)[1].split('app.add_handler', 1)[0]
    assert 'update.message.text' not in debug
    assert 'text=' not in debug
