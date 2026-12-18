from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from telegram.error import InvalidToken, RetryAfter

from tests.test_notifications import build_plugin


async def test_distinct_feedback_and_repeated_ordinary_strings_are_delivered():
    plugin, sender = build_plugin()
    await plugin.notify('Feedback from Alice: first report')
    await plugin.notify('Feedback from Bob: second report')
    await plugin.notify('Feedback from Alice: first report')
    assert len(sender.messages) == 3
    assert 'Alice: first report' in sender.messages[0][1]
    assert 'Bob: second report' in sender.messages[1][1]


async def test_error_alert_does_not_consume_feedback_delivery():
    plugin, sender = build_plugin()
    await plugin.notify(ValueError('private detail'))
    await plugin.notify('Feedback from Alice: first report')
    await plugin.notify('Feedback from Bob: second report')
    assert len(sender.messages) == 3


@pytest.mark.parametrize('retry_after', [10, timedelta(seconds=10)])
async def test_startup_notification_retry_after_waits_then_starts_without_resending(monkeypatch, retry_after):
    import main

    order = []
    app = MagicMock()
    app.updater.bot.send_message = AsyncMock(side_effect=RetryAfter(retry_after))
    app.initialize = AsyncMock(side_effect=lambda: order.append('initialize'))
    app.start = AsyncMock()
    app.updater.start_polling = AsyncMock()
    app.__aenter__ = AsyncMock(return_value=app)
    app.__aexit__ = AsyncMock(return_value=False)
    builder = MagicMock()
    builder.defaults.return_value = builder
    builder.token.return_value = builder
    builder.rate_limiter.return_value = builder
    builder.build.return_value = app
    monkeypatch.setattr(main.Application, 'builder', lambda: builder)
    web = MagicMock()
    web.run.return_value.serve = AsyncMock()
    monkeypatch.setattr(main, 'WebAppWrapper', lambda **kwargs: web)
    async def sleep(seconds):
        assert seconds >= 10
        order.append('wait')
    monkeypatch.setattr(main.asyncio, 'sleep', sleep)
    bot = main.TelegramBot()
    bot.load_plugins = AsyncMock()
    bot.shutdown = AsyncMock()
    await bot.run(SimpleNamespace(get=lambda *args: 123), '123456:fake-token')
    assert order == ['wait', 'initialize']
    app.updater.bot.send_message.assert_awaited_once()
    app.updater.start_polling.assert_awaited_once()
    bot.shutdown.assert_not_awaited()
    builder.rate_limiter.assert_not_called()


async def test_invalid_startup_token_still_aborts_without_polling(monkeypatch):
    import main

    app = MagicMock()
    app.updater.bot.send_message = AsyncMock(side_effect=InvalidToken('invalid test token'))
    app.initialize = AsyncMock()
    app.updater.start_polling = AsyncMock()
    builder = MagicMock()
    builder.defaults.return_value = builder
    builder.token.return_value = builder
    builder.rate_limiter.return_value = builder
    builder.build.return_value = app
    monkeypatch.setattr(main.Application, 'builder', lambda: builder)
    monkeypatch.setattr(main, 'WebAppWrapper', lambda **kwargs: None)
    bot = main.TelegramBot()
    bot.load_plugins = AsyncMock()
    bot.shutdown = AsyncMock()
    await bot.run(SimpleNamespace(get=lambda *args: 123), '123456:fake-token')
    app.initialize.assert_not_awaited()
    app.updater.start_polling.assert_not_awaited()
    bot.shutdown.assert_awaited_once()
