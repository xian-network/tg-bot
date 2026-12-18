from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from telegram.error import RetryAfter
from plg.error.error import Error
from tests.test_notifications import build_plugin


async def test_error_handler_does_not_notify_for_retry_after():
    plugin = object.__new__(Error)
    plugin.notify = AsyncMock()
    plugin.log = MagicMock()
    plugin._cfg_global = SimpleNamespace(get=lambda *args: 123)
    context = SimpleNamespace(error=RetryAfter(1766), chat_data={}, user_data={}, bot=SimpleNamespace(send_message=AsyncMock()))
    await plugin.init_callback(None, context)
    plugin.notify.assert_not_awaited()
    context.bot.send_message.assert_not_awaited()


async def test_error_handler_omits_update_and_user_data():
    plugin = object.__new__(Error)
    plugin.notify = AsyncMock()
    plugin.log = MagicMock()
    plugin._cfg_global = SimpleNamespace(get=lambda *args: 123)
    context = SimpleNamespace(error=ValueError('private-key-secret'), chat_data={'key':'secret'}, user_data={'key':'secret'}, bot=SimpleNamespace(send_message=AsyncMock()))
    await plugin.init_callback('sensitive update', context)
    plugin.notify.assert_awaited_once()
    message = str(plugin.notify.call_args.args[0])
    assert 'ValueError' in message
    assert 'secret' not in message
    assert 'sensitive' not in message


async def test_plugin_notifications_bound_and_disable_markup():
    plugin, _ = build_plugin()
    sender = AsyncMock()
    plugin._tgb.bot.updater.bot.send_message = sender
    await plugin.notify('😀<b>' * 5000)
    await plugin.notify('😀<b>' * 5000)
    assert sender.await_count == 1
    assert sender.call_args.kwargs['parse_mode'] is None
    assert len(sender.call_args.kwargs['text'].encode('utf-16-le')) // 2 <= 4000


async def test_generic_notification_errors_are_type_only_and_failures_log_once():
    from telegram.error import NetworkError
    plugin, _ = build_plugin()
    plugin.log = MagicMock()
    sender = AsyncMock(side_effect=NetworkError('private-token-in-url'))
    plugin._tgb.bot.updater.bot.send_message = sender
    for _ in range(100):
        await plugin.notify(ValueError('private-token-in-url'))
    assert sender.await_count == 1
    assert 'private-token-in-url' not in str(sender.call_args)
    assert 'ValueError' in str(sender.call_args)
    assert plugin.log.error.call_count == 1
    assert plugin.log.warning.call_count == 0
    assert 'private-token-in-url' not in str(plugin.log.mock_calls)


async def test_application_installs_persistent_global_gate(monkeypatch, tmp_path):
    import main
    from telegram_safety import PersistentCooldown

    monkeypatch.chdir(tmp_path)
    bot = main.TelegramBot()
    bot.load_plugins = AsyncMock(side_effect=RuntimeError('stop before network'))
    bot.shutdown = AsyncMock()
    monkeypatch.setattr(main, 'WebAppWrapper', lambda **kwargs: None)
    await bot.run(SimpleNamespace(get=lambda *args: None), '123456:fake-token')
    assert isinstance(bot.bot.bot.rate_limiter, PersistentCooldown)
