from datetime import timedelta
from unittest.mock import AsyncMock

import pytest
from telegram.error import RetryAfter


async def test_cooldown_is_shared_persistent_and_expires(tmp_path):
    from telegram_safety import PersistentCooldown

    now = [1000.0]
    path = tmp_path / 'cooldown.json'
    limiter = PersistentCooldown(path, clock=lambda: now[0])
    callback = AsyncMock(side_effect=RetryAfter(timedelta(seconds=1766)))
    with pytest.raises(RetryAfter):
        await limiter.process_request(callback, (), {}, 'sendMessage', {}, None)
    callback.assert_awaited_once()
    restored = PersistentCooldown(path, clock=lambda: now[0])
    successful = AsyncMock(return_value=True)
    with pytest.raises(RetryAfter):
        await restored.process_request(successful, (), {}, 'sendPhoto', {}, None)
    successful.assert_not_awaited()
    async def advance(seconds):
        now[0] += seconds
    restored.sleep = advance
    assert await restored.process_request(successful, (), {}, 'getMe', {}, None)
    assert now[0] >= 2767
    assert await restored.process_request(successful, (), {}, 'deleteWebhook', {}, None)
    successful.reset_mock()
    now[0] += 1768
    assert await restored.process_request(successful, (), {}, 'sendMessage', {}, None)


async def test_alerts_are_plain_bounded_deduplicated_and_globally_spaced():
    from telegram_safety import AdminAlerts

    now = [1000.0]
    alerts = AdminAlerts(clock=lambda: now[0])
    sender = AsyncMock()
    text = '<secret & markup>' + '😀' * 5000
    assert await alerts.send(sender, 123, text)
    sent = sender.call_args.kwargs
    assert sent['parse_mode'] is None
    assert len(sent['text'].encode('utf-16-le')) // 2 <= 4000
    assert await alerts.send(sender, 123, text)
    assert await alerts.send(sender, 123, 'different failure')
    assert sender.await_count == 1
    now[0] += 61
    assert await alerts.send(sender, 123, text)
    assert sender.await_count == 1
    assert await alerts.send(sender, 123, 'different failure')
    assert sender.await_count == 2


async def test_retry_after_alert_is_not_sent_or_recursively_reported():
    from telegram_safety import AdminAlerts

    sender = AsyncMock()
    alerts = AdminAlerts()
    assert not await alerts.send(sender, 123, RetryAfter(900))
    sender.assert_not_awaited()


@pytest.mark.parametrize('error_name', ['NetworkError', 'Forbidden', 'BadRequest'])
async def test_failed_alert_attempts_are_globally_spaced_and_deduplicated(error_name):
    import telegram.error
    from telegram_safety import AdminAlerts

    now = [1000.0]
    alerts = AdminAlerts(clock=lambda: now[0])
    sender = AsyncMock(side_effect=getattr(telegram.error, error_name)('secret'))
    for number in range(100):
        try:
            await alerts.send(sender, 123, f'failure {number}')
        except telegram.error.TelegramError:
            pass
    assert sender.await_count == 1
    now[0] += 61
    await alerts.send(sender, 123, 'failure 0')
    assert sender.await_count == 1


@pytest.mark.parametrize('endpoint', ['getMe', 'deleteWebhook'])
async def test_bootstrap_retries_fresh_retry_after_and_concurrent_extension(tmp_path, endpoint):
    from telegram_safety import PersistentCooldown

    now = [1000.0]
    limiter = PersistentCooldown(tmp_path / 'cooldown.json', clock=lambda: now[0])
    sleeps = []
    async def advance(seconds):
        sleeps.append(seconds)
        now[0] += seconds
        if len(sleeps) == 1:
            limiter.record(RetryAfter(20))
    limiter.sleep = advance
    callback = AsyncMock(side_effect=[RetryAfter(10), 'initialized'])
    assert await limiter.process_request(callback, (), {}, endpoint, {}, None) == 'initialized'
    assert callback.await_count == 2
    assert sleeps == [11, 21]
    assert now[0] == 1032
