from unittest.mock import AsyncMock

import pytest
from telegram.error import RetryAfter


async def test_error_alerts_are_plain_bounded_deduplicated_and_globally_spaced():
    from telegram_safety import AdminAlerts

    now = [1000.0]
    alerts = AdminAlerts(clock=lambda: now[0])
    sender = AsyncMock()
    text = '<secret & markup>' + '😀' * 5000
    assert await alerts.send(sender, 123, text, is_error=True)
    sent = sender.call_args.kwargs
    assert sent['parse_mode'] is None
    assert len(sent['text'].encode('utf-16-le')) // 2 <= 4000
    assert await alerts.send(sender, 123, text, is_error=True)
    assert await alerts.send(sender, 123, 'different failure', is_error=True)
    assert sender.await_count == 1
    now[0] += 61
    assert await alerts.send(sender, 123, text, is_error=True)
    assert sender.await_count == 1
    assert await alerts.send(sender, 123, 'different failure', is_error=True)
    assert sender.await_count == 2


async def test_retry_after_alert_is_not_sent_or_recursively_reported():
    from telegram_safety import AdminAlerts

    sender = AsyncMock()
    alerts = AdminAlerts()
    assert not await alerts.send(sender, 123, RetryAfter(900), is_error=True)
    sender.assert_not_awaited()


@pytest.mark.parametrize('error_name', ['NetworkError', 'Forbidden', 'BadRequest'])
async def test_failed_error_alert_attempts_are_globally_spaced_and_deduplicated(error_name):
    import telegram.error
    from telegram_safety import AdminAlerts

    now = [1000.0]
    alerts = AdminAlerts(clock=lambda: now[0])
    sender = AsyncMock(side_effect=getattr(telegram.error, error_name)('secret'))
    for number in range(100):
        try:
            await alerts.send(sender, 123, f'failure {number}', is_error=True)
        except telegram.error.TelegramError:
            pass
    assert sender.await_count == 1
    now[0] += 61
    await alerts.send(sender, 123, 'failure 0', is_error=True)
    assert sender.await_count == 1
