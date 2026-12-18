"""Restart-safe cooldown for outbound Bot API requests (not getUpdates).

Non-bootstrap API calls fail fast during a server-imposed cooldown. Only
idempotent bootstrap API calls are retried. This does not guard application
handler execution or blockchain effects, and never replays those handlers.
PTB manages polling retries separately; their deadlines are not persisted here.
"""
import asyncio
import hashlib
from collections import OrderedDict
import json
import math
import os
import time
from pathlib import Path

from telegram.error import RetryAfter
from telegram.ext import BaseRateLimiter


class PersistentCooldown(BaseRateLimiter):
    def __init__(self, path, *, clock=time.time):
        self.path = Path(path)
        self.clock = clock
        self.lock = asyncio.Lock()
        self.sleep = asyncio.sleep
        try:
            self.until = float(json.loads(self.path.read_text())['until'])
            if not math.isfinite(self.until) or self.until < 0:
                raise ValueError('Invalid Telegram cooldown deadline')
        except FileNotFoundError:
            self.until = 0.0

    async def initialize(self):
        pass

    async def shutdown(self):
        pass

    def record(self, error):
        duration = error.retry_after
        seconds = duration.total_seconds() if hasattr(duration, 'total_seconds') else duration
        self.until = max(self.until, self.clock() + float(seconds) + 1)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix('.tmp')
        with open(temporary, 'w', opener=lambda p, flags: os.open(p, flags, 0o600)) as stream:
            json.dump({'until': self.until}, stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, self.path)

    async def process_request(self, callback, args, kwargs, endpoint, data, rate_limit_args):
        # Only idempotent bootstrap calls may be retried. Ordinary calls
        # fail fast; application handlers and financial operations are not
        # guarded or replayed by this Bot API limiter.
        bootstrap = endpoint.lower() in {'getme', 'deletewebhook', 'getwebhookinfo'}
        while True:
            if bootstrap:
                while self.until > self.clock():
                    await self.sleep(self.until - self.clock())
            async with self.lock:
                remaining = self.until - self.clock()
                if remaining > 0:
                    if bootstrap:
                        continue  # Another request extended the deadline.
                    raise RetryAfter(math.ceil(remaining))
                try:
                    return await callback(*args, **kwargs)
                except RetryAfter as error:
                    self.record(error)
                    if not bootstrap:
                        raise


class AdminAlerts:
    """One bot-wide bounded deduplication cache, including string alerts."""

    def __init__(self, *, clock=time.monotonic):
        self.clock = clock
        self.lock = asyncio.Lock()
        self.last_attempt = float('-inf')
        self.seen = OrderedDict()

    async def send(self, sender, admin, message):
        if isinstance(message, RetryAfter):
            return False
        text = str(message)
        fingerprint = hashlib.sha256(text.encode()).hexdigest()
        async with self.lock:
            now = self.clock()
            if now - self.seen.get(fingerprint, float('-inf')) < 3600:
                return True  # Suppressed, not delivered.
            if now - self.last_attempt < 60:
                return True  # No queue/backlog of stale background alerts.
            # Bound UTF-16 units, not Python codepoints; use plain text so
            # truncation cannot create malformed HTML or split an entity.
            bounded = text.encode('utf-16-le')[:7900].decode('utf-16-le', errors='ignore')
            if bounded != text:
                bounded += '\n[truncated]'
            # Reserve the attempt before I/O, including failures/cancellation.
            # Failed delivery must not bypass either global or per-alert limits.
            self.last_attempt = now
            self.seen[fingerprint] = now
            while len(self.seen) > 256:
                self.seen.popitem(last=False)
            try:
                await sender(chat_id=admin, text=bounded, parse_mode=None)
            except RetryAfter:
                return False  # The bot-wide limiter has recorded the deadline.
            return True
