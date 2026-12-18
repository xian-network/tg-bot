"""Bound admin notifications; suppress storms only for explicit error alerts."""
import asyncio
import hashlib
import time
from collections import OrderedDict

from telegram.error import RetryAfter


class AdminAlerts:
    """Ordinary feedback is delivered; error attempts have bounded dedup state."""

    def __init__(self, *, clock=time.monotonic):
        self.clock = clock
        self.lock = asyncio.Lock()
        self.last_attempt = float('-inf')
        self.seen = OrderedDict()

    async def send(self, sender, admin, message, *, is_error=False):
        if isinstance(message, RetryAfter):
            return False
        text = str(message)
        # Bound UTF-16 units, not Python codepoints; plain text avoids malformed
        # HTML after truncation. Ordinary feedback shares only these safeguards.
        bounded = text.encode('utf-16-le')[:7900].decode('utf-16-le', errors='ignore')
        if bounded != text:
            bounded += '\n[truncated]'
        if not is_error:
            await sender(chat_id=admin, text=bounded, parse_mode=None)
            return True

        fingerprint = hashlib.sha256(text.encode()).hexdigest()
        async with self.lock:
            now = self.clock()
            if now - self.seen.get(fingerprint, float('-inf')) < 3600:
                return True  # Suppressed, not delivered.
            if now - self.last_attempt < 60:
                return True  # No queue/backlog of stale error alerts.
            # Reserve before I/O, including failures/cancellation, so failed
            # delivery cannot bypass either global or per-error attempt limits.
            self.last_attempt = now
            self.seen[fingerprint] = now
            while len(self.seen) > 256:
                self.seen.popitem(last=False)
            try:
                await sender(chat_id=admin, text=bounded, parse_mode=None)
            except RetryAfter:
                return False  # Never recursively report or resend this alert.
            return True
