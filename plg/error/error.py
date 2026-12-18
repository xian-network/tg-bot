import traceback
from pathlib import Path

from telegram.error import RetryAfter
from telegram.ext import ContextTypes
from plugin import TGBFPlugin


class Error(TGBFPlugin):
    async def init(self):
        self.tgb.bot.add_error_handler(self.init_callback)

    async def init_callback(self, update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Never turn throttling or private update data into another Telegram alert."""
        if isinstance(context.error, RetryAfter):
            return  # Never turn flood control into another Telegram request.
        frames = traceback.extract_tb(context.error.__traceback__)
        origin = frames[-1] if frames else None
        location = (
            f'{Path(origin.filename).name}:{origin.lineno} in {origin.name}'
            if origin else 'unavailable'
        )
        message = f'Update failed: {type(context.error).__name__}; origin={location}'
        self.log.error(message)
        await self.notify(message, is_error=True)
