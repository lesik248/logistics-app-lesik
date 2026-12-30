from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import aio_pika
from aio_pika.abc import AbstractIncomingMessage

logger = logging.getLogger(__name__)


class RabbitMqChunkConsumer:
    """Адаптер потребления порций из RabbitMQ с ручным подтверждением."""

    def __init__(self, *, url: str, queue: str, prefetch: int) -> None:
        self._url = url
        self._queue = queue
        self._prefetch = prefetch

    async def consume(self, handler: Callable[[dict[str, Any]], Awaitable[None]]) -> None:
        connection = await aio_pika.connect_robust(self._url)
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=self._prefetch)
        queue = await channel.declare_queue(self._queue, durable=True)
        await queue.consume(self._make_callback(handler))
        await asyncio.Future()  # бесконечное потребление

    @staticmethod
    def _make_callback(
        handler: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> Callable[[AbstractIncomingMessage], Awaitable[None]]:
        async def on_message(message: AbstractIncomingMessage) -> None:
            payload = json.loads(message.body.decode("utf-8"))
            try:
                await handler(payload)
            except Exception:
                # Ретраи и DLQ — ответственность обработчика; это страховка от багов.
                logger.exception(
                    "chunk_handler_unexpected_error",
                    extra={"payload": payload},
                )
            finally:
                # Подтверждение только после сохранения результатов.
                await message.ack()

        return on_message
