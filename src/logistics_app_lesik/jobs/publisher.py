from __future__ import annotations

import json
from typing import Any

import aio_pika
from aio_pika import DeliveryMode, Message


class RabbitMqPublisher:
    def __init__(self, *, url: str, chunk_queue: str, dead_letter_queue: str) -> None:
        self._url = url
        self._chunk_queue = chunk_queue
        self._dead_letter_queue = dead_letter_queue
        self._connection: aio_pika.abc.AbstractRobustConnection | None = None
        self._channel: aio_pika.abc.AbstractChannel | None = None

    async def connect(self) -> None:
        self._connection = await aio_pika.connect_robust(self._url)
        self._channel = await self._connection.channel()
        for queue in (self._chunk_queue, self._dead_letter_queue):
            await self._channel.declare_queue(queue, durable=True)

    async def close(self) -> None:
        if self._connection is not None and not self._connection.is_closed:
            await self._connection.close()

    async def publish_chunk(self, payload: dict[str, Any]) -> None:
        await self._publish(self._chunk_queue, payload)

    async def publish_dead_letter(self, payload: dict[str, Any]) -> None:
        await self._publish(self._dead_letter_queue, payload)

    async def _publish(self, queue: str, payload: dict[str, Any]) -> None:
        if self._channel is None:
            raise RuntimeError("RabbitMqPublisher is not connected")
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        message = Message(body=body, delivery_mode=DeliveryMode.PERSISTENT)
        await self._channel.default_exchange.publish(message, routing_key=queue)
