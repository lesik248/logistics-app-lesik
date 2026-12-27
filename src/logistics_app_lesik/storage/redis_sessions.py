import json
from typing import Any, Protocol

import redis.asyncio as redis

class SessionStore(Protocol):
    async def create(self, session_id: str) -> None: ...
    async def exists(self, session_id: str) -> bool: ...
    async def append_prediction(self, session_id: str, item: dict[str, Any]) -> bool: ...
    async def get_history(self, session_id: str) -> list[dict[str, Any]] | None: ...
    async def delete(self, session_id: str) -> bool: ...


class RedisSessionStore:
    def __init__(
        self,
        client: redis.Redis,
        ttl_sec: int = 1800,
        limit: int = 10,
    ) -> None:
        self._client = client
        self._ttl_sec = ttl_sec
        self._limit = limit

    @staticmethod
    def _meta_key(session_id: str) -> str:
        return f"session:{session_id}:meta"

    @staticmethod
    def _items_key(session_id: str) -> str:
        return f"session:{session_id}:items"

    async def create(self, session_id: str) -> None:
        meta_key = self._meta_key(session_id)
        items_key = self._items_key(session_id)

        pipe = self._client.pipeline()
        pipe.set(meta_key, json.dumps({"active": True}), ex=self._ttl_sec)
        pipe.delete(items_key)
        await pipe.execute()

    async def exists(self, session_id: str) -> bool:
        return bool(await self._client.exists(self._meta_key(session_id)))

    async def append_prediction(self, session_id: str, item: dict[str, Any]) -> bool:
        meta_key = self._meta_key(session_id)
        items_key = self._items_key(session_id)

        if not await self._client.exists(meta_key):
            return False

        payload = json.dumps(item, ensure_ascii=False)
        pipe = self._client.pipeline()
        pipe.rpush(items_key, payload)
        pipe.ltrim(items_key, -self._limit, -1)
        pipe.expire(meta_key, self._ttl_sec)
        pipe.expire(items_key, self._ttl_sec)
        await pipe.execute()
        return True

    async def get_history(self, session_id: str) -> list[dict[str, Any]] | None:
        meta_key = self._meta_key(session_id)
        items_key = self._items_key(session_id)

        if not await self._client.exists(meta_key):
            return None

        pipe = self._client.pipeline()
        pipe.expire(meta_key, self._ttl_sec)
        pipe.expire(items_key, self._ttl_sec)
        pipe.lrange(items_key, 0, -1)
        _, _, raw_items = await pipe.execute()

        return [json.loads(raw) for raw in raw_items]

    async def delete(self, session_id: str) -> bool:
        deleted = await self._client.delete(
            self._meta_key(session_id),
            self._items_key(session_id),
        )
        return deleted > 0
