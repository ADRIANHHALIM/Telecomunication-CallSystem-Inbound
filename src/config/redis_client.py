"""Helper Redis client untuk webhook pub/sub."""

import redis.asyncio as redis

from config.settings import REDIS_DB, REDIS_HOST, REDIS_PASSWORD, REDIS_PORT

_pool: redis.ConnectionPool | None = None


def get_redis() -> redis.Redis:
    """Kembalikan instance Redis (connection pool di-share)."""
    global _pool
    if _pool is None:
        _pool = redis.ConnectionPool(
            host=REDIS_HOST,
            port=REDIS_PORT,
            db=REDIS_DB,
            password=REDIS_PASSWORD or None,
            decode_responses=True,
        )
    return redis.Redis(connection_pool=_pool)


async def close_redis() -> None:
    global _pool
    if _pool is not None:
        await _pool.disconnect()
        _pool = None