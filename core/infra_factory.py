"""
core/infra_factory.py — Environment-driven infrastructure backend selection.

Configuration:
    REDIS_URL          → enables Redis backend for all three primitives
                         e.g. "redis://localhost:6379/0"
                              "redis://:password@host:6379/0"
                              "rediss://host:6380/0"  (TLS)

    JOB_QUEUE_MAX_SIZE → maximum pending jobs before QueueFull is raised (default 1000)
                         Set to 0 for unlimited (not recommended in production).

    INFRA_BACKEND      → override: "local" | "redis" (optional; normally auto-detected)

Zero-downtime switchover:
    1. Deploy code with REDIS_URL unset → local backend, no behaviour change.
    2. Start Redis, set REDIS_URL, restart app → Redis backend activated.
    3. Scale to N workers — all share the same Redis.

Graceful fallback:
    If REDIS_URL is set but Redis is unreachable at startup, the factory falls
    back to the local backend and emits a WARNING log. The app continues working
    in single-process mode until Redis becomes available (next restart).

Singletons:
    Backends are instantiated once per process. Re-use the same connection pool.
    Call close() on each during FastAPI shutdown.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from core.logger import get_logger
from core.interfaces import LockManager, IdempotencyStore, JobQueue

log = get_logger("infra-factory")

# ── Singletons ────────────────────────────────────────────────────────────────
_lock_manager      : LockManager       | None = None
_idempotency_store : IdempotencyStore  | None = None
_job_queue         : JobQueue          | None = None


def _use_redis(redis_url: str, override: str) -> bool:
    if override == "local":
        return False
    if override == "redis":
        return True
    return bool(redis_url)


async def _redis_reachable(url: str) -> bool:
    """Quick PING to verify Redis is up before committing to the Redis backend."""
    try:
        import redis.asyncio as aioredis
        client = aioredis.from_url(url, socket_connect_timeout=2)
        await client.ping()
        await client.aclose()
        return True
    except Exception as exc:
        log.warning("infra_factory.redis_unreachable", url=url.split("@")[-1], error=str(exc))
        return False


async def init_backends() -> None:
    """
    Initialise all three backends. Call this once from FastAPI startup.
    Must be called inside an async context (event loop must be running).
    """
    global _lock_manager, _idempotency_store, _job_queue

    redis_url = os.getenv("REDIS_URL", "")
    max_size = int(os.getenv("JOB_QUEUE_MAX_SIZE", "1000"))
    override = os.getenv("INFRA_BACKEND", "").lower()

    if _use_redis(redis_url, override) and await _redis_reachable(redis_url):
        log.info("infra_factory.backend_selected", backend="redis", redis_url=redis_url.split("@")[-1])
        from core.infra.redis_backend import RedisLockManager, RedisIdempotencyStore, RedisJobQueue
        _lock_manager      = RedisLockManager(redis_url)
        _idempotency_store = RedisIdempotencyStore(redis_url)
        _job_queue         = RedisJobQueue(redis_url, max_size=max_size)
    else:
        if _use_redis(redis_url, override):
            log.warning("infra_factory.fallback_to_local",
                        reason="Redis unreachable",
                        redis_url=redis_url.split("@")[-1] if redis_url else "not set")
        else:
            log.info("infra_factory.backend_selected", backend="local")
        from core.infra.local import LocalLockManager, LocalIdempotencyStore, LocalJobQueue
        _lock_manager      = LocalLockManager()
        _idempotency_store = LocalIdempotencyStore()
        _job_queue         = LocalJobQueue(max_size=max_size)


async def close_backends() -> None:
    """Close all backend connections. Call from FastAPI shutdown."""
    global _lock_manager, _idempotency_store, _job_queue
    for backend in (_lock_manager, _idempotency_store, _job_queue):
        if backend is not None:
            try:
                await backend.close()
            except Exception as exc:
                log.warning("infra_factory.close_error", error=str(exc))
    _lock_manager = _idempotency_store = _job_queue = None
    log.info("infra_factory.backends_closed")


# ── Accessors ─────────────────────────────────────────────────────────────────

def get_lock_manager() -> LockManager:
    if _lock_manager is None:
        raise RuntimeError("Backends not initialised — call await init_backends() at startup.")
    return _lock_manager


def get_idempotency_store() -> IdempotencyStore:
    if _idempotency_store is None:
        raise RuntimeError("Backends not initialised — call await init_backends() at startup.")
    return _idempotency_store


def get_job_queue() -> JobQueue:
    if _job_queue is None:
        raise RuntimeError("Backends not initialised — call await init_backends() at startup.")
    return _job_queue
