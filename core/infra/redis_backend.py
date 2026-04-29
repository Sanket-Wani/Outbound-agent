"""
core/infra/redis_backend.py — Redis-backed implementations of all three interfaces.

Dependencies:
    pip install redis[asyncio]   (redis-py >= 5.0 with built-in asyncio support)

All three implementations share a single Redis connection pool injected at construction.
Use infra_factory.py to obtain instances — do not instantiate directly.

Key namespace convention:
    outbound:lock:{name}             — distributed lock (LockManager)
    outbound:idem:{key}              — idempotency entry (IdempotencyStore)
    outbound:queue                   — pending job list (FIFO, LPUSH/BRPOP)
    outbound:processing              — in-flight job list (crash recovery)
    outbound:job:{id}                — job state hash (JobQueue)
    outbound:job-idem:{idem_key}     — enqueue idempotency (JobQueue)

Lua scripts are used where atomic read-modify-write is required.
All scripts are registered at startup via redis.register_script().
"""

from __future__ import annotations

import json
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

from core.interfaces import (
    LockManager, IdempotencyStore, JobQueue,
    LockTimeout, QueueFull, StoreUnavailable,
    JOB_PENDING, JOB_RUNNING, JOB_DONE, JOB_FAILED, JOB_RETRYING,
)
from core.logger import get_logger

log = get_logger("infra.redis")

# ── Lua scripts ────────────────────────────────────────────────────────────────

# Atomically release a lock only if the caller still owns it.
# Prevents a slow process from releasing a lock acquired by a faster one.
_LUA_UNLOCK = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
else
    return 0
end
"""

# Atomically pop from queue and push to processing in one step.
# Prevents the window between RPOP and LPUSH where a crash loses the job.
_LUA_DEQUEUE = """
local job = redis.call('rpop', KEYS[1])
if job then
    redis.call('lpush', KEYS[2], job)
    return job
end
return nil
"""

# Atomically remove a job from the processing list (ack / nack).
_LUA_REMOVE_FROM_PROCESSING = """
return redis.call('lrem', KEYS[1], 1, ARGV[1])
"""

# Key prefixes
_PFX            = "outbound:"
_LOCK_PFX       = _PFX + "lock:"
_IDEM_PFX       = _PFX + "idem:"
_QUEUE_KEY      = _PFX + "queue"
_PROC_KEY       = _PFX + "processing"
_JOB_PFX        = _PFX + "job:"
_JOB_IDEM_PFX   = _PFX + "job-idem:"

_LOCK_DEFAULT_TTL_MS    = 30_000    # 30 seconds
_JOB_TTL_SECONDS        = 7 * 86_400  # 7 days


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# RedisLockManager
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

class _RedisLockContext:
    """Context manager for a single Redis distributed lock acquisition."""

    def __init__(self, redis, name: str, timeout: float) -> None:
        self._redis   = redis
        self._name    = name
        self._timeout = timeout
        self._token   = str(uuid.uuid4())
        self._key     = _LOCK_PFX + name
        self._unlock  = None   # registered script

    async def __aenter__(self) -> None:
        import asyncio
        deadline = asyncio.get_event_loop().time() + self._timeout
        ttl_ms = int(self._timeout * 1000)
        self._unlock = self._redis.register_script(_LUA_UNLOCK)

        poll_interval = 0.05   # 50ms spin
        while True:
            acquired = await self._redis.set(
                self._key, self._token, nx=True, px=ttl_ms
            )
            if acquired:
                log.debug("redis_lock.acquired", resource=self._name, token=self._token)
                return
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining <= 0:
                raise LockTimeout(self._name, self._timeout)
            import asyncio as _asyncio
            await _asyncio.sleep(min(poll_interval, remaining))
            poll_interval = min(poll_interval * 1.5, 0.5)   # adaptive backoff up to 500ms

    async def __aexit__(self, *args: Any) -> None:
        try:
            await self._unlock(keys=[self._key], args=[self._token])
            log.debug("redis_lock.released", resource=self._name)
        except Exception as exc:
            log.warning("redis_lock.release_failed", resource=self._name, error=str(exc))


class RedisLockManager(LockManager):
    """
    Redis SETNX distributed lock.

    Properties:
    - Crash-safe: TTL auto-expires stale locks
    - Token-guarded: Lua script prevents releasing another holder's lock
    - Adaptive spin polling: starts at 50ms, backs off to 500ms max

    For multi-node Redlock (≥ 3 Redis instances), replace _RedisLockContext
    with the 'redlock-py' or 'aioredlock' library. The LockManager ABC remains.
    """

    def __init__(self, redis_url: str) -> None:
        import redis.asyncio as aioredis
        self._redis = aioredis.from_url(redis_url, decode_responses=True)
        log.info("redis_lock_manager.init", redis_url=redis_url.split("@")[-1])

    def lock(self, name: str, *, timeout: float = 30.0) -> _RedisLockContext:
        return _RedisLockContext(self._redis, name, timeout)

    async def close(self) -> None:
        await self._redis.aclose()


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# RedisIdempotencyStore
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

class RedisIdempotencyStore(IdempotencyStore):
    """
    Redis SET NX idempotency store.

    State machine per key:
        "pending"      → claimed, operation in-progress
        JSON-string    → operation succeeded, result stored
        (missing)      → key expired or released (retry allowed)

    All keys have a TTL so they auto-expire. This prevents unlimited growth
    and means the store is eventually consistent (old keys disappear naturally).

    Atomic operations:
        check_and_claim → SET key "pending" NX EX ttl   (NX = only if not exists)
        store_result    → SET key {json} EX ttl          (unconditional overwrite)
        release         → DEL key                        (allow retry on failure)
    """

    def __init__(self, redis_url: str) -> None:
        import redis.asyncio as aioredis
        self._redis = aioredis.from_url(redis_url, decode_responses=True)
        log.info("redis_idempotency_store.init", redis_url=redis_url.split("@")[-1])

    def _key(self, k: str) -> str:
        return _IDEM_PFX + k

    async def check_and_claim(self, key: str, ttl_seconds: int = IdempotencyStore.DEFAULT_TTL) -> bool:
        result = await self._redis.set(self._key(key), "pending", nx=True, ex=ttl_seconds)
        claimed = result is not None   # SET NX returns None if key already existed
        log.debug("idempotency.check", key=key, claimed=claimed)
        return claimed

    async def get_result(self, key: str) -> Any:
        raw = await self._redis.get(self._key(key))
        if raw is None or raw == "pending":
            return None
        try:
            return json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            return raw

    async def store_result(self, key: str, result: Any, ttl_seconds: int = IdempotencyStore.DEFAULT_TTL) -> None:
        await self._redis.set(
            self._key(key),
            json.dumps(result, default=str),
            ex=ttl_seconds,
        )
        log.debug("idempotency.stored", key=key)

    async def release(self, key: str) -> None:
        await self._redis.delete(self._key(key))
        log.debug("idempotency.released", key=key)

    async def close(self) -> None:
        await self._redis.aclose()


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# RedisJobQueue
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

class RedisJobQueue(JobQueue):
    """
    Redis-backed durable job queue.

    Data layout:
        outbound:queue             LIST  — pending job IDs (FIFO: LPUSH + BRPOP)
        outbound:processing        LIST  — in-flight job IDs (crash recovery ledger)
        outbound:job:{id}          HASH  — full job state
        outbound:job-idem:{key}    STRING — enqueue idempotency (NX EX)

    Durability:
        Jobs are written to HASH before being pushed to the queue.
        Dequeue atomically moves the job ID from `queue` to `processing` (Lua).
        Crash recovery (recover_stale_jobs) moves `processing` entries back to `queue`.

    Backpressure:
        enqueue() checks LLEN(outbound:queue) and raises QueueFull at max_size.
        High-watermark warning logged at 80%.

    Multi-worker safety:
        Two workers calling BRPOP simultaneously each get a different job.
        No job is ever delivered to two workers simultaneously (BRPOP is atomic).

    Job TTL:
        7 days — after this, job hashes auto-expire.
        The queue and processing lists are not TTL'd (they're cleared by ack/nack).
    """

    def __init__(self, redis_url: str, max_size: int = 1000) -> None:
        import redis.asyncio as aioredis
        self._redis    = aioredis.from_url(redis_url, decode_responses=True)
        self._max_size = max_size
        # Register Lua scripts
        self._dequeue_script = self._redis.register_script(_LUA_DEQUEUE)
        self._remove_proc    = self._redis.register_script(_LUA_REMOVE_FROM_PROCESSING)
        log.info("redis_job_queue.init", redis_url=redis_url.split("@")[-1], max_size=max_size)

    @property
    def max_size(self) -> int:
        return self._max_size

    # ── Helpers ───────────────────────────────────────────────────────────────

    def _job_key(self, job_id: str) -> str:
        return _JOB_PFX + job_id

    def _idem_key(self, idem_key: str) -> str:
        return _JOB_IDEM_PFX + idem_key

    def _job_to_hash(self, job: Any) -> dict:
        d = job.to_dict()
        return {k: json.dumps(v, default=str) if not isinstance(v, str) else v
                for k, v in d.items() if v is not None}

    async def _hash_to_job(self, job_id: str) -> Any | None:
        """Load a job from its Redis HASH and reconstruct the dataclass."""
        data = await self._redis.hgetall(self._job_key(job_id))
        if not data:
            return None
        # Late import to avoid circular import
        from core.job_manager import Job
        return Job(
            id              = data["id"],
            type            = data["type"],
            payload         = json.loads(data.get("payload", "{}")),
            idempotency_key = data.get("idempotency_key") or None,
            status          = data.get("status", JOB_PENDING),
            retries         = int(data.get("retries", 0)),
            max_retries     = int(data.get("max_retries", 3)),
            created_at      = data.get("created_at", ""),
            started_at      = data.get("started_at") or None,
            finished_at     = data.get("finished_at") or None,
            error           = data.get("error") or None,
        )

    # ── JobQueue interface ────────────────────────────────────────────────────

    async def enqueue(self, job: Any) -> None:
        # Backpressure
        current = await self.size()
        if self._max_size > 0:
            fill = current / self._max_size
            if fill >= self.REJECT_THRESHOLD:
                raise QueueFull(current, self._max_size)
            if fill >= self.HIGH_WATERMARK:
                log.warning("queue.high_watermark", current=current, max_size=self._max_size,
                            fill_pct=round(fill * 100, 1))

        # Enqueue idempotency — prevent two workers from enqueueing the same job
        if job.idempotency_key:
            idem_k = self._idem_key(job.idempotency_key)
            claimed = await self._redis.set(idem_k, job.id, nx=True, ex=86_400)
            if not claimed:
                existing_id = await self._redis.get(idem_k)
                log.info("queue.idempotent_skip", idem_key=job.idempotency_key, existing_id=existing_id)
                return

        # Persist job state first — then push to queue
        # (if the push crashes, the job hash exists for crash recovery)
        await self._redis.hmset(self._job_key(job.id), self._job_to_hash(job))
        await self._redis.expire(self._job_key(job.id), _JOB_TTL_SECONDS)

        # Push job ID to pending list (LPUSH for FIFO with BRPOP from the right)
        await self._redis.lpush(_QUEUE_KEY, job.id)

        log.info("queue.enqueued", job_id=job.id, job_type=job.type, depth=current + 1)

    async def dequeue(self, timeout: float = 1.0) -> Any | None:
        # Atomically pop from queue and push to processing (Lua)
        result = await self._dequeue_script(
            keys=[_QUEUE_KEY, _PROC_KEY],
            args=[],
        )
        if result is None:
            # If Lua returned nothing, try BRPOP with timeout (blocking pop)
            pair = await self._redis.brpop(_QUEUE_KEY, timeout=int(timeout))
            if pair is None:
                return None
            _, job_id = pair
            await self._redis.lpush(_PROC_KEY, job_id)
        else:
            job_id = result

        job = await self._hash_to_job(job_id)
        if job is None:
            log.error("queue.dequeue_missing_job", job_id=job_id)
            await self._remove_proc(keys=[_PROC_KEY], args=[job_id])
            return None

        log.debug("queue.dequeued", job_id=job_id)
        return job

    async def ack(self, job_id: str) -> None:
        await self._remove_proc(keys=[_PROC_KEY], args=[job_id])
        log.debug("queue.ack", job_id=job_id)

    async def nack(self, job_id: str, error: str, retry_at: str) -> None:
        await self._remove_proc(keys=[_PROC_KEY], args=[job_id])
        log.debug("queue.nack", job_id=job_id, error=error)

    async def save_job(self, job: Any) -> None:
        await self._redis.hmset(self._job_key(job.id), self._job_to_hash(job))
        await self._redis.expire(self._job_key(job.id), _JOB_TTL_SECONDS)

    async def get_job(self, job_id: str) -> Any | None:
        return await self._hash_to_job(job_id)

    async def list_jobs(
        self,
        status: str | None = None,
        job_type: str | None = None,
        limit: int = 50,
    ) -> list[Any]:
        # Scan all job hashes — acceptable for dashboard queries (not hot path)
        cursor = 0
        jobs   = []
        pattern = _JOB_PFX + "*"
        while True:
            cursor, keys = await self._redis.scan(cursor, match=pattern, count=100)
            for k in keys:
                job_id = k[len(_JOB_PFX):]
                job    = await self._hash_to_job(job_id)
                if job is None:
                    continue
                if status and job.status != status:
                    continue
                if job_type and job.type != job_type:
                    continue
                jobs.append(job)
            if cursor == 0:
                break

        jobs.sort(key=lambda j: j.created_at, reverse=True)
        return jobs[:limit]

    async def size(self) -> int:
        return await self._redis.llen(_QUEUE_KEY)

    async def recover_stale_jobs(self) -> int:
        """
        Crash recovery: any job IDs left in the processing list are from a
        previous worker that died without calling ack() or nack().
        Re-enqueue them at the front of the pending queue.
        """
        stale_ids = await self._redis.lrange(_PROC_KEY, 0, -1)
        if not stale_ids:
            return 0

        recovered = 0
        for job_id in stale_ids:
            job = await self._hash_to_job(job_id)
            if job is None:
                await self._remove_proc(keys=[_PROC_KEY], args=[job_id])
                continue
            job.retries += 1
            job.status   = JOB_PENDING
            await self.save_job(job)
            # Remove from processing, push back to queue
            await self._remove_proc(keys=[_PROC_KEY], args=[job_id])
            await self._redis.lpush(_QUEUE_KEY, job_id)
            recovered += 1
            log.warning("queue.recovered_stale_job", job_id=job_id, retries=job.retries)

        if recovered:
            log.info("queue.recovery_complete", recovered=recovered)
        return recovered

    async def close(self) -> None:
        await self._redis.aclose()
