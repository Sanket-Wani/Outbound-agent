"""
core/infra/local.py — In-memory implementations of all three infrastructure interfaces.

These are the current single-process implementations, extracted from db_client.py
and job_manager.py and made to conform to the interfaces in core/interfaces.py.

No logic has changed — only reorganised to implement the ABCs.

When to use:
    Default when REDIS_URL is not set.
    Safe for development, staging, and production single-instance deployments.
    NOT safe across multiple processes / worker replicas.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Any

from core.interfaces import (
    LockManager, IdempotencyStore, JobQueue,
    LockTimeout, QueueFull,
    JOB_PENDING, JOB_DONE, JOB_FAILED,
)
from core.logger import get_logger

log = get_logger("infra.local")

_MAX_IDEMPOTENCY_KEYS = 10_000


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# LocalLockManager
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

class _LocalLockContext:
    """Context manager returned by LocalLockManager.lock()."""

    def __init__(self, asyncio_lock: asyncio.Lock, name: str, timeout: float) -> None:
        self._lock    = asyncio_lock
        self._name    = name
        self._timeout = timeout

    async def __aenter__(self) -> None:
        try:
            await asyncio.wait_for(self._lock.acquire(), timeout=self._timeout)
        except asyncio.TimeoutError:
            raise LockTimeout(self._name, self._timeout)

    async def __aexit__(self, *args: Any) -> None:
        if self._lock.locked():
            self._lock.release()


class LocalLockManager(LockManager):
    """
    asyncio.Lock-based mutual exclusion.
    Safe within a single asyncio event loop. NOT safe across processes.

    A separate asyncio.Lock is created per unique resource name and cached.
    """

    def __init__(self) -> None:
        self._locks: dict[str, asyncio.Lock] = {}

    def _get_lock(self, name: str) -> asyncio.Lock:
        if name not in self._locks:
            self._locks[name] = asyncio.Lock()
        return self._locks[name]

    def lock(self, name: str, *, timeout: float = 30.0) -> _LocalLockContext:
        return _LocalLockContext(self._get_lock(name), name, timeout)

    async def close(self) -> None:
        self._locks.clear()


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# LocalIdempotencyStore
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

class LocalIdempotencyStore(IdempotencyStore):
    """
    In-memory LRU idempotency store.
    Bounded at _MAX_IDEMPOTENCY_KEYS entries (oldest evicted first).
    TTL is ignored (in-memory — no expiry clock).
    NOT safe across processes.
    """

    def __init__(self) -> None:
        self._store: OrderedDict[str, Any] = OrderedDict()

    async def check_and_claim(self, key: str, ttl_seconds: int = IdempotencyStore.DEFAULT_TTL) -> bool:
        if key in self._store:
            self._store.move_to_end(key)
            return False
        self._store[key] = None   # placeholder while operation is in-progress
        self._store.move_to_end(key)
        self._evict()
        return True

    async def get_result(self, key: str) -> Any:
        return self._store.get(key)

    async def store_result(self, key: str, result: Any) -> None:
        if key in self._store:
            self._store[key] = result
            self._store.move_to_end(key)

    async def release(self, key: str) -> None:
        self._store.pop(key, None)

    def _evict(self) -> None:
        while len(self._store) > _MAX_IDEMPOTENCY_KEYS:
            self._store.popitem(last=False)

    async def close(self) -> None:
        self._store.clear()


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# LocalJobQueue
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

_MAX_JOB_HISTORY = 500


class LocalJobQueue(JobQueue):
    """
    asyncio.Queue-backed job queue with in-memory job store.

    Durability: none — jobs are lost on restart.
    Idempotency: in-memory dict keyed by idempotency_key.
    Backpressure: raises QueueFull when pending queue >= max_size.
    Crash recovery: no-op (recover_stale_jobs always returns 0).

    This is the extracted + interface-conforming version of the
    logic that was previously embedded in JobManager.
    """

    def __init__(self, max_size: int = 1000) -> None:
        self._max_size        = max_size
        self._queue: asyncio.Queue = asyncio.Queue()
        self._jobs: dict[str, Any]            = {}   # job_id → Job object
        self._processing: set[str]            = set() # job_ids currently being executed
        self._idempotency_index: dict[str, str] = {}  # idem_key → job_id

    @property
    def max_size(self) -> int:
        return self._max_size

    async def enqueue(self, job: Any) -> str:
        current = await self.size()

        # Backpressure checks
        if self._max_size > 0:
            fill_ratio = current / self._max_size
            if fill_ratio >= self.REJECT_THRESHOLD:
                raise QueueFull(current, self._max_size)
            if fill_ratio >= self.HIGH_WATERMARK:
                log.warning(
                    "queue.high_watermark",
                    current=current,
                    max_size=self._max_size,
                    fill_pct=round(fill_ratio * 100, 1),
                )

        # Idempotency dedup
        if job.idempotency_key and job.idempotency_key in self._idempotency_index:
            existing_id = self._idempotency_index[job.idempotency_key]
            existing    = self._jobs.get(existing_id)
            if existing and existing.status not in (JOB_FAILED,):
                log.info(
                    "queue.idempotent_skip",
                    job_type=job.type,
                    idem_key=job.idempotency_key,
                    existing_id=existing_id,
                )
                return existing_id

        self._jobs[job.id] = job
        if job.idempotency_key:
            self._idempotency_index[job.idempotency_key] = job.id

        await self._queue.put(job)
        log.info("queue.enqueued", job_id=job.id, job_type=job.type, queue_depth=current + 1)
        self._evict_old_jobs()
        return job.id

    async def dequeue(self, timeout: float = 1.0) -> Any | None:
        try:
            job = await asyncio.wait_for(self._queue.get(), timeout=timeout)
            self._processing.add(job.id)
            return job
        except asyncio.TimeoutError:
            return None
        except asyncio.CancelledError:
            return None

    async def ack(self, job_id: str) -> None:
        self._processing.discard(job_id)
        self._queue.task_done() if not self._queue.empty() else None
        log.debug("queue.ack", job_id=job_id)

    async def nack(self, job_id: str, error: str, retry_at: str) -> None:
        self._processing.discard(job_id)
        log.debug("queue.nack", job_id=job_id, error=error)

    async def save_job(self, job: Any) -> None:
        self._jobs[job.id] = job

    async def get_job(self, job_id: str) -> Any | None:
        return self._jobs.get(job_id)

    async def list_jobs(
        self,
        status: str | None = None,
        job_type: str | None = None,
        limit: int = 50,
    ) -> list[Any]:
        jobs = list(self._jobs.values())
        if status:
            jobs = [j for j in jobs if j.status == status]
        if job_type:
            jobs = [j for j in jobs if j.type == job_type]
        jobs.sort(key=lambda j: j.created_at, reverse=True)
        return jobs[:limit]

    async def size(self) -> int:
        return self._queue.qsize()

    async def recover_stale_jobs(self) -> int:
        """No-op for local backend — in-memory queue is empty on startup."""
        return 0

    async def close(self) -> None:
        self._jobs.clear()
        self._idempotency_index.clear()
        self._processing.clear()

    def _evict_old_jobs(self) -> None:
        if len(self._jobs) <= _MAX_JOB_HISTORY:
            return
        terminal = [j for j in self._jobs.values() if j.status in (JOB_DONE, JOB_FAILED)]
        terminal.sort(key=lambda j: j.created_at)
        to_remove = len(self._jobs) - _MAX_JOB_HISTORY
        for job in terminal[:to_remove]:
            self._jobs.pop(job.id, None)
            if job.idempotency_key:
                self._idempotency_index.pop(job.idempotency_key, None)
