"""
core/interfaces.py — Abstract base classes for all infrastructure primitives.

These three protocols are the seam between business logic and infrastructure.
Swap the backend (Local → Redis → Celery) by changing only infra_factory.py.

Hierarchy:
    LockManager      — distributed mutual exclusion
    IdempotencyStore — distributed deduplication with TTL
    JobQueue         — durable, backpressure-aware task queue

Rule: Services never import from infra_factory or concrete backends directly.
      They only see get_db() and get_job_manager(), which internally hold
      implementations of these interfaces.
"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# Exceptions
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

class LockTimeout(Exception):
    """Raised when a distributed lock could not be acquired within timeout."""
    def __init__(self, resource: str, timeout: float) -> None:
        self.resource = resource
        self.timeout  = timeout
        super().__init__(f"Could not acquire lock '{resource}' within {timeout}s")


class QueueFull(Exception):
    """Raised when the job queue is at capacity and cannot accept more work."""
    def __init__(self, current: int, max_size: int) -> None:
        self.current  = current
        self.max_size = max_size
        super().__init__(f"Job queue full ({current}/{max_size}). Try again later.")


class StoreUnavailable(Exception):
    """Raised when the idempotency store backend is unreachable."""


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# LockManager
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

class LockManager(ABC):
    """
    Distributed mutual-exclusion primitive.

    Usage (in services / db_client — via _LockProxy):
        async with lock_manager.lock("appointment", timeout=30.0):
            # only one coroutine / process holds this at a time
            ...

    Implementations must be safe across:
        - concurrent asyncio tasks (Local)
        - multiple processes on one machine (Redis single-node)
        - multiple machines (Redis Redlock / etcd)

    Raises LockTimeout if the lock cannot be acquired within `timeout` seconds.
    """

    @abstractmethod
    def lock(self, name: str, *, timeout: float = 30.0) -> "AsyncContextManagerLock":
        """
        Return an async context manager that acquires/releases the named lock.

        The returned object must support:
            async with lock_manager.lock("foo"):
                ...
        """

    @abstractmethod
    async def close(self) -> None:
        """Release any backend connections held by this manager."""


class AsyncContextManagerLock(ABC):
    """Protocol for the object returned by LockManager.lock()."""
    @abstractmethod
    async def __aenter__(self) -> None: ...
    @abstractmethod
    async def __aexit__(self, *args: Any) -> None: ...


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# IdempotencyStore
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

class IdempotencyStore(ABC):
    """
    Distributed deduplication store with TTL.

    Workflow:
        if await store.check_and_claim(key):
            try:
                result = do_work()
                await store.store_result(key, result)
            except:
                await store.release(key)   # allow retry
                raise
        else:
            return await store.get_result(key)

    All keys expire after `ttl_seconds` — prevents unbounded growth.
    Default TTL: 86400s (24 hours). Long enough to deduplicate retries;
    short enough to not be a memory/storage leak.

    Implementations must provide atomic check-and-set semantics:
        Local:  OrderedDict (single-process safe)
        Redis:  SET key "pending" NX EX ttl  (atomic across processes)
    """

    DEFAULT_TTL = 86_400  # 24 hours

    @abstractmethod
    async def check_and_claim(self, key: str, ttl_seconds: int = DEFAULT_TTL) -> bool:
        """
        Atomically claim *key*.
        Returns True  → first claim, caller should proceed.
        Returns False → key already exists, caller should skip / return cached result.
        """

    @abstractmethod
    async def get_result(self, key: str) -> Any:
        """Return the result stored for this key, or None if not yet stored."""

    @abstractmethod
    async def store_result(self, key: str, result: Any) -> None:
        """Persist the operation result for idempotent repeaters to retrieve."""

    @abstractmethod
    async def release(self, key: str) -> None:
        """
        Delete a key so the operation can be retried.
        Call this when the operation fails after claiming — otherwise the
        key stays in "pending" state and all future attempts see a false duplicate.
        """

    @abstractmethod
    async def close(self) -> None:
        """Release backend connections."""


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# Job model (shared between JobQueue and JobManager)
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

# Status constants — imported from here to keep them canonical
JOB_PENDING  = "pending"
JOB_RUNNING  = "running"
JOB_DONE     = "done"
JOB_FAILED   = "failed"
JOB_RETRYING = "retrying"


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# JobQueue
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

class JobQueue(ABC):
    """
    Durable, backpressure-aware async job queue.

    Worker lifecycle:
        job = await queue.dequeue(timeout=1.0)
        if job is None:
            continue   # queue was empty
        try:
            execute(job)
            await queue.ack(job.id)
        except:
            await queue.nack(job.id, error, retry_at)

    Durability contract:
        After enqueue() returns, the job is committed to durable storage.
        A crash between dequeue() and ack() leaves the job in the "processing"
        ledger. On next startup, recover_stale_jobs() re-enqueues them.

    Backpressure:
        enqueue() raises QueueFull when size() >= max_size.
        Callers should return 503 to clients with Retry-After header.
    """

    # Backpressure thresholds (fraction of max_size)
    HIGH_WATERMARK = 0.80   # emit warning log above this
    REJECT_THRESHOLD = 1.00 # raise QueueFull at or above this

    @property
    @abstractmethod
    def max_size(self) -> int:
        """Maximum number of pending jobs. 0 = unlimited."""

    @abstractmethod
    async def enqueue(self, job: Any) -> str:
        """
        Persist and queue a job.
        Raises QueueFull if at capacity.
        Returns the job.id, or the existing job_id if skipped via idempotency.
        """

    @abstractmethod
    async def dequeue(self, timeout: float = 1.0) -> Any | None:
        """
        Pop the next pending job, move it to the processing ledger.
        Returns None on timeout (no work available).
        The job is NOT committed as done until ack() is called.
        """

    @abstractmethod
    async def ack(self, job_id: str) -> None:
        """
        Mark job as successfully completed.
        Removes it from the processing ledger.
        """

    @abstractmethod
    async def nack(self, job_id: str, error: str, retry_at: str) -> None:
        """
        Mark job as failed for this attempt.
        Removes it from the processing ledger.
        The caller is responsible for re-enqueuing if retries remain.
        """

    @abstractmethod
    async def save_job(self, job: Any) -> None:
        """Persist updated job state (status, retries, timestamps, error)."""

    @abstractmethod
    async def get_job(self, job_id: str) -> Any | None:
        """Retrieve a job by ID. Returns None if not found."""

    @abstractmethod
    async def list_jobs(
        self,
        status: str | None = None,
        job_type: str | None = None,
        limit: int = 50,
    ) -> list[Any]:
        """List jobs with optional filters."""

    @abstractmethod
    async def size(self) -> int:
        """Number of jobs currently waiting in the pending queue."""

    @abstractmethod
    async def recover_stale_jobs(self) -> int:
        """
        On startup: find jobs stuck in 'processing' (crashed workers)
        and re-enqueue them. Returns the count of recovered jobs.
        Local backend: no-op (returns 0).
        Redis backend: scans processing list.
        """

    @abstractmethod
    async def close(self) -> None:
        """Release backend connections."""
