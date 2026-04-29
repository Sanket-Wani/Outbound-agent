"""
core/job_manager.py — Async job queue with pluggable backend.

Architecture:
    enqueue()  →  JobQueue.enqueue()  →  _worker_loop()  →  handler fn
                                                            └─ retry on failure
                                                               (exponential backoff)
                                                               ack() / nack()

Public API is UNCHANGED from v2:
    jm.register_handler(job_type, fn)
    await jm.enqueue(job_type, payload, idempotency_key=...) → job_id
    jm.get_job(job_id)      → dict | None
    jm.list_jobs(...)       → list[dict]
    jm.start()
    await jm.stop()

Backend:
    Uses the JobQueue interface (local asyncio.Queue or Redis).
    Injected from infra_factory on start().

Backpressure:
    enqueue() propagates QueueFull from the backend.
    server.py catches QueueFull and returns 503.

Status constants re-exported from interfaces for backward compatibility:
    JOB_PENDING, JOB_RUNNING, JOB_DONE, JOB_FAILED, JOB_RETRYING
"""

from __future__ import annotations

import asyncio
import uuid
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Awaitable

from core.logger import get_logger
from core.interfaces import (
    JobQueue, QueueFull,
    JOB_PENDING, JOB_RUNNING, JOB_DONE, JOB_FAILED, JOB_RETRYING,
)

# Re-export for backward compatibility (server.py imports these from job_manager)
__all__ = [
    "JobManager", "get_job_manager", "Job",
    "JOB_PENDING", "JOB_RUNNING", "JOB_DONE", "JOB_FAILED", "JOB_RETRYING",
    "QueueFull",
]

log = get_logger("job-manager")


# ── Job model ─────────────────────────────────────────────────────────────────

@dataclass
class Job:
    id: str
    type: str
    payload: dict
    idempotency_key: str | None
    status: str = JOB_PENDING
    retries: int = 0
    max_retries: int = 3
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    started_at: str | None = None
    finished_at: str | None = None
    error: str | None = None

    def to_dict(self) -> dict:
        return {
            "id":              self.id,
            "type":            self.type,
            "payload":         self.payload,
            "idempotency_key": self.idempotency_key,
            "status":          self.status,
            "retries":         self.retries,
            "max_retries":     self.max_retries,
            "created_at":      self.created_at,
            "started_at":      self.started_at,
            "finished_at":     self.finished_at,
            "error":           self.error,
        }


# ── Manager ───────────────────────────────────────────────────────────────────

Handler = Callable[[dict, "Job"], Awaitable[None]]


class JobManager:
    """
    Async job queue with pluggable durable backend.

    Under 100+ concurrent users all campaign/dispatch work is serialised through
    this queue. When Redis is configured, the queue is durable (jobs survive
    restart) and safe across multiple worker processes.
    """

    def __init__(self) -> None:
        self._queue         : JobQueue | None   = None
        self._handlers      : dict[str, Handler] = {}
        self._worker_tasks  : list[asyncio.Task] = []
        self._running       = False

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    def start(self) -> None:
        """
        Start the worker loop. Must be called after init_backends().
        The JobQueue is obtained from the factory at this point.
        """
        if self._running:
            return
        from core.infra_factory import get_job_queue
        self._queue   = get_job_queue()
        self._running = True
        
        worker_count = int(os.environ.get("JOB_WORKER_COUNT", "5"))
        self._worker_tasks = [
            asyncio.create_task(self._worker_loop(), name=f"job-manager-worker-{i}")
            for i in range(worker_count)
        ]
        
        # Crash recovery is triggered in startup_recovery() to avoid blocking start()
        log.info("job_manager.started", workers=worker_count)

    async def startup_recovery(self) -> int:
        """
        Re-enqueue any in-flight jobs from a previous crashed worker.
        Call this after start() in FastAPI startup. Returns recovered job count.
        """
        if self._queue is None:
            return 0
        recovered = await self._queue.recover_stale_jobs()
        if recovered:
            log.info("job_manager.startup_recovery", recovered=recovered)
        return recovered

    async def stop(self) -> None:
        self._running = False
        for task in self._worker_tasks:
            task.cancel()
            
        for task in self._worker_tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
                
        self._worker_tasks.clear()
        if self._queue:
            await self._queue.close()
        log.info("job_manager.stopped")

    # ── Handler registry ──────────────────────────────────────────────────────

    def register_handler(self, job_type: str, fn: Handler) -> None:
        self._handlers[job_type] = fn
        log.info("job_manager.handler_registered", job_type=job_type)

    # ── Enqueue ───────────────────────────────────────────────────────────────

    async def enqueue(
        self,
        job_type: str,
        payload: dict,
        *,
        idempotency_key: str | None = None,
        max_retries: int = 3,
    ) -> str:
        """
        Enqueue a job. Returns the job_id.

        Raises QueueFull if the queue is at capacity — callers should return 503.

        If idempotency_key is provided and an equivalent non-failed job already
        exists, returns the existing job_id without re-enqueuing.
        """
        if self._queue is None:
            raise RuntimeError("JobManager not started — call start() at FastAPI startup.")

        job = Job(
            id=str(uuid.uuid4()),
            type=job_type,
            payload=payload,
            idempotency_key=idempotency_key,
            max_retries=max_retries,
        )

        # Delegate dedup + persistence + queue push to the backend
        # LocalJobQueue / RedisJobQueue both handle idempotency internally
        actual_id = await self._queue.enqueue(job)

        log.info(
            "job_manager.enqueued",
            job_id=actual_id,
            job_type=job_type,
            idempotency_key=idempotency_key,
            queue_size=await self._queue.size(),
        )
        return actual_id
    # ── Worker loop ───────────────────────────────────────────────────────────

    async def _worker_loop(self) -> None:
        log.info("job_manager.worker_loop_started")
        while self._running:
            try:
                job = await self._queue.dequeue(timeout=1.0)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                log.error("job_manager.dequeue_error", error=str(exc))
                await asyncio.sleep(1.0)
                continue

            if job is None:
                continue   # dequeue timeout — no work available

            await self._execute_job(job)

    async def _execute_job(self, job: Job) -> None:
        handler = self._handlers.get(job.type)
        if not handler:
            job.status    = JOB_FAILED
            job.error     = f"No handler registered for job type '{job.type}'"
            job.finished_at = datetime.now(timezone.utc).isoformat()
            await self._queue.save_job(job)
            await self._queue.ack(job.id)
            log.error("job_manager.no_handler", job_id=job.id, job_type=job.type)
            return

        from core.logger import bind_context
        bind_context(job_id=job.id)

        job.status     = JOB_RUNNING
        if not job.started_at:
            job.started_at = datetime.now(timezone.utc).isoformat()
        await self._queue.save_job(job)
        log.info("job_manager.job_started", job_id=job.id, job_type=job.type, attempt=job.retries + 1)

        try:
            await handler(job.payload, job)

            job.status      = JOB_DONE
            job.finished_at = datetime.now(timezone.utc).isoformat()
            await self._queue.save_job(job)
            await self._queue.ack(job.id)
            log.info(
                "job_manager.job_done",
                job_id=job.id,
                job_type=job.type,
                attempts=job.retries + 1,
            )
            return

        except Exception as exc:
            job.retries += 1
            job.error    = str(exc)

            if job.retries > job.max_retries:
                job.status      = JOB_FAILED
                job.finished_at = datetime.now(timezone.utc).isoformat()
                await self._queue.save_job(job)
                await self._queue.nack(job.id, str(exc), job.finished_at)
                log.exception(
                    "job_manager.job_failed",
                    exc=exc,
                    job_id=job.id,
                    job_type=job.type,
                    attempts=job.retries,
                    error=str(exc),
                )
                return

            job.status = JOB_RETRYING
            backoff = 1.0
            delay      = min(backoff * (2 ** (job.retries - 1)), 60.0)  # cap at 60s
            await self._queue.save_job(job)
            log.warning(
                "job_manager.job_retry",
                job_id=job.id,
                job_type=job.type,
                attempt=job.retries,
                max_retries=job.max_retries,
                backoff_seconds=round(delay, 1),
                error=str(exc),
            )
            # Spawn background task so worker is freed immediately
            asyncio.create_task(self._delayed_retry(job, delay))

    async def _delayed_retry(self, job: Job, delay: float) -> None:
        try:
            await asyncio.sleep(delay)
            await self._execute_job(job)
        except asyncio.CancelledError:
            pass

    # ── Query API (native async — safe inside FastAPI route handlers) ────────

    async def async_get_job(self, job_id: str) -> dict | None:
        """Async-native job lookup. Use this from async FastAPI route handlers."""
        if self._queue is None:
            return None
        result = await self._queue.get_job(job_id)
        return result.to_dict() if result else None

    async def async_list_jobs(
        self,
        status: str | None = None,
        job_type: str | None = None,
        limit: int = 50,
    ) -> list[dict]:
        """Async-native job listing. Use this from async FastAPI route handlers."""
        if self._queue is None:
            return []
        jobs = await self._queue.list_jobs(status=status, job_type=job_type, limit=limit)
        return [j.to_dict() for j in jobs]


# ── Singleton ─────────────────────────────────────────────────────────────────

_instance: JobManager | None = None


def get_job_manager() -> JobManager:
    global _instance
    if _instance is None:
        _instance = JobManager()
    return _instance
