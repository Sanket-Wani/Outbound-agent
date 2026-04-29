"""
services/error_log_service.py — Centralized error/event logging.

Changes from v1:
- log buffer capped at MAX_LOG_ENTRIES (1000) — oldest evicted first.
- log_event() added as a first-class structured log call (avoids overloading
  log_error("info", ...) for non-error events).
- All writes now go through the structured logger (core.logger) as well,
  so they appear in the JSON stream alongside other service logs.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from core.db_client import get_db
from core.logger import get_logger

log = get_logger("error-log-service")

MAX_LOG_ENTRIES = 1000


async def _trim_logs(db) -> None:
    """Keep only the most recent MAX_LOG_ENTRIES entries."""
    error_logs = await db.async_get_list("error_logs")
    if len(error_logs) > MAX_LOG_ENTRIES:
        # Sort newest-first, keep first MAX_LOG_ENTRIES
        sorted_logs = sorted(error_logs, key=lambda x: x["timestamp"], reverse=True)
        to_delete = sorted_logs[MAX_LOG_ENTRIES:]
        for entry in to_delete:
            await db.async_delete("error_logs", "id", entry["id"])


async def log_error(source: str, message: str, detail: str = "", level: str = "error") -> None:
    """
    Persist a log entry to in-memory store AND emit via structured logger.
    Never raises — used in fire-and-forget logging paths.
    """
    try:
        db = get_db()
        entry = {
            "id": str(uuid.uuid4()),
            "source": source,
            "level": level,
            "message": message[:500],
            "detail": detail[:2000],
            "timestamp": datetime.now().isoformat(),
        }
        await db.async_insert("error_logs", entry)
        # Offload trim to avoid blocking the hot path
        import asyncio
        asyncio.create_task(_trim_logs(db))

        # Mirror to structured logger so it appears in JSON stream
        _emit = getattr(log, level if level in ("debug", "info", "warning", "error", "critical") else "error")
        _emit(message[:200], source=source, detail=detail[:200] if detail else None)
    except Exception:
        pass   # logging must never crash the caller


async def log_event(source: str, event: str, detail: str = "", **kwargs) -> None:
    """
    Log a non-error structured event (info level).
    Preferred over log_error("info", ...) for clarity.
    """
    await log_error(source, event, detail, level="info")


async def get_errors(limit: int = 100) -> list:
    db = get_db()
    error_logs = await db.async_get_list("error_logs")
    sorted_logs = sorted(error_logs, key=lambda x: x["timestamp"], reverse=True)
    return sorted_logs[:limit]


async def get_logs(
    level: Optional[str] = None,
    source: Optional[str] = None,
    limit: int = 200,
) -> list:
    db = get_db()
    results = await db.async_get_list("error_logs")
    if level:
        results = [r for r in results if r["level"] == level]
    if source:
        results = [r for r in results if r["source"] == source]
    sorted_logs = sorted(results, key=lambda x: x["timestamp"], reverse=True)
    return sorted_logs[:limit]


async def clear_errors() -> None:
    db = get_db()
    error_logs = await db.async_get_list("error_logs")
    for log_entry in error_logs:
        if log_entry["id"] != "0":
            await db.async_delete("error_logs", "id", log_entry["id"])
    log.info("error_log.cleared")
