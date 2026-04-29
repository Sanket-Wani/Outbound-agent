"""
core/logger.py — Structured JSON logger for OutboundAI.

Usage:
    from core.logger import get_logger
    log = get_logger("my-service")
    log.info("booking.attempt", phone="+91...", date="2024-01-01")

Every call produces a single JSON line:
    {"ts": "2024-...", "level": "INFO", "source": "my-service",
     "event": "booking.attempt", "phone": "+91...", "request_id": "...", "job_id": null}

Context vars (request_id, job_id) are set per-request via bind():
    from core.logger import bind_context
    bind_context(request_id="abc123")
"""

from __future__ import annotations

import json
import logging
import sys
import traceback
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any

# ── Context vars (propagated through asyncio tasks automatically) ─────────────
_request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)
_job_id_var: ContextVar[str | None] = ContextVar("job_id", default=None)


def bind_context(*, request_id: str | None = None, job_id: str | None = None) -> None:
    """Bind tracing context for the current async task."""
    if request_id is not None:
        _request_id_var.set(request_id)
    if job_id is not None:
        _job_id_var.set(job_id)


def get_context() -> dict:
    return {
        "request_id": _request_id_var.get(),
        "job_id": _job_id_var.get(),
    }


# ── JSON log handler ──────────────────────────────────────────────────────────

class _JSONHandler(logging.Handler):
    """Emit one JSON object per log record to stderr."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            extra = {k: v for k, v in record.__dict__.items()
                     if k not in _EXCLUDED_FIELDS and not k.startswith("_")}
            payload: dict[str, Any] = {
                "ts": datetime.now(timezone.utc).isoformat(),
                "level": record.levelname,
                "source": record.__dict__.get("source_name", record.name),
                "event": record.getMessage(),
                "request_id": _request_id_var.get(),
                "job_id": _job_id_var.get(),
            }
            payload.update(extra)
            if record.exc_info:
                payload["traceback"] = traceback.format_exception(*record.exc_info)
            sys.stderr.write(json.dumps(payload, default=str) + "\n")
            sys.stderr.flush()
        except Exception:
            self.handleError(record)


_EXCLUDED_FIELDS = frozenset({
    "msg", "args", "created", "relativeCreated", "thread", "threadName",
    "processName", "process", "pathname", "filename", "module", "funcName",
    "lineno", "exc_info", "exc_text", "stack_info", "levelno", "levelname",
    "name", "msecs", "message", "taskName",
})

_handler = _JSONHandler()
_handler.setLevel(logging.DEBUG)


# ── StructuredLogger wrapper ──────────────────────────────────────────────────

class StructuredLogger:
    """
    Thin wrapper around stdlib Logger that injects a 'source_name' field and
    supports keyword-argument extras on every call.

        log.info("slot.checked", date="2024-01-01", available=True)
    """

    def __init__(self, name: str) -> None:
        self._name = name
        self._logger = logging.getLogger(f"outbound.{name}")
        if not self._logger.handlers:
            self._logger.addHandler(_handler)
            self._logger.propagate = False
        self._logger.setLevel(logging.DEBUG)

    def _emit(self, level: int, event: str, **kwargs: Any) -> None:
        if not self._logger.isEnabledFor(level):
            return
        record = self._logger.makeRecord(
            name=self._logger.name,
            level=level,
            fn="",
            lno=0,
            msg=event,
            args=(),
            exc_info=kwargs.pop("exc_info", None),
        )
        record.__dict__["source_name"] = self._name
        record.__dict__.update(kwargs)
        self._logger.handle(record)

    def debug(self, event: str, **kwargs: Any) -> None:
        self._emit(logging.DEBUG, event, **kwargs)

    def info(self, event: str, **kwargs: Any) -> None:
        self._emit(logging.INFO, event, **kwargs)

    def warning(self, event: str, **kwargs: Any) -> None:
        self._emit(logging.WARNING, event, **kwargs)

    def error(self, event: str, **kwargs: Any) -> None:
        self._emit(logging.ERROR, event, **kwargs)

    def critical(self, event: str, **kwargs: Any) -> None:
        self._emit(logging.CRITICAL, event, **kwargs)

    def exception(self, event: str, exc: BaseException | None = None, **kwargs: Any) -> None:
        """Log at ERROR level, always including the current exception traceback."""
        import sys as _sys
        exc_info = (type(exc), exc, exc.__traceback__) if exc else _sys.exc_info()
        self._emit(logging.ERROR, event, exc_info=exc_info, **kwargs)


# ── Public factory ────────────────────────────────────────────────────────────

_loggers: dict[str, StructuredLogger] = {}


def get_logger(name: str) -> StructuredLogger:
    """Return a cached StructuredLogger for *name*."""
    if name not in _loggers:
        _loggers[name] = StructuredLogger(name)
    return _loggers[name]
