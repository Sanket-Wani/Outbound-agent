"""
services/call_service.py — Call logging with concurrency protection.

log_call() is called from the agent tool (end_call) and may be invoked
concurrently if multiple sessions close simultaneously.  The call_lock
ensures no two concurrent appends corrupt the list ordering.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Optional
from collections import defaultdict

from core.db_client import get_db
from core.logger import get_logger

log = get_logger("call-service")


async def log_call(
    phone_number: str,
    lead_name: Optional[str],
    outcome: str,
    reason: str,
    duration_seconds: int,
    recording_url: Optional[str] = None,
    notes: Optional[str] = None,
) -> None:
    db = get_db()
    row: dict = {
        "id": str(uuid.uuid4()),
        "phone_number": phone_number,
        "lead_name": lead_name,
        "outcome": outcome,
        "reason": reason,
        "duration_seconds": duration_seconds,
        "timestamp": datetime.now().isoformat(),
    }
    if recording_url:
        row["recording_url"] = recording_url
    if notes:
        row["notes"] = notes

    async with db.call_lock:
        await db.async_insert("call_logs", row)

    log.info(
        "call.logged",
        phone=phone_number,
        outcome=outcome,
        duration_seconds=duration_seconds,
    )


async def get_all_calls(page: int = 1, limit: int = 20) -> list:
    db = get_db()
    offset = (page - 1) * limit
    call_logs = await db.async_get_list("call_logs")
    sorted_calls = sorted(call_logs, key=lambda x: x["timestamp"], reverse=True)
    return sorted_calls[offset:offset + limit]


async def get_calls_by_phone(phone: str) -> list:
    db = get_db()
    call_logs = await db.async_get_list("call_logs")
    results = [c for c in call_logs if c["phone_number"] == phone]
    return sorted(results, key=lambda x: x["timestamp"], reverse=True)


async def update_call_notes(call_id: str, notes: str) -> bool:
    db = get_db()
    async with db.call_lock:
        call_logs = await db.async_get_list("call_logs")
        for call in call_logs:
            if call["id"] == call_id:
                await db.async_update("call_logs", "id", call_id, {"notes": notes})
                return True
    return False


async def get_stats() -> dict:
    db = get_db()
    rows = await db.async_get_list("call_logs")
    total_calls     = len(rows)
    booked          = sum(1 for r in rows if r.get("outcome") == "booked")
    not_interested  = sum(1 for r in rows if r.get("outcome") == "not_interested")
    durations       = [r["duration_seconds"] for r in rows if r.get("duration_seconds")]
    avg_dur         = sum(durations) / len(durations) if durations else 0
    booking_rate    = round((booked / total_calls * 100) if total_calls else 0, 1)

    outcomes: dict = {}
    for r in rows:
        o = r.get("outcome") or "unknown"
        outcomes[o] = outcomes.get(o, 0) + 1

    daily: dict = defaultdict(int)
    for r in rows:
        ts = (r.get("timestamp") or "")[:10]
        if ts:
            daily[ts] += 1

    today = datetime.now().date()
    timeline = [
        {"date": (today - timedelta(days=i)).isoformat(),
         "count": daily.get((today - timedelta(days=i)).isoformat(), 0)}
        for i in range(13, -1, -1)
    ]

    dur_sum: dict = defaultdict(float)
    dur_cnt: dict = defaultdict(int)
    for r in rows:
        o = r.get("outcome") or "unknown"
        sec = r.get("duration_seconds")
        if sec:
            dur_sum[o] += sec
            dur_cnt[o] += 1
    duration_by_outcome = {o: dur_sum[o] / dur_cnt[o] for o in dur_sum}

    return {
        "total_calls": total_calls,
        "booked": booked,
        "not_interested": not_interested,
        "avg_duration_seconds": round(avg_dur, 1),
        "booking_rate_percent": booking_rate,
        "outcomes": outcomes,
        "timeline": timeline,
        "duration_by_outcome": duration_by_outcome,
    }
