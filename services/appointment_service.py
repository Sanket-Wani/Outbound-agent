"""
services/appointment_service.py — Appointment booking with concurrency safety.

Concurrency model:
    book_appointment() acquires db.appointment_lock before the
    check_slot + insert sequence, making it atomic. Two concurrent requests
    for the same slot will serialize: the second will find the slot taken.

Idempotency:
    book_appointment() accepts an idempotency_key. If the same key is submitted
    twice (e.g. network retry from the tool), the second call is a no-op and
    returns the original booking_id. The key is stored in the db registry.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Optional

from core.db_client import get_db
from core.logger import get_logger

log = get_logger("appointment-service")


async def insert_appointment(
    name: str,
    phone: str,
    date: str,
    time: str,
    service: str,
    *,
    idempotency_key: str | None = None,
) -> str:
    """
    Insert an appointment record. NOT safe for direct use under concurrency —
    use book_appointment() which wraps this with the slot check inside a lock.
    """
    db = get_db()
    full_id = str(uuid.uuid4())
    booking_id = full_id[:8].upper()
    await db.async_insert("appointments", {
        "id": full_id, "name": name, "phone": phone,
        "date": date, "time": time, "service": service,
        "status": "booked", "created_at": datetime.now().isoformat()
    })
    log.info("appointment.inserted", booking_id=booking_id, phone=phone, date=date, time=time)
    return booking_id


async def check_slot(date: str, time: str) -> bool:
    """Returns True if slot is available (no existing active booking)."""
    appointments = await db.async_get_list("appointments")
    for appt in appointments:
        if appt["date"] == date and appt["time"] == time and appt["status"] == "booked":
            return False
    return True


async def book_appointment(
    name: str,
    phone: str,
    date: str,
    time: str,
    service: str,
    *,
    idempotency_key: str | None = None,
) -> dict:
    """
    Atomically check availability and book a slot.

    Returns:
        {"status": "booked",     "booking_id": "...", "date": ..., "time": ...}
        {"status": "duplicate",  "booking_id": "..."}   ← idempotent repeat
        {"status": "unavailable","next_available": "..."}
        {"status": "error",      "detail": "..."}

    The entire check-then-insert runs inside appointment_lock, preventing
    double bookings under concurrent requests for the same slot.
    """
    db = get_db()

    # ── Idempotency check (outside lock — fast path) ──────────────────────────
    if idempotency_key:
        if not await db.async_check_and_claim(idempotency_key):
            cached = await db.async_get_idempotency_result(idempotency_key)
            log.info(
                "appointment.idempotent_skip",
                idempotency_key=idempotency_key,
                cached_result=cached,
            )
            return {"status": "duplicate", "booking_id": cached or "unknown"}

    # ── Atomic check + insert ─────────────────────────────────────────────────
    async with db.appointment_lock:
        available = await check_slot(date, time)
        if not available:
            next_slot = await get_next_available(date, time)
            log.info("appointment.slot_taken", date=date, time=time, next_available=next_slot)
            # Release idempotency claim since we didn't actually book
            if idempotency_key:
                await db.async_release_idempotency_key(idempotency_key)
            return {"status": "unavailable", "next_available": next_slot}

        try:
            booking_id = await insert_appointment(name, phone, date, time, service,
                                                  idempotency_key=idempotency_key)
        except Exception as exc:
            log.exception("appointment.insert_failed", exc=exc, phone=phone, date=date)
            if idempotency_key:
                await db.async_release_idempotency_key(idempotency_key)
            return {"status": "error", "detail": "Internal error saving appointment."}

    # ── Store result so idempotent repeats return the same booking_id ─────────
    if idempotency_key:
        await db.async_store_idempotency_result(idempotency_key, booking_id)

    return {"status": "booked", "booking_id": booking_id, "date": date, "time": time}


async def get_next_available(date: str, time: str) -> str:
    try:
        dt = datetime.strptime(f"{date} {time}", "%Y-%m-%d %H:%M")
    except ValueError:
        dt = datetime.now().replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    for _ in range(7 * 24):
        dt += timedelta(hours=1)
        if 9 <= dt.hour < 18:
            if await check_slot(dt.strftime("%Y-%m-%d"), dt.strftime("%H:%M")):
                return f"{dt.strftime('%Y-%m-%d')} at {dt.strftime('%H:%M')}"
    return "no open slots found in the next 7 days"


async def get_all_appointments(date_filter: Optional[str] = None) -> list:
    db = get_db()
    appointments = await db.async_get_list("appointments")
    results = list(appointments)
    if date_filter:
        results = [a for a in results if a["date"] == date_filter]
    return sorted(results, key=lambda x: (x["date"], x["time"]))


async def cancel_appointment(appointment_id: str) -> bool:
    db = get_db()
    async with db.appointment_lock:
        appointments = await db.async_get_list("appointments")
        for appt in appointments:
            if appt["id"] == appointment_id and appt["status"] == "booked":
                await db.async_update("appointments", "id", appointment_id, {"status": "cancelled"})
                log.info("appointment.cancelled", appointment_id=appointment_id)
                return True
    return False


async def get_appointments_by_phone(phone: str) -> list:
    db = get_db()
    appointments = await db.async_get_list("appointments")
    results = [a for a in appointments if a["phone"] == phone]
    return sorted(results, key=lambda x: x["date"], reverse=True)
