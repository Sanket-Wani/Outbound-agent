import uuid
from datetime import datetime
from typing import Optional
from core.db_client import get_db

async def get_contacts() -> list:
    db = get_db()
    rows = await db.async_get_list("call_logs")
    contacts: dict = {}
    for row in rows:
        phone = row["phone_number"]
        if phone not in contacts:
            contacts[phone] = {
                "phone_number": phone, "lead_name": row.get("lead_name"),
                "total_calls": 0, "booked": 0,
                "last_call": row["timestamp"], "last_outcome": row.get("outcome"),
            }
        contacts[phone]["total_calls"] += 1
        if row.get("outcome") == "booked":
            contacts[phone]["booked"] += 1
    return sorted(contacts.values(), key=lambda c: c["last_call"], reverse=True)

async def add_contact_memory(phone: str, insight: str) -> None:
    db = get_db()
    await db.async_insert("contact_memory", {
        "id": str(uuid.uuid4()), "phone_number": phone,
        "insight": insight[:1000], "created_at": datetime.now().isoformat(),
    })

async def get_contact_memory(phone: str) -> list:
    db = get_db()
    contact_memory = await db.async_get_list("contact_memory")
    results = [m for m in contact_memory if m["phone_number"] == phone]
    sorted_results = sorted(results, key=lambda x: x["created_at"], reverse=True)
    return sorted_results[:20]

async def compress_contact_memory(phone: str, compressed: str) -> None:
    db = get_db()
    contact_memory = await db.async_get_list("contact_memory")
    for m in contact_memory:
        if m["phone_number"] == phone:
            await db.async_delete("contact_memory", "id", m["id"])
            
    await db.async_insert("contact_memory", {
        "id": str(uuid.uuid4()), "phone_number": phone,
        "insight": compressed[:2000], "created_at": datetime.now().isoformat(),
    })
