"""
services/campaign_service.py — Campaign CRUD + execution with double-fire guard.

Concurrency model:
    run_campaign() acquires db.campaign_lock and checks the campaign status.
    If status is already "running", it returns immediately without re-executing.
    Status transitions: active → running → completed | failed

Idempotency:
    run_campaign() accepts an idempotency_key. The key is checked against the
    db idempotency registry before acquiring the lock (fast path). If the key
    was already claimed, the call is a no-op.
"""

from __future__ import annotations

import json
import uuid
import os
import asyncio
from datetime import datetime
from typing import Optional

from core.db_client import get_db
from core.logger import get_logger

log = get_logger("campaign-service")


# ── CRUD ──────────────────────────────────────────────────────────────────────

async def create_campaign(
    name: str,
    contacts_json: str,
    schedule_type: str = "once",
    schedule_time: str = "09:00",
    call_delay_seconds: int = 3,
    system_prompt: Optional[str] = None,
    agent_profile_id: Optional[str] = None,
) -> str:
    db = get_db()
    campaign_id = str(uuid.uuid4())
    row: dict = {
        "id": campaign_id, "name": name, "status": "active",
        "contacts_json": contacts_json, "schedule_type": schedule_type,
        "schedule_time": schedule_time, "call_delay_seconds": call_delay_seconds,
        "created_at": datetime.now().isoformat(),
        "total_dispatched": 0, "total_failed": 0,
        "last_run_at": None,
    }
    if system_prompt:
        row["system_prompt"] = system_prompt
    if agent_profile_id:
        row["agent_profile_id"] = agent_profile_id

    async with db.campaign_lock:
        await db.async_insert("campaigns", row)

    log.info("campaign.created", campaign_id=campaign_id, name=name, schedule_type=schedule_type)
    return campaign_id


async def get_all_campaigns() -> list:
    db = get_db()
    campaigns = await db.async_get_list("campaigns")
    return sorted(list(campaigns), key=lambda x: x["created_at"], reverse=True)


async def get_campaign(campaign_id: str) -> Optional[dict]:
    db = get_db()
    campaigns = await db.async_get_list("campaigns")
    for campaign in campaigns:
        if campaign["id"] == campaign_id:
            return dict(campaign)   # return a copy — callers must not mutate
    return None


async def update_campaign_status(campaign_id: str, status: str) -> bool:
    db = get_db()
    async with db.campaign_lock:
        campaigns = await db.async_get_list("campaigns")
        for campaign in campaigns:
            if campaign["id"] == campaign_id:
                await db.async_update("campaigns", "id", campaign_id, {"status": status})
                log.info("campaign.status_updated", campaign_id=campaign_id, status=status)
                return True
    return False


async def update_campaign_run_stats(
    campaign_id: str,
    dispatched: int,
    failed: int,
    status: str = "completed",
) -> None:
    """Increment run stats (not overwrite) and set final status."""
    db = get_db()
    async with db.campaign_lock:
        campaigns = await db.async_get_list("campaigns")
        for campaign in campaigns:
            if campaign["id"] == campaign_id:
                updates = {
                    "last_run_at": datetime.now().isoformat(),
                    "total_dispatched": campaign.get("total_dispatched", 0) + dispatched,
                    "total_failed": campaign.get("total_failed", 0) + failed,
                    "status": status
                }
                await db.async_update("campaigns", "id", campaign_id, updates)


async def delete_campaign(campaign_id: str) -> bool:
    db = get_db()
    async with db.campaign_lock:
        campaigns = await db.async_get_list("campaigns")
        found = any(c["id"] == campaign_id for c in campaigns)
        if found:
            await db.async_delete("campaigns", "id", campaign_id)
            log.info("campaign.deleted", campaign_id=campaign_id)
    return found


# ── Execution ─────────────────────────────────────────────────────────────────

async def run_campaign(
    campaign_id: str,
    *,
    idempotency_key: str | None = None,
) -> dict:
    """
    Execute a campaign (mock implementation).

    Guards:
    1. Idempotency key check (fast path, no lock needed).
    2. Campaign lock + status == "running" check (prevents double-fire from
       scheduler + manual /run happening simultaneously).

    Status lifecycle: active → running → completed | failed

    Returns a result dict for the JobManager handler to log.
    """
    db = get_db()

    # ── Guard 1: idempotency key ──────────────────────────────────────────────
    if idempotency_key:
        if not await db.async_check_and_claim(idempotency_key):
            cached = await db.async_get_idempotency_result(idempotency_key)
            log.info(
                "campaign.idempotent_skip",
                campaign_id=campaign_id,
                idempotency_key=idempotency_key,
            )
            return {"status": "duplicate", "campaign_id": campaign_id, "cached": cached}

    # ── Guard 2: lock + running-status check ──────────────────────────────────
    async with db.campaign_lock:
        campaigns = await db.async_get_list("campaigns")
        campaign_row = None
        for c in campaigns:
            if c["id"] == campaign_id:
                campaign_row = c
                break

        if not campaign_row:
            if idempotency_key:
                await db.async_release_idempotency_key(idempotency_key)
            log.error("campaign.not_found", campaign_id=campaign_id)
            return {"status": "error", "detail": "Campaign not found"}

        if campaign_row["status"] == "running":
            if idempotency_key:
                await db.async_release_idempotency_key(idempotency_key)
            log.warning("campaign.already_running", campaign_id=campaign_id)
            return {"status": "already_running", "campaign_id": campaign_id}

        # Mark as running inside the lock so a concurrent call sees it
        await db.async_update("campaigns", "id", campaign_id, {"status": "running"})
        campaign_snapshot = dict(campaign_row)

    log.info("campaign.run_started", campaign_id=campaign_id, name=campaign_snapshot.get("name"))

    # ── Execute (outside the lock — long-running) ─────────────────────────────
    try:
        contacts_raw = campaign_snapshot.get("contacts_json") or "[]"
        contacts = json.loads(contacts_raw)
        if not contacts:
            raise ValueError("Campaign has no contacts")

        ok_count   = 0
        fail_count = 0

        url    = os.environ.get("LIVEKIT_URL", "")
        key    = os.environ.get("LIVEKIT_API_KEY", "")
        secret = os.environ.get("LIVEKIT_API_SECRET", "")
        
        if not all([url, key, secret]):
            log.warning("campaign.no_livekit_credentials", campaign_id=campaign_id)
            fail_count = len(contacts)
        else:
            import aiohttp
            import ssl
            import random
            from livekit import api as lk_api
            
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            
            timeout = aiohttp.ClientTimeout(total=15)
            async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=ctx), timeout=timeout) as session:
                lk = lk_api.LiveKitAPI(url=url, api_key=key, api_secret=secret, session=session)
                
                for idx, contact in enumerate(contacts):
                    phone = contact.get("phone", "").strip()
                    if not phone.startswith("+"):
                        fail_count += 1
                        continue
                        
                    room_name = f"camp-{campaign_id[:8]}-{phone.replace('+', '')}-{random.randint(100, 999)}"
                    metadata = {
                        "phone_number": phone,
                        "lead_name": contact.get("name", "there"),
                        "business_name": "our company", # Can be pulled from settings if needed
                        "service_type": "our service",
                        "system_prompt": campaign_snapshot.get("system_prompt"),
                    }
                    
                    try:
                        await lk.room.create_room(lk_api.CreateRoomRequest(name=room_name, empty_timeout=300, max_participants=5))
                        await lk.agent_dispatch.create_dispatch(
                            lk_api.CreateAgentDispatchRequest(
                                agent_name="outbound-caller", room=room_name, metadata=json.dumps(metadata)
                            )
                        )
                        ok_count += 1
                        log.info("campaign.dispatch.success", campaign_id=campaign_id, phone=phone, room=room_name)
                    except Exception as e:
                        log.error("campaign.dispatch.failed", campaign_id=campaign_id, phone=phone, error=str(e))
                        fail_count += 1
                        
                    # Delay between calls
                    delay = campaign_snapshot.get("call_delay_seconds", 3)
                    if idx < len(contacts) - 1 and delay > 0:
                        await asyncio.sleep(delay)
                        
                await lk.aclose()

        await update_campaign_run_stats(campaign_id, ok_count, fail_count, status="completed")

        if idempotency_key:
            await db.async_store_idempotency_result(idempotency_key, {"dispatched": ok_count})

        log.info(
            "campaign.run_completed",
            campaign_id=campaign_id,
            dispatched=ok_count,
            failed=fail_count,
        )
        return {"status": "completed", "campaign_id": campaign_id, "dispatched": ok_count, "failed": fail_count}

    except Exception as exc:
        log.exception("campaign.run_failed", exc=exc, campaign_id=campaign_id)
        async with db.campaign_lock:
            campaigns = await db.async_get_list("campaigns")
            for c in campaigns:
                if c["id"] == campaign_id:
                    await db.async_update("campaigns", "id", campaign_id, {"status": "failed"})
                    # We no longer store run_error in Supabase to avoid schema errors, 
                    # but if we needed to, we'd add it to the update above.
                    break
        if idempotency_key:
            await db.async_release_idempotency_key(idempotency_key)
        raise   # re-raise so JobManager can retry
