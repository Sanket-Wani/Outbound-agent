"""FastAPI backend for the OutboundAI dashboard."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import ssl
import uuid
import certifi
import aiohttp
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel

# ── SSL patch ─────────────────────────────────────────────────────────────────
_orig_ssl = ssl.create_default_context
def _certifi_ssl(purpose=ssl.Purpose.SERVER_AUTH, **kwargs):
    if not kwargs.get("cafile") and not kwargs.get("capath") and not kwargs.get("cadata"):
        kwargs["cafile"] = certifi.where()
    return _orig_ssl(purpose, **kwargs)
ssl.create_default_context = _certifi_ssl

# ── Core imports ──────────────────────────────────────────────────────────────
from core.db_client import get_db
from core.job_manager import get_job_manager, JOB_PENDING, JOB_RUNNING, JOB_RETRYING, QueueFull
from core.infra_factory import init_backends, close_backends
from core.logger import get_logger, bind_context

# ── Service imports ───────────────────────────────────────────────────────────
from services.appointment_service import get_all_appointments, cancel_appointment
from services.call_service import get_all_calls, get_calls_by_phone, get_stats, update_call_notes
from services.campaign_service import (
    create_campaign, get_all_campaigns, get_campaign,
    delete_campaign, update_campaign_status, run_campaign,
)
from services.crm_service import get_contacts
from services.error_log_service import get_errors, get_logs, clear_errors, log_error
from services.settings_service import get_all_settings, get_setting, save_settings, set_setting
from services.agent_profile_service import (
    get_all_agent_profiles, get_agent_profile, create_agent_profile,
    update_agent_profile, delete_agent_profile, set_default_agent_profile,
)
from prompts import DEFAULT_SYSTEM_PROMPT

load_dotenv(".env", override=True)
logging.basicConfig(level=logging.INFO)
log = get_logger("server")

# ── Scheduler (optional) ──────────────────────────────────────────────────────
try:
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.cron import CronTrigger
    _scheduler = AsyncIOScheduler()
except ImportError:
    _scheduler = None
    log.warning("apscheduler.missing", detail="Campaign scheduling disabled — pip install apscheduler")

# ── App ───────────────────────────────────────────────────────────────────────
app = FastAPI(title="OutboundAI Dashboard", version="2.0.0")


# ── Middleware: X-Request-ID ──────────────────────────────────────────────────
@app.middleware("http")
async def _request_id_middleware(request: Request, call_next):
    """Inject a request-scoped UUID into every log line for this request."""
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    bind_context(request_id=request_id)
    response = await call_next(request)
    response.headers["X-Request-ID"] = request_id
    return response


# ── Startup / Shutdown ────────────────────────────────────────────────────────
@app.on_event("startup")
async def _startup():
    # 1. Initialise infra backends (Redis or local, based on REDIS_URL)
    await init_backends()

    # 2. Connect DB (attaches LockManager + IdempotencyStore)
    db = get_db()
    await db.connect()

    # 3. Start JobManager worker (must come after init_backends)
    jm = get_job_manager()
    jm.register_handler("campaign.run", _job_handler_campaign_run)
    jm.start()

    # 4. Recover any jobs that were in-flight before last restart
    recovered = await jm.startup_recovery()
    if recovered:
        log.info("server.jobs_recovered", count=recovered)

    # 5. Reschedule recurring campaigns
    if _scheduler:
        _scheduler.start()
        await _reschedule_all_campaigns()

    log.info("server.started")


@app.on_event("shutdown")
async def _shutdown():
    jm = get_job_manager()
    await jm.stop()                        # drains worker, closes JobQueue
    if _scheduler and _scheduler.running:
        _scheduler.shutdown(wait=False)
    await close_backends()                 # close Redis connections
    log.info("server.stopped")


# ── JobManager handler ────────────────────────────────────────────────────────
async def _job_handler_campaign_run(payload: dict, job) -> None:
    """Called by JobManager worker. Raises on failure so worker retries."""
    campaign_id     = payload["campaign_id"]
    idempotency_key = payload.get("idempotency_key")
    bind_context(job_id=job.id)
    await run_campaign(campaign_id, idempotency_key=idempotency_key)


# ── Helpers ───────────────────────────────────────────────────────────────────
async def eff(key: str) -> str:
    val = await get_setting(key, "")
    return val if val else os.getenv(key, "")


def _make_campaign_idempotency_key(campaign_id: str, trigger: str = "manual") -> str:
    """Stable key per campaign + day, prevents scheduler + manual double-fire."""
    import hashlib
    from datetime import date
    day = date.today().isoformat()
    return f"campaign:{campaign_id}:{trigger}:{day}"


# ── Request models ────────────────────────────────────────────────────────────
class CallRequest(BaseModel):
    phone: str
    lead_name: str = "there"
    business_name: str = "our company"
    service_type: str = "our service"
    system_prompt: Optional[str] = None
    agent_profile_id: Optional[str] = None
    language: Optional[str] = "hinglish"
    idempotency_key: Optional[str] = None  # caller-supplied; generated if absent

class AgentProfileRequest(BaseModel):
    name: str
    voice: str = "Aoede"
    model: str = "gemini-3.1-flash-live-preview"
    system_prompt: Optional[str] = None
    enabled_tools: str = "[]"
    language: str = "hinglish"
    is_default: bool = False

class PromptRequest(BaseModel):
    prompt: str

class SettingsRequest(BaseModel):
    settings: dict

class NotesRequest(BaseModel):
    notes: str

class CampaignRequest(BaseModel):
    name: str
    contacts: list
    schedule_type: str = "once"
    schedule_time: str = "09:00"
    call_delay_seconds: int = 3
    system_prompt: Optional[str] = None
    agent_profile_id: Optional[str] = None
    idempotency_key: Optional[str] = None

class StatusRequest(BaseModel):
    status: str


# ── Dashboard ─────────────────────────────────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
async def serve_dashboard():
    html_path = Path(__file__).parent / "ui" / "index.html"
    if html_path.exists():
        return HTMLResponse(content=html_path.read_text(encoding="utf-8"))
    return HTMLResponse("<h1>Dashboard not found — place index.html in ui/</h1>", status_code=404)


# ── Status / Health ──────────────────────────────────────────────────────────
@app.get("/api/status")
async def api_get_status():
    # Use eff() so .env values are checked if DB has no override
    url    = await eff("LIVEKIT_URL")
    key    = await eff("LIVEKIT_API_KEY")
    secret = await eff("LIVEKIT_API_SECRET")
    gemini = await eff("GOOGLE_API_KEY")
    trunk  = await eff("OUTBOUND_TRUNK_ID")

    res = {
        "livekit": {"active": False, "detail": "Disconnected"},
        "gemini":  {"active": False, "detail": "Missing API Key"},
        "sip":     {"active": False, "detail": "Trunk not setup"},
        "agent":   {"active": False, "detail": "Offline"}
    }

    if all([url, key, secret]):
        try:
            from livekit import api as lk_api
            _ssl_ctx = ssl.create_default_context()
            _ssl_ctx.check_hostname = False
            _ssl_ctx.verify_mode = ssl.CERT_NONE
            timeout = aiohttp.ClientTimeout(total=8)
            async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=_ssl_ctx), timeout=timeout) as session:
                lk = lk_api.LiveKitAPI(url=url, api_key=key, api_secret=secret, session=session)
                try:
                    rooms = await lk.room.list_rooms(lk_api.ListRoomsRequest())
                    res["livekit"] = {"active": True, "detail": f"Connected ({len(rooms.rooms)} rooms)"}
                except Exception as lk_exc:
                    res["livekit"] = {"active": False, "detail": f"{type(lk_exc).__name__}: {str(lk_exc)[:80]}"}
                    await lk.aclose()
                    if gemini:
                        res["gemini"] = {"active": True, "detail": "Configured"}
                    return res

                if trunk:
                    try:
                        trunks = await lk.sip.list_outbound_trunk(lk_api.ListSIPOutboundTrunkRequest())
                        ids = [t.sip_trunk_id for t in trunks.items]
                        if trunk in ids:
                            res["sip"] = {"active": True, "detail": f"Trunk {trunk} active"}
                        else:
                            res["sip"] = {"active": False, "detail": f"Trunk {trunk} not in LiveKit. Found: {ids}"}
                    except Exception as sip_exc:
                        res["sip"] = {"active": False, "detail": f"SIP error: {str(sip_exc)[:80]}"}

                res["agent"] = {"active": True, "detail": "Worker ready"}
                await lk.aclose()
        except Exception as e:
            res["livekit"] = {"active": False, "detail": f"{type(e).__name__}: {str(e)[:80]}"}

    if gemini:
        res["gemini"] = {"active": True, "detail": "Configured"}

    return res



# ── Call dispatch ─────────────────────────────────────────────────────────────
@app.post("/api/call")
async def api_dispatch_call(req: CallRequest):
    url    = await eff("LIVEKIT_URL")
    key    = await eff("LIVEKIT_API_KEY")
    secret = await eff("LIVEKIT_API_SECRET")

    if not all([url, key, secret]):
        raise HTTPException(400, "LiveKit credentials not configured. Go to Settings → LiveKit.")

    phone = req.phone.strip()
    if not phone.startswith("+"):
        raise HTTPException(400, "Phone must be in E.164 format: +919876543210")

    # Generate idempotency key if caller did not provide one
    idem_key = req.idempotency_key or str(uuid.uuid4())

    # Check for duplicate dispatch
    db = get_db()
    if not await db.async_check_and_claim(f"dispatch:{idem_key}"):
        log.warning("server.dispatch.duplicate", idem_key=idem_key, phone=phone)
        raise HTTPException(409, "Duplicate request: this call was already dispatched.")

    effective_prompt = req.system_prompt
    effective_voice  = None
    effective_model  = None
    effective_tools  = None
    effective_lang   = req.language or "hinglish"

    if req.agent_profile_id:
        profile = await get_agent_profile(req.agent_profile_id)
        if profile:
            if not effective_prompt and profile.get("system_prompt"):
                effective_prompt = profile["system_prompt"]
            effective_voice = profile.get("voice")
            effective_model = profile.get("model")
            effective_tools = profile.get("enabled_tools")
            if not req.language: # Prefer explicit request param, then profile
                effective_lang = profile.get("language", effective_lang)

    if not effective_prompt:
        effective_prompt = await get_setting("system_prompt", "") or None

    room_name = f"call-{phone.replace('+', '')}-{random.randint(1000, 9999)}"
    metadata: dict = {
        "phone_number": phone,
        "lead_name": req.lead_name,
        "business_name": req.business_name,
        "service_type": req.service_type,
        "system_prompt": effective_prompt,
        "language": effective_lang,
    }
    if effective_voice: metadata["voice_override"] = effective_voice
    if effective_model: metadata["model_override"] = effective_model
    if effective_tools: metadata["tools_override"] = effective_tools

    try:
        from livekit import api as lk_api
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        timeout = aiohttp.ClientTimeout(total=15)
        session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=ctx), timeout=timeout)
        lk = lk_api.LiveKitAPI(url=url, api_key=key, api_secret=secret, session=session)
        await lk.room.create_room(lk_api.CreateRoomRequest(name=room_name, empty_timeout=300, max_participants=5))
        await lk.agent_dispatch.create_dispatch(
            lk_api.CreateAgentDispatchRequest(
                agent_name="outbound-caller", room=room_name, metadata=json.dumps(metadata)
            )
        )
        await lk.aclose()
        await session.close()
        await log_error("server", f"Call dispatched to {phone}", f"room={room_name}", "info")
        log.info("server.call.dispatched", phone=phone, room=room_name, idem_key=idem_key)
        return {"status": "dispatched", "room": room_name, "phone": phone, "idempotency_key": idem_key}
    except Exception as exc:
        # Release idempotency key on failure so caller can retry
        await db.async_release_idempotency_key(f"dispatch:{idem_key}")
        log.exception("server.dispatch.error", exc=exc, phone=phone)
        raise HTTPException(500, f"Dispatch failed: {exc}")


# ── Calls ─────────────────────────────────────────────────────────────────────
@app.get("/api/calls")
async def api_get_calls(page: int = 1, limit: int = 20):
    return await get_all_calls(page=page, limit=limit)

@app.patch("/api/calls/{call_id}/notes")
async def api_update_notes(call_id: str, req: NotesRequest):
    ok = await update_call_notes(call_id, req.notes)
    if not ok:
        raise HTTPException(404, "Call not found")
    return {"status": "updated"}


# ── Stats ─────────────────────────────────────────────────────────────────────
@app.get("/api/stats")
async def api_get_stats():
    return await get_stats()


# ── Appointments ──────────────────────────────────────────────────────────────
@app.get("/api/appointments")
async def api_get_appointments(date: Optional[str] = None):
    return await get_all_appointments(date_filter=date)

@app.delete("/api/appointments/{appointment_id}")
async def api_cancel_appointment(appointment_id: str):
    ok = await cancel_appointment(appointment_id)
    if not ok:
        raise HTTPException(404, "Appointment not found or already cancelled")
    return {"status": "cancelled"}


# ── Prompt ────────────────────────────────────────────────────────────────────
@app.get("/api/prompt")
async def api_get_prompt():
    saved = await get_setting("system_prompt", "")
    return {"prompt": saved or DEFAULT_SYSTEM_PROMPT, "is_custom": bool(saved)}

@app.post("/api/prompt")
async def api_save_prompt(req: PromptRequest):
    await set_setting("system_prompt", req.prompt)
    return {"status": "saved"}

@app.delete("/api/prompt")
async def api_reset_prompt():
    await set_setting("system_prompt", "")
    return {"status": "reset", "prompt": DEFAULT_SYSTEM_PROMPT}


# ── Settings ──────────────────────────────────────────────────────────────────
@app.get("/api/settings")
async def api_get_settings():
    return await get_all_settings()

@app.post("/api/settings")
async def api_save_settings(req: SettingsRequest):
    filtered = {k: v for k, v in req.settings.items() if v is not None and v != ""}
    await save_settings(filtered)
    for k, v in filtered.items():
        os.environ[k] = str(v)
    return {"status": "saved", "count": len(filtered)}



# ── SIP trunk setup ───────────────────────────────────────────────────────────
@app.post("/api/setup/trunk")
async def api_setup_trunk():
    url        = await eff("LIVEKIT_URL")
    key        = await eff("LIVEKIT_API_KEY")
    secret     = await eff("LIVEKIT_API_SECRET")
    sip_domain = await eff("VOBIZ_SIP_DOMAIN")
    username   = await eff("VOBIZ_USERNAME")
    password   = await eff("VOBIZ_PASSWORD")
    phone      = await eff("VOBIZ_OUTBOUND_NUMBER")

    if not all([url, key, secret, sip_domain, username, password, phone]):
        raise HTTPException(400, "Configure LiveKit and Vobiz credentials in Settings first.")

    try:
        from livekit import api as lk_api
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        timeout = aiohttp.ClientTimeout(total=15)
        session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=ctx), timeout=timeout)
        lk = lk_api.LiveKitAPI(url=url, api_key=key, api_secret=secret, session=session)
        trunk = await lk.sip.create_sip_outbound_trunk(
            lk_api.CreateSIPOutboundTrunkRequest(
                trunk=lk_api.SIPOutboundTrunkInfo(
                    name="Vobiz Outbound Trunk",
                    address=sip_domain,
                    auth_username=username,
                    auth_password=password,
                    numbers=[phone],
                )
            )
        )
        trunk_id = trunk.sip_trunk_id
        await set_setting("OUTBOUND_TRUNK_ID", trunk_id)
        os.environ["OUTBOUND_TRUNK_ID"] = trunk_id
        await lk.aclose()
        await session.close()
        return {"status": "created", "trunk_id": trunk_id}
    except Exception as exc:
        log.exception("server.trunk_setup.failed", exc=exc)
        raise HTTPException(500, f"Trunk creation failed: {exc}")


# ── Logs ──────────────────────────────────────────────────────────────────────
@app.get("/api/logs")
async def api_get_logs(limit: int = 200, level: Optional[str] = None, source: Optional[str] = None):
    return await get_logs(level=level, source=source, limit=limit)

@app.delete("/api/logs")
async def api_clear_logs():
    await clear_errors()
    return {"status": "cleared"}


# ── CRM ───────────────────────────────────────────────────────────────────────
@app.get("/api/crm")
async def api_get_contacts():
    return {"data": await get_contacts()}

@app.get("/api/crm/calls")
async def api_get_contact_calls(phone: str = Query(...)):
    return {"data": await get_calls_by_phone(phone)}


# ── Agent Profiles ────────────────────────────────────────────────────────────
@app.get("/api/agent-profiles")
async def api_list_agent_profiles():
    try:
        return await get_all_agent_profiles()
    except Exception as exc:
        raise HTTPException(500, str(exc))

@app.post("/api/agent-profiles")
async def api_create_agent_profile(req: AgentProfileRequest):
    try:
        profile_id = await create_agent_profile(
            name=req.name, voice=req.voice, model=req.model,
            system_prompt=req.system_prompt, enabled_tools=req.enabled_tools, 
            is_default=req.is_default, language=req.language,
        )
        return {"status": "created", "id": profile_id}
    except Exception as exc:
        raise HTTPException(500, str(exc))

@app.get("/api/agent-profiles/{profile_id}")
async def api_get_agent_profile(profile_id: str):
    profile = await get_agent_profile(profile_id)
    if not profile:
        raise HTTPException(404, "Profile not found")
    return profile

@app.put("/api/agent-profiles/{profile_id}")
async def api_update_agent_profile(profile_id: str, req: AgentProfileRequest):
    ok = await update_agent_profile(profile_id, {
        "name": req.name, "voice": req.voice, "model": req.model,
        "system_prompt": req.system_prompt, "enabled_tools": req.enabled_tools,
        "language": req.language,
        "is_default": 1 if req.is_default else 0,
    })
    if not ok:
        raise HTTPException(404, "Profile not found")
    return {"status": "updated"}

@app.delete("/api/agent-profiles/{profile_id}")
async def api_delete_agent_profile(profile_id: str):
    ok = await delete_agent_profile(profile_id)
    if not ok:
        raise HTTPException(404, "Profile not found")
    return {"status": "deleted"}

@app.post("/api/agent-profiles/{profile_id}/set-default")
async def api_set_default_profile(profile_id: str):
    try:
        await set_default_agent_profile(profile_id)
        return {"status": "default set"}
    except Exception as exc:
        raise HTTPException(500, str(exc))


# ── Campaigns ─────────────────────────────────────────────────────────────────
async def _reschedule_all_campaigns() -> None:
    if not _scheduler:
        return
    try:
        campaigns = await get_all_campaigns()
        for c in campaigns:
            if c.get("status") == "active" and c.get("schedule_type") in ("daily", "weekdays"):
                _schedule_campaign(c["id"], c["schedule_type"], c.get("schedule_time", "09:00"))
    except Exception as exc:
        log.exception("server.reschedule.failed", exc=exc)


def _schedule_campaign(campaign_id: str, schedule_type: str, schedule_time: str) -> None:
    if not _scheduler:
        return
    job_id = f"campaign_{campaign_id}"
    if _scheduler.get_job(job_id):
        _scheduler.remove_job(job_id)
    try:
        hour, minute = map(int, schedule_time.split(":"))
    except (ValueError, AttributeError):
        hour, minute = 9, 0
    trigger = (
        CronTrigger(hour=hour, minute=minute)
        if schedule_type == "daily"
        else CronTrigger(day_of_week="mon-fri", hour=hour, minute=minute)
    )

    async def _scheduled_run():
        idem_key = _make_campaign_idempotency_key(campaign_id, "scheduler")
        jm = get_job_manager()
        await jm.enqueue("campaign.run", {"campaign_id": campaign_id, "idempotency_key": idem_key},
                         idempotency_key=idem_key)

    _scheduler.add_job(_scheduled_run, trigger=trigger, id=job_id, replace_existing=True)
    log.info("server.campaign.scheduled", campaign_id=campaign_id, schedule_type=schedule_type,
             hour=hour, minute=minute)


@app.post("/api/campaigns")
async def api_create_campaign(req: CampaignRequest):
    if not req.contacts:
        raise HTTPException(400, "contacts list cannot be empty")
    if req.schedule_type not in ("once", "daily", "weekdays"):
        raise HTTPException(400, "schedule_type must be: once | daily | weekdays")

    campaign_id = await create_campaign(
        name=req.name, contacts_json=json.dumps(req.contacts),
        schedule_type=req.schedule_type, schedule_time=req.schedule_time,
        call_delay_seconds=req.call_delay_seconds, system_prompt=req.system_prompt,
        agent_profile_id=req.agent_profile_id,
    )
    campaign = await get_campaign(campaign_id)

    if req.schedule_type == "once":
        idem_key = req.idempotency_key or _make_campaign_idempotency_key(campaign_id, "create")
        jm = get_job_manager()
        try:
            job_id = await jm.enqueue(
                "campaign.run",
                {"campaign_id": campaign_id, "idempotency_key": idem_key},
                idempotency_key=idem_key,
            )
        except QueueFull as qf:
            log.warning("server.campaign.queue_full", current=qf.current, max=qf.max_size)
            from fastapi.responses import JSONResponse
            return JSONResponse(
                status_code=503,
                content={"detail": "Job queue is at capacity. Try again shortly.",
                         "queue_current": qf.current, "queue_max": qf.max_size},
                headers={"Retry-After": "5"},
            )
        log.info("server.campaign.enqueued", campaign_id=campaign_id, job_id=job_id)
    else:
        _schedule_campaign(campaign_id, req.schedule_type, req.schedule_time)

    return {"status": "created", "campaign_id": campaign_id, "campaign": campaign}


@app.get("/api/campaigns")
async def api_list_campaigns():
    return await get_all_campaigns()


@app.delete("/api/campaigns/{campaign_id}")
async def api_delete_campaign(campaign_id: str):
    ok = await delete_campaign(campaign_id)
    if not ok:
        raise HTTPException(404, "Campaign not found")
    job_id = f"campaign_{campaign_id}"
    if _scheduler and _scheduler.get_job(job_id):
        _scheduler.remove_job(job_id)
    return {"status": "deleted"}


@app.post("/api/campaigns/{campaign_id}/run")
async def api_run_campaign_now(campaign_id: str, req: Optional[StatusRequest] = None):
    campaign = await get_campaign(campaign_id)
    if not campaign:
        raise HTTPException(404, "Campaign not found")
    idem_key = _make_campaign_idempotency_key(campaign_id, "manual")
    jm = get_job_manager()
    try:
        job_id = await jm.enqueue(
            "campaign.run",
            {"campaign_id": campaign_id, "idempotency_key": idem_key},
            idempotency_key=idem_key,
        )
    except QueueFull as qf:
        log.warning("server.campaign.queue_full", current=qf.current, max=qf.max_size)
        from fastapi.responses import JSONResponse
        return JSONResponse(
            status_code=503,
            content={"detail": "Job queue is at capacity. Try again shortly.",
                     "queue_current": qf.current, "queue_max": qf.max_size},
            headers={"Retry-After": "5"},
        )
    log.info("server.campaign.manual_run", campaign_id=campaign_id, job_id=job_id)
    return {"status": "enqueued", "campaign_id": campaign_id, "job_id": job_id}


@app.patch("/api/campaigns/{campaign_id}/status")
async def api_update_campaign_status(campaign_id: str, req: StatusRequest):
    if req.status not in ("active", "paused", "completed"):
        raise HTTPException(400, "status must be: active | paused | completed")
    ok = await update_campaign_status(campaign_id, req.status)
    if not ok:
        raise HTTPException(404, "Campaign not found")
    job_id = f"campaign_{campaign_id}"
    if req.status == "paused" and _scheduler and _scheduler.get_job(job_id):
        _scheduler.remove_job(job_id)
    elif req.status == "active":
        campaign = await get_campaign(campaign_id)
        if campaign and campaign.get("schedule_type") in ("daily", "weekdays"):
            _schedule_campaign(campaign_id, campaign["schedule_type"], campaign.get("schedule_time", "09:00"))
    return {"status": req.status}


# ── Jobs (inspection only) ────────────────────────────────────────────────────
@app.get("/api/jobs")
async def api_list_jobs(
    status: Optional[str] = None,
    job_type: Optional[str] = None,
    limit: int = 50,
):
    """List background jobs. Query params: status, job_type, limit."""
    jm = get_job_manager()
    jobs = await jm.async_list_jobs(status=status, job_type=job_type, limit=limit)
    running = sum(1 for j in jobs if j["status"] in (JOB_PENDING, JOB_RUNNING, JOB_RETRYING))
    return {"jobs": jobs, "queue_size": running}


@app.get("/api/jobs/{job_id}")
async def api_get_job(job_id: str):
    """Get a single job by ID."""
    jm = get_job_manager()
    job = await jm.async_get_job(job_id)
    if not job:
        raise HTTPException(404, "Job not found")
    return job
