"""
tools/appointment_tools.py — Agent function tools with hardened execution.

Changes from v1:
- book_appointment: idempotency key derived from (phone, date, time);
  passed through to appointment_service.book_appointment().
- send_sms_confirmation / book_calcom / cancel_calcom: wrapped with
  retry_async (exponential backoff, max 3 attempts). After exhaustion,
  returns a degraded-but-safe string response — never propagates raw error.
- _compress_memories: fixed deprecated get_event_loop(); guarded with a
  per-phone asyncio.Lock to prevent concurrent compression runs.
- transfer_to_human: timeout added to SIP transfer API call.
- All asyncio.get_event_loop() → asyncio.get_running_loop().
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import time
from typing import Optional

from livekit import agents, api
from livekit.agents import llm

from core.logger import get_logger, bind_context
from core.retry import retry_async, RetryExhausted
from services.appointment_service import (
    check_slot, get_next_available, book_appointment,
)
from services.call_service import log_call, get_calls_by_phone
from services.error_log_service import log_error
from services.crm_service import (
    add_contact_memory, get_contact_memory,
    compress_contact_memory,
)
from services.appointment_service import get_appointments_by_phone
from tools.registry import tool_registry

log = get_logger("appointment-tools")

# Per-phone compression lock — prevents concurrent Gemini calls for same phone
_compress_locks: dict[str, asyncio.Lock] = {}


def _compress_lock_for(phone: str) -> asyncio.Lock:
    if phone not in _compress_locks:
        _compress_locks[phone] = asyncio.Lock()
    return _compress_locks[phone]


class AppointmentTools(llm.ToolContext):
    """All function tools available to the appointment-booking agent."""

    def __init__(
        self,
        ctx: agents.JobContext,
        phone_number: Optional[str] = None,
        lead_name: Optional[str] = None,
    ):
        self.ctx = ctx
        self.phone_number = phone_number
        self.lead_name = lead_name
        self._call_start_time = time.time()
        self._sip_domain = os.getenv("VOBIZ_SIP_DOMAIN", "")
        self.recording_url: Optional[str] = None

        # Bind phone number to structured log context for this task
        bind_context(request_id=f"call-{phone_number or 'unknown'}")

        all_methods = [
            self.check_availability, self.book_appointment, self.end_call,
            self.transfer_to_human, self.send_sms_confirmation, self.lookup_contact,
            self.remember_details, self.book_calcom, self.cancel_calcom,
        ]
        for m in all_methods:
            tool_registry.register(m.__name__, m)

        super().__init__(tools=[])

    def build_tool_list(self, enabled: list) -> list:
        return tool_registry.build_tool_list(enabled)

    # ── check_availability ────────────────────────────────────────────────────

    @llm.function_tool
    async def check_availability(self, date: str, time: str) -> str:
        try:
            if await check_slot(date, time):
                return "available"
            next_slot = await get_next_available(date, time)
            return f"unavailable: next available slot is {next_slot}"
        except Exception as exc:
            log.exception("tool.check_availability.failed", exc=exc)
            return "Unable to check availability right now — please suggest a date and I will confirm."

    # ── book_appointment ──────────────────────────────────────────────────────

    @llm.function_tool
    async def book_appointment(self, name: str, phone: str, date: str, time: str, service: str) -> str:
        """
        Idempotent: key = SHA1(phone + date + time).
        If the same slot is submitted twice (e.g. network retry), returns the
        original booking_id without double-booking.
        """
        raw_key = f"{phone}:{date}:{time}"
        idem_key = "appt:" + hashlib.sha1(raw_key.encode()).hexdigest()

        log.info("tool.book_appointment.attempt", phone=phone, date=date, time=time, idem_key=idem_key)

        try:
            result = await book_appointment(
                name, phone, date, time, service, idempotency_key=idem_key
            )
        except Exception as exc:
            log.exception("tool.book_appointment.error", exc=exc)
            return "Technical issue saving the booking. Our team will confirm shortly."

        status = result.get("status")
        if status == "booked":
            bid = result["booking_id"]
            return f"Confirmed! Booking ID: {bid}. See you on {date} at {time} for {service}."
        elif status == "duplicate":
            bid = result.get("booking_id", "N/A")
            return f"Already confirmed! Booking ID: {bid}. See you on {date} at {time}."
        elif status == "unavailable":
            return f"That slot is taken. {result.get('next_available', 'No slots found nearby')}."
        else:
            return "Technical issue saving the booking. Our team will confirm shortly."

    # ── end_call ──────────────────────────────────────────────────────────────

    @llm.function_tool
    async def end_call(self, outcome: str, reason: str = "") -> str:
        duration = int(time.time() - self._call_start_time)
        try:
            await log_call(
                phone_number=self.phone_number or "unknown",
                lead_name=self.lead_name,
                outcome=outcome,
                reason=reason,
                duration_seconds=duration,
                recording_url=self.recording_url,
            )
        except Exception as exc:
            log.exception("tool.end_call.log_failed", exc=exc)
        try:
            await self.ctx.room.disconnect()
        except Exception:
            pass
        return "Call ended."

    # ── transfer_to_human ─────────────────────────────────────────────────────

    @llm.function_tool
    async def transfer_to_human(self, reason: str) -> str:
        destination = os.getenv("DEFAULT_TRANSFER_NUMBER", "")
        if not destination:
            return "Transfer unavailable: no fallback number configured."

        if "@" not in destination:
            clean = destination.replace("tel:", "").replace("sip:", "")
            destination = (f"sip:{clean}@{self._sip_domain}"
                           if self._sip_domain else f"tel:{clean}")
        elif not destination.startswith("sip:"):
            destination = f"sip:{destination}"

        participant_identity = (f"sip_{self.phone_number}" if self.phone_number else None)
        if not participant_identity:
            for p in self.ctx.room.remote_participants.values():
                participant_identity = p.identity
                break
        if not participant_identity:
            return "Transfer failed: could not identify caller."

        try:
            await asyncio.wait_for(
                self.ctx.api.sip.transfer_sip_participant(
                    api.TransferSIPParticipantRequest(
                        room_name=self.ctx.room.name,
                        participant_identity=participant_identity,
                        transfer_to=destination,
                        play_dialtone=False,
                    )
                ),
                timeout=15.0,
            )
            return "Transferring you to a human agent now. Please hold."
        except asyncio.TimeoutError:
            log.error("tool.transfer.timeout", destination=destination)
            return "Transfer timed out. Please call us back directly."
        except Exception as exc:
            log.exception("tool.transfer.failed", exc=exc)
            return "Transfer failed. Please call us back directly."

    # ── send_sms_confirmation (with retry) ────────────────────────────────────

    @llm.function_tool
    async def send_sms_confirmation(self, phone: str, message: str) -> str:
        sid       = os.getenv("TWILIO_ACCOUNT_SID", "")
        token     = os.getenv("TWILIO_AUTH_TOKEN", "")
        from_num  = os.getenv("TWILIO_FROM_NUMBER", "")
        if not (sid and token and from_num):
            return "SMS skipped: Twilio not configured."

        @retry_async(max_attempts=3, base_delay=1.0, max_delay=15.0, label="twilio.send_sms")
        async def _send() -> None:
            from twilio.rest import Client
            loop = asyncio.get_running_loop()
            client = Client(sid, token)
            await loop.run_in_executor(
                None, lambda: client.messages.create(body=message, from_=from_num, to=phone)
            )

        try:
            await _send()
            log.info("tool.sms.sent", phone=phone)
            return f"SMS sent to {phone}."
        except RetryExhausted as exc:
            log.error("tool.sms.failed_after_retries", phone=phone, cause=str(exc.cause))
            return "SMS delivery failed after retries, but your booking is confirmed."
        except Exception as exc:
            log.exception("tool.sms.unexpected_error", exc=exc)
            return "SMS delivery failed, but booking is confirmed."

    # ── lookup_contact ────────────────────────────────────────────────────────

    @llm.function_tool
    async def lookup_contact(self, phone: str) -> str:
        try:
            calls        = await get_calls_by_phone(phone)
            appointments = await get_appointments_by_phone(phone)
            memories     = await get_contact_memory(phone)
            if not calls and not appointments and not memories:
                return f"No history for {phone}. First-time contact."
            lines = [f"Contact history for {phone}:"]
            if memories:
                lines.append(f"\nREMEMBERED ({len(memories)} notes):")
                for m in memories[:10]:
                    lines.append(f"  • {m['insight']}")
            if calls:
                lines.append(f"\nCALL HISTORY ({len(calls)} calls):")
                for c in calls[:5]:
                    ts = (c.get("timestamp") or "")[:16]
                    lines.append(f"  • {ts} — {c.get('outcome','?')}: {c.get('reason','')}")
            if appointments:
                lines.append(f"\nAPPOINTMENTS ({len(appointments)}):")
                for a in appointments[:3]:
                    lines.append(f"  • {a.get('date')} {a.get('time')} — {a.get('service')} [{a.get('status')}]")
            return "\n".join(lines)
        except Exception as exc:
            log.exception("tool.lookup_contact.failed", exc=exc)
            return "Unable to retrieve contact history."

    # ── remember_details ──────────────────────────────────────────────────────

    @llm.function_tool
    async def remember_details(self, insight: str) -> str:
        if not self.phone_number:
            return "Cannot remember — no phone number for this call."
        try:
            await add_contact_memory(self.phone_number, insight)
            memories = await get_contact_memory(self.phone_number)
            if len(memories) >= 5:
                # Fire-and-forget compression — does not block the tool response
                asyncio.create_task(self._compress_memories())
            return f"Remembered: {insight}"
        except Exception:
            return "Could not save detail."

    async def _compress_memories(self) -> None:
        if not self.phone_number:
            return
        lock = _compress_lock_for(self.phone_number)
        if lock.locked():
            return   # another compression is already running for this phone
        async with lock:
            try:
                memories = await get_contact_memory(self.phone_number)
                if len(memories) < 5:
                    return
                import google.generativeai as genai
                api_key = os.getenv("GOOGLE_API_KEY", "")
                if not api_key:
                    return
                genai.configure(api_key=api_key)
                model  = genai.GenerativeModel("gemini-2.0-flash")
                bullet = "\n".join(f"- {m['insight']}" for m in memories)
                prompt = (
                    "Compress these notes about a sales contact into 3-5 concise bullets. "
                    f"Keep all key facts.\n\n{bullet}"
                )
                loop     = asyncio.get_running_loop()
                response = await loop.run_in_executor(None, lambda: model.generate_content(prompt))
                if response.text.strip():
                    await compress_contact_memory(self.phone_number, response.text.strip())
                    log.info("tool.memory_compression.done", phone=self.phone_number)
            except Exception as exc:
                log.warning("tool.memory_compression.failed", error=str(exc))

    # ── book_calcom (with retry) ──────────────────────────────────────────────

    @llm.function_tool
    async def book_calcom(
        self, name: str, email: str, date: str, start_time: str, notes: str = ""
    ) -> str:
        api_key       = os.getenv("CALCOM_API_KEY", "")
        event_type_id = os.getenv("CALCOM_EVENT_TYPE_ID", "")
        timezone      = os.getenv("CALCOM_TIMEZONE", "Asia/Kolkata")
        if not api_key or not event_type_id:
            return "Cal.com not configured — skipping. Add CALCOM_API_KEY and CALCOM_EVENT_TYPE_ID."

        from datetime import datetime as _dt
        try:
            start_dt  = _dt.strptime(f"{date} {start_time}", "%Y-%m-%d %H:%M")
            start_iso = start_dt.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        except ValueError as exc:
            return f"Invalid date/time format: {exc}"

        @retry_async(max_attempts=3, base_delay=1.0, max_delay=20.0, label="calcom.book")
        async def _book() -> str:
            import httpx
            async with httpx.AsyncClient(timeout=15) as client:
                resp = await client.post(
                    "https://api.cal.com/v1/bookings",
                    headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                    json={
                        "eventTypeId": int(event_type_id),
                        "start": start_iso,
                        "timeZone": timezone,
                        "responses": {"name": name, "email": email, "notes": notes},
                        "metadata": {"source": "OutboundAI"},
                        "language": "en",
                    },
                )
            data = resp.json()
            if resp.status_code not in (200, 201):
                raise ValueError(data.get("message") or str(data))
            return data.get("uid", "")

        try:
            uid = await _book()
            log.info("tool.calcom.booked", uid=uid, name=name)
            return f"Cal.com booked. UID: {uid}"
        except RetryExhausted as exc:
            log.error("tool.calcom.book_failed", cause=str(exc.cause))
            return f"Cal.com booking failed after retries. Please book manually or try again later."
        except Exception as exc:
            log.exception("tool.calcom.unexpected_error", exc=exc)
            return "Cal.com booking encountered an unexpected error."

    # ── cancel_calcom (with retry) ────────────────────────────────────────────

    @llm.function_tool
    async def cancel_calcom(self, booking_uid: str, reason: str = "") -> str:
        api_key = os.getenv("CALCOM_API_KEY", "")
        if not api_key:
            return "Cal.com not configured."

        @retry_async(max_attempts=3, base_delay=1.0, max_delay=20.0, label="calcom.cancel")
        async def _cancel() -> None:
            import httpx
            async with httpx.AsyncClient(timeout=15) as client:
                resp = await client.delete(
                    f"https://api.cal.com/v1/bookings/{booking_uid}",
                    headers={"Authorization": f"Bearer {api_key}"},
                    params={"reason": reason} if reason else {},
                )
            if resp.status_code not in (200, 204):
                raise ValueError(f"HTTP {resp.status_code}")

        try:
            await _cancel()
            return f"Cancelled Cal.com booking {booking_uid}."
        except RetryExhausted as exc:
            log.error("tool.calcom.cancel_failed", booking_uid=booking_uid, cause=str(exc.cause))
            return f"Cancellation failed after retries. Please cancel manually at cal.com."
        except Exception as exc:
            log.exception("tool.calcom.cancel_unexpected", exc=exc)
            return "Cancellation encountered an unexpected error."
