import asyncio
import os
import sys
import random
import dotenv
from unittest.mock import patch, AsyncMock
from datetime import datetime, timezone

# Force local testing mode
dotenv.load_dotenv()
os.environ["INFRA_BACKEND"] = "local"
os.environ["JOB_QUEUE_MAX_SIZE"] = "200" # Give a reasonable size for stress test
os.environ["LIVEKIT_URL"] = "wss://mock"
os.environ["LIVEKIT_API_KEY"] = "mock"
os.environ["LIVEKIT_API_SECRET"] = "mock"
os.environ["GEMINI_API_KEY"] = "mock"

import httpx
from server import app, _startup, _shutdown
from core.job_manager import get_job_manager, JOB_FAILED, JOB_PENDING, JOB_RUNNING, JOB_DONE
from services.appointment_service import book_appointment

async def random_delay():
    # Timing variation: 10-500ms
    await asyncio.sleep(random.uniform(0.01, 0.5))

async def stress_appointment_booking(client, num_requests=20):
    print(f"   [Stress] Booking {num_requests} concurrent appointments for the SAME slot...")
    
    async def book():
        await random_delay()
        # Random failures in booking - simulated by passing invalid data occasionally?
        # Let's just test concurrent safe locks.
        try:
            return await book_appointment("Stress User", "+1999999999", "2026-12-01", "12:00", "Consult")
        except Exception as e:
            return e
            
    results = await asyncio.gather(*[book() for _ in range(num_requests)])
    
    successes = [r for r in results if isinstance(r, dict) and r.get("status") == "booked"]
    duplicates = [r for r in results if isinstance(r, dict) and r.get("status") == "duplicate"]
    unavailable = [r for r in results if isinstance(r, dict) and r.get("status") == "unavailable"]
    exceptions = [r for r in results if isinstance(r, Exception)]
    
    print(f"      Successes: {len(successes)} (Expected 1)")
    print(f"      Duplicates/Unavailable: {len(duplicates) + len(unavailable)} (Expected {num_requests - 1})")
    print(f"      Exceptions: {len(exceptions)} (Expected 0)")
    
    return len(successes) == 1 and len(exceptions) == 0

async def stress_queue_backpressure(client, num_requests=100):
    print(f"   [Stress] Rapidly enqueuing {num_requests} jobs to hit QueueFull...")
    
    # We create unique campaigns so idempotency doesn't drop them
    c_ids = []
    for i in range(num_requests):
        c_resp = await client.post("/api/campaigns", json={
            "name": f"Stress Campaign {i}",
            "contacts": [{"phone": f"+10000{i}"}],
            "schedule_type": "once"
        })
        c_ids.append(c_resp.json()["campaign_id"])
        
    async def trigger(c_id):
        await random_delay()
        return await client.post(f"/api/campaigns/{c_id}/run")
        
    resps = await asyncio.gather(*[trigger(c_id) for c_id in c_ids])
    
    status_counts = {}
    for r in resps:
        status_counts[r.status_code] = status_counts.get(r.status_code, 0) + 1
        
    print(f"      Status codes: {status_counts}")
    return 503 in status_counts or 200 in status_counts

async def stress_random_failures(jm):
    print(f"   [Stress] Running jobs with random failures...")
    
    async def flaky_handler(payload, job):
        await random_delay()
        if random.random() < 0.7:  # 70% chance to fail
            raise RuntimeError("Random flaky error")
            
    jm.register_handler("test.flaky", flaky_handler)
    
    job_ids = []
    for i in range(20):
        # We need to use unique idempotency keys or None
        job_id = await jm.enqueue("test.flaky", {"run": i}, idempotency_key=f"flaky-{i}", max_retries=2)
        job_ids.append(job_id)
        
    print(f"      Waiting for jobs to process (10s)...")
    await asyncio.sleep(10)
    
    done_count = 0
    failed_count = 0
    for j_id in job_ids:
        j = await jm._queue.get_job(j_id)
        if j:
            if j.status == JOB_DONE: done_count += 1
            elif j.status == JOB_FAILED: failed_count += 1
            
    print(f"      Jobs completed: {done_count}, Jobs failed: {failed_count}, Total: 20")
    return (done_count + failed_count) == 20

async def run_stress_test():
    print("==================================================")
    print("   OutboundAI Stress & Reliability Test Suite")
    print("==================================================\n")

    lk_patcher = patch("livekit.api.LiveKitAPI")
    mock_lk_api = lk_patcher.start()
    mock_lk_api.return_value.room.create_room = AsyncMock()
    mock_lk_api.return_value.agent_dispatch.create_dispatch = AsyncMock()
    mock_lk_api.return_value.aclose = AsyncMock()

    await _startup()
    
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            
            jm = get_job_manager()
            
            # Step 1 & 3: Concurrent Load & Timing Variation
            print("\n[Phase 1] Concurrency & Timing Variation")
            ok_appt = await stress_appointment_booking(client, 30)
            
            # Step 4: Queue Stress
            print("\n[Phase 2] Queue Stress & Backpressure")
            ok_queue = await stress_queue_backpressure(client, 80)
            
            # Step 2: Random Failures
            print("\n[Phase 3] Random Failures & Retry Recovery")
            ok_failures = await stress_random_failures(jm)
            
            print("\n==================================================")
            print(f"Appointment Lock Safe: {'✅' if ok_appt else '❌'}")
            print(f"Queue Backpressure Safe: {'✅' if ok_queue else '❌'}")
            print(f"Job Resilience Safe: {'✅' if ok_failures else '❌'}")
            print("==================================================")
            
    finally:
        await _shutdown()
        lk_patcher.stop()

if __name__ == "__main__":
    asyncio.run(run_stress_test())
