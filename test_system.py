import asyncio
import os
import sys
from unittest.mock import patch, AsyncMock, MagicMock
from datetime import datetime, timezone

# Force local testing mode
os.environ["INFRA_BACKEND"] = "local"
os.environ["JOB_QUEUE_MAX_SIZE"] = "2" # Give a small size to test QueueFull
os.environ["LIVEKIT_URL"] = "wss://mock"
os.environ["LIVEKIT_API_KEY"] = "mock"
os.environ["LIVEKIT_API_SECRET"] = "mock"
os.environ["GEMINI_API_KEY"] = "mock"

import httpx
from server import app, _startup, _shutdown
from core.db_client import get_db
from core.job_manager import get_job_manager, Job, JOB_FAILED, JOB_PENDING, JOB_RUNNING, JOB_DONE
from services.appointment_service import book_appointment

async def run_tests():
    print("==================================================")
    print("   OutboundAI Local System Test Suite")
    print("==================================================\n")

    # Mock livekit API so /api/call and /api/setup/trunk don't hit the network
    lk_patcher = patch("livekit.api.LiveKitAPI")
    mock_lk_api = lk_patcher.start()
    mock_lk_api.return_value.room.create_room = AsyncMock()
    mock_lk_api.return_value.agent_dispatch.create_dispatch = AsyncMock()
    mock_lk_api.return_value.aclose = AsyncMock()

    print("[*] Starting backend lifecycle (init_backends, db connect, job worker)...")
    await _startup()
    print("[*] Backend started successfully.")

    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            
            # ---------------------------------------------------------
            # 1. Call Dispatch Idempotency Test (/api/call)
            # ---------------------------------------------------------
            print("\n[Test 1] API Idempotency (/api/call)")
            idem_key = "test-dispatch-idem-123"
            payload = {"phone": "+1234567890", "idempotency_key": idem_key}
            
            # Send two concurrent requests with the same idempotency_key
            r1, r2 = await asyncio.gather(
                client.post("/api/call", json=payload),
                client.post("/api/call", json=payload)
            )
            
            statuses = [r1.status_code, r2.status_code]
            if 200 in statuses and 409 in statuses:
                print(f"✅ Pass: Idempotency enforced. Responses: {statuses}")
            else:
                print(f"❌ Fail: Expected one 200 and one 409, got {statuses}")

            # ---------------------------------------------------------
            # 2. Service-level Concurrency Test (Appointments)
            # ---------------------------------------------------------
            print("\n[Test 2] Service Concurrency (appointment_lock)")
            results = await asyncio.gather(
                book_appointment("Alice", "+1001", "2026-10-01", "10:00", "Consult"),
                book_appointment("Bob", "+1002", "2026-10-01", "10:00", "Consult"),
                book_appointment("Charlie", "+1003", "2026-10-01", "10:00", "Consult"),
                return_exceptions=True
            )
            
            successes = [r for r in results if isinstance(r, dict) and r.get("status") == "booked"]
            failures = [r for r in results if isinstance(r, Exception) or (isinstance(r, dict) and r.get("status") in ("unavailable", "error", "duplicate"))]
            
            if len(successes) == 1 and len(failures) == 2:
                print(f"✅ Pass: Distributed lock prevented double booking. Successes: {len(successes)}, Failures: {len(failures)}")
            else:
                print(f"❌ Fail: Expected 1 success, 2 failures. Got successes={len(successes)}, failures={len(failures)}. Results: {results}")

            # ---------------------------------------------------------
            # 3. JobQueue Backpressure Test (QueueFull -> 503)
            # ---------------------------------------------------------
            print("\n[Test 3] Job Queue Backpressure (503 Service Unavailable)")
            # Create 5 mock campaigns to trigger jobs
            campaign_ids = []
            for i in range(5):
                c_resp = await client.post("/api/campaigns", json={
                    "name": f"Test Backpressure {i}",
                    "contacts": [{"phone": f"+100000000{i}"}],
                    "schedule_type": "once"
                })
                campaign_ids.append(c_resp.json()["campaign_id"])
            
            jm = get_job_manager()
            # Temporarily replace handler with a slow one to fill the queue
            original_handler = jm._handlers.get("campaign.run")
            async def slow_handler(p, j):
                await asyncio.sleep(2)
            jm.register_handler("campaign.run", slow_handler)
            
            # Send 5 concurrent manual runs. Max size is 2. 
            # 1 will dequeue and sleep, 2 will pend, leaving 2 to get 503s.
            run_tasks = [client.post(f"/api/campaigns/{c_id}/run") for c_id in campaign_ids]
            resps = await asyncio.gather(*run_tasks)
            
            status_codes = [r.status_code for r in resps]
            if 503 in status_codes:
                print(f"✅ Pass: QueueFull intercepted and 503 returned. Status codes: {status_codes}")
            else:
                print(f"❌ Fail: Expected some 503s. Status codes: {status_codes}")
            
            # Restore handler and wait for slow jobs to drain
            jm.register_handler("campaign.run", original_handler)
            print("   Waiting for slow jobs to drain...")
            await asyncio.sleep(2.5)

            # ---------------------------------------------------------
            # 4. JobManager Failure & Retry Test
            # ---------------------------------------------------------
            print("\n[Test 4] JobManager Failure & Retry Simulation")
            async def failing_handler(p, j):
                raise ValueError("Simulated transient error")
            
            jm.register_handler("test.fail", failing_handler)
            
            job_id = await jm.enqueue("test.fail", {}, max_retries=2)
            print(f"   Enqueued failing job: {job_id}")
            
            # It retries at 1s, then 2s -> total ~3 seconds
            print("   Waiting 4 seconds for retries to exhaust...")
            await asyncio.sleep(4.0)
            
            job_record = await jm._queue.get_job(job_id)
            job_final = job_record.to_dict() if job_record else None
            if job_final and job_final["status"] == JOB_FAILED and job_final["retries"] == 3:
                print(f"✅ Pass: Job respected max_retries and marked FAILED. Retries: {job_final['retries']}")
            else:
                print(f"❌ Fail: Job state incorrect: {job_final}")

            # ---------------------------------------------------------
            # 5. JobManager Idempotency Test
            # ---------------------------------------------------------
            print("\n[Test 5] JobManager Idempotency")
            idem_key_job = "job-idem-123"
            j1 = await jm.enqueue("test.fail", {}, idempotency_key=idem_key_job)
            j2 = await jm.enqueue("test.fail", {}, idempotency_key=idem_key_job)
            
            if j1 == j2:
                print(f"✅ Pass: Job enqueue deduplicated. Job ID: {j1}")
            else:
                print(f"❌ Fail: Got two different job IDs: {j1}, {j2}")

    finally:
        print("\n[*] Shutting down backend...")
        await _shutdown()
        lk_patcher.stop()

if __name__ == "__main__":
    asyncio.run(run_tests())
