"""
OutboundAI — Real-World Multi-Worker Validation Script
Runs against live server at http://localhost:8000 using real API credentials.

Phases:
  1. Single call dispatch  (LiveKit + Vobiz SIP)
  2. Concurrent call dispatches  (same phone — idempotency under load)
  3. Concurrent campaign create + trigger
  4. Failure injection  (bad number, bad payload)
  5. Long-run mixed traffic (stats + calls reads)
"""

import asyncio
import time
import uuid
import httpx

BASE_URL   = "http://localhost:8000"
SAFE_PHONE = "+10000000000"        # synthetic — won't reach Vobiz SIP
TIMEOUT    = httpx.Timeout(30.0)   # generous timeout for real API round-trips

results: dict = {}

# ──────────────────────────────────────────────────────────────────────────────
# PHASE 1 — Single Call Dispatch
# ──────────────────────────────────────────────────────────────────────────────
async def phase1_single_dispatch(client: httpx.AsyncClient):
    print("\n" + "="*60)
    print("PHASE 1 — Single Call Dispatch")
    print("="*60)
    idem = str(uuid.uuid4())
    resp = await client.post(f"{BASE_URL}/api/call", json={
        "phone":           SAFE_PHONE,
        "lead_name":       "Validation Lead",
        "business_name":   "TestCorp",
        "service_type":    "Validation",
        "idempotency_key": idem,
    })
    print(f"  Status : {resp.status_code}")
    print(f"  Body   : {resp.json()}")
    results["p1_status"]   = resp.status_code
    results["p1_room"]     = resp.json().get("room", "N/A")
    results["p1_idem_key"] = idem

    # Duplicate request — must 409
    resp2 = await client.post(f"{BASE_URL}/api/call", json={
        "phone":           SAFE_PHONE,
        "idempotency_key": idem,
    })
    print(f"  Duplicate status : {resp2.status_code}  (expected 409)")
    results["p1_duplicate_status"] = resp2.status_code


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 2 — Concurrent Dispatches (same idempotency key)
# ──────────────────────────────────────────────────────────────────────────────
async def phase2_concurrent_dispatch(client: httpx.AsyncClient, concurrency=20):
    print("\n" + "="*60)
    print(f"PHASE 2 — {concurrency} Concurrent Dispatches (same idem key)")
    print("="*60)
    shared_idem = str(uuid.uuid4())

    async def one():
        try:
            return await client.post(f"{BASE_URL}/api/call", json={
                "phone":           SAFE_PHONE,
                "idempotency_key": shared_idem,
            })
        except Exception as e:
            return e

    resps = await asyncio.gather(*[one() for _ in range(concurrency)])

    status_counts: dict = {}
    for r in resps:
        code = r.status_code if not isinstance(r, Exception) else "ERR"
        status_counts[code] = status_counts.get(code, 0) + 1

    print(f"  Status distribution: {status_counts}")
    dispatched = status_counts.get(200, 0)
    dupes      = status_counts.get(409, 0)
    print(f"  Dispatched (200): {dispatched}  — expected 1")
    print(f"  Rejected   (409): {dupes}       — expected {concurrency - 1}")
    results["p2_dispatched"] = dispatched
    results["p2_duplicates"] = dupes
    results["p2_ok"]         = dispatched == 1 and dupes == concurrency - 1


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 3 — Concurrent Campaign Create + Trigger
# ──────────────────────────────────────────────────────────────────────────────
async def phase3_campaigns(client: httpx.AsyncClient, count=5):
    print("\n" + "="*60)
    print(f"PHASE 3 — {count} Campaigns (create + trigger concurrently)")
    print("="*60)

    # Create
    async def create_campaign(i):
        return await client.post(f"{BASE_URL}/api/campaigns", json={
            "name":          f"Validation-Camp-{i}-{uuid.uuid4().hex[:6]}",
            "contacts":      [{"phone": f"+10000{i:05d}"}],
            "schedule_type": "once",
        })

    creates = await asyncio.gather(*[create_campaign(i) for i in range(count)])
    c_ids = []
    for r in creates:
        if not isinstance(r, Exception) and r.status_code == 200:
            c_ids.append(r.json()["campaign_id"])
    print(f"  Campaigns created: {len(c_ids)}/{count}")

    # Trigger all concurrently
    async def trigger(cid):
        try:
            return await client.post(f"{BASE_URL}/api/campaigns/{cid}/run")
        except Exception as e:
            return e

    t0 = time.monotonic()
    triggers = await asyncio.gather(*[trigger(cid) for cid in c_ids])
    elapsed  = time.monotonic() - t0

    status_counts: dict = {}
    for r in triggers:
        code = r.status_code if not isinstance(r, Exception) else "ERR"
        status_counts[code] = status_counts.get(code, 0) + 1
    print(f"  Trigger statuses  : {status_counts}  ({elapsed:.2f}s)")
    print("  Waiting 20s for campaigns to drain...")
    await asyncio.sleep(20)

    # Check job states
    resp = await client.get(f"{BASE_URL}/api/jobs", timeout=30.0)
    if resp.status_code == 200:
        data = resp.json()
        jobs = data.get("jobs", [])
        by_status: dict = {}
        for j in jobs:
            s = j.get("status", "?")
            by_status[s] = by_status.get(s, 0) + 1
        print(f"  Job states: {by_status}")
        results["p3_job_states"] = by_status
    results["p3_triggers"] = status_counts


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 4 — Failure Injection
# ──────────────────────────────────────────────────────────────────────────────
async def phase4_failure_injection(client: httpx.AsyncClient):
    print("\n" + "="*60)
    print("PHASE 4 — Failure Injection")
    print("="*60)

    # 4a: Bad phone format
    r = await client.post(f"{BASE_URL}/api/call", json={"phone": "not-a-number"})
    print(f"  Bad phone format   -> {r.status_code}  (expected 400)")
    results["p4_bad_phone"] = r.status_code

    # 4b: Missing fields
    r = await client.post(f"{BASE_URL}/api/call", json={})
    print(f"  Empty body         -> {r.status_code}  (expected 422)")
    results["p4_missing_fields"] = r.status_code

    # 4c: Campaign with invalid contacts
    r = await client.post(f"{BASE_URL}/api/campaigns", json={
        "name":     "Fail-Camp",
        "contacts": [{"phone": "INVALID"}],
        "schedule_type": "once",
    })
    if r.status_code == 200:
        cid = r.json()["campaign_id"]
        r2 = await client.post(f"{BASE_URL}/api/campaigns/{cid}/run")
        print(f"  Invalid-contact campaign trigger -> {r2.status_code}  (should enqueue)")
        results["p4_invalid_contact_trigger"] = r2.status_code

    # 4d: Non-existent campaign
    r = await client.post(f"{BASE_URL}/api/campaigns/00000000-0000-0000-0000-000000000000/run")
    print(f"  Non-existent campaign  -> {r.status_code}  (expected 404)")
    results["p4_not_found_campaign"] = r.status_code

    # 4e: Non-existent job
    r = await client.get(f"{BASE_URL}/api/jobs/00000000-0000-0000-0000-000000000000")
    print(f"  Non-existent job       -> {r.status_code}  (expected 404)")
    results["p4_not_found_job"] = r.status_code


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 5 — Long-Run Mixed Traffic
# ──────────────────────────────────────────────────────────────────────────────
async def phase5_long_run(client: httpx.AsyncClient, duration=30):
    print("\n" + "="*60)
    print(f"PHASE 5 — Long-Run Mixed Traffic ({duration}s)")
    print("="*60)
    start    = time.monotonic()
    calls    = 0
    errors   = 0
    latencies= []

    while time.monotonic() - start < duration:
        t0 = time.monotonic()
        try:
            r = await client.get(f"{BASE_URL}/api/stats", timeout=10.0)
            latencies.append(time.monotonic() - t0)
            if r.status_code != 200:
                errors += 1
        except Exception:
            errors += 1
        calls += 1
        await asyncio.sleep(0.5)

    avg_lat = sum(latencies) / len(latencies) if latencies else 0
    max_lat = max(latencies) if latencies else 0
    print(f"  Requests: {calls}  Errors: {errors}")
    print(f"  Avg latency: {avg_lat*1000:.1f}ms  Max: {max_lat*1000:.1f}ms")
    results["p5_requests"] = calls
    results["p5_errors"]   = errors
    results["p5_avg_ms"]   = round(avg_lat * 1000, 1)
    results["p5_max_ms"]   = round(max_lat * 1000, 1)


# ──────────────────────────────────────────────────────────────────────────────
# Final Report
# ──────────────────────────────────────────────────────────────────────────────
def print_report():
    print("\n" + "="*60)
    print("FINAL VALIDATION REPORT")
    print("="*60)

    issues = []

    # P1
    p1_ok = results.get("p1_status") == 200
    p1_dup_ok = results.get("p1_duplicate_status") == 409
    print(f"\n[P1] Single Dispatch:  {'PASS' if p1_ok else 'FAIL'}")
    print(f"  Room created:      {results.get('p1_room')}")
    print(f"  Duplicate blocked: {'PASS' if p1_dup_ok else 'FAIL'} ({results.get('p1_duplicate_status')})")
    if not p1_ok:    issues.append("P1: call dispatch failed")
    if not p1_dup_ok: issues.append("P1: duplicate dispatch not blocked")

    # P2
    p2_ok = results.get("p2_ok", False)
    print(f"\n[P2] Concurrent Dispatch (idempotency): {'PASS' if p2_ok else 'FAIL'}")
    print(f"  Dispatched: {results.get('p2_dispatched')}  Duplicates: {results.get('p2_duplicates')}")
    if not p2_ok: issues.append("P2: idempotency race condition detected")

    # P3
    print(f"\n[P3] Campaign Concurrency:")
    print(f"  Trigger codes:   {results.get('p3_triggers')}")
    print(f"  Final job states: {results.get('p3_job_states')}")

    # P4
    print(f"\n[P4] Failure Injection:")
    print(f"  Bad phone  (400): {'PASS' if results.get('p4_bad_phone') == 400 else 'FAIL'}")
    print(f"  Missing body (422): {'PASS' if results.get('p4_missing_fields') == 422 else 'FAIL'}")
    print(f"  Not-found 404: {'PASS' if results.get('p4_not_found_campaign') == 404 else 'FAIL'}")
    for check, key, expected in [
        ("p4_bad_phone", "p4_bad_phone", 400),
        ("p4_missing_fields", "p4_missing_fields", 422),
        ("p4_not_found_campaign", "p4_not_found_campaign", 404),
    ]:
        if results.get(key) != expected:
            issues.append(f"P4: {key} returned {results.get(key)}, expected {expected}")

    # P5
    p5_err_rate = results.get("p5_errors", 0) / max(results.get("p5_requests", 1), 1)
    print(f"\n[P5] Long-Run Stability:")
    print(f"  Requests: {results.get('p5_requests')}  Errors: {results.get('p5_errors')} ({p5_err_rate*100:.1f}%)")
    print(f"  Avg latency: {results.get('p5_avg_ms')}ms  Max: {results.get('p5_max_ms')}ms")
    if p5_err_rate > 0.05:
        issues.append(f"P5: error rate {p5_err_rate*100:.1f}% > 5%")

    # Score
    print(f"\n{'='*60}")
    print(f"Issues Found: {len(issues)}")
    for i in issues:
        print(f"  [!] {i}")

    max_score = 10
    score = max_score - len(issues)
    score = max(0, min(10, score))
    print(f"\nProduction Readiness Score: {score}/10")
    print("="*60)


# ──────────────────────────────────────────────────────────────────────────────
# Entry
# ──────────────────────────────────────────────────────────────────────────────
async def main():
    print("\n" + "="*60)
    print("  OutboundAI — Production Validation")
    print("="*60)
    print("Waiting 2s for server to be ready...")
    await asyncio.sleep(2)

    async with httpx.AsyncClient(timeout=TIMEOUT) as client:
        # Health check first
        try:
            r = await client.get(BASE_URL)
            print(f"Server health: {r.status_code}")
        except Exception as e:
            print(f"ERROR: Cannot reach server — {e}")
            return

        await phase1_single_dispatch(client)
        await phase2_concurrent_dispatch(client, concurrency=20)
        await phase3_campaigns(client, count=5)
        await phase4_failure_injection(client)
        await phase5_long_run(client, duration=30)

    print_report()

if __name__ == "__main__":
    asyncio.run(main())
