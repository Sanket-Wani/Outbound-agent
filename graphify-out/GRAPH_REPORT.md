# Graph Report - C:\Users\sanke\Downloads\outbound agent  (2026-04-29)

## Corpus Check
- 31 files · ~23,580 words
- Verdict: corpus is large enough that graph structure adds value.

## Summary
- 474 nodes · 1074 edges · 67 communities detected
- Extraction: 43% EXTRACTED · 57% INFERRED · 0% AMBIGUOUS · INFERRED: 609 edges (avg confidence: 0.67)
- Token cost: 0 input · 0 output

## Community Hubs (Navigation)
- [[_COMMUNITY_Community 0|Community 0]]
- [[_COMMUNITY_Community 1|Community 1]]
- [[_COMMUNITY_Community 2|Community 2]]
- [[_COMMUNITY_Community 3|Community 3]]
- [[_COMMUNITY_Community 4|Community 4]]
- [[_COMMUNITY_Community 5|Community 5]]
- [[_COMMUNITY_Community 6|Community 6]]
- [[_COMMUNITY_Community 7|Community 7]]
- [[_COMMUNITY_Community 8|Community 8]]
- [[_COMMUNITY_Community 9|Community 9]]
- [[_COMMUNITY_Community 10|Community 10]]
- [[_COMMUNITY_Community 11|Community 11]]
- [[_COMMUNITY_Community 12|Community 12]]
- [[_COMMUNITY_Community 13|Community 13]]
- [[_COMMUNITY_Community 14|Community 14]]
- [[_COMMUNITY_Community 15|Community 15]]
- [[_COMMUNITY_Community 16|Community 16]]
- [[_COMMUNITY_Community 17|Community 17]]
- [[_COMMUNITY_Community 18|Community 18]]
- [[_COMMUNITY_Community 19|Community 19]]
- [[_COMMUNITY_Community 20|Community 20]]
- [[_COMMUNITY_Community 21|Community 21]]
- [[_COMMUNITY_Community 22|Community 22]]
- [[_COMMUNITY_Community 23|Community 23]]
- [[_COMMUNITY_Community 24|Community 24]]
- [[_COMMUNITY_Community 25|Community 25]]
- [[_COMMUNITY_Community 26|Community 26]]
- [[_COMMUNITY_Community 27|Community 27]]
- [[_COMMUNITY_Community 28|Community 28]]
- [[_COMMUNITY_Community 29|Community 29]]
- [[_COMMUNITY_Community 30|Community 30]]
- [[_COMMUNITY_Community 31|Community 31]]
- [[_COMMUNITY_Community 32|Community 32]]
- [[_COMMUNITY_Community 33|Community 33]]
- [[_COMMUNITY_Community 34|Community 34]]
- [[_COMMUNITY_Community 35|Community 35]]
- [[_COMMUNITY_Community 36|Community 36]]
- [[_COMMUNITY_Community 37|Community 37]]
- [[_COMMUNITY_Community 38|Community 38]]
- [[_COMMUNITY_Community 39|Community 39]]
- [[_COMMUNITY_Community 40|Community 40]]
- [[_COMMUNITY_Community 41|Community 41]]
- [[_COMMUNITY_Community 42|Community 42]]
- [[_COMMUNITY_Community 43|Community 43]]
- [[_COMMUNITY_Community 44|Community 44]]
- [[_COMMUNITY_Community 45|Community 45]]
- [[_COMMUNITY_Community 46|Community 46]]
- [[_COMMUNITY_Community 47|Community 47]]
- [[_COMMUNITY_Community 48|Community 48]]
- [[_COMMUNITY_Community 49|Community 49]]
- [[_COMMUNITY_Community 50|Community 50]]
- [[_COMMUNITY_Community 51|Community 51]]
- [[_COMMUNITY_Community 52|Community 52]]
- [[_COMMUNITY_Community 53|Community 53]]
- [[_COMMUNITY_Community 54|Community 54]]
- [[_COMMUNITY_Community 55|Community 55]]
- [[_COMMUNITY_Community 56|Community 56]]
- [[_COMMUNITY_Community 57|Community 57]]
- [[_COMMUNITY_Community 58|Community 58]]
- [[_COMMUNITY_Community 59|Community 59]]
- [[_COMMUNITY_Community 60|Community 60]]
- [[_COMMUNITY_Community 61|Community 61]]
- [[_COMMUNITY_Community 62|Community 62]]
- [[_COMMUNITY_Community 63|Community 63]]
- [[_COMMUNITY_Community 64|Community 64]]
- [[_COMMUNITY_Community 65|Community 65]]
- [[_COMMUNITY_Community 66|Community 66]]

## God Nodes (most connected - your core abstractions)
1. `JobQueue` - 50 edges
2. `QueueFull` - 46 edges
3. `get_db()` - 45 edges
4. `LockManager` - 45 edges
5. `IdempotencyStore` - 45 edges
6. `RedisJobQueue` - 33 edges
7. `LockTimeout` - 28 edges
8. `LocalJobQueue` - 28 edges
9. `RedisIdempotencyStore` - 25 edges
10. `LocalIdempotencyStore` - 23 edges

## Surprising Connections (you probably didn't know these)
- `Load DB settings into os.environ before worker starts.` --uses--> `AppointmentTools`  [INFERRED]
  C:\Users\sanke\Downloads\outbound agent\agent.py → C:\Users\sanke\Downloads\outbound agent\tools\appointment_tools.py
- `Run once per worker process before any jobs are dispatched.` --uses--> `AppointmentTools`  [INFERRED]
  C:\Users\sanke\Downloads\outbound agent\agent.py → C:\Users\sanke\Downloads\outbound agent\tools\appointment_tools.py
- `api_update_notes()` --calls--> `update_call_notes()`  [INFERRED]
  C:\Users\sanke\Downloads\outbound agent\server.py → C:\Users\sanke\Downloads\outbound agent\services\call_service.py
- `api_cancel_appointment()` --calls--> `cancel_appointment()`  [INFERRED]
  C:\Users\sanke\Downloads\outbound agent\server.py → C:\Users\sanke\Downloads\outbound agent\services\appointment_service.py
- `api_clear_logs()` --calls--> `clear_errors()`  [INFERRED]
  C:\Users\sanke\Downloads\outbound agent\server.py → C:\Users\sanke\Downloads\outbound agent\services\error_log_service.py

## Communities

### Community 0 - "Community 0"
Cohesion: 0.06
Nodes (64): ABC, core/db_client.py — Singleton DatabaseClient with per-resource async locks.  Loc, Intercepts dictionary value updates and pushes them to Supabase., Synchronous wrapper that runs the async IdempotencyStore in the         running, Async-native idempotency check. Prefer this over the sync wrapper., Release a claimed key (allow retry after failure)., Intercepts list appends and pushes them to Supabase., Database Client using Supabase AsyncClient. (+56 more)

### Community 1 - "Community 1"
Cohesion: 0.07
Nodes (32): close_backends(), Raised when the idempotency store backend is unreachable., StoreUnavailable, get_job_manager(), Job, JobManager, JobQueue, core/infra/redis_backend.py — Redis-backed implementations of all three interfac (+24 more)

### Community 2 - "Community 2"
Cohesion: 0.07
Nodes (53): create_agent_profile(), delete_agent_profile(), get_agent_profile(), get_all_agent_profiles(), set_default_agent_profile(), update_agent_profile(), book_appointment(), cancel_appointment() (+45 more)

### Community 3 - "Community 3"
Cohesion: 0.06
Nodes (41): BaseModel, main(), main(), AgentProfileRequest, api_cancel_appointment(), api_clear_logs(), api_create_agent_profile(), api_delete_agent_profile() (+33 more)

### Community 4 - "Community 4"
Cohesion: 0.11
Nodes (17): Agent, _build_session(), entrypoint(), load_db_settings_to_env(), _log(), OutboundAssistant, _prewarm(), Run once per worker process before any jobs are dispatched. (+9 more)

### Community 5 - "Community 5"
Cohesion: 0.11
Nodes (8): get_logger(), _JSONHandler, core/logger.py — Structured JSON logger for OutboundAI.  Usage:     from core.lo, Log at ERROR level, always including the current exception traceback., Return a cached StructuredLogger for *name*., Emit one JSON object per log record to stderr., Thin wrapper around stdlib Logger that injects a 'source_name' field and     sup, StructuredLogger

### Community 6 - "Community 6"
Cohesion: 0.14
Nodes (19): Load mock DB settings into os.environ before worker starts., AppointmentTools, book_appointment(), book_calcom(), cancel_calcom(), end_call(), tools/appointment_tools.py — Agent function tools with hardened execution.  Chan, Idempotent: key = SHA1(phone + date + time).         If the same slot is submitt (+11 more)

### Community 7 - "Community 7"
Cohesion: 0.09
Nodes (3): AsyncContextManagerLock, core/interfaces.py — Abstract base classes for all infrastructure primitives.  T, Protocol for the object returned by LockManager.lock().

### Community 8 - "Community 8"
Cohesion: 0.13
Nodes (9): bind_context(), Bind tracing context for the current async task., Return tool methods filtered by the enabled list. Empty list = all enabled., Manages all available tools for the agent.     Provides methods to register tool, ToolRegistry, _job_handler_campaign_run(), Called by JobManager worker. Raises on failure so worker retries., Inject a request-scoped UUID into every log line for this request. (+1 more)

### Community 9 - "Community 9"
Cohesion: 0.22
Nodes (7): _compress_lock_for(), appointment_lock(), call_lock(), campaign_lock(), _LockProxy, profile_lock(), settings_lock()

### Community 10 - "Community 10"
Cohesion: 0.39
Nodes (8): main(), phase1_single_dispatch(), phase2_concurrent_dispatch(), phase3_campaigns(), phase4_failure_injection(), phase5_long_run(), print_report(), OutboundAI — Real-World Multi-Worker Validation Script Runs against live server

### Community 11 - "Community 11"
Cohesion: 1.0
Nodes (0): 

### Community 12 - "Community 12"
Cohesion: 1.0
Nodes (2): Chart.js, Dashboard UI

### Community 13 - "Community 13"
Cohesion: 1.0
Nodes (0): 

### Community 14 - "Community 14"
Cohesion: 1.0
Nodes (1): Return an async context manager that acquires/releases the named lock.

### Community 15 - "Community 15"
Cohesion: 1.0
Nodes (1): Release any backend connections held by this manager.

### Community 16 - "Community 16"
Cohesion: 1.0
Nodes (1): Atomically claim *key*.         Returns True  → first claim, caller should proce

### Community 17 - "Community 17"
Cohesion: 1.0
Nodes (1): Return the result stored for this key, or None if not yet stored.

### Community 18 - "Community 18"
Cohesion: 1.0
Nodes (1): Persist the operation result for idempotent repeaters to retrieve.

### Community 19 - "Community 19"
Cohesion: 1.0
Nodes (1): Delete a key so the operation can be retried.         Call this when the operati

### Community 20 - "Community 20"
Cohesion: 1.0
Nodes (1): Release backend connections.

### Community 21 - "Community 21"
Cohesion: 1.0
Nodes (1): Maximum number of pending jobs. 0 = unlimited.

### Community 22 - "Community 22"
Cohesion: 1.0
Nodes (1): Persist and queue a job.         Raises QueueFull if at capacity.         Must b

### Community 23 - "Community 23"
Cohesion: 1.0
Nodes (1): Pop the next pending job, move it to the processing ledger.         Returns None

### Community 24 - "Community 24"
Cohesion: 1.0
Nodes (1): Mark job as successfully completed.         Removes it from the processing ledge

### Community 25 - "Community 25"
Cohesion: 1.0
Nodes (1): Mark job as failed for this attempt.         Removes it from the processing ledg

### Community 26 - "Community 26"
Cohesion: 1.0
Nodes (1): Persist updated job state (status, retries, timestamps, error).

### Community 27 - "Community 27"
Cohesion: 1.0
Nodes (1): Retrieve a job by ID. Returns None if not found.

### Community 28 - "Community 28"
Cohesion: 1.0
Nodes (1): List jobs with optional filters.

### Community 29 - "Community 29"
Cohesion: 1.0
Nodes (1): Number of jobs currently waiting in the pending queue.

### Community 30 - "Community 30"
Cohesion: 1.0
Nodes (1): On startup: find jobs stuck in 'processing' (crashed workers)         and re-enq

### Community 31 - "Community 31"
Cohesion: 1.0
Nodes (1): Release backend connections.

### Community 32 - "Community 32"
Cohesion: 1.0
Nodes (0): 

### Community 33 - "Community 33"
Cohesion: 1.0
Nodes (0): 

### Community 34 - "Community 34"
Cohesion: 1.0
Nodes (0): 

### Community 35 - "Community 35"
Cohesion: 1.0
Nodes (1): Interpolate lead/business details into the prompt template.

### Community 36 - "Community 36"
Cohesion: 1.0
Nodes (1): List background jobs. Query params: status, job_type, limit.

### Community 37 - "Community 37"
Cohesion: 1.0
Nodes (1): Get a single job by ID.

### Community 38 - "Community 38"
Cohesion: 1.0
Nodes (1): List background jobs. Query params: status, job_type, limit.

### Community 39 - "Community 39"
Cohesion: 1.0
Nodes (1): Get a single job by ID.

### Community 40 - "Community 40"
Cohesion: 1.0
Nodes (1): Increment run stats (not overwrite) and set final status.

### Community 41 - "Community 41"
Cohesion: 1.0
Nodes (1): Execute a campaign (mock implementation).      Guards:     1. Idempotency key ch

### Community 42 - "Community 42"
Cohesion: 1.0
Nodes (1): Persist a log entry to in-memory store AND emit via structured logger.     Never

### Community 43 - "Community 43"
Cohesion: 1.0
Nodes (1): Log a non-error structured event (info level).     Preferred over log_error("inf

### Community 44 - "Community 44"
Cohesion: 1.0
Nodes (1): Returns True if slot is available (no existing active booking).

### Community 45 - "Community 45"
Cohesion: 1.0
Nodes (1): Atomically check availability and book a slot.      Returns:         {"status":

### Community 46 - "Community 46"
Cohesion: 1.0
Nodes (1): Increment run stats (not overwrite) and set final status.

### Community 47 - "Community 47"
Cohesion: 1.0
Nodes (1): Execute a campaign (mock implementation).      Guards:     1. Idempotency key ch

### Community 48 - "Community 48"
Cohesion: 1.0
Nodes (1): Inject a request-scoped UUID into every log line for this request.

### Community 49 - "Community 49"
Cohesion: 1.0
Nodes (1): Called by JobManager worker. Raises on failure so worker retries.

### Community 50 - "Community 50"
Cohesion: 1.0
Nodes (1): Stable key per campaign + day, prevents scheduler + manual double-fire.

### Community 51 - "Community 51"
Cohesion: 1.0
Nodes (1): List background jobs. Query params: status, job_type, limit.

### Community 52 - "Community 52"
Cohesion: 1.0
Nodes (1): Get a single job by ID.

### Community 53 - "Community 53"
Cohesion: 1.0
Nodes (1): Mock Database Client for development.     Replace with actual Supabase/PostgreSQ

### Community 54 - "Community 54"
Cohesion: 1.0
Nodes (1): Attempt to claim *key* for the first time.          Returns:             True  →

### Community 55 - "Community 55"
Cohesion: 1.0
Nodes (1): Return the stored result for an already-claimed key, or None.

### Community 56 - "Community 56"
Cohesion: 1.0
Nodes (1): Update the result stored for a key (call after the operation succeeds).

### Community 57 - "Community 57"
Cohesion: 1.0
Nodes (1): Single-worker async job queue.      Under 100+ concurrent users all campaign/dis

### Community 58 - "Community 58"
Cohesion: 1.0
Nodes (1): Enqueue a job. Returns the job_id.          If idempotency_key is provided and a

### Community 59 - "Community 59"
Cohesion: 1.0
Nodes (1): Remove oldest completed/failed jobs once we exceed the history cap.

### Community 60 - "Community 60"
Cohesion: 1.0
Nodes (1): Mock Database Client for development.     Replace with actual Supabase/PostgreSQ

### Community 61 - "Community 61"
Cohesion: 1.0
Nodes (1): Returns True if slot is available (no existing booking).

### Community 62 - "Community 62"
Cohesion: 1.0
Nodes (1): Mock implementation of running a campaign.

### Community 63 - "Community 63"
Cohesion: 1.0
Nodes (1): All function tools available to the appointment-booking agent.

### Community 64 - "Community 64"
Cohesion: 1.0
Nodes (1): LiveKit Agents

### Community 65 - "Community 65"
Cohesion: 1.0
Nodes (1): FastAPI

### Community 66 - "Community 66"
Cohesion: 1.0
Nodes (1): Supabase

## Knowledge Gaps
- **94 isolated node(s):** `Interpolate lead/business details into the prompt template.`, `FastAPI backend for the OutboundAI dashboard.`, `Inject a request-scoped UUID into every log line for this request.`, `Called by JobManager worker. Raises on failure so worker retries.`, `Stable key per campaign + day, prevents scheduler + manual double-fire.` (+89 more)
  These have ≤1 connection - possible missing edges or undocumented components.
- **Thin community `Community 11`** (2 nodes): `list_trunks.py`, `main()`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 12`** (2 nodes): `Chart.js`, `Dashboard UI`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 13`** (1 nodes): `test_call.py`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 14`** (1 nodes): `Return an async context manager that acquires/releases the named lock.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 15`** (1 nodes): `Release any backend connections held by this manager.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 16`** (1 nodes): `Atomically claim *key*.         Returns True  → first claim, caller should proce`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 17`** (1 nodes): `Return the result stored for this key, or None if not yet stored.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 18`** (1 nodes): `Persist the operation result for idempotent repeaters to retrieve.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 19`** (1 nodes): `Delete a key so the operation can be retried.         Call this when the operati`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 20`** (1 nodes): `Release backend connections.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 21`** (1 nodes): `Maximum number of pending jobs. 0 = unlimited.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 22`** (1 nodes): `Persist and queue a job.         Raises QueueFull if at capacity.         Must b`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 23`** (1 nodes): `Pop the next pending job, move it to the processing ledger.         Returns None`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 24`** (1 nodes): `Mark job as successfully completed.         Removes it from the processing ledge`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 25`** (1 nodes): `Mark job as failed for this attempt.         Removes it from the processing ledg`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 26`** (1 nodes): `Persist updated job state (status, retries, timestamps, error).`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 27`** (1 nodes): `Retrieve a job by ID. Returns None if not found.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 28`** (1 nodes): `List jobs with optional filters.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 29`** (1 nodes): `Number of jobs currently waiting in the pending queue.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 30`** (1 nodes): `On startup: find jobs stuck in 'processing' (crashed workers)         and re-enq`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 31`** (1 nodes): `Release backend connections.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 32`** (1 nodes): `__init__.py`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 33`** (1 nodes): `__init__.py`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 34`** (1 nodes): `__init__.py`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 35`** (1 nodes): `Interpolate lead/business details into the prompt template.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 36`** (1 nodes): `List background jobs. Query params: status, job_type, limit.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 37`** (1 nodes): `Get a single job by ID.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 38`** (1 nodes): `List background jobs. Query params: status, job_type, limit.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 39`** (1 nodes): `Get a single job by ID.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 40`** (1 nodes): `Increment run stats (not overwrite) and set final status.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 41`** (1 nodes): `Execute a campaign (mock implementation).      Guards:     1. Idempotency key ch`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 42`** (1 nodes): `Persist a log entry to in-memory store AND emit via structured logger.     Never`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 43`** (1 nodes): `Log a non-error structured event (info level).     Preferred over log_error("inf`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 44`** (1 nodes): `Returns True if slot is available (no existing active booking).`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 45`** (1 nodes): `Atomically check availability and book a slot.      Returns:         {"status":`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 46`** (1 nodes): `Increment run stats (not overwrite) and set final status.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 47`** (1 nodes): `Execute a campaign (mock implementation).      Guards:     1. Idempotency key ch`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 48`** (1 nodes): `Inject a request-scoped UUID into every log line for this request.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 49`** (1 nodes): `Called by JobManager worker. Raises on failure so worker retries.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 50`** (1 nodes): `Stable key per campaign + day, prevents scheduler + manual double-fire.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 51`** (1 nodes): `List background jobs. Query params: status, job_type, limit.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 52`** (1 nodes): `Get a single job by ID.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 53`** (1 nodes): `Mock Database Client for development.     Replace with actual Supabase/PostgreSQ`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 54`** (1 nodes): `Attempt to claim *key* for the first time.          Returns:             True  →`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 55`** (1 nodes): `Return the stored result for an already-claimed key, or None.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 56`** (1 nodes): `Update the result stored for a key (call after the operation succeeds).`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 57`** (1 nodes): `Single-worker async job queue.      Under 100+ concurrent users all campaign/dis`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 58`** (1 nodes): `Enqueue a job. Returns the job_id.          If idempotency_key is provided and a`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 59`** (1 nodes): `Remove oldest completed/failed jobs once we exceed the history cap.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 60`** (1 nodes): `Mock Database Client for development.     Replace with actual Supabase/PostgreSQ`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 61`** (1 nodes): `Returns True if slot is available (no existing booking).`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 62`** (1 nodes): `Mock implementation of running a campaign.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 63`** (1 nodes): `All function tools available to the appointment-booking agent.`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 64`** (1 nodes): `LiveKit Agents`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 65`** (1 nodes): `FastAPI`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.
- **Thin community `Community 66`** (1 nodes): `Supabase`
  Too small to be a meaningful cluster - may be noise or needs more connections extracted.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `get_db()` connect `Community 2` to `Community 9`, `Community 3`, `Community 4`, `Community 1`?**
  _High betweenness centrality (0.103) - this node is a cross-community bridge._
- **Why does `QueueFull` connect `Community 0` to `Community 1`, `Community 6`, `Community 7`?**
  _High betweenness centrality (0.092) - this node is a cross-community bridge._
- **Why does `DatabaseClient` connect `Community 2` to `Community 0`, `Community 9`, `Community 3`, `Community 4`?**
  _High betweenness centrality (0.083) - this node is a cross-community bridge._
- **Are the 47 inferred relationships involving `JobQueue` (e.g. with `core/infra_factory.py — Environment-driven infrastructure backend selection.  Co` and `Quick PING to verify Redis is up before committing to the Redis backend.`) actually correct?**
  _`JobQueue` has 47 INFERRED edges - model-reasoned connections that need verification._
- **Are the 42 inferred relationships involving `QueueFull` (e.g. with `Job` and `JobManager`) actually correct?**
  _`QueueFull` has 42 INFERRED edges - model-reasoned connections that need verification._
- **Are the 43 inferred relationships involving `get_db()` (e.g. with `_prewarm()` and `main()`) actually correct?**
  _`get_db()` has 43 INFERRED edges - model-reasoned connections that need verification._
- **Are the 42 inferred relationships involving `LockManager` (e.g. with `_LockProxy` and `DatabaseClient`) actually correct?**
  _`LockManager` has 42 INFERRED edges - model-reasoned connections that need verification._