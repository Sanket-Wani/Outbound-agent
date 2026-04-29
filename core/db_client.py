from __future__ import annotations

import os
import asyncio
from typing import Any
from supabase import create_async_client, AsyncClient

from core.interfaces import LockManager, IdempotencyStore

# ── Lock proxy ────────────────────────────────────────────────────────────────

class _LockProxy:
    __slots__ = ("_lock_manager", "_name", "_timeout", "_cm")

    def __init__(self, lock_manager: LockManager, name: str, timeout: float = 30.0) -> None:
        self._lock_manager = lock_manager
        self._name         = name
        self._timeout      = timeout
        self._cm           = None

    def __aenter__(self):
        self._cm = self._lock_manager.lock(self._name, timeout=self._timeout)
        return self._cm.__aenter__()

    def __aexit__(self, *args):
        return self._cm.__aexit__(*args)


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# DatabaseClient
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

class DatabaseClient:
    """
    Database Client using Supabase AsyncClient.
    """

    def __init__(self) -> None:
        self._connected = False
        self._supabase: AsyncClient | None = None

        self._lock_mgr  : LockManager       | None = None
        self._idem_store: IdempotencyStore   | None = None

    async def connect(self) -> None:
        from core.infra_factory import get_lock_manager, get_idempotency_store
        
        supabase_url = os.environ.get("SUPABASE_URL")
        supabase_key = os.environ.get("SUPABASE_SERVICE_KEY")
        if not supabase_url or not supabase_key:
            raise RuntimeError("Missing SUPABASE_URL or SUPABASE_SERVICE_KEY")
            
        self._supabase = await create_async_client(supabase_url, supabase_key)
        self._lock_mgr   = get_lock_manager()
        self._idem_store = get_idempotency_store()
        self._connected  = True
        print("[*] Database connected (Async Supabase & infra backends attached)")

    async def disconnect(self) -> None:
        self._connected = False

    def is_connected(self) -> bool:
        return self._connected

    # ── Async DB Methods ──────────────────────────────────────────────────────

    async def async_get_list(self, table_name: str) -> list[dict]:
        if not self._supabase:
            return []
        resp = await self._supabase.table(table_name).select("*").execute()
        return resp.data

    async def async_insert(self, table_name: str, row: dict) -> None:
        if not self._supabase:
            return
        await self._supabase.table(table_name).insert(row).execute()

    async def async_update(self, table_name: str, pk_col: str, pk_val: Any, data: dict) -> None:
        if not self._supabase:
            return
        await self._supabase.table(table_name).update(data).eq(pk_col, pk_val).execute()

    async def async_delete(self, table_name: str, pk_col: str, pk_val: Any) -> None:
        if not self._supabase:
            return
        await self._supabase.table(table_name).delete().eq(pk_col, pk_val).execute()

    async def async_upsert(self, table_name: str, data: dict) -> None:
        if not self._supabase:
            return
        await self._supabase.table(table_name).upsert(data).execute()

    # ── Lock proxies ──────────────────────────────────────────────────────────

    def _proxy(self, name: str) -> _LockProxy:
        if self._lock_mgr is None:
            raise RuntimeError("DatabaseClient.connect() must be called before using lock.")
        return _LockProxy(self._lock_mgr, name)

    @property
    def appointment_lock(self) -> _LockProxy: return self._proxy("appointment")
    @property
    def campaign_lock(self) -> _LockProxy: return self._proxy("campaign")
    @property
    def call_lock(self) -> _LockProxy: return self._proxy("call")
    @property
    def settings_lock(self) -> _LockProxy: return self._proxy("settings")
    @property
    def profile_lock(self) -> _LockProxy: return self._proxy("profile")

    # ── Idempotency API ───────────────────────────────────────────────────────

    async def async_check_and_claim(self, key: str) -> bool:
        if self._idem_store is None: raise RuntimeError("Not connected")
        return await self._idem_store.check_and_claim(key)

    async def async_get_idempotency_result(self, key: str) -> Any:
        if self._idem_store is None: return None
        return await self._idem_store.get_result(key)

    async def async_store_idempotency_result(self, key: str, result: Any) -> None:
        if self._idem_store is None: return
        await self._idem_store.store_result(key, result)

    async def async_release_idempotency_key(self, key: str) -> None:
        if self._idem_store is None: return
        await self._idem_store.release(key)


_db_instance: DatabaseClient | None = None

def get_db() -> DatabaseClient:
    global _db_instance
    if _db_instance is None:
        _db_instance = DatabaseClient()
    return _db_instance
