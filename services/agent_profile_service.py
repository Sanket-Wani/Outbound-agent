import uuid
from datetime import datetime
from typing import Optional
from core.db_client import get_db

async def get_all_agent_profiles() -> list:
    db = get_db()
    profiles = await db.async_get_list("agent_profiles")
    return sorted(profiles, key=lambda x: x["created_at"])

async def get_agent_profile(profile_id: str) -> Optional[dict]:
    db = get_db()
    profiles = await db.async_get_list("agent_profiles")
    for profile in profiles:
        if profile["id"] == profile_id:
            return profile
    return None

async def create_agent_profile(
    name: str, voice: str = "Aoede", model: str = "gemini-3.1-flash-live-preview",
    system_prompt: Optional[str] = None, enabled_tools: str = "[]", is_default: bool = False,
    language: str = "hinglish",
) -> str:
    profile_id = str(uuid.uuid4())
    db = get_db()
    async with db.profile_lock:
        if is_default:
            profiles = await db.async_get_list("agent_profiles")
            for profile in profiles:
                if profile.get("is_default") == 1:
                    await db.async_update("agent_profiles", "id", profile["id"], {"is_default": 0})
                
        await db.async_insert("agent_profiles", {
            "id": profile_id, "name": name, "voice": voice, "model": model,
            "system_prompt": system_prompt, "enabled_tools": enabled_tools,
            "language": language,
            "is_default": 1 if is_default else 0, "created_at": datetime.now().isoformat(),
        })
    return profile_id

async def update_agent_profile(profile_id: str, updates: dict) -> bool:
    db = get_db()
    async with db.profile_lock:
        profiles = await db.async_get_list("agent_profiles")
        for profile in profiles:
            if profile["id"] == profile_id:
                # Ensure language is handled if present in updates
                await db.async_update("agent_profiles", "id", profile_id, updates)
                return True
    return False

async def delete_agent_profile(profile_id: str) -> bool:
    db = get_db()
    async with db.profile_lock:
        profiles = await db.async_get_list("agent_profiles")
        found = any(p["id"] == profile_id for p in profiles)
        if found:
            await db.async_delete("agent_profiles", "id", profile_id)
    return found

async def set_default_agent_profile(profile_id: str) -> None:
    db = get_db()
    async with db.profile_lock:
        profiles = await db.async_get_list("agent_profiles")
        for profile in profiles:
            if profile["id"] == profile_id:
                if profile.get("is_default") != 1:
                    await db.async_update("agent_profiles", "id", profile["id"], {"is_default": 1})
            else:
                if profile.get("is_default") == 1:
                    await db.async_update("agent_profiles", "id", profile["id"], {"is_default": 0})
