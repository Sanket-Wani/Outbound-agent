"""
Sync .env credentials into Supabase settings table.
Run once: python sync_settings.py
"""
import asyncio, os
from dotenv import load_dotenv

load_dotenv(".env")

KEYS_TO_SYNC = [
    "LIVEKIT_URL",
    "LIVEKIT_API_KEY",
    "LIVEKIT_API_SECRET",
    "GOOGLE_API_KEY",
    "GEMINI_MODEL",
    "GEMINI_TTS_VOICE",
    "USE_GEMINI_REALTIME",
    "VOBIZ_SIP_DOMAIN",
    "VOBIZ_USERNAME",
    "VOBIZ_PASSWORD",
    "VOBIZ_OUTBOUND_NUMBER",
    "OUTBOUND_TRUNK_ID",
    "DEFAULT_TRANSFER_NUMBER",
]

async def main():
    from services.settings_service import save_settings
    from core.db_client import get_db

    from core.infra_factory import init_backends
    await init_backends()

    db = get_db()
    await db.connect()

    settings = {}
    for k in KEYS_TO_SYNC:
        v = os.getenv(k, "")
        if v:
            settings[k] = v
            print(f"  OK  {k} = {v[:20]}{'...' if len(v) > 20 else ''}")
        else:
            print(f"  --  {k} -- not set in .env, skipping")

    await save_settings(settings)
    print(f"\nDone: Synced {len(settings)} settings to Supabase DB")

asyncio.run(main())
