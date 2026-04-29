import asyncio
from dotenv import load_dotenv
load_dotenv(".env")
from core.db_client import get_db
from services.settings_service import get_all_settings
from core.infra_factory import init_backends

async def main():
    await init_backends()
    db = get_db()
    await db.connect()
    settings = await get_all_settings()
    for k, v in settings.items():
        if v.get("value"):
            print(f"{k}: {v['value']}")
    await db.disconnect()

if __name__ == "__main__":
    asyncio.run(main())
