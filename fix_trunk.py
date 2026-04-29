import asyncio
import os
import ssl
import aiohttp
from livekit import api as lk_api
from dotenv import load_dotenv
from core.db_client import get_db
from core.infra_factory import init_backends
from services.settings_service import get_setting, set_setting

async def main():
    load_dotenv(".env")
    await init_backends()
    db = get_db()
    await db.connect()
    
    url        = await get_setting("LIVEKIT_URL")
    key        = await get_setting("LIVEKIT_API_KEY")
    secret     = await get_setting("LIVEKIT_API_SECRET")
    sip_domain = await get_setting("VOBIZ_SIP_DOMAIN")
    username   = await get_setting("VOBIZ_USERNAME")
    password   = await get_setting("VOBIZ_PASSWORD")
    phone      = await get_setting("VOBIZ_OUTBOUND_NUMBER")

    print(f"URL: {url}")
    print(f"SIP Domain: {sip_domain}")
    print(f"Username: {username}")
    print(f"Phone: {phone}")

    if not all([url, key, secret, sip_domain, username, password, phone]):
        print("Error: Missing credentials in DB.")
        return

    try:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        timeout = aiohttp.ClientTimeout(total=15)
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=ctx), timeout=timeout) as session:
            lk = lk_api.LiveKitAPI(url=url, api_key=key, api_secret=secret, session=session)
            print("Creating SIP trunk...")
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
            print(f"Trunk created: {trunk_id}")
            await set_setting("OUTBOUND_TRUNK_ID", trunk_id)
            print("Setting OUTBOUND_TRUNK_ID updated in DB.")
            await lk.aclose()
    except Exception as e:
        print(f"Error creating trunk: {e}")
    finally:
        await db.disconnect()

if __name__ == "__main__":
    asyncio.run(main())
