import asyncio
import os
from livekit import api
from dotenv import load_dotenv

async def main():
    load_dotenv(".env")
    url = os.getenv("LIVEKIT_URL")
    key = os.getenv("LIVEKIT_API_KEY")
    secret = os.getenv("LIVEKIT_API_SECRET")
    
    print(f"Connecting to {url}...")
    lk = api.LiveKitAPI(url, key, secret)
    try:
        trunks = await lk.sip.list_sip_outbound_trunk(api.ListSIPOutboundTrunkRequest())
        print("Outbound Trunks found:")
        for t in trunks.items:
            print(f"- {t.sip_trunk_id} ({t.address})")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        await lk.aclose()

if __name__ == "__main__":
    asyncio.run(main())
