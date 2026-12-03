import asyncio
import os
from meshcore import MeshCore

CHANNEL_IDX = 1
CHANNEL_SECRET = bytes.fromhex(os.environ["MESHCORE_CHANNEL_SECRET_HEX"])


async def main():
    mc = await MeshCore.create_serial("/dev/ttyUSB0", 115200)
    try:
        await mc.commands.set_name("MGMT-MAIN")
        await mc.commands.set_channel(CHANNEL_IDX, "crisis-downlink", CHANNEL_SECRET)
        print("[MGMT] Channel configured.")
    finally:
        await mc.disconnect()


if __name__ == "__main__":
    asyncio.run(main())