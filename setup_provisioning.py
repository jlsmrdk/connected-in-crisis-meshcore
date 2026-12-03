import asyncio
import os
from meshcore import MeshCore

CHANNEL_IDX = 1
CHANNEL_NAME = "crisis-downlink"
CHANNEL_SECRET = bytes.fromhex(os.environ["MESHCORE_CHANNEL_SECRET_HEX"][:32])


async def provision_management(serial_port: str) -> None:
    mc = await MeshCore.create_serial(serial_port, 115200)
    try:
        await mc.commands.set_name("MGMT-MAIN")
        await mc.commands.set_channel(CHANNEL_IDX, CHANNEL_NAME, CHANNEL_SECRET)
        info = await mc.commands.send_appstart()
        print(f"[MGMT] Public Key: {info.payload.get('public_key')}")
    finally:
        await mc.disconnect()


async def provision_info_point(serial_port: str, point_id: str) -> None:
    mc = await MeshCore.create_serial(serial_port, 115200)
    try:
        await mc.commands.set_name(f"IP-{point_id}")
        await mc.commands.set_channel(CHANNEL_IDX, CHANNEL_NAME, CHANNEL_SECRET)
        print(f"[IP-{point_id}] Channel configured.")
    finally:
        await mc.disconnect()


if __name__ == "__main__":
    asyncio.run(provision_info_point("/dev/ttyUSB1", "001"))