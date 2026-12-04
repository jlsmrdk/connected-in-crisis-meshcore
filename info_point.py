import asyncio
import json
import time
from meshcore import MeshCore, EventType

CHANNEL_IDX = 1
GUARD_INTERVAL_S = 10.0
SLOT_DURATION_S = 2.0

POINT_ID = "001"
POINT_NUM = int(POINT_ID)

def slot_delay():
    return GUARD_INTERVAL_S + (POINT_NUM - 1) * SLOT_DURATION_S

async def main():
    mc = await MeshCore.create_serial("/dev/ttyUSB1", 115200)
    await mc.commands.get_contacts()

    last_version = -1
    pending_ack = None

    async def send_ack(version, t0):
        target = slot_delay()
        elapsed = time.monotonic() - t0
        remaining = target - elapsed
        await asyncio.sleep(remaining)
        dest = mc.get_contact_by_name("MGMT-MAIN")
        if dest is None:
            return
        await mc.commands.send_msg(dest, json.dumps({"id": POINT_ID, "v": version, "s": "ok"}))
        print(f"[IP-{POINT_ID}] ACK v{version}")

    async def on_msg(event):
        nonlocal last_version, pending_ack
        t0 = time.monotonic()
        payload = event.payload

        if payload.get("channel") != CHANNEL_IDX:
            return

        raw = payload.get("text", "")
        try:
            data = json.loads(raw)
            version = data["v"]
            text = data["msg"]
        except (ValueError, KeyError, TypeError):
            return

        if version <= last_version:
            return
        last_version = version

        print(f"[IP-{POINT_ID}] DISPLAY v{version}: {text}")

        if pending_ack and not pending_ack.done():
            pending_ack.cancel()
        pending_ack = asyncio.create_task(send_ack(version, t0))

    mc.subscribe(EventType.CHANNEL_MSG_RECV, on_msg)
    await mc.start_auto_message_fetching()
    while True:
        await asyncio.sleep(3600)

asyncio.run(main())