import asyncio
import json
from meshcore import MeshCore, EventType

CHANNEL_IDX = 1

async def main():
    mc = await MeshCore.create_serial("/dev/ttyUSB0", 115200)
    await mc.commands.get_contacts()

    acks = []

    async def on_direct(event):
        payload = event.payload
        data = json.loads(payload.get("text", ""))
        print(f"[MGMT] ACK: {data}")
        acks.append(data)

    mc.subscribe(EventType.CONTACT_MSG_RECV, on_direct)
    await mc.start_auto_message_fetching()

    payload = json.dumps({"v": 1, "msg": "Flood warning"})
    await mc.commands.send_chan_msg(CHANNEL_IDX, payload)
    print("[MGMT] Sent v1")

    await asyncio.sleep(20)
    print(f"[MGMT] Got {len(acks)} ACKs")

asyncio.run(main())