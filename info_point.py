import asyncio
import json
from meshcore import MeshCore, EventType

CHANNEL_IDX = 1

async def main():
    mc = await MeshCore.create_serial("/dev/ttyUSB1", 115200)
    await mc.commands.get_contacts()

    async def on_msg(event):
        payload = event.payload
        raw = payload.get("text", "")
        try:
            data = json.loads(raw)
        except ValueError:
            return
        version = data["v"]
        text = data["msg"]
        print(f"[IP] Got v{version}: {text}")

        dest = mc.get_contact_by_name("MGMT-MAIN")
        await mc.commands.send_msg(dest, json.dumps({"v": version, "s": "ok"}))

    mc.subscribe(EventType.CHANNEL_MSG_RECV, on_msg)
    await mc.start_auto_message_fetching()

    while True:
        await asyncio.sleep(3600)

asyncio.run(main())