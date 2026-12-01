import asyncio
import json
import time
from meshcore import MeshCore, EventType

GUARD_INTERVAL_S = 10.0
SLOT_DURATION_S = 2.0

class Dashboard:
    def __init__(self, serial_port, point_ids, channel_idx):
        self.serial_port = serial_port
        self.point_ids = point_ids
        self.channel_idx = channel_idx
        self.mc = None
        self.acked = {}

    def response_window(self):
        max_idx = len(self.point_ids)
        return GUARD_INTERVAL_S + (max_idx - 1) * SLOT_DURATION_S

    async def start(self):
        self.mc = await MeshCore.create_serial(self.serial_port, 115200)
        await self.mc.commands.get_contacts()
        self.mc.subscribe(EventType.CONTACT_MSG_RECV, self._on_ack)
        await self.mc.start_auto_message_fetching()

    async def _on_ack(self, event):
        payload = event.payload
        try:
            data = json.loads(payload.get("text", ""))
            pid = str(data["id"])
            version = int(data["v"])
        except (ValueError, KeyError, TypeError):
            return

        self.acked.setdefault(version, set()).add(pid)
        print(f"[MGMT] ACK IP-{pid} v{version}")

    async def publish(self, version, text):
        payload = json.dumps({"v": version, "msg": text}, separators=(",", ":"))
        await self.mc.commands.send_chan_msg(self.channel_idx, payload)
        print(f"[MGMT] Sent v{version}; waiting {self.response_window()}s")
        await asyncio.sleep(self.response_window())
        got = self.acked.get(version, set())
        print(f"[MGMT] {len(got)}/{len(self.point_ids)} ACKed: {sorted(got)}")

if __name__ == "__main__":
    async def main():
        d = Dashboard("/dev/ttyUSB0", ["001", "002", "003"], 1)
        await d.start()
        await d.publish(101, "Severe flood warning")
    asyncio.run(main())