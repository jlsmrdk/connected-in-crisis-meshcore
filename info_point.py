import asyncio
import json
import time
from pathlib import Path
from meshcore import MeshCore, EventType

GUARD_INTERVAL_S = 10.0
SLOT_DURATION_S = 2.0

class InformationPointNode:
    def __init__(self, serial_port, point_id, channel_idx, mgmt_name="MGMT-MAIN",
                 storage_dir="./local_state"):
        self.serial_port = serial_port
        self.point_id = point_id
        self.point_num = int(point_id)
        self.channel_idx = channel_idx
        self.mgmt_name = mgmt_name
        self.storage_path = Path(storage_dir) / f"crisis_msg_{point_id}.json"
        self.storage_path.parent.mkdir(parents=True, exist_ok=True)
        self.mc = None
        self.last_version = -1
        self._pending_ack_task = None

    def compute_slot_delay(self):
        return GUARD_INTERVAL_S + (self.point_num - 1) * SLOT_DURATION_S

    def persist_payload(self, version, text):
        record = {"version": version, "message": text, "stored_at": time.time()}
        self.storage_path.write_text(json.dumps(record, indent=2))

    def render_on_display(self, version, text):
        print(f"[IP-{self.point_id}] DISPLAY v{version}: {text}")

    async def _on_channel_message(self, event):
        t0 = time.monotonic()
        payload = event.payload
        if payload.get("channel_idx") != self.channel_idx:
            return

        raw = payload.get("text", "")
        try:
            data = json.loads(raw)
            version = int(data["v"])
            text = str(data["msg"])
        except (ValueError, KeyError, TypeError):
            return

        if version <= self.last_version:
            return
        self.last_version = version

        self.persist_payload(version, text)
        self.render_on_display(version, text)

        if self._pending_ack_task and not self._pending_ack_task.done():
            self._pending_ack_task.cancel()
        self._pending_ack_task = asyncio.create_task(self._transmit_slotted_ack(version, t0))

    async def _transmit_slotted_ack(self, version, t0):
        target = self.compute_slot_delay()
        elapsed = time.monotonic() - t0
        await asyncio.sleep(target - elapsed)

        dest = self.mc.get_contact_by_name(self.mgmt_name)
        await self.mc.commands.send_msg(dest, json.dumps(
            {"id": self.point_id, "v": version, "s": "stored_and_displayed"}))

    async def run(self):
        self.mc = await MeshCore.create_serial(self.serial_port, 115200)
        await self.mc.commands.get_contacts()
        self.mc.subscribe(EventType.CHANNEL_MSG_RECV, self._on_channel_message)
        await self.mc.start_auto_message_fetching()
        try:
            while True:
                await asyncio.sleep(3600)
        finally:
            await self.mc.stop_auto_message_fetching()
            await self.mc.disconnect()

if __name__ == "__main__":
    node = InformationPointNode("/dev/ttyUSB1", "001", 1)
    asyncio.run(node.run())