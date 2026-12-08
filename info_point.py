import asyncio
import json
import time
from pathlib import Path
from meshcore import MeshCore, EventType

GUARD_INTERVAL_S = 10.0
SLOT_DURATION_S = 2.0


class InformationPointNode:
    def __init__(
        self,
        serial_port: str,
        point_id: str,
        channel_idx: int,
        mgmt_pubkey: str | None = None,
        mgmt_name: str = "MGMT-MAIN",
        storage_dir: str = "./local_state",
    ):
        self.serial_port = serial_port
        self.point_id = point_id
        self.point_num = int(point_id)
        if self.point_num < 1:
            raise ValueError("point_id must be a 1-based numeric string like '001'")

        self.channel_idx = channel_idx
        self.mgmt_pubkey = mgmt_pubkey
        self.mgmt_name = mgmt_name
        self.storage_path = Path(storage_dir) / f"crisis_msg_{point_id}.json"
        self.storage_path.parent.mkdir(parents=True, exist_ok=True)

        self.mc: MeshCore | None = None
        self.last_version: int = -1
        self._pending_ack_task: asyncio.Task | None = None

    def compute_slot_delay(self) -> float:
        """Point 001 -> 10s, Point 002 -> 12s, Point 003 -> 14s..."""
        return GUARD_INTERVAL_S + (self.point_num - 1) * SLOT_DURATION_S

    def persist_payload(self, version: int, text: str) -> None:
        """Atomically writes crisis payload to local non-volatile storage."""
        record = {
            "version": version,
            "message": text,
            "stored_at": time.time(),
        }
        tmp_path = self.storage_path.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(record, indent=2))
        tmp_path.replace(self.storage_path)

    def render_on_display(self, version: int, text: str) -> None:
        """Replace with actual e-Paper / LED matrix / HDMI display driver call."""
        print(f"\n================ DISPLAY [IP-{self.point_id}] ================")
        print(f"CRISIS ALERT (v{version}): {text}")
        print("=======================================================\n")

    def _resolve_mgmt_destination(self):
        """Resolves Management contact by explicit 64-char hex pubkey or advertised name."""
        if self.mgmt_pubkey:
            return self.mgmt_pubkey
        contact = self.mc.get_contact_by_name(self.mgmt_name)
        if not contact:
            raise LookupError(f"Management node '{self.mgmt_name}' not found in radio contacts.")
        return contact

    async def _on_channel_message(self, event) -> None:
        t0 = time.monotonic()
        payload = event.payload

        if payload.get("channel_idx") != self.channel_idx:
            return

        raw_text = payload.get("text", "")
        try:
            data = json.loads(raw_text)
            version = int(data["v"])
            crisis_text = str(data["msg"])
        except (ValueError, KeyError, TypeError):
            return

        if version <= self.last_version:
            return

        self.last_version = version

        self.persist_payload(version, crisis_text)
        self.render_on_display(version, crisis_text)

        if self._pending_ack_task and not self._pending_ack_task.done():
            self._pending_ack_task.cancel()

        self._pending_ack_task = asyncio.create_task(self._transmit_slotted_ack(version, t0))

    async def _transmit_slotted_ack(self, version: int, t0: float) -> None:
        target_delay = self.compute_slot_delay()
        elapsed = time.monotonic() - t0
        remaining_sleep = max(0.0, target_delay - elapsed)

        print(f"[IP-{self.point_id}] Waiting {remaining_sleep:.2f}s for TX slot (t0 + {target_delay:.0f}s)...")
        await asyncio.sleep(remaining_sleep)

        ack_payload = json.dumps(
            {
                "id": self.point_id,
                "v": version,
                "s": "stored_and_displayed",
            },
            separators=(",", ":"),
        )

        try:
            dest = self._resolve_mgmt_destination()
            res = await self.mc.commands.send_msg(dest, ack_payload)
            if res.type == EventType.ERROR:
                print(f"[IP-{self.point_id}] Unicast ACK failed: {res.payload}")
            else:
                print(f"[IP-{self.point_id}] Unicast ACK transmitted for v{version}")
        except Exception as exc:
            print(f"[IP-{self.point_id}] Error sending ACK: {exc}")

    async def run(self) -> None:
        self.mc = await MeshCore.create_serial(self.serial_port, 115200)
        await self.mc.commands.get_contacts()

        self.mc.subscribe(EventType.CHANNEL_MSG_RECV, self._on_channel_message)
        await self.mc.start_auto_message_fetching()
        print(f"[IP-{self.point_id}] Listening on channel {self.channel_idx} (slot offset: +{self.compute_slot_delay():.0f}s)")

        try:
            while True:
                await asyncio.sleep(3600)
        finally:
            await self.mc.stop_auto_message_fetching()
            await self.mc.disconnect()


if __name__ == "__main__":
    node = InformationPointNode(
        serial_port="/dev/ttyUSB1",
        point_id="001",
        channel_idx=1,
        mgmt_name="MGMT-MAIN",
    )
    asyncio.run(node.run())