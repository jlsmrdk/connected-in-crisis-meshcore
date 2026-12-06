import asyncio
import json
import time
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from meshcore import MeshCore, EventType

GUARD_INTERVAL_S = 10.0
SLOT_DURATION_S = 2.0
MESH_JITTER_MARGIN_S = 12.0

class AckStatus(StrEnum):
    UNKNOWN = "unknown"
    STORED_AND_DISPLAYED = "stored_and_displayed"

@dataclass
class PointRecord:
    point_id: str
    public_key: str
    pubkey_prefix: str

@dataclass
class Tracker:
    version: int
    message: str
    published_at: float
    states: dict = field(default_factory=dict)
    timestamps: dict = field(default_factory=dict)
    all_acked: asyncio.Event = field(default_factory=asyncio.Event)

class Dashboard:
    def __init__(self, serial_port, registry_file="nodes_registry.json"):
        self.serial_port = serial_port
        reg = json.loads(Path(registry_file).read_text())
        self.channel_idx = reg["channel_idx"]
        self.points = {
            pid: PointRecord(pid, info["public_key"], info["pubkey_prefix"])
            for pid, info in reg["points"].items()
        }
        self.history = {}
        self.mc = None

    def response_window(self):
        if not self.points:
            return GUARD_INTERVAL_S + MESH_JITTER_MARGIN_S
        max_n = max(int(pid) for pid in self.points)
        return GUARD_INTERVAL_S + (max_n - 1) * SLOT_DURATION_S + MESH_JITTER_MARGIN_S

    async def start(self):
        self.mc = await MeshCore.create_serial(self.serial_port, 115200)
        await self.mc.commands.get_contacts()
        self.mc.subscribe(EventType.CONTACT_MSG_RECV, self._on_ack)
        await self.mc.start_auto_message_fetching()

    async def stop(self):
        await self.mc.stop_auto_message_fetching()
        await self.mc.disconnect()

    async def _on_ack(self, event):
        payload = event.payload
        prefix = payload.get("pubkey_prefix", "")
        try:
            data = json.loads(payload.get("text", ""))
            pid = str(data["id"])
            version = int(data["v"])
            status = str(data["s"])
        except (ValueError, KeyError, TypeError):
            return

        if pid not in self.points:
            print(f"[MGMT] Unknown point ID: {pid}")
            return
        if not self.points[pid].public_key.startswith(prefix):
            print(f"[MGMT] SECURITY: prefix mismatch for IP-{pid}")
            return
        if status != AckStatus.STORED_AND_DISPLAYED:
            return

        tr = self.history.get(version)
        if not tr:
            return
        tr.states[pid] = AckStatus.STORED_AND_DISPLAYED
        tr.timestamps[pid] = time.monotonic() - tr.published_at
        print(f"[MGMT] ACK IP-{pid} v{version} at +{tr.timestamps[pid]:.1f}s")

        if all(s == AckStatus.STORED_AND_DISPLAYED for s in tr.states.values()):
            tr.all_acked.set()

    async def publish(self, version, text):
        tr = Tracker(
            version=version,
            message=text,
            published_at=time.monotonic(),
            states={pid: AckStatus.UNKNOWN for pid in self.points},
        )
        self.history[version] = tr
        payload = json.dumps({"v": version, "msg": text}, separators=(",", ":"))
        res = await self.mc.commands.send_chan_msg(self.channel_idx, payload)
        if res.type == EventType.ERROR:
            raise RuntimeError(f"Broadcast failed: {res.payload}")
        window = self.response_window()
        try:
            await asyncio.wait_for(tr.all_acked.wait(), timeout=window)
            print("[MGMT] All ACKed")
        except asyncio.TimeoutError:
            print("[MGMT] Window expired")
        self.print_dashboard(version)

    def print_dashboard(self, version):
        tr = self.history[version]
        for pid, state in tr.states.items():
            off = f"+{tr.timestamps[pid]:.1f}s" if pid in tr.timestamps else "--- (may still be displayed)"
            print(f"IP-{pid:<7} | {state.value:<22} | {off}")