import asyncio
import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from meshcore import MeshCore, EventType

GUARD_INTERVAL_S = 10.0
SLOT_DURATION_S = 2.0
MESH_JITTER_MARGIN_S = 12.0

@dataclass
class PointRecord:
    point_id: str
    public_key: str
    pubkey_prefix: str

@dataclass
class Tracker:
    version: int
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
        max_n = max(int(pid) for pid in self.points)
        return GUARD_INTERVAL_S + (max_n - 1) * SLOT_DURATION_S + MESH_JITTER_MARGIN_S

    async def start(self):
        self.mc = await MeshCore.create_serial(self.serial_port, 115200)
        await self.mc.commands.get_contacts()
        self.mc.subscribe(EventType.CONTACT_MSG_RECV, self._on_ack)
        await self.mc.start_auto_message_fetching()

    async def _on_ack(self, event):
        payload = event.payload
        prefix = payload.get("pubkey_prefix", "")
        try:
            data = json.loads(payload.get("text", ""))
            pid = str(data["id"])
            version = int(data["v"])
        except (ValueError, KeyError, TypeError):
            return

        if pid not in self.points:
            return
        if not self.points[pid].public_key.startswith(prefix):
            return

        tr = self.history.get(version)
        if not tr:
            return
        tr.states[pid] = "stored_and_displayed"
        tr.timestamps[pid] = time.monotonic() - tr.published_at
        print(f"[MGMT] ACK IP-{pid} v{version} at +{tr.timestamps[pid]:.1f}s")

        if len(tr.states) == len(self.points):
            tr.all_acked.set()

    async def publish(self, version, text):
        tr = Tracker(
            version=version,
            published_at=time.monotonic(),
            states={pid: "unknown" for pid in self.points},
        )
        self.history[version] = tr
        payload = json.dumps({"v": version, "msg": text}, separators=(",", ":"))
        await self.mc.commands.send_chan_msg(self.channel_idx, payload)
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
            off = f"+{tr.timestamps[pid]:.1f}s" if pid in tr.timestamps else "---"
            print(f"IP-{pid}: {state} {off}")