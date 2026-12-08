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
class VersionTracker:
    version: int
    message: str
    published_at: float
    states: dict[str, AckStatus] = field(default_factory=dict)
    ack_timestamps: dict[str, float] = field(default_factory=dict)
    all_acked_event: asyncio.Event = field(default_factory=asyncio.Event)


class CrisisManagementDashboard:
    def __init__(self, serial_port: str, registry_file: str = "nodes_registry.json"):
        self.serial_port = serial_port
        reg = json.loads(Path(registry_file).read_text())
        self.channel_idx: int = reg["channel_idx"]

        self.points: dict[str, PointRecord] = {
            pid: PointRecord(
                point_id=pid,
                public_key=info["public_key"],
                pubkey_prefix=info["pubkey_prefix"],
            )
            for pid, info in reg["points"].items()
        }
        self.history: dict[int, VersionTracker] = {}
        self.mc: MeshCore | None = None

    def calculate_response_window(self) -> float:
        """Computes response window from highest slot index + multi-hop propagation margin."""
        if not self.points:
            return GUARD_INTERVAL_S + MESH_JITTER_MARGIN_S
        max_point_num = max(int(pid) for pid in self.points)
        last_slot_time = GUARD_INTERVAL_S + (max_point_num - 1) * SLOT_DURATION_S
        return last_slot_time + MESH_JITTER_MARGIN_S

    async def start(self) -> None:
        self.mc = await MeshCore.create_serial(self.serial_port, 115200)
        await self.mc.commands.get_contacts()
        self.mc.subscribe(EventType.CONTACT_MSG_RECV, self._on_direct_message)
        await self.mc.start_auto_message_fetching()

    async def stop(self) -> None:
        if self.mc:
            await self.mc.stop_auto_message_fetching()
            await self.mc.disconnect()

    async def _on_direct_message(self, event) -> None:
        payload = event.payload
        sender_prefix = payload.get("pubkey_prefix", "")
        raw_text = payload.get("text", "")

        try:
            data = json.loads(raw_text)
            point_id = str(data["id"])
            version = int(data["v"])
            status = str(data["s"])
        except (ValueError, KeyError, TypeError):
            return

        point = self.points.get(point_id)
        if not point:
            print(f"[WARN] Ignoring ACK from unregistered point ID '{point_id}'")
            return
        if not point.public_key.startswith(sender_prefix):
            print(f"[SECURITY] Prefix mismatch for IP-{point_id}: got {sender_prefix}")
            return

        tracker = self.history.get(version)
        if not tracker:
            return

        if status == AckStatus.STORED_AND_DISPLAYED:
            tracker.states[point_id] = AckStatus.STORED_AND_DISPLAYED
            rtt = time.monotonic() - tracker.published_at
            tracker.ack_timestamps[point_id] = rtt
            print(f"[ACK] IP-{point_id} confirmed v{version} ({status}) at t0 + {rtt:.1f}s")

            if all(s == AckStatus.STORED_AND_DISPLAYED for s in tracker.states.values()):
                tracker.all_acked_event.set()

    async def publish_crisis_message(self, version: int, message_text: str) -> VersionTracker:
        tracker = VersionTracker(
            version=version,
            message=message_text,
            published_at=time.monotonic(),
            states={pid: AckStatus.UNKNOWN for pid in sorted(self.points)},
        )
        self.history[version] = tracker

        wire_payload = json.dumps(
            {"v": version, "msg": message_text},
            separators=(",", ":"),
        )

        res = await self.mc.commands.send_chan_msg(self.channel_idx, wire_payload)
        if res.type == EventType.ERROR:
            raise RuntimeError(f"Downlink broadcast failed: {res.payload}")

        window_s = self.calculate_response_window()
        print(f"\n[BROADCAST] Sent v{version} on channel {self.channel_idx}. Waiting up to {window_s:.0f}s for ACKs...")

        try:
            await asyncio.wait_for(tracker.all_acked_event.wait(), timeout=window_s)
            print(f"[COMPLETE] All {len(self.points)} information points acknowledged v{version}!")
        except asyncio.TimeoutError:
            print(f"[WINDOW CLOSED] Response window ({window_s:.0f}s) expired for v{version}.")

        self.print_dashboard(version)
        return tracker

    def print_dashboard(self, version: int) -> None:
        tracker = self.history[version]
        print(f"\n--- Dashboard State | Message Version {version} ---")
        print(f"{'Point ID':<10} | {'State':<22} | {'Arrival Offset'}")
        print("-" * 52)
        for pid, state in tracker.states.items():
            offset = (
                f"+{tracker.ack_timestamps[pid]:.1f}s"
                if pid in tracker.ack_timestamps
                else "--- (may still be displayed)"
            )
            print(f"IP-{pid:<7} | {state.value:<22} | {offset}")
        print("-" * 52 + "\n")


async def main():
    dashboard = CrisisManagementDashboard(
        serial_port="/dev/ttyUSB0",
        registry_file="nodes_registry.json",
    )
    await dashboard.start()
    try:
        await dashboard.publish_crisis_message(
            version=101,
            message_text="Severe flood warning. Move to upper floors immediately.",
        )
    finally:
        await dashboard.stop()


if __name__ == "__main__":
    asyncio.run(main())