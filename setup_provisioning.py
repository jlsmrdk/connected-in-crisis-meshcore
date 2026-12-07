import asyncio
import os
import json
from pathlib import Path
from meshcore import MeshCore, EventType

CHANNEL_IDX = 1
CHANNEL_NAME = "crisis-downlink"
CHANNEL_SECRET = bytes.fromhex(os.environ["MESHCORE_CHANNEL_SECRET_HEX"][:32])


async def configure_common_radio(mc: MeshCore, node_name: str) -> dict:
    """Sets node name, enables auto-contact discovery, and configures the private channel."""
    await mc.commands.set_name(node_name)
    await mc.commands.set_manual_add_contacts(False)

    res = await mc.commands.set_channel(CHANNEL_IDX, CHANNEL_NAME, CHANNEL_SECRET)
    if res.type == EventType.ERROR:
        raise RuntimeError(f"Failed to configure channel: {res.payload}")

    info = await mc.commands.send_appstart()
    return info.payload


async def provision_management(serial_port: str, expected_point_ids: list[str], discovery_window: float = 30.0):
    """Configures the management radio, broadcasts its identity, and builds the node registry."""
    mc = await MeshCore.create_serial(serial_port, 115200)
    try:
        self_info = await configure_common_radio(mc, "MGMT-MAIN")
        mgmt_pubkey = self_info.get("public_key")
        print(f"[MGMT] Configured. Public Key: {mgmt_pubkey}")

        uri_res = await mc.commands.export_contact()
        if uri_res.type != EventType.ERROR:
            print(f"[MGMT] Offline Contact URI: {uri_res.payload}")

        print("[MGMT] Broadcasting flood advertisement and listening for Information Points...")
        await mc.commands.send_advert(flood=True)

        await asyncio.sleep(discovery_window)

        contacts_res = await mc.commands.get_contacts()
        if contacts_res.type == EventType.ERROR:
            raise RuntimeError(f"Could not fetch contacts: {contacts_res.payload}")

        contacts = contacts_res.payload
        registry = {
            "mgmt_pubkey": mgmt_pubkey,
            "channel_idx": CHANNEL_IDX,
            "points": {}
        }

        for pubkey, contact in contacts.items():
            adv_name = contact.get("adv_name", "")
            if adv_name.startswith("IP-"):
                point_id = adv_name.removeprefix("IP-")
                if point_id in expected_point_ids:
                    registry["points"][point_id] = {
                        "adv_name": adv_name,
                        "public_key": pubkey,
                        "pubkey_prefix": pubkey[:12],
                    }
                    print(f"[MGMT] Registered {adv_name} ({pubkey[:12]}...)")

        missing = set(expected_point_ids) - set(registry["points"].keys())
        if missing:
            print(f"[WARN] Missing points after discovery window: {sorted(missing)}")

        Path("nodes_registry.json").write_text(json.dumps(registry, indent=2))
        print("[MGMT] Saved nodes_registry.json")
    finally:
        await mc.disconnect()


async def provision_info_point(serial_port: str, point_id: str, mgmt_contact_uri: str | None = None):
    """Run once on each Information Point (e.g., point_id='001') to join channel & announce itself."""
    mc = await MeshCore.create_serial(serial_port, 115200)
    try:
        await configure_common_radio(mc, f"IP-{point_id}")

        if mgmt_contact_uri:
            await mc.commands.import_contact(mgmt_contact_uri)

        await mc.commands.send_advert(flood=True)
        print(f"[IP-{point_id}] Provisioned and advertised to mesh.")
    finally:
        await mc.disconnect()


if __name__ == "__main__":
    asyncio.run(provision_management("/dev/ttyUSB0", ["001", "002", "003"]))