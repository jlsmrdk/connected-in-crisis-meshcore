import asyncio
import os
import json
from pathlib import Path
from meshcore import MeshCore

CHANNEL_IDX = 1
CHANNEL_NAME = "crisis-downlink"
CHANNEL_SECRET = bytes.fromhex(os.environ["MESHCORE_CHANNEL_SECRET_HEX"][:32])


async def provision_management(serial_port: str, discovery_window: float = 30.0) -> None:
    mc = await MeshCore.create_serial(serial_port, 115200)
    try:
        await mc.commands.set_name("MGMT-MAIN")
        await mc.commands.set_channel(CHANNEL_IDX, CHANNEL_NAME, CHANNEL_SECRET)

        info = await mc.commands.send_appstart()
        mgmt_pubkey = info.payload.get("public_key")
        print(f"[MGMT] Public Key: {mgmt_pubkey}")

        print("[MGMT] Broadcasting flood advertisement...")
        await mc.commands.send_advert(flood=True)
        await asyncio.sleep(discovery_window)

        contacts_res = await mc.commands.get_contacts()
        contacts = contacts_res.payload
        print(f"[MGMT] Found {len(contacts)} contact(s) after discovery window")

        registry = {
            "mgmt_pubkey": mgmt_pubkey,
            "channel_idx": CHANNEL_IDX,
            "points": {},
        }
        for pubkey, contact in contacts.items():
            adv_name = contact.get("adv_name", "")
            if adv_name.startswith("IP-"):
                point_id = adv_name.removeprefix("IP-")
                registry["points"][point_id] = {
                    "adv_name": adv_name,
                    "public_key": pubkey,
                    "pubkey_prefix": pubkey[:12],
                }
                print(f"[MGMT] Registered {adv_name} ({pubkey[:12]}...)")

        Path("nodes_registry.json").write_text(json.dumps(registry, indent=2))
        print("[MGMT] Saved nodes_registry.json")
    finally:
        await mc.disconnect()


async def provision_info_point(serial_port: str, point_id: str) -> None:
    mc = await MeshCore.create_serial(serial_port, 115200)
    try:
        await mc.commands.set_name(f"IP-{point_id}")
        await mc.commands.set_channel(CHANNEL_IDX, CHANNEL_NAME, CHANNEL_SECRET)
        await mc.commands.send_advert(flood=True)
        print(f"[IP-{point_id}] Provisioned and advertised.")
    finally:
        await mc.disconnect()


if __name__ == "__main__":
    asyncio.run(provision_management("/dev/ttyUSB0"))