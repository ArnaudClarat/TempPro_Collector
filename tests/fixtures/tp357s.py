"""ThermoPro TP357S test advertisements."""

from datetime import datetime, timezone


TP357S_LIVE_PACKET_20_2C_75RH = {
    "ble_id": "3DE5",
    "manufacturer_id": 0xCAC2,
    "mac_address": "AA:BB:CC:DD:3D:E5",
    "payload": bytes.fromhex("00 4B 21 0B 01"),
    "time": datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc),
    "monotonic_time": 123.456,
}

# Synthetic packet used to verify signed temperature decoding.
TP357S_NEGATIVE_TEMPERATURE = {
    "manufacturer_id": 0xCEC2,
    "payload": bytes.fromhex("FF 4B 21 0B 01"),
}