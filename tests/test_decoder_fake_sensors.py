
import asyncio, time, unittest, sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "collector"))

from decoder import MeasureParser


FAKE_SENSORS = {
    "A101": {
        "mac": "02:00:00:00:A1:01",
        "db_id": 101,
        "room_id": 201,
        "room_name": "Pièce fictive A",
        "manufacturer_id": 0xA2C2,
        "payload": bytes.fromhex("00 3c 22 0b 01"),
        "temperature": 16.2,
        "humidity": 60,
    },
    "B202": {
        "mac": "02:00:00:00:B2:02",
        "db_id": 102,
        "room_id": 202,
        "room_name": "Pièce fictive B",
        "manufacturer_id": 0x8FC2,
        "payload": bytes.fromhex("00 4f 22 0b 01"),
        "temperature": 14.3,
        "humidity": 79,
    },
    "C303": {
        "mac": "02:00:00:00:C3:03",
        "db_id": 103,
        "room_id": 203,
        "room_name": "Pièce fictive C",
        "manufacturer_id": 0xA1C2,
        "payload": bytes.fromhex("00 39 22 0b 01"),
        "temperature": 16.1,
        "humidity": 57,
    },
}


class FakeRegistry:
    def __init__(self):
        self.sensors = {}

        for ble_id, data in FAKE_SENSORS.items():
            location = SimpleNamespace(
                db_id=data["room_id"],
                name=data["room_name"],
            )
            self.sensors[ble_id] = SimpleNamespace(
                db_id=data["db_id"],
                ble_id=ble_id,
                mac_address=data["mac"],
                location=location,
                last_ble_received_at=None,
                last_ble_received_monotonic=None,
            )

    async def get_sensor(self, ble_id, mac_address=None):
        sensor = self.sensors.get(ble_id)

        if sensor is None:
            raise ValueError(f"Unknown fake sensor: {ble_id}")

        if mac_address and mac_address != sensor.mac_address:
            raise ValueError(f"Unexpected MAC for {ble_id}")

        return sensor


class TestDecoderWithFakeSensors(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.registry = FakeRegistry()
        self.parser = MeasureParser(self.registry)
        self.received_at = datetime.now(timezone.utc)

    def packet(self, ble_id):
        data = FAKE_SENSORS[ble_id]
        return {
            "ble_id": ble_id,
            "manufacturer_id": data["manufacturer_id"],
            "mac_address": data["mac"],
            "payload": data["payload"],
            "time": self.received_at,
            "monotonic_time": time.monotonic(),
        }

    async def run_packets(self, packets):
        with patch.object(
            self.parser,
            "_next_live_measurement_time",
            side_effect=lambda sensor, timestamp: timestamp,
        ):
            task = asyncio.create_task(self.parser.decoder_loop())

            try:
                for packet in packets:
                    await self.parser.raw_data_queue.put(packet)

                await asyncio.wait_for(
                    self.parser.raw_data_queue.join(),
                    timeout=3,
                )
            finally:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

    def assert_event_matches(self, event, ble_id):
        expected = FAKE_SENSORS[ble_id]

        self.assertEqual(event.ble_id, ble_id)
        self.assertEqual(event.sensor_id, expected["db_id"])
        self.assertEqual(event.room_id, expected["room_id"])
        self.assertEqual(event.room_name, expected["room_name"])
        self.assertEqual(event.temperature, expected["temperature"])
        self.assertEqual(event.humidity, expected["humidity"])
        self.assertEqual(event.battery, 34)
        self.assertEqual(event.origin, "LIVE")
        self.assertEqual(event.measured_at, self.received_at)
        self.assertEqual(event.received_at, self.received_at)
        self.assertTrue(event.event_id)

    async def test_three_fake_sensors_through_decoder(self):
        events = []
        self.parser.add_measurement_listener(events.append)

        await self.run_packets([
            self.packet(ble_id) for ble_id in FAKE_SENSORS
        ])

        self.assertEqual(len(events), 3)

        events_by_sensor = {event.ble_id: event for event in events}

        for ble_id in FAKE_SENSORS:
            with self.subTest(sensor=ble_id):
                self.assert_event_matches(events_by_sensor[ble_id], ble_id)

        self.assertEqual(self.parser.persistence_error_count, 0)
        self.assertEqual(self.parser.listener_error_count, 0)

    async def test_multiple_listeners_receive_same_events(self):
        listener_a = []
        listener_b = []

        self.parser.add_measurement_listener(listener_a.append)
        self.parser.add_measurement_listener(listener_b.append)

        await self.run_packets([
            self.packet(ble_id) for ble_id in FAKE_SENSORS
        ])

        self.assertEqual(len(listener_a), 3)
        self.assertEqual(len(listener_b), 3)

        for event_a, event_b in zip(listener_a, listener_b):
            self.assertEqual(event_a.event_id, event_b.event_id)
            self.assertEqual(event_a.ble_id, event_b.ble_id)

    async def test_async_persistence_sink_receives_events(self):
        persisted = []

        async def fake_sink(event):
            await asyncio.sleep(0)
            persisted.append(event)

        self.parser.measurement_sink = fake_sink

        await self.run_packets([
            self.packet(ble_id) for ble_id in FAKE_SENSORS
        ])

        self.assertEqual(len(persisted), 3)

        for event in persisted:
            self.assertIn(event.ble_id, FAKE_SENSORS)

        self.assertEqual(self.parser.persistence_error_count, 0)

    async def test_persistence_failure_does_not_stop_decoder(self):
        events = []
        sink_calls = []

        self.parser.add_measurement_listener(events.append)

        def failing_sink(event):
            sink_calls.append(event.ble_id)

            if event.ble_id == "A101":
                raise RuntimeError("Simulated persistence failure")

        self.parser.measurement_sink = failing_sink

        await self.run_packets([
            self.packet(ble_id) for ble_id in FAKE_SENSORS
        ])

        # Tous les événements doivent être publiés malgré l'échec.
        self.assertEqual(len(events), 3)
        self.assertEqual(len(sink_calls), 3)

        self.assertEqual(self.parser.persistence_error_count, 1)

        # Le worker a continué après l'échec du premier capteur.
        self.assertEqual(
            {event.ble_id for event in events},
            set(FAKE_SENSORS),
        )

    async def test_database_queue_receives_measurements(self):
        database_queue = asyncio.Queue()
        self.parser.database_queue = database_queue

        events = []
        self.parser.add_measurement_listener(events.append)

        await self.run_packets([self.packet("A101")])

        self.assertEqual(database_queue.qsize(), 1)
        self.assertEqual(len(events), 1)

        measure = await database_queue.get()

        self.assertEqual(measure.ble_id, "A101")
        self.assertEqual(measure.temperature, 16.2)
        self.assertEqual(measure.humidity, 60)

        database_queue.task_done()

    async def test_invalid_packet_does_not_stop_decoder(self):
        events = []
        self.parser.add_measurement_listener(events.append)

        invalid_packet = self.packet("A101")
        invalid_packet["payload"] = b"\x00\x01"

        await self.run_packets([
            invalid_packet,
            self.packet("B202"),
        ])

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].ble_id, "B202")

    async def test_unknown_sensor_does_not_stop_decoder(self):
        events = []
        self.parser.add_measurement_listener(events.append)

        unknown_packet = self.packet("A101")
        unknown_packet["ble_id"] = "FFFF"
        unknown_packet["mac_address"] = "02:00:00:00:FF:FF"

        await self.run_packets([
            unknown_packet,
            self.packet("C303"),
        ])

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].ble_id, "C303")


if __name__ == "__main__":
    unittest.main(verbosity=2)
