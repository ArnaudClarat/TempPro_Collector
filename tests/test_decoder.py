"""Tests for ThermoPro BLE decoding and processing."""

import asyncio
import contextlib
import unittest

from datetime import datetime, timedelta, timezone

from decoder import MeasureParser
from models import Sensor

from tests.fixtures.tp357s import (
    TP357S_LIVE_PACKET_20_2C_75RH,
    TP357S_NEGATIVE_TEMPERATURE,
)


class FakeSensorRegistry:
    """In-memory replacement for SensorRegistry."""

    def __init__(self, sensor):
        self.sensor = sensor

    async def get_sensor(self, ble_id, mac_address):
        if ble_id != self.sensor.ble_id:
            raise LookupError(ble_id)
        if mac_address != self.sensor.mac_address:
            raise LookupError(mac_address)
        return self.sensor


class ThermoProDecoderTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.sensor = Sensor(
            ble_id="3DE5",
            db_id=3,
            mac_address="AA:BB:CC:DD:3D:E5",
        )
        self.registry = FakeSensorRegistry(self.sensor)

        self.parser = MeasureParser(self.registry)
        self.parser.database_queue = asyncio.Queue()

        self.decoder_task = asyncio.create_task(
            self.parser.decoder_loop()
        )

    async def asyncTearDown(self):
        self.decoder_task.cancel()

        with self.assertLogs(level="WARNING") as captured:
            with contextlib.suppress(asyncio.CancelledError):
                await self.decoder_task

        self.assertTrue(
            any("shutdown signal" in message for message in captured.output)
        )

    async def send_packet(self, **overrides):
        packet = dict(TP357S_LIVE_PACKET_20_2C_75RH)
        packet.update(overrides)

        await self.parser.raw_data_queue.put(packet)

        await asyncio.wait_for(
            self.parser.raw_data_queue.join(),
            timeout=2,
        )

        measure = await asyncio.wait_for(
            self.parser.database_queue.get(),
            timeout=2,
        )
        self.parser.database_queue.task_done()

        return measure

    # ---------------------------------------------------------
    # Raw payload decoding
    # ---------------------------------------------------------

    def test_decodes_known_tp357s_advertisement(self):
        packet = TP357S_LIVE_PACKET_20_2C_75RH

        decoded = self.parser._decode_tp357s(
            packet["manufacturer_id"],
            packet["payload"],
        )

        self.assertAlmostEqual(decoded["temperature"], 20.2)
        self.assertEqual(decoded["humidity"], 75)
        self.assertEqual(decoded["battery_raw"], 0x21)

    def test_decodes_negative_temperature(self):
        packet = TP357S_NEGATIVE_TEMPERATURE

        decoded = self.parser._decode_tp357s(
            packet["manufacturer_id"],
            packet["payload"],
        )

        self.assertAlmostEqual(decoded["temperature"], -5.0)
        self.assertEqual(decoded["humidity"], 75)
        self.assertEqual(decoded["battery_raw"], 0x21)

    def test_rejects_payloads_with_incorrect_length(self):
        invalid_payloads = (
            bytes.fromhex("00 4B 21 0B"),
            bytes.fromhex("00 4B 21 0B 01 FF"),
        )

        for payload in invalid_payloads:
            with self.subTest(payload_length=len(payload)):
                with self.assertRaisesRegex(
                    ValueError,
                    "Expected 5 bytes",
                ):
                    self.parser._decode_tp357s(0xCAC2, payload)

    # ---------------------------------------------------------
    # Complete measurement pipeline
    # ---------------------------------------------------------

    async def test_decoder_forwards_complete_measurement(self):
        packet = TP357S_LIVE_PACKET_20_2C_75RH

        received = []

        def failing_listener(_measure):
            raise RuntimeError("Test listener failure")

        self.parser.add_measurement_listener(failing_listener)
        self.parser.add_measurement_listener(received.append)
        
        measure = await self.send_packet()

        self.assertEqual(len(received), 1)

        event = received[0]
        self.assertTrue(event.event_id)
        self.assertEqual(event.sensor_id, 3)
        self.assertIsNone(event.room_id)
        self.assertEqual(event.ble_id, "3DE5")
        self.assertEqual(event.temperature, 20.2)
        self.assertEqual(event.humidity, 75)
        self.assertEqual(event.battery, 0x21)
        self.assertEqual(event.measured_at, measure.time)
        self.assertEqual(event.received_at, measure.received_at)
        self.assertEqual(event.origin, "LIVE")
        
        self.assertEqual(self.parser.listener_error_count, 1)

        self.assertIs(measure.sensor, self.sensor)
        self.assertEqual(measure.ble_id, "3DE5")
        self.assertEqual(measure.temperature, 20.2)
        self.assertEqual(measure.humidity, 75)
        self.assertEqual(measure.battery_raw, 0x21)

        self.assertEqual(measure.received_at, packet["time"])
        self.assertEqual(
            measure.time,
            datetime(2026, 12, 26, 12, 0),
        )

        self.assertEqual(
            self.sensor.last_ble_received_at,
            packet["time"],
        )
        self.assertEqual(
            self.sensor.last_ble_received_monotonic,
            packet["monotonic_time"],
        )

    async def test_multiple_packets_same_second_get_unique_timestamps(self):
        first = await self.send_packet()
        second = await self.send_packet()

        self.assertEqual(
            first.time,
            datetime(2026, 12, 26, 12, 0),
        )
        self.assertEqual(
            second.time,
            datetime(2026, 12, 26, 12, 0, 1),
        )

    async def test_async_measurement_sink_receives_measurement(self):
        received = []

        async def sink(measure):
            await asyncio.sleep(0)
            received.append(measure)

        self.parser.set_measurement_sink(sink)

        packet = dict(TP357S_LIVE_PACKET_20_2C_75RH)
        await self.parser.raw_data_queue.put(packet)

        await asyncio.wait_for(
            self.parser.raw_data_queue.join(),
            timeout=2,
        )

        self.assertEqual(len(received), 1)
        self.assertEqual(received[0].ble_id, "3DE5")
        self.assertEqual(received[0].temperature, 20.2)
        self.assertEqual(self.parser.persistence_error_count, 0)

    async def test_sync_measurement_sink_receives_measurement(self):
        received = []

        self.parser.set_measurement_sink(received.append)

        packet = dict(TP357S_LIVE_PACKET_20_2C_75RH)
        await self.parser.raw_data_queue.put(packet)

        await asyncio.wait_for(
            self.parser.raw_data_queue.join(),
            timeout=2,
        )

        self.assertEqual(len(received), 1)
        self.assertEqual(received[0].ble_id, "3DE5")
        self.assertEqual(received[0].temperature, 20.2)
        self.assertTrue(self.parser.database_queue.empty())
        self.assertEqual(self.parser.persistence_error_count, 0)

    async def test_async_sink_failure_does_not_stop_decoder(self):
        attempts = 0
        received = []

        async def sink(measure):
            nonlocal attempts
            attempts += 1

            await asyncio.sleep(0)

            if attempts == 1:
                raise RuntimeError("Test persistence failure")

            received.append(measure)

        self.parser.set_measurement_sink(sink)

        with self.assertLogs(level="ERROR") as captured:
            for _ in range(2):
                packet = dict(TP357S_LIVE_PACKET_20_2C_75RH)
                await self.parser.raw_data_queue.put(packet)

                await asyncio.wait_for(
                    self.parser.raw_data_queue.join(),
                    timeout=2,
                )

        self.assertEqual(attempts, 2)
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0].ble_id, "3DE5")
        self.assertEqual(self.parser.persistence_error_count, 1)
        self.assertTrue(
            any(
                "Measurement persistence failed" in message
                for message in captured.output
            )
        )

    async def test_decoder_distributes_without_database_queue(self):
        self.parser.database_queue = None
        received = []

        self.parser.add_measurement_listener(received.append)

        packet = dict(TP357S_LIVE_PACKET_20_2C_75RH)
        await self.parser.raw_data_queue.put(packet)

        await asyncio.wait_for(
            self.parser.raw_data_queue.join(),
            timeout=2,
        )

        self.assertEqual(len(received), 1)
        self.assertEqual(received[0].ble_id, "3DE5")
        self.assertEqual(received[0].temperature, 20.2)
        self.assertEqual(self.parser.listener_error_count, 0)

    async def test_timezone_is_normalized_to_utc(self):
        received_at = datetime(
            2026, 12, 26, 14, 0,
            tzinfo=timezone(timedelta(hours=2)),
        )

        measure = await self.send_packet(time=received_at)

        self.assertEqual(
            measure.time,
            datetime(2026, 12, 26, 12, 0),
        )
        self.assertEqual(measure.received_at, received_at)

    async def test_history_cursor_prevents_timestamp_going_backwards(self):
        self.sensor.history_cursor_timestamp = datetime(
            2026, 12, 26, 12, 0, 10
        )

        measure = await self.send_packet()

        self.assertEqual(
            measure.time,
            datetime(2026, 12, 26, 12, 0, 11),
        )

    # ---------------------------------------------------------
    # Malformed advertisements and worker resilience
    # ---------------------------------------------------------

    async def test_invalid_ble_id_is_ignored_without_stopping_decoder(self):
        packet = dict(TP357S_LIVE_PACKET_20_2C_75RH)
        packet["ble_id"] = "INVALID"

        with self.assertLogs(level="WARNING") as captured:
            await self.parser.raw_data_queue.put(packet)
            await asyncio.wait_for(
                self.parser.raw_data_queue.join(),
                timeout=2,
            )

        self.assertTrue(
            any("Ignored packet" in message for message in captured.output)
        )
        self.assertTrue(self.parser.database_queue.empty())
        self.assertFalse(self.decoder_task.done())

        measure = await self.send_packet()
        self.assertEqual(measure.ble_id, "3DE5")

    async def test_malformed_packet_does_not_stop_decoder(self):
        packet = dict(TP357S_LIVE_PACKET_20_2C_75RH)
        packet["payload"] = bytes.fromhex("00 4B 21 0B")

        with self.assertLogs(level="ERROR") as captured:
            await self.parser.raw_data_queue.put(packet)
            await asyncio.wait_for(
                self.parser.raw_data_queue.join(),
                timeout=2,
            )

        self.assertTrue(
            any("Failed to decode" in message for message in captured.output)
        )
        self.assertTrue(self.parser.database_queue.empty())
        self.assertFalse(self.decoder_task.done())

        measure = await self.send_packet()
        self.assertEqual(measure.temperature, 20.2)

    async def test_live_events_have_unique_ids(self):
        received = []
        self.parser.add_measurement_listener(received.append)

        await self.send_packet()
        await self.send_packet()

        self.assertEqual(len(received), 2)
        self.assertNotEqual(
            received[0].event_id,
            received[1].event_id,
        )
        self.assertEqual(
            [event.origin for event in received],
            ["LIVE", "LIVE"],
        )

    async def test_event_uses_local_catalogue_identifiers(self):
        received = []
        self.parser.add_measurement_listener(received.append)

        await self.send_packet()

        event = received[0]

        self.assertEqual(event.sensor_id, self.sensor.db_id)
        self.assertEqual(
            event.room_id,
            (
                self.sensor.location.db_id
                if self.sensor.location is not None
                else None
            ),
        )

if __name__ == "__main__":
    unittest.main()