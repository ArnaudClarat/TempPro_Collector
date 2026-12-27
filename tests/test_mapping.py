"""Tests for SensorRegistry backed by the local SQLite catalogue."""

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from contextlib import closing

from local_db import LocalSensorDatabase
from mapping import SensorRegistry
from models import Location, Sensor


MAC = "AA:BB:CC:DD:3D:E5"
NEW_MAC = "11:22:33:44:55:66"


class SensorRegistryTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db = LocalSensorDatabase(
            Path(self.temp_dir.name) / "catalogue.sqlite3"
        )
        await self.db.open()
        self.registry = SensorRegistry(self.db)

    async def asyncTearDown(self):
        await self.registry.cancel_scheduled_refreshes()
        await self.db.close_db()
        self.temp_dir.cleanup()

    async def test_empty_catalogue_is_cached(self):
        first = await self.registry.load_mapping()
        self.assertEqual(first, [])

        await self.db.insert_sensor(
            Sensor("3DE5", mac_address=MAC)
        )

        second = await self.registry.load_mapping()
        self.assertEqual(second, [])

        refreshed = await self.registry.refresh_mapping()
        self.assertEqual(len(refreshed), 1)
        self.assertEqual(refreshed[0].ble_id, "3DE5")

    async def test_unknown_sensor_is_registered_without_location(self):
        sensor = await self.registry.get_sensor("3de5", MAC)

        self.assertEqual(sensor.ble_id, "3DE5")
        self.assertEqual(sensor.mac_address, MAC)
        self.assertGreater(sensor.db_id, 0)
        self.assertIsNone(sensor.location)

        sensors = await self.registry.get_sensors()
        self.assertEqual(len(sensors), 1)
        self.assertIs(sensors[0], sensor)

    async def test_existing_sensor_mac_change_is_persisted(self):
        sensor = await self.registry.get_sensor("3DE5", MAC)
        sensor_id = sensor.db_id

        updated = await self.registry.get_sensor("3de5", NEW_MAC)

        self.assertIs(updated, sensor)
        self.assertEqual(updated.db_id, sensor_id)
        self.assertEqual(updated.mac_address, NEW_MAC)

        with closing(self.db._connect()) as connection:
            row = connection.execute(
                "SELECT mac_address FROM sensors WHERE id = ?;",
                (sensor_id,),
            ).fetchone()

        self.assertEqual(row["mac_address"], NEW_MAC)

    async def test_unknown_sensor_without_mac_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "MAC address is required"):
            await self.registry.get_sensor("3DE5")

    async def test_refresh_preserves_runtime_sensor_state(self):
        sensor = await self.registry.get_sensor("3DE5", MAC)

        received_at = datetime.now(timezone.utc)
        sensor.last_ble_received_monotonic = 123.456
        sensor.last_ble_received_at = received_at
        sensor.last_measurement_time = received_at
        sensor.history_cursor_timestamp = received_at

        effective_at = received_at - timedelta(seconds=1)

        await self.db.assign_sensor_location(
            sensor.db_id,
            Location(name="Salle à manger"),
            effective_at,
        )

        refreshed = await self.registry.refresh_mapping()

        self.assertEqual(len(refreshed), 1)
        self.assertIs(refreshed[0], sensor)
        self.assertEqual(sensor.location.name, "Salle à manger")
        self.assertEqual(sensor.last_ble_received_monotonic, 123.456)
        self.assertEqual(sensor.last_ble_received_at, received_at)
        self.assertEqual(sensor.last_measurement_time, received_at)
        self.assertEqual(sensor.history_cursor_timestamp, received_at)

    async def test_registry_assignment_uses_local_catalogue(self):
        sensor = await self.registry.get_sensor("3DE5", MAC)

        await self.registry.assign_sensor_location(
            sensor.db_id,
            Location(name="Bureau"),
            datetime.now(timezone.utc) - timedelta(seconds=1),
        )

        refreshed = await self.registry.refresh_mapping()

        self.assertEqual(refreshed[0].location.name, "Bureau")

    async def test_pending_assignments_are_restored_after_startup(self):
        sensor = await self.registry.get_sensor("3DE5", MAC)

        future = datetime.now(timezone.utc) + timedelta(hours=1)

        await self.db.assign_sensor_location(
            sensor.db_id,
            Location(name="Hall"),
            future,
        )

        await self.registry.schedule_pending_mapping_refreshes()

        self.assertEqual(
            len(self.registry._scheduled_refresh_tasks),
            1,
        )


if __name__ == "__main__":
    unittest.main()