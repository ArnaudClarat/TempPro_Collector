"""Tests for the local SQLite sensor catalogue."""

import sqlite3, tempfile, unittest
from contextlib import closing
from pathlib import Path
from datetime import datetime, timezone, timedelta

from local_db import LocalSensorDatabase
from models import Sensor, Location


BASE = "2026-01-01T00:00:00.000000+00:00"
ONE_HOUR = "2026-01-01T01:00:00.000000+00:00"
TWO_HOURS = "2026-01-01T02:00:00.000000+00:00"
THREE_HOURS = "2026-01-01T03:00:00.000000+00:00"


class LocalDatabaseTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.path = Path(self.temp_dir.name) / "nested" / "catalogue.sqlite3"
        self.db = LocalSensorDatabase(self.path)
        await self.db.open()

    async def asyncTearDown(self):
        if self.db.is_open:
            await self.db.close_db()
        self.temp_dir.cleanup()

    def add_sensor(self, connection, ble_id):
        cursor = connection.execute(
            "INSERT INTO sensors (ble_id) VALUES (?);",
            (ble_id,),
        )
        return cursor.lastrowid

    def add_location(self, connection, name):
        cursor = connection.execute(
            "INSERT INTO locations (name) VALUES (?);",
            (name,),
        )
        return cursor.lastrowid

    def add_assignment(
        self, connection, sensor_id, location_id, start=BASE, end=None
    ):
        return connection.execute(
            """
            INSERT INTO sensor_assignments
                (sensor_id, location_id, assigned_at, removed_at)
            VALUES (?, ?, ?, ?);
            """,
            (sensor_id, location_id, start, end),
        ).lastrowid

    def test_open_creates_parent_directory_and_schema(self):
        self.assertTrue(self.db.is_open)
        self.assertTrue(self.path.exists())

        with closing(self.db._connect()) as connection:
            tables = {
                row[0]
                for row in connection.execute(
                    """
                    SELECT name FROM sqlite_master
                    WHERE type = 'table';
                    """
                )
            }

            self.assertTrue({
                "sensors",
                "locations",
                "sensor_assignments",
                "sensor_assignment_audit",
                "catalogue_meta",
            }.issubset(tables))

            self.assertEqual(
                connection.execute("PRAGMA journal_mode;").fetchone()[0],
                "wal",
            )

    async def test_open_close_and_reopen_preserve_catalogue(self):
        await self.db.open()
        self.assertTrue(self.db.is_open)

        with closing(self.db._connect()) as connection, connection:
            self.add_sensor(connection, "3DE5")

        await self.db.close_db()
        self.assertFalse(self.db.is_open)

        with self.assertRaises(RuntimeError):
            self.db._connect()

        await self.db.open()
        self.assertTrue(self.db.is_open)

        with closing(self.db._connect()) as connection:
            count = connection.execute(
                "SELECT COUNT(*) FROM sensors WHERE ble_id = '3DE5';"
            ).fetchone()[0]

        self.assertEqual(count, 1)

    def test_foreign_keys_are_enforced(self):
        with closing(self.db._connect()) as connection:
            location_id = self.add_location(connection, "Hall")

            with self.assertRaises(sqlite3.IntegrityError):
                with connection:
                    self.add_assignment(
                        connection, 999, location_id
                    )

    def test_adjacent_assignments_are_allowed(self):
        with closing(self.db._connect()) as connection, connection:
            sensor_id = self.add_sensor(connection, "3DE5")
            hall_id = self.add_location(connection, "Hall")
            dining_id = self.add_location(connection, "Salle à manger")

            self.add_assignment(
                connection, sensor_id, hall_id, BASE, ONE_HOUR
            )
            self.add_assignment(
                connection, sensor_id, dining_id, ONE_HOUR, None
            )

        self.assertTrue(True)

    def test_overlapping_assignments_for_same_sensor_are_rejected(self):
        with closing(self.db._connect()) as connection, connection:
            sensor_id = self.add_sensor(connection, "3DE5")
            hall_id = self.add_location(connection, "Hall")
            dining_id = self.add_location(connection, "Salle à manger")

            self.add_assignment(
                connection, sensor_id, hall_id, BASE, TWO_HOURS
            )

            with self.assertRaisesRegex(
                sqlite3.IntegrityError, "Overlapping sensor or room assignment"
            ):
                self.add_assignment(
                    connection, sensor_id, dining_id, ONE_HOUR, THREE_HOURS
                )

    def test_overlapping_assignments_for_same_room_are_rejected(self):
        with closing(self.db._connect()) as connection, connection:
            sensor_a = self.add_sensor(connection, "3DE5")
            sensor_b = self.add_sensor(connection, "E2B3")
            hall_id = self.add_location(connection, "Hall")

            self.add_assignment(
                connection, sensor_a, hall_id, BASE, TWO_HOURS
            )

            with self.assertRaisesRegex(
                sqlite3.IntegrityError, "Overlapping sensor or room assignment"
            ):
                self.add_assignment(
                    connection, sensor_b, hall_id, ONE_HOUR, THREE_HOURS
                )

    def test_update_cannot_create_an_overlapping_assignment(self):
        with closing(self.db._connect()) as connection, connection:
            sensor_a = self.add_sensor(connection, "3DE5")
            sensor_b = self.add_sensor(connection, "E2B3")
            hall_id = self.add_location(connection, "Hall")
            dining_id = self.add_location(connection, "Salle à manger")

            self.add_assignment(
                connection, sensor_a, hall_id, BASE, TWO_HOURS
            )
            assignment_id = self.add_assignment(
                connection, sensor_b, dining_id, BASE, TWO_HOURS
            )

            with self.assertRaisesRegex(
                sqlite3.IntegrityError, "Overlapping sensor or room assignment"
            ):
                connection.execute(
                    """
                    UPDATE sensor_assignments
                    SET location_id = ?
                    WHERE id = ?;
                    """,
                    (hall_id, assignment_id),
                )

    async def test_insert_sensor_normalizes_and_persists_identity(self):
        sensor = Sensor(
            ble_id="3de5",
            mac_address="aa:bb:cc:dd:3d:e5",
        )

        sensor_id = await self.db.insert_sensor(sensor)

        self.assertGreater(sensor_id, 0)
        self.assertEqual(sensor.db_id, sensor_id)
        self.assertEqual(sensor.ble_id, "3DE5")
        self.assertEqual(sensor.mac_address, "AA:BB:CC:DD:3D:E5")

        with closing(self.db._connect()) as connection:
            row = connection.execute(
                "SELECT * FROM sensors WHERE id = ?;",
                (sensor_id,),
            ).fetchone()

            assignments = connection.execute(
                "SELECT COUNT(*) FROM sensor_assignments WHERE sensor_id = ?;",
                (sensor_id,),
            ).fetchone()[0]

            locations = connection.execute(
                "SELECT COUNT(*) FROM locations;"
            ).fetchone()[0]

        self.assertEqual(row["ble_id"], "3DE5")
        self.assertEqual(row["mac_address"], "AA:BB:CC:DD:3D:E5")
        self.assertEqual(assignments, 0)
        self.assertEqual(locations, 0)

    async def test_insert_sensor_reuses_identity_and_updates_mac(self):
        first = Sensor(
            ble_id="3DE5",
            mac_address="AA:BB:CC:DD:3D:E5",
        )
        second = Sensor(
            ble_id="3de5",
            mac_address="11:22:33:44:55:66",
        )

        first_id = await self.db.insert_sensor(first)
        second_id = await self.db.insert_sensor(second)

        self.assertEqual(first_id, second_id)

        with closing(self.db._connect()) as connection:
            rows = connection.execute(
                "SELECT * FROM sensors WHERE ble_id = '3DE5';"
            ).fetchall()

        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["mac_address"], "11:22:33:44:55:66")

    async def test_update_sensor_mac_preserves_sensor_identity(self):
        sensor = Sensor(
            ble_id="3DE5",
            mac_address="AA:BB:CC:DD:3D:E5",
        )
        sensor_id = await self.db.insert_sensor(sensor)

        await self.db.update_sensor_mac(
            sensor_id,
            "11:22:33:44:55:66",
        )

        with closing(self.db._connect()) as connection:
            row = connection.execute(
                "SELECT * FROM sensors WHERE id = ?;",
                (sensor_id,),
            ).fetchone()

        self.assertEqual(row["id"], sensor_id)
        self.assertEqual(row["ble_id"], "3DE5")
        self.assertEqual(row["mac_address"], "11:22:33:44:55:66")

    async def test_update_sensor_mac_same_value_is_idempotent(self):
        sensor = Sensor(
            ble_id="3DE5",
            mac_address="AA:BB:CC:DD:3D:E5",
        )
        sensor_id = await self.db.insert_sensor(sensor)
        revision_before = await self.db.get_catalogue_revision()

        await self.db.update_sensor_mac(
            sensor_id,
            "aa:bb:cc:dd:3d:e5",
        )

        revision_after = await self.db.get_catalogue_revision()
        self.assertEqual(revision_before, revision_after)

    async def test_duplicate_mac_addresses_are_rejected(self):
        first = Sensor(
            ble_id="3DE5",
            mac_address="AA:BB:CC:DD:3D:E5",
        )
        second = Sensor(
            ble_id="E2B3",
            mac_address="11:22:33:44:55:66",
        )

        first_id = await self.db.insert_sensor(first)
        second_id = await self.db.insert_sensor(second)

        with self.assertRaises(sqlite3.IntegrityError):
            await self.db.update_sensor_mac(
                second_id,
                "AA:BB:CC:DD:3D:E5",
            )

        third = Sensor(
            ble_id="8AE3",
            mac_address="AA:BB:CC:DD:3D:E5",
        )

        with self.assertRaises(sqlite3.IntegrityError):
            await self.db.insert_sensor(third)

        with closing(self.db._connect()) as connection:
            row = connection.execute(
                "SELECT mac_address FROM sensors WHERE id = ?;",
                (first_id,),
            ).fetchone()

        self.assertEqual(row["mac_address"], "AA:BB:CC:DD:3D:E5")

    async def test_invalid_ble_ids_are_rejected(self):
        invalid_ids = ("", "123", "12345", "3DG5", None)

        for ble_id in invalid_ids:
            with self.subTest(ble_id=ble_id):
                sensor = Sensor(
                    ble_id=ble_id,
                    mac_address="AA:BB:CC:DD:3D:E5",
                )

                with self.assertRaises(ValueError):
                    await self.db.insert_sensor(sensor)

    async def test_invalid_mac_addresses_are_rejected(self):
        invalid_addresses = ("", None, "A" * 65, "AA:BB:\x00:DD")

        for mac_address in invalid_addresses:
            with self.subTest(mac_address=mac_address):
                sensor = Sensor(
                    ble_id="3DE5",
                    mac_address=mac_address,
                )

                with self.assertRaises(ValueError):
                    await self.db.insert_sensor(sensor)

    async def test_update_unknown_sensor_mac_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Unknown sensor ID"):
            await self.db.update_sensor_mac(
                999,
                "AA:BB:CC:DD:3D:E5",
            )

    def test_catalogue_revision_tracks_changes(self):
        with closing(self.db._connect()) as connection, connection:
            def revision():
                return int(connection.execute(
                    "SELECT value FROM catalogue_meta WHERE key = 'revision';"
                ).fetchone()[0])

            self.assertEqual(revision(), 0)

            sensor_id = self.add_sensor(connection, "3DE5")
            self.assertEqual(revision(), 1)

            connection.execute(
                "UPDATE sensors SET mac_address = ? WHERE id = ?;",
                ("AA:BB:CC:DD:3D:E5", sensor_id),
            )
            self.assertEqual(revision(), 2)

            location_id = self.add_location(connection, "Hall")
            self.assertEqual(revision(), 3)

            assignment_id = self.add_assignment(
                connection, sensor_id, location_id
            )
            self.assertEqual(revision(), 4)

            connection.execute(
                "UPDATE sensor_assignments SET removed_at = ? WHERE id = ?;",
                (ONE_HOUR, assignment_id),
            )
            self.assertEqual(revision(), 5)

    async def test_list_sensor_mappings_returns_active_assignments(self):
        sensor = Sensor(
            ble_id="3DE5",
            mac_address="AA:BB:CC:DD:3D:E5",
        )
        sensor_id = await self.db.insert_sensor(sensor)

        with closing(self.db._connect()) as connection, connection:
            location_id = self.add_location(connection, "Salle à manger")
            self.add_assignment(
                connection,
                sensor_id,
                location_id,
                self.db._utc_iso(
                    datetime.now(timezone.utc).replace(
                        hour=0, minute=0, second=0, microsecond=0
                    )
                ),
            )

        mappings = await self.db.list_sensor_mappings()

        self.assertEqual(len(mappings), 1)
        self.assertEqual(mappings[0].ble_id, "3DE5")
        self.assertEqual(mappings[0].db_id, sensor_id)
        self.assertEqual(mappings[0].location.name, "Salle à manger")

    async def test_list_sensor_mappings_keeps_unassigned_sensors(self):
        sensor = Sensor(
            ble_id="8AE3",
            mac_address="AA:BB:CC:DD:8A:E3",
        )
        sensor_id = await self.db.insert_sensor(sensor)

        mappings = await self.db.list_sensor_mappings()

        self.assertEqual(len(mappings), 1)
        self.assertEqual(mappings[0].db_id, sensor_id)
        self.assertEqual(mappings[0].ble_id, "8AE3")
        self.assertIsNone(mappings[0].location)

    async def test_initial_assignment_creates_history_and_audit(self):
        sensor = Sensor(
            ble_id="3DE5",
            mac_address="AA:BB:CC:DD:3D:E5",
        )
        sensor_id = await self.db.insert_sensor(sensor)

        location = Location(name="Hall")
        result = await self.db.assign_sensor_location(
            sensor_id, location, datetime.fromisoformat(BASE)
        )

        self.assertEqual(result.name, "Hall")
        self.assertIsNotNone(result.db_id)

        with closing(self.db._connect()) as connection:
            assignment = connection.execute(
                "SELECT * FROM sensor_assignments WHERE sensor_id = ?;",
                (sensor_id,),
            ).fetchone()

            audit = connection.execute(
                "SELECT * FROM sensor_assignment_audit WHERE sensor_id = ?;",
                (sensor_id,),
            ).fetchone()

        self.assertEqual(assignment["assigned_at"], BASE)
        self.assertIsNone(assignment["removed_at"])
        self.assertIsNone(audit["previous_location_id"])
        self.assertEqual(audit["new_location_id"], result.db_id)
        self.assertEqual(audit["changed_by"], "tempro-collector")

    async def test_reassignment_closes_previous_assignment(self):
        sensor = Sensor("3DE5", mac_address="AA:BB:CC:DD:3D:E5")
        sensor_id = await self.db.insert_sensor(sensor)

        await self.db.assign_sensor_location(
            sensor_id, Location(name="Hall"), datetime.fromisoformat(BASE)
        )
        await self.db.assign_sensor_location(
            sensor_id, Location(name="Salle à manger"),
            datetime.fromisoformat(ONE_HOUR),
        )

        with closing(self.db._connect()) as connection:
            rows = connection.execute(
                """
                SELECT sa.*, l.name
                FROM sensor_assignments sa
                JOIN locations l ON l.id = sa.location_id
                WHERE sa.sensor_id = ?
                ORDER BY sa.assigned_at;
                """,
                (sensor_id,),
            ).fetchall()

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["name"], "Hall")
        self.assertEqual(rows[0]["removed_at"], ONE_HOUR)
        self.assertEqual(rows[1]["name"], "Salle à manger")
        self.assertIsNone(rows[1]["removed_at"])

    async def test_retroactive_assignment_preserves_future_assignment(self):
        sensor = Sensor("3DE5", mac_address="AA:BB:CC:DD:3D:E5")
        sensor_id = await self.db.insert_sensor(sensor)

        with closing(self.db._connect()) as connection, connection:
            hall_id = self.add_location(connection, "Hall")
            dining_id = self.add_location(connection, "Salle à manger")

            self.add_assignment(
                connection, sensor_id, hall_id, BASE, TWO_HOURS
            )
            self.add_assignment(
                connection, sensor_id, dining_id, TWO_HOURS, None
            )

        await self.db.assign_sensor_location(
            sensor_id,
            Location(name="Bureau"),
            datetime.fromisoformat(ONE_HOUR),
        )

        with closing(self.db._connect()) as connection:
            rows = connection.execute(
                """
                SELECT sa.*, l.name
                FROM sensor_assignments sa
                JOIN locations l ON l.id = sa.location_id
                WHERE sa.sensor_id = ?
                ORDER BY sa.assigned_at;
                """,
                (sensor_id,),
            ).fetchall()

        self.assertEqual(len(rows), 3)
        self.assertEqual(
            [(r["name"], r["assigned_at"], r["removed_at"]) for r in rows],
            [
                ("Hall", BASE, ONE_HOUR),
                ("Bureau", ONE_HOUR, TWO_HOURS),
                ("Salle à manger", TWO_HOURS, None),
            ],
        )

    async def test_assignment_at_existing_boundary_replaces_location(self):
        sensor = Sensor("3DE5", mac_address="AA:BB:CC:DD:3D:E5")
        sensor_id = await self.db.insert_sensor(sensor)

        with closing(self.db._connect()) as connection, connection:
            hall_id = self.add_location(connection, "Hall")
            dining_id = self.add_location(connection, "Salle à manger")

            self.add_assignment(
                connection, sensor_id, hall_id, BASE, TWO_HOURS
            )
            self.add_assignment(
                connection, sensor_id, dining_id, TWO_HOURS, None
            )

        await self.db.assign_sensor_location(
            sensor_id,
            Location(name="Bureau"),
            datetime.fromisoformat(TWO_HOURS),
        )

        with closing(self.db._connect()) as connection:
            rows = connection.execute(
                """
                SELECT sa.*, l.name
                FROM sensor_assignments sa
                JOIN locations l ON l.id = sa.location_id
                WHERE sa.sensor_id = ?
                ORDER BY sa.assigned_at;
                """,
                (sensor_id,),
            ).fetchall()

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["name"], "Hall")
        self.assertEqual(rows[1]["name"], "Bureau")
        self.assertEqual(rows[1]["assigned_at"], TWO_HOURS)
        self.assertIsNone(rows[1]["removed_at"])

    async def test_assignment_in_gap_ends_at_next_future_assignment(self):
        sensor = Sensor("3DE5", mac_address="AA:BB:CC:DD:3D:E5")
        sensor_id = await self.db.insert_sensor(sensor)

        with closing(self.db._connect()) as connection, connection:
            hall_id = self.add_location(connection, "Hall")
            dining_id = self.add_location(connection, "Salle à manger")

            self.add_assignment(
                connection, sensor_id, hall_id, BASE, ONE_HOUR
            )
            self.add_assignment(
                connection, sensor_id, dining_id, TWO_HOURS, None
            )

        middle = datetime.fromisoformat(
            "2026-01-01T01:30:00.000000+00:00"
        )

        await self.db.assign_sensor_location(
            sensor_id, Location(name="Bureau"), middle
        )

        with closing(self.db._connect()) as connection:
            row = connection.execute(
                """
                SELECT sa.*, l.name
                FROM sensor_assignments sa
                JOIN locations l ON l.id = sa.location_id
                WHERE sa.sensor_id = ? AND l.name = 'Bureau';
                """,
                (sensor_id,),
            ).fetchone()

        self.assertEqual(row["assigned_at"], self.db._utc_iso(middle))
        self.assertEqual(row["removed_at"], TWO_HOURS)

    async def test_assigning_same_location_does_not_create_audit(self):
        sensor = Sensor("3DE5", mac_address="AA:BB:CC:DD:3D:E5")
        sensor_id = await self.db.insert_sensor(sensor)

        with closing(self.db._connect()) as connection, connection:
            hall_id = self.add_location(connection, "Hall")
            self.add_assignment(
                connection, sensor_id, hall_id, BASE, None
            )

        await self.db.assign_sensor_location(
            sensor_id,
            Location(name="Hall"),
            datetime.fromisoformat(ONE_HOUR),
        )

        with closing(self.db._connect()) as connection:
            assignments = connection.execute(
                "SELECT COUNT(*) FROM sensor_assignments WHERE sensor_id = ?;",
                (sensor_id,),
            ).fetchone()[0]

            audits = connection.execute(
                "SELECT COUNT(*) FROM sensor_assignment_audit WHERE sensor_id = ?;",
                (sensor_id,),
            ).fetchone()[0]

        self.assertEqual(assignments, 1)
        self.assertEqual(audits, 0)

    async def test_assignment_to_occupied_room_is_rejected_atomically(self):
        sensor_a = Sensor("3DE5", mac_address="AA:BB:CC:DD:3D:E5")
        sensor_b = Sensor("E2B3", mac_address="AA:BB:CC:DD:E2:B3")

        sensor_a_id = await self.db.insert_sensor(sensor_a)
        sensor_b_id = await self.db.insert_sensor(sensor_b)

        with closing(self.db._connect()) as connection, connection:
            hall_id = self.add_location(connection, "Hall")
            bureau_id = self.add_location(connection, "Bureau")

            self.add_assignment(
                connection, sensor_a_id, hall_id, BASE, None
            )
            self.add_assignment(
                connection, sensor_b_id, bureau_id, BASE, None
            )

        with self.assertRaisesRegex(ValueError, "overlapping assignment"):
            await self.db.assign_sensor_location(
                sensor_a_id,
                Location(name="Bureau"),
                datetime.fromisoformat(ONE_HOUR),
            )

        with closing(self.db._connect()) as connection:
            original = connection.execute(
                """
                SELECT removed_at FROM sensor_assignments
                WHERE sensor_id = ? AND location_id = ?;
                """,
                (sensor_a_id, hall_id),
            ).fetchone()

            audit_count = connection.execute(
                """
                SELECT COUNT(*) FROM sensor_assignment_audit
                WHERE sensor_id = ?;
                """,
                (sensor_a_id,),
            ).fetchone()[0]

        self.assertIsNone(original["removed_at"])
        self.assertEqual(audit_count, 0)

    async def test_assignment_to_unknown_sensor_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Unknown sensor ID"):
            await self.db.assign_sensor_location(
                999,
                Location(name="Hall"),
                datetime.fromisoformat(BASE),
            )

    async def test_invalid_changed_by_values_are_rejected(self):
        sensor = Sensor("3DE5", mac_address="AA:BB:CC:DD:3D:E5")
        sensor_id = await self.db.insert_sensor(sensor)

        invalid_values = (
            "",
            "x" * 129,
            "author\nname",
            None,
        )

        for changed_by in invalid_values:
            with self.subTest(changed_by=repr(changed_by)):
                with self.assertRaises(ValueError):
                    await self.db.assign_sensor_location(
                        sensor_id,
                        Location(name="Hall"),
                        datetime.fromisoformat(BASE),
                        changed_by=changed_by,
                    )

    async def test_naive_assignment_timestamp_is_rejected(self):
        sensor = Sensor("3DE5", mac_address="AA:BB:CC:DD:3D:E5")
        sensor_id = await self.db.insert_sensor(sensor)

        with self.assertRaisesRegex(ValueError, "timezone-aware"):
            await self.db.assign_sensor_location(
                sensor_id,
                Location(name="Hall"),
                datetime(2026, 1, 1, 0, 0),
            )

    async def test_list_pending_assignment_times_returns_sorted_unique_dates(self):
        now = datetime.now(timezone.utc)
        first = now + timedelta(hours=1)
        second = now + timedelta(hours=2)

        sensors = [
            Sensor("3DE5", mac_address="AA:BB:CC:DD:3D:E5"),
            Sensor("E2B3", mac_address="AA:BB:CC:DD:E2:B3"),
            Sensor("8AE3", mac_address="AA:BB:CC:DD:8A:E3"),
        ]

        sensor_ids = [
            await self.db.insert_sensor(sensor)
            for sensor in sensors
        ]

        with closing(self.db._connect()) as connection, connection:
            locations = [
                self.add_location(connection, name)
                for name in ("Hall", "Bureau", "Remise")
            ]

            # Two assignments share the same future boundary.
            for sensor_id, location_id, start in (
                (sensor_ids[0], locations[0], first),
                (sensor_ids[1], locations[1], first),
                (sensor_ids[2], locations[2], second),
            ):
                self.add_assignment(
                    connection,
                    sensor_id,
                    location_id,
                    self.db._utc_iso(start),
                )

        result = await self.db.list_pending_assignment_times()

        self.assertEqual(result, [first, second])


if __name__ == "__main__":
    unittest.main()