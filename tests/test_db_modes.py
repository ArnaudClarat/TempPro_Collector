"""Persistence mode tests for PostgreSQL and Watchdog."""

import os, unittest, sys
from unittest.mock import AsyncMock, MagicMock, patch
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "collector"))

from db import Database
from watchdog import Watchdog


class FakeRegistry:
    async def load_mapping(self):
        return []


class DatabasePersistenceModeTests(unittest.IsolatedAsyncioTestCase):

    async def test_light_mode_rejects_postgres_initialization(self):
        database = Database()

        with patch("db.PERSISTENCE_MODE", "LIGHT"):
            with self.assertRaisesRegex(RuntimeError, "LIGHT"):
                await database._init_db()

        self.assertIsNone(database.pool)

    async def test_light_mode_rejects_measurement_insertion(self):
        database = Database()

        with patch("db.PERSISTENCE_MODE", "LIGHT"):
            with self.assertRaisesRegex(RuntimeError, "HEAVY"):
                await database._insert_measures([object()])

    async def test_heavy_mode_initializes_postgres_pool(self):
        database = Database()
        database.registry = FakeRegistry()

        fake_pool = MagicMock()
        fake_pool.open = AsyncMock()
        fake_pool.wait = AsyncMock()
        fake_pool.close = AsyncMock()

        postgres_environment = {
            "PG_USER": "test",
            "PG_PASSWORD": "test",
            "PG_HOST": "localhost",
            "PG_PORT": "5432",
            "PG_DB": "test",
        }

        with (
            patch("db.PERSISTENCE_MODE", "HEAVY"),
            patch("db.AsyncConnectionPool", return_value=fake_pool),
            patch.dict(os.environ, postgres_environment),
        ):
            await database._init_db()

        self.assertIs(database.pool, fake_pool)
        fake_pool.open.assert_awaited_once()
        fake_pool.wait.assert_awaited_once()

        await database.close_db()
        fake_pool.close.assert_awaited_once()

    async def test_watchdog_does_not_run_in_light_mode(self):
        watchdog = Watchdog(None, None)

        with patch("watchdog.PERSISTENCE_MODE", "LIGHT"):
            await watchdog.start_worker()

        self.assertEqual(watchdog._startup_recovery, {})


if __name__ == "__main__":
    unittest.main()