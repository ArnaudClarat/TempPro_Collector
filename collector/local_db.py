"""Local SQLite source of truth for sensor identities and room assignments."""

import asyncio
import logging
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from models import Location, Sensor


logger = logging.getLogger("collector.local_db")

_INFINITY = "9999-12-31T23:59:59.999999+00:00"


class LocalSensorDatabase:
    """Persistent local catalogue of physical sensors and their assignments."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path).expanduser()
        self._is_open = False
        self._lock = asyncio.Lock()

    @property
    def is_open(self) -> bool:
        return self._is_open

    def _connect(self) -> sqlite3.Connection:
        if not self._is_open:
            raise RuntimeError("Local sensor database is not open.")

        connection = sqlite3.connect(str(self.path), timeout=5.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON;")
        connection.execute("PRAGMA busy_timeout = 5000;")
        return connection

    def _initialize_sync(self) -> None:
        connection = sqlite3.connect(str(self.path), timeout=5.0)

        try:
            connection.execute("PRAGMA foreign_keys = ON;")
            connection.execute("PRAGMA busy_timeout = 5000;")
            connection.execute("PRAGMA journal_mode = WAL;")

            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS sensors (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    ble_id      TEXT NOT NULL UNIQUE COLLATE NOCASE,
                    mac_address TEXT UNIQUE,
                    created_at  TEXT NOT NULL DEFAULT
                        (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                );

                CREATE TABLE IF NOT EXISTS locations (
                    id   INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL COLLATE NOCASE UNIQUE
                );

                CREATE TABLE IF NOT EXISTS sensor_assignments (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    sensor_id   INTEGER NOT NULL REFERENCES sensors(id),
                    location_id INTEGER NOT NULL REFERENCES locations(id),
                    assigned_at TEXT NOT NULL,
                    removed_at  TEXT,
                    CHECK (removed_at IS NULL OR removed_at > assigned_at)
                );

                CREATE INDEX IF NOT EXISTS idx_local_sensor_assignments_active
                    ON sensor_assignments(sensor_id, assigned_at, removed_at);

                CREATE TRIGGER IF NOT EXISTS trg_local_assignment_no_overlap_insert
                BEFORE INSERT ON sensor_assignments
                WHEN EXISTS (
                    SELECT 1
                    FROM sensor_assignments AS existing
                    WHERE (
                        existing.sensor_id = NEW.sensor_id
                        OR existing.location_id = NEW.location_id
                    )
                    AND existing.assigned_at < COALESCE(
                        NEW.removed_at,
                        '9999-12-31T23:59:59.999999+00:00'
                    )
                    AND COALESCE(
                        existing.removed_at,
                        '9999-12-31T23:59:59.999999+00:00'
                    ) > NEW.assigned_at
                )
                BEGIN
                    SELECT RAISE(
                        ABORT,
                        'Overlapping sensor or room assignment'
                    );
                END;

                CREATE TRIGGER IF NOT EXISTS trg_local_assignment_no_overlap_update
                BEFORE UPDATE OF sensor_id, location_id, assigned_at, removed_at
                ON sensor_assignments
                WHEN EXISTS (
                    SELECT 1
                    FROM sensor_assignments AS existing
                    WHERE existing.id <> OLD.id
                    AND (
                        existing.sensor_id = NEW.sensor_id
                        OR existing.location_id = NEW.location_id
                    )
                    AND existing.assigned_at < COALESCE(
                        NEW.removed_at,
                        '9999-12-31T23:59:59.999999+00:00'
                    )
                    AND COALESCE(
                        existing.removed_at,
                        '9999-12-31T23:59:59.999999+00:00'
                    ) > NEW.assigned_at
                )
                BEGIN
                    SELECT RAISE(
                        ABORT,
                        'Overlapping sensor or room assignment'
                    );
                END;

                CREATE TABLE IF NOT EXISTS sensor_assignment_audit (
                    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
                    sensor_id            INTEGER NOT NULL REFERENCES sensors(id),
                    previous_location_id INTEGER REFERENCES locations(id),
                    new_location_id      INTEGER REFERENCES locations(id),
                    effective_at         TEXT NOT NULL,
                    changed_by           TEXT NOT NULL DEFAULT 'tempro-collector',
                    changed_at           TEXT NOT NULL DEFAULT
                        (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                );

                CREATE TABLE IF NOT EXISTS catalogue_meta (
                    key   TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TRIGGER IF NOT EXISTS trg_catalogue_sensors_insert
                AFTER INSERT ON sensors BEGIN
                    INSERT INTO catalogue_meta (key, value)
                    VALUES ('revision', '1')
                    ON CONFLICT(key) DO UPDATE
                    SET value = CAST(value AS INTEGER) + 1;
                END;

                CREATE TRIGGER IF NOT EXISTS trg_catalogue_sensors_update
                AFTER UPDATE OF ble_id, mac_address ON sensors BEGIN
                    INSERT INTO catalogue_meta (key, value)
                    VALUES ('revision', '1')
                    ON CONFLICT(key) DO UPDATE
                    SET value = CAST(value AS INTEGER) + 1;
                END;

                CREATE TRIGGER IF NOT EXISTS trg_catalogue_locations_insert
                AFTER INSERT ON locations BEGIN
                    INSERT INTO catalogue_meta (key, value)
                    VALUES ('revision', '1')
                    ON CONFLICT(key) DO UPDATE
                    SET value = CAST(value AS INTEGER) + 1;
                END;

                CREATE TRIGGER IF NOT EXISTS trg_catalogue_assignments_insert
                AFTER INSERT ON sensor_assignments BEGIN
                    INSERT INTO catalogue_meta (key, value)
                    VALUES ('revision', '1')
                    ON CONFLICT(key) DO UPDATE
                    SET value = CAST(value AS INTEGER) + 1;
                END;

                CREATE TRIGGER IF NOT EXISTS trg_catalogue_assignments_update
                AFTER UPDATE OF sensor_id, location_id, assigned_at, removed_at
                ON sensor_assignments BEGIN
                    INSERT INTO catalogue_meta (key, value)
                    VALUES ('revision', '1')
                    ON CONFLICT(key) DO UPDATE
                    SET value = CAST(value AS INTEGER) + 1;
                END;
                """
            )

            connection.execute(
                """
                INSERT INTO catalogue_meta (key, value)
                VALUES ('revision', '0')
                ON CONFLICT(key) DO NOTHING;
                """
            )
            connection.commit()

        finally:
            connection.close()

    async def open(self) -> None:
        async with self._lock:
            if self._is_open:
                return

            self.path.parent.mkdir(parents=True, exist_ok=True)
            await asyncio.to_thread(self._initialize_sync)
            self._is_open = True

            logger.info(
                "[DATABASE] Local SQLite sensor catalogue ready: %s",
                self.path,
            )

    async def close_db(self) -> None:
        async with self._lock:
            self._is_open = False

        logger.info("[DATABASE] Local SQLite store closed.")

    @staticmethod
    def _utc_iso(value: datetime) -> str:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Assignment timestamps must be timezone-aware.")

        return value.astimezone(timezone.utc).isoformat(
            timespec="microseconds"
        )

    @staticmethod
    def _parse_datetime(value: str | None) -> datetime | None:
        if value is None:
            return None

        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))

        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return parsed.replace(tzinfo=timezone.utc)

        return parsed.astimezone(timezone.utc)

    @staticmethod
    def _normalize_ble_id(value: str) -> str:
        if not isinstance(value, str):
            raise ValueError("BLE ID must be a string.")

        ble_id = value.strip().upper()

        if len(ble_id) != 4 or any(
            char not in "0123456789ABCDEF" for char in ble_id
        ):
            raise ValueError("BLE ID must contain exactly four hexadecimal characters.")

        return ble_id

    @staticmethod
    def _normalize_mac_address(value: str) -> str:
        if not isinstance(value, str):
            raise ValueError("MAC address must be a string.")

        address = value.strip().upper()

        if not address or len(address) > 64:
            raise ValueError("MAC address must contain between 1 and 64 characters.")

        if any(ord(char) < 32 or ord(char) == 127 for char in address):
            raise ValueError("MAC address contains control characters.")

        return address

    async def list_sensor_mappings(self) -> list[Sensor]:
        """Load sensors and their room assignments active right now."""

        def query() -> list[Sensor]:
            now = datetime.now(timezone.utc).isoformat(
                timespec="microseconds"
            )

            with closing(self._connect()) as connection:
                rows = connection.execute(
                    """
                    SELECT
                        s.ble_id,
                        s.id AS db_id,
                        s.mac_address,
                        l.id AS location_id,
                        l.name AS location_name
                    FROM sensors AS s
                    LEFT JOIN sensor_assignments AS sa
                      ON sa.sensor_id = s.id
                     AND sa.assigned_at <= ?
                     AND (sa.removed_at IS NULL OR sa.removed_at > ?)
                    LEFT JOIN locations AS l
                      ON l.id = sa.location_id
                     AND lower(l.name) <> lower('Sensor ' || s.ble_id)
                    ORDER BY s.id;
                    """,
                    (now, now),
                ).fetchall()

            return [
                Sensor(
                    ble_id=row["ble_id"],
                    db_id=row["db_id"],
                    mac_address=row["mac_address"],
                    location=(
                        Location(
                            db_id=row["location_id"],
                            name=row["location_name"],
                        )
                        if row["location_id"] is not None
                        else None
                    ),
                )
                for row in rows
            ]

        async with self._lock:
            return await asyncio.to_thread(query)

    async def insert_sensor(self, sensor: Sensor) -> int:
        """Register or refresh a sensor in the local catalogue."""
        ble_id = self._normalize_ble_id(sensor.ble_id)
        mac_address = self._normalize_mac_address(sensor.mac_address)

        def upsert() -> int:
            with closing(self._connect()) as connection, connection:
                connection.execute("BEGIN IMMEDIATE;")

                connection.execute(
                    """
                    INSERT INTO sensors (ble_id, mac_address)
                    VALUES (?, ?)
                    ON CONFLICT(ble_id) DO UPDATE
                    SET mac_address = excluded.mac_address
                    WHERE sensors.mac_address IS NOT excluded.mac_address;
                    """,
                    (ble_id, mac_address),
                )

                row = connection.execute(
                    "SELECT id FROM sensors WHERE ble_id = ? COLLATE NOCASE;",
                    (ble_id,),
                ).fetchone()

                if row is None:
                    raise RuntimeError(
                        f"Could not resolve registered sensor {ble_id}."
                    )

                return int(row["id"])

        async with self._lock:
            sensor.db_id = await asyncio.to_thread(upsert)

        sensor.ble_id = ble_id
        sensor.mac_address = mac_address

        logger.info(
            "[DATABASE] Registered/refreshed local sensor %s (ID %s).",
            sensor.ble_id,
            sensor.db_id,
        )
        return sensor.db_id

    async def update_sensor_mac(
        self,
        sensor_id: int,
        mac_address: str,
    ) -> None:
        """Update a sensor's MAC address without changing its local identity."""
        normalized_mac = self._normalize_mac_address(mac_address)

        def update() -> bool:
            with closing(self._connect()) as connection, connection:
                cursor = connection.execute(
                    """
                    UPDATE sensors
                    SET mac_address = ?
                    WHERE id = ?
                      AND mac_address IS NOT ?;
                    """,
                    (normalized_mac, sensor_id, normalized_mac),
                )

                if cursor.rowcount:
                    return True

                exists = connection.execute(
                    "SELECT 1 FROM sensors WHERE id = ?;",
                    (sensor_id,),
                ).fetchone()

                return exists is not None

        async with self._lock:
            exists = await asyncio.to_thread(update)

        if not exists:
            raise ValueError(f"Unknown sensor ID: {sensor_id}")

        logger.info(
            "[DATABASE] Updated MAC address for local sensor %s.",
            sensor_id,
        )

    async def get_catalogue_revision(self) -> int:
        """Return the current local catalogue revision."""
        def query() -> int:
            with closing(self._connect()) as connection:
                row = connection.execute(
                    "SELECT value FROM catalogue_meta WHERE key = 'revision';"
                ).fetchone()

                return int(row["value"]) if row else 0

        async with self._lock:
            return await asyncio.to_thread(query)

    async def assign_sensor_location(
        self,
        sensor_id: int,
        location: Location,
        effective_at: datetime,
        changed_by: str = "tempro-collector",
    ) -> Location:
        """Assign a sensor to a room while preserving its temporal history."""

        location_name = (location.name or "").strip()

        if not location_name or len(location_name) > 80:
            raise ValueError(
                "Location name must contain between 1 and 80 characters."
            )

        if any(ord(char) < 32 or ord(char) == 127 for char in location_name):
            raise ValueError("Location name contains control characters.")

        if not isinstance(changed_by, str):
            raise ValueError("changed_by must be a non-empty string.")

        changed_by = changed_by.strip()

        if not changed_by or len(changed_by) > 128:
            raise ValueError(
                "changed_by must contain between 1 and 128 characters."
            )

        if any(ord(char) < 32 or ord(char) == 127 for char in changed_by):
            raise ValueError("changed_by contains control characters.")

        effective_iso = self._utc_iso(effective_at)

        def assign() -> tuple[int, str]:
            with closing(self._connect()) as connection, connection:
                connection.execute("BEGIN IMMEDIATE;")

                sensor_row = connection.execute(
                    "SELECT id FROM sensors WHERE id = ?;",
                    (sensor_id,),
                ).fetchone()

                if sensor_row is None:
                    raise ValueError(f"Unknown sensor ID: {sensor_id}")

                connection.execute(
                    """
                    INSERT INTO locations (name)
                    VALUES (?)
                    ON CONFLICT(name) DO NOTHING;
                    """,
                    (location_name,),
                )

                location_row = connection.execute(
                    """
                    SELECT id, name
                    FROM locations
                    WHERE name = ? COLLATE NOCASE;
                    """,
                    (location_name,),
                ).fetchone()

                if location_row is None:
                    raise RuntimeError(
                        "Unable to resolve the requested location."
                    )

                location_id = int(location_row["id"])
                resolved_name = str(location_row["name"])

                active = connection.execute(
                    """
                    SELECT id, location_id, assigned_at
                    FROM sensor_assignments
                    WHERE sensor_id = ?
                      AND assigned_at <= ?
                      AND (removed_at IS NULL OR removed_at > ?)
                    ORDER BY assigned_at DESC
                    LIMIT 2;
                    """,
                    (sensor_id, effective_iso, effective_iso),
                ).fetchall()

                if len(active) > 1:
                    raise RuntimeError(
                        f"Overlapping assignments detected for sensor {sensor_id}."
                    )

                next_row = connection.execute(
                    """
                    SELECT assigned_at
                    FROM sensor_assignments
                    WHERE sensor_id = ? AND assigned_at > ?
                    ORDER BY assigned_at
                    LIMIT 1;
                    """,
                    (sensor_id, effective_iso),
                ).fetchone()

                next_start = next_row["assigned_at"] if next_row else None

                previous_location_id = (
                    int(active[0]["location_id"]) if active else None
                )

                if previous_location_id != location_id:
                    if active:
                        assignment_id = int(active[0]["id"])
                        assigned_at = active[0]["assigned_at"]

                        if assigned_at == effective_iso:
                            connection.execute(
                                """
                                UPDATE sensor_assignments
                                SET location_id = ?
                                WHERE id = ?;
                                """,
                                (location_id, assignment_id),
                            )
                        else:
                            connection.execute(
                                """
                                UPDATE sensor_assignments
                                SET removed_at = ?
                                WHERE id = ?;
                                """,
                                (effective_iso, assignment_id),
                            )

                            connection.execute(
                                """
                                INSERT INTO sensor_assignments
                                    (sensor_id, location_id, assigned_at, removed_at)
                                VALUES (?, ?, ?, ?);
                                """,
                                (
                                    sensor_id,
                                    location_id,
                                    effective_iso,
                                    next_start,
                                ),
                            )
                    else:
                        connection.execute(
                            """
                            INSERT INTO sensor_assignments
                                (sensor_id, location_id, assigned_at, removed_at)
                            VALUES (?, ?, ?, ?);
                            """,
                            (
                                sensor_id,
                                location_id,
                                effective_iso,
                                next_start,
                            ),
                        )

                    connection.execute(
                        """
                        INSERT INTO sensor_assignment_audit
                            (sensor_id, previous_location_id, new_location_id,
                             effective_at, changed_by)
                        VALUES (?, ?, ?, ?, ?);
                        """,
                        (
                            sensor_id,
                            previous_location_id,
                            location_id,
                            effective_iso,
                            changed_by,
                        ),
                    )

                return location_id, resolved_name

        async with self._lock:
            try:
                location.db_id, location.name = await asyncio.to_thread(assign)
            except sqlite3.IntegrityError as exc:
                if "Overlapping sensor or room assignment" in str(exc):
                    raise ValueError(
                        "The sensor or room already has an overlapping "
                        "assignment at the requested time."
                    ) from exc
                raise

        return location

    async def list_pending_assignment_times(self) -> list[datetime]:
        """Return the future assignment boundaries requiring a cache refresh."""

        def query() -> list[datetime]:
            now = datetime.now(timezone.utc).isoformat(
                timespec="microseconds"
            )

            with closing(self._connect()) as connection:
                rows = connection.execute(
                    """
                    SELECT DISTINCT assigned_at
                    FROM sensor_assignments
                    WHERE assigned_at > ?
                    ORDER BY assigned_at;
                    """,
                    (now,),
                ).fetchall()

            return [
                self._parse_datetime(row["assigned_at"])
                for row in rows
            ]

        async with self._lock:
            return await asyncio.to_thread(query)