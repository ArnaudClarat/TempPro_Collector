import os, time, asyncio, logging
from typing import List, Optional
from psycopg_pool import AsyncConnectionPool
from psycopg import AsyncConnection, Error
from datetime import timezone, datetime

from config import EXECUTION_MODE, DB_CHUNK_SIZE, DB_INSERT_INTERVAL_SECONDS
from models import Measure, Sensor, Location

class Database:
    def __init__(self):
        if DB_CHUNK_SIZE < 1:
            raise ValueError("DB_CHUNK_SIZE must be greater than zero.")
        self.db_queue: asyncio.Queue[Measure] = asyncio.Queue(maxsize=DB_CHUNK_SIZE)
        self.pool: Optional[AsyncConnectionPool] = None
        self.registry = None

    async def get_conn(self) -> AsyncConnection:
        if self.pool is not None:
            if not self.pool.closed:
                return self.pool.connection()
            else:
                logging.error("[DATABASE] Pool was lost or closed. Re-establishing connection...")
        await self._init_db() 
        return self.pool.connection()

    async def _init_db(self) -> None:
        """
        Initializes the asynchronous PostgreSQL connection pool if required by the execution mode.
        """
        if EXECUTION_MODE == "OFFLINE_SIMULATION":
            logging.info("[DATABASE] OFFLINE_SIMULATION active. Bypassing connection pool initialization.")
            return

        user = os.getenv("PG_USER")
        password = os.getenv("PG_PASSWORD")
        host = os.getenv("PG_HOST")
        port = os.getenv("PG_PORT", "5432")
        name = os.getenv("PG_DB")

        url = f"postgresql://{user}:{password}@{host}:{port}/{name}"
        logging.info(f"[DATABASE] Initializing pool connection to: postgresql://{user}@{host}:{port}/{name}")

        self.pool = AsyncConnectionPool(conninfo=url, min_size=1, max_size=2, open=False)
        await self.pool.open()
        await self.pool.wait()
        logging.info(f"[DATABASE] Connected to TimescaleDB pool in [{EXECUTION_MODE}] mode.")

        try:
            await self.registry.load_mapping()
            logging.info("[DATABASE] Sensor mapping cache successfully reloaded after DB connection/reconnection.")
        except Exception as e:
            logging.error(f"[DATABASE] Failed to reload sensor mapping cache after DB connection: {e}")

    async def close_db(self) -> None:
        """
        Gracefully terminates the global database connection pool.
        """
        if self.pool:
            await self.pool.close()
            self.pool = None
            logging.info("[DATABASE] Connection pool closed successfully.")

    async def _insert_measures(self, buffer: List[Measure]) -> None:
        """
        Inserts a batch of Measure objects into the database, or simulates
        the insertion depending on the APP_EXECUTION_MODE value.
        """
        if not buffer:
            return

        bindings_matrix = []
        for m in buffer:
            sensor_id = (
                m.sensor.db_id
                if m.sensor and getattr(m.sensor, "db_id", None) is not None
                else m.sensor_id
            )

            if sensor_id is None:
                logging.warning(f"[DATABASE] Integrity violation: Measure at {m.time} lacks any valid sensor reference.")
                raise ValueError(f"Measure at {m.time} has no associated sensor ID.")

            bindings_matrix.append((
                m.time,
                sensor_id,
                m.temperature,
                m.humidity,
                m.battery_raw
            ))

        # Routing logic for simulation and offline modes
        if EXECUTION_MODE in ("OFFLINE_SIMULATION", "MOCK_INSERT", "SENSORS_ONLY"):
            for i in range(0, len(bindings_matrix), DB_CHUNK_SIZE):
                chunk = bindings_matrix[i:i + DB_CHUNK_SIZE]
                samples = [
                    f"('{t.strftime('%Y-%m-%d %H:%M:%S')}', {s}, {temp}, {hum}, {bat})"
                    for t, s, temp, hum, bat in chunk[:3]
                ]
                preview = ", ".join(samples) + (f", ... (+ {len(chunk) - 3} rows)" if len(chunk) > 3 else "")
                logging.info(f"[DB MOCK] Simulated chunk {i // DB_CHUNK_SIZE + 1} ({len(chunk)} rows) preview: {preview}")
                if i + DB_CHUNK_SIZE < len(bindings_matrix):
                    await asyncio.sleep(DB_INSERT_INTERVAL_SECONDS)
            return

        query = """
            INSERT INTO measures (time, sensor_id, temperature, humidity, battery_raw)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (time, sensor_id) DO NOTHING;
        """

        # Asynchronous batch flush optimized for psycopg3 pipelining
        try:
            async with self.pool.connection() as conn:
                async with conn.cursor() as cur:
                    for i in range(0, len(bindings_matrix), DB_CHUNK_SIZE):
                        await cur.executemany(query, bindings_matrix[i:i + DB_CHUNK_SIZE])
                        if i + DB_CHUNK_SIZE < len(bindings_matrix):
                            await asyncio.sleep(DB_INSERT_INTERVAL_SECONDS)
            logging.info(f"[DATABASE] Successfully flushed batch of {len(buffer)} measures to measures.")

        except Exception as e:
            logging.error(f"[DATABASE] Batch measurement insertion sequence failed: {e}")
            raise e

    async def insert_sensor(self, sensor: Sensor) -> int:
        """
        Registers a newly discovered hardware sensor and creates its default location
        and initial assignment in a single transaction.
        Existing sensors without an assignment remain unassigned.
        """        
        query = """
            INSERT INTO sensors (ble_id, mac_address)
            VALUES (%s, %s)
            ON CONFLICT (ble_id) DO UPDATE SET mac_address = EXCLUDED.mac_address
            RETURNING id;
        """
        bindings = (sensor.ble_id, sensor.mac_address)

        # Routing logic for simulation and partial tracking modes
        if EXECUTION_MODE in ("OFFLINE_SIMULATION", "MOCK_INSERT"):
            mock_query = query.strip()
            for b in bindings: mock_query = mock_query.replace("%s", repr(b), 1)
            logging.info(f"[DB MOCK] Executing {mock_query}")
            sensor.location = Location(name=f"Sensor {sensor.ble_id}")
            await self.insert_location(sensor.location)
            return int(time.time()) & 0xFFFF

        try:
            async with self.pool.connection() as conn:
                async with conn.transaction():
                    async with conn.cursor() as cur:
                        await cur.execute(query, bindings)
                        row = await cur.fetchone()

                        if row is None:
                            await cur.execute(
                                """
                                UPDATE sensors
                                SET mac_address = %s
                                WHERE ble_id = %s
                                RETURNING id;
                                """,
                                bindings[::-1]
                            )
                            sensor_id = (await cur.fetchone())[0]
                        else:
                            sensor_id = row[0]
                            sensor.location = Location(name=f"Sensor {sensor.ble_id}")
                            await self.insert_location(sensor.location, cur)

                            await cur.execute(
                                """
                                INSERT INTO sensor_assignements (sensor_id, location_id)
                                VALUES (%s, %s);
                                """,
                                (sensor_id, sensor.location.db_id)
                            )

            logging.info(f"[DATABASE Info] Registered new hardware signature {sensor.ble_id} with database reference ID: {sensor_id}")
            return sensor_id
        except Exception as e:
            logging.info(f"[DATABASE ERROR] Critical sensor hardware registration sequence aborted: {e}")
            raise e

    async def assign_sensor_location(
        self, sensor_id: int, location: Location, effective_at: datetime
    ) -> Location | None:
        """
        Assigns a sensor to a location from a given timestamp,
        preserving its previous and subsequent assignment history.
        """
        if effective_at.tzinfo is None or effective_at.utcoffset() is None:
            raise ValueError("effective_at must be timezone-aware.")

        if EXECUTION_MODE in ("OFFLINE_SIMULATION", "MOCK_INSERT"):
            if location.db_id is None:
                await self.insert_location(location)
            logging.info(
                f"[DB MOCK] Assigned sensor {sensor_id} to {location.name} "
                f"from {effective_at}."
            )
            return location

        try:
            async with self.pool.connection() as conn:
                async with conn.transaction():
                    async with conn.cursor() as cur:

                        await cur.execute(
                            "SELECT id FROM sensors WHERE id = %s FOR UPDATE;",
                            (sensor_id,)
                        )
                        if await cur.fetchone() is None:
                            raise ValueError(f"Unknown sensor ID: {sensor_id}")

                        if location.db_id is None:
                            await self.insert_location(location, cur)

                        await cur.execute(
                            """
                            SELECT id
                            FROM sensor_assignments
                            WHERE sensor_id = %s
                              AND assigned_at <= %s
                              AND (removed_at IS NULL OR removed_at > %s)
                            FOR UPDATE;
                            """,
                            (sensor_id, effective_at, effective_at)
                        )
                        assignments = await cur.fetchall()

                        if len(assignments) > 1:
                            raise RuntimeError(
                                f"Overlapping assignments detected for sensor {sensor_id}."
                            )

                        await cur.execute(
                            """
                            SELECT assigned_at
                            FROM sensor_assignments
                            WHERE sensor_id = %s
                              AND assigned_at > %s
                            ORDER BY assigned_at
                            LIMIT 1
                            FOR UPDATE;
                            """,
                            (sensor_id, effective_at)
                        )
                        next_assignment = await cur.fetchone()

                        if assignments:
                            await cur.execute(
                                """
                                UPDATE sensor_assignments
                                SET removed_at = %s
                                WHERE id = %s;
                                """,
                                (effective_at, assignments[0][0])
                            )

                        await cur.execute(
                            """
                            INSERT INTO sensor_assignments
                                (sensor_id, location_id, assigned_at, removed_at)
                            VALUES (%s, %s, %s, %s);
                            """,
                            (
                                sensor_id,
                                location.db_id,
                                effective_at,
                                next_assignment[0] if next_assignment else None
                            )
                        )

                        await cur.execute(
                            """
                            SELECT l.id, l.name
                            FROM sensor_assignments sa
                            JOIN locations l ON l.id = sa.location_id
                            WHERE sa.sensor_id = %s
                              AND sa.assigned_at <= NOW()
                              AND (sa.removed_at IS NULL OR sa.removed_at > NOW());
                            """,
                            (sensor_id,)
                        )
                        rows = await cur.fetchall()

                        if len(rows) > 1:
                            raise RuntimeError(
                                f"Overlapping active assignments for sensor {sensor_id}."
                            )

                        current_location = (
                            Location(db_id=rows[0][0], name=rows[0][1])
                            if rows else None
                        )

            logging.info(
                f"[DATABASE] Sensor {sensor_id} assigned to {location.name} "
                f"from {effective_at}."
            )
            return current_location

        except Exception as e:
            logging.error(f"[DATABASE] Failed to assign sensor {sensor_id}: {e}")
            raise

    async def get_last_timestamps_per_sensor(self) -> List[Sensor]:
        """
        Retrieves the latest measurement timestamp for each sensor
        and returns a list of Sensor objects.
        """
        if EXECUTION_MODE == "OFFLINE_SIMULATION" or self.pool is None:
            # Simulated environment fallback: bypass structural SQL query execution
            return []

        query = "SELECT s.ble_id, s.mac_address, MAX(m.time) FROM measures as m LEFT JOIN sensors as s ON m.sensor_id = s.id GROUP BY s.ble_id, s.mac_address;"
        timestamps = []

        try:
            async with self.pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(query)
                    rows = await cur.fetchall()
                    for ble_id, mac_address, last_time in rows:
                        if last_time:
                            # Enforce explicit UTC timezone alignment on native datetimes
                            timestamps.append(Sensor(
                                db_id=None,
                                ble_id=ble_id,
                                mac_address=mac_address,
                                location=None,
                                history_cursor_timestamp=last_time.replace(tzinfo=timezone.utc) if last_time.tzinfo is None else last_time,
                                has_data_gap=False,
                                history_catchup_completed=False
                            )) 
        except Exception as e:
            logging.error(f"[DATABASE] Failed to fetch per-sensor historical boundaries: {e}")

        return timestamps

    async def db_worker(self) -> None:
        """
        Consumes individual Measure objects from the database queue.
        Groups available measures into batches limited by DB_CHUNK_SIZE
        and periodically inserts them into TimescaleDB.
        
        The first batch is inserted immediately. Subsequent insertion
        attempts are spaced by DB_INSERT_INTERVAL_SECONDS.
        
        Failed batches are retained locally and retried without
        acknowledging their queue items. Measures are acknowledged
        only after successful insertion.
        
        On shutdown, the worker attempts to insert its pending batch
        and drain the remaining queue before terminating.
        """
        logging.info("[DATABASE] Ingestion funnel background pipeline worker initializing.")

        if DB_CHUNK_SIZE < 1:
            raise ValueError("DB_CHUNK_SIZE must be greater than zero.")
        
        next_insert = None
        insert_allowed = True
        loop = asyncio.get_running_loop()
        batch: List[Measure] = []
        
        try:
            while True:
                if insert_allowed:
                    if not batch:
                        logging.debug(
                            f"[DB WORKER] Listening to queue ID: {id(self.db_queue)} "
                            f"| Current size: {self.db_queue.qsize()}"
                        )
                        batch: List = [await self.db_queue.get()]
    
                        while len(batch) < DB_CHUNK_SIZE:
                            try:
                                batch.append(self.db_queue.get_nowait())
                            except asyncio.QueueEmpty:
                                break 
                    
                    try:
                        await self._insert_measures(batch)

                    except Error as sql_err:
                        logging.error(f"[DB WORKER] SqlError : {sql_err}")

                    except Exception as e:
                        logging.exception("[DB WORKER] An internal error occurred.")

                    else:
                        for _ in batch:
                            self.db_queue.task_done()
                        batch.clear()

                    finally:
                        next_insert = loop.time() + DB_INSERT_INTERVAL_SECONDS
                        insert_allowed = False

                else:
                    await asyncio.sleep(next_insert-loop.time())
                    insert_allowed = True

        except asyncio.CancelledError as ce:
            logging.info("[DATABASE] Ingestion worker offline.")
            raise ce

        except Exception as e:
            logging.error(f"[DB WORKER FATAL] Unexpected queue loop error: {e}")
            raise e

    async def insert_location(self, location: Location, cur=None) -> int:
        """
        Inserts a location into the database and updates its database ID.
        An existing location with the same name is reused.
        """
        if EXECUTION_MODE in ("OFFLINE_SIMULATION", "MOCK_INSERT"):
            logging.info(f"[DB MOCK] Simulated location insertion: {location.name}")
            location.db_id = int(time.time()) & 0xFFFF
            return location.db_id

        if cur is None:
            async with self.pool.connection() as conn:
                async with conn.transaction():
                    async with conn.cursor() as cur:
                        return await self.insert_location(location, cur)

        await cur.execute(
            """
            INSERT INTO locations (name)
            VALUES (%s)
            ON CONFLICT (name) DO NOTHING
            RETURNING id;
            """,
            (location.name,)
        )
        row = await cur.fetchone()

        if row is None:
            await cur.execute(
                "SELECT id FROM locations WHERE name = %s;",
                (location.name,)
            )
            row = await cur.fetchone()

        location.db_id = row[0]
        return location.db_id