import os, time, asyncio, logging
from typing import List, Optional
from psycopg_pool import AsyncConnectionPool
from psycopg import AsyncConnection, Error
from psycopg.types.json import Jsonb
from psycopg.conninfo import make_conninfo
from datetime import timezone, datetime, timedelta

from config import (
    EXECUTION_MODE,
    PERSISTENCE_MODE,
    DB_CHUNK_SIZE,
    DB_INSERT_INTERVAL_SECONDS
)
from models import Measure, Sensor, Location
from assignment_service import assign_sensor_location as persist_sensor_location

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
        if PERSISTENCE_MODE != "HEAVY":
            raise RuntimeError("PostgreSQL is unavailable when PERSISTENCE_MODE is LIGHT.")

        user = os.getenv("PG_USER")
        password = os.getenv("PG_PASSWORD")
        host = os.getenv("PG_HOST")
        port = os.getenv("PG_PORT", "5432")
        name = os.getenv("PG_DB")

        conninfo = make_conninfo(
            host=host,
            port=port,
            dbname=name,
            user=user,
            password=password,
        )
        
        logging.info(
            "[DATABASE] Initializing pool connection to: %s@%s:%s/%s",
            user,
            host,
            port,
            name,
        )
        
        self.pool = AsyncConnectionPool(
            conninfo=conninfo,
            min_size=1,
            max_size=2,
            open=False,
        )
        await self.pool.open()
        await self.pool.wait()
        logging.info(f"[DATABASE] Connected to TimescaleDB pool in [%s] mode.", PERSISTENCE_MODE)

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
        if PERSISTENCE_MODE != "HEAVY":
            raise RuntimeError("Measurement persistence requires PERSISTENCE_MODE=HEAVY.")
        if not buffer:
            return

        bindings_matrix = []
        # Resolve the canonical BLE identity inside the PostgreSQL adapter.
        # SQLite's numeric primary keys are private to the local catalogue and
        # must never be reused as PostgreSQL foreign keys.
        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                for m in buffer:
                    ble_id = (
                        m.ble_id
                        or (m.sensor.ble_id if m.sensor is not None else None)
                    )
                    if not ble_id:
                        raise ValueError(
                            f"Measure at {m.time} has no canonical BLE ID."
                        )
                    mac_address = (
                        m.sensor.mac_address
                        if m.sensor is not None else None
                    )
                    await cur.execute(
                        """
                        INSERT INTO public.sensors (ble_id, mac_address)
                        VALUES (%s, %s)
                        ON CONFLICT (ble_id) DO UPDATE
                        SET mac_address = COALESCE(
                            EXCLUDED.mac_address, public.sensors.mac_address
                        )
                        RETURNING id;
                        """,
                        (ble_id.strip().upper(), mac_address),
                    )
                    row = await cur.fetchone()
                    if row is None:
                        raise RuntimeError(
                            f"Could not resolve PostgreSQL sensor for {ble_id}."
                        )
                    sensor_id = row[0]

                    measure_time = m.time
                    if measure_time.tzinfo is not None and measure_time.utcoffset() is not None:
                        measure_time = measure_time.astimezone(timezone.utc).replace(tzinfo=None)

                    received_at = m.received_at
                    if received_at is not None:
                        if received_at.tzinfo is None or received_at.utcoffset() is None:
                            received_at = received_at.replace(tzinfo=timezone.utc)
                        else:
                            received_at = received_at.astimezone(timezone.utc)

                    bindings_matrix.append((
                        measure_time,
                        received_at,
                        sensor_id,
                        m.temperature,
                        m.humidity,
                        m.battery_raw,
                        m,
                    ))

        query = """
            INSERT INTO measures (
                time, received_at, sensor_id, temperature, humidity, battery_raw
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (time, sensor_id) DO NOTHING;
        """

        live_query = query.replace(
            "ON CONFLICT (time, sensor_id) DO NOTHING;",
            "ON CONFLICT (time, sensor_id) DO NOTHING RETURNING id;",
        )

        # Keep historical/weather-style rows idempotent, but never silently discard
        # a distinct live packet if its whole-second timestamp collides with a row
        # already present (for example, a GATT history observation at that second).
        try:
            async with self.pool.connection() as conn:
                async with conn.cursor() as cur:
                    for i in range(0, len(bindings_matrix), DB_CHUNK_SIZE):
                        chunk = bindings_matrix[i:i + DB_CHUNK_SIZE]
                        historical_rows = [
                            row[:6] for row in chunk if row[1] is None
                        ]
                        live_rows = [row for row in chunk if row[1] is not None]

                        if historical_rows:
                            await cur.executemany(query, historical_rows)

                        for row in live_rows:
                            measure_time, received_at, sensor_id, temperature, humidity, battery_raw, measure = row
                            original_time = measure_time
                            while True:
                                await cur.execute(
                                    live_query,
                                    (
                                        measure_time,
                                        received_at,
                                        sensor_id,
                                        temperature,
                                        humidity,
                                        battery_raw,
                                    ),
                                )
                                inserted = await cur.fetchone()
                                if inserted is not None:
                                    break

                                measure_time += timedelta(seconds=1)
                                measure.time = measure_time

                            if measure_time != original_time:
                                logging.warning(
                                    "[DATABASE] Adjusted live packet timestamp for sensor %s from %s to %s to preserve the packet after a uniqueness collision.",
                                    sensor_id,
                                    original_time,
                                    measure_time,
                                )

                        if i + DB_CHUNK_SIZE < len(bindings_matrix):
                            await asyncio.sleep(DB_INSERT_INTERVAL_SECONDS)
            # Advance each in-memory historical cursor only after its rows commit.
            for measure in buffer:
                sensor = measure.sensor
                if sensor is None:
                    continue
                measure_time = measure.time
                if measure_time.tzinfo is None or measure_time.utcoffset() is None:
                    measure_time = measure_time.replace(tzinfo=timezone.utc)
                else:
                    measure_time = measure_time.astimezone(timezone.utc)

                if (
                    sensor.history_cursor_timestamp is None
                    or measure_time > sensor.history_cursor_timestamp
                ):
                    sensor.history_cursor_timestamp = measure_time
                if (
                    sensor.last_measurement_time is None
                    or measure_time > sensor.last_measurement_time
                ):
                    sensor.last_measurement_time = measure_time

            logging.info(f"[DATABASE] Successfully flushed batch of {len(buffer)} measures to measures.")

        except Exception as e:
            logging.error(f"[DATABASE] Batch measurement insertion sequence failed: {e}")
            raise e

    async def get_latest_measure_time(self, sensor_id: int) -> Optional[datetime]:
        """Return the latest stored timestamp for a sensor (measures.time is UTC-naive)."""
        if self.pool is None:
            raise RuntimeError("Database pool is not initialized for weather collection.")

        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT MAX(time) FROM public.measures WHERE sensor_id = %s;",
                    (sensor_id,),
                )
                row = await cur.fetchone()

        return row[0] if row else None

    async def get_first_unenriched_weather_time(self, sensor_id: int) -> Optional[datetime]:
        """Return the earliest stored observation not yet checked for full weather fields."""
        if self.pool is None:
            raise RuntimeError("Database pool is not initialized for weather collection.")

        async with self.pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    SELECT MIN(time)
                    FROM public.measures
                    WHERE sensor_id = %s
                      AND weather_enrichment_version IS DISTINCT FROM 1;
                    """,
                    (sensor_id,),
                )
                row = await cur.fetchone()

        return row[0] if row else None

    async def mark_weather_range_enriched(
        self, sensor_id: int, start: datetime, end: datetime
    ) -> int:
        """Mark existing rows as checked after the provider fetch completed successfully."""
        if self.pool is None:
            raise RuntimeError("Database pool is not initialized for weather collection.")

        async with self.pool.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        UPDATE public.measures
                        SET weather_enrichment_version = 1
                        WHERE sensor_id = %s
                          AND time >= %s
                          AND time <= %s
                          AND weather_enrichment_version IS DISTINCT FROM 1;
                        """,
                        (sensor_id, start.replace(tzinfo=None), end.replace(tzinfo=None)),
                    )
                    updated = cur.rowcount

        return updated

    async def insert_weather_measures(
        self, sensor_id: int, measures: List[dict]
    ) -> int:
        """Upsert provider observations without touching the BLE ingestion queue."""
        if not measures:
            return 0
        if self.pool is None:
            raise RuntimeError("Database pool is not initialized for weather insertion.")

        query = """
            INSERT INTO public.measures (
                time, sensor_id, temperature, humidity, battery_raw,
                precipitation, solar_radiation, wind_speed,
                wind_direction, wind_speed_10m, wind_speed_30m, wind_gust_speed,
                atmospheric_pressure, sun_duration_minutes, solar_direct_radiation,
                grass_temperature, bare_soil_temperature, soil_temperature_5cm,
                soil_temperature_10cm, soil_temperature_20cm, soil_temperature_50cm,
                provider_quality_flags, weather_enrichment_version
            )
            VALUES (
                %s, %s, %s, %s, NULL,
                %s, %s, %s,
                %s, %s, %s, %s,
                %s, %s, %s,
                %s, %s, %s,
                %s, %s, %s,
                %s, 1
            )
            ON CONFLICT (sensor_id, time) DO UPDATE SET
                temperature = EXCLUDED.temperature,
                humidity = EXCLUDED.humidity,
                precipitation = COALESCE(EXCLUDED.precipitation, measures.precipitation),
                solar_radiation = COALESCE(EXCLUDED.solar_radiation, measures.solar_radiation),
                wind_speed = COALESCE(EXCLUDED.wind_speed, measures.wind_speed),
                wind_direction = COALESCE(EXCLUDED.wind_direction, measures.wind_direction),
                wind_speed_10m = COALESCE(EXCLUDED.wind_speed_10m, measures.wind_speed_10m),
                wind_speed_30m = COALESCE(EXCLUDED.wind_speed_30m, measures.wind_speed_30m),
                wind_gust_speed = COALESCE(EXCLUDED.wind_gust_speed, measures.wind_gust_speed),
                atmospheric_pressure = COALESCE(EXCLUDED.atmospheric_pressure, measures.atmospheric_pressure),
                sun_duration_minutes = COALESCE(EXCLUDED.sun_duration_minutes, measures.sun_duration_minutes),
                solar_direct_radiation = COALESCE(EXCLUDED.solar_direct_radiation, measures.solar_direct_radiation),
                grass_temperature = COALESCE(EXCLUDED.grass_temperature, measures.grass_temperature),
                bare_soil_temperature = COALESCE(EXCLUDED.bare_soil_temperature, measures.bare_soil_temperature),
                soil_temperature_5cm = COALESCE(EXCLUDED.soil_temperature_5cm, measures.soil_temperature_5cm),
                soil_temperature_10cm = COALESCE(EXCLUDED.soil_temperature_10cm, measures.soil_temperature_10cm),
                soil_temperature_20cm = COALESCE(EXCLUDED.soil_temperature_20cm, measures.soil_temperature_20cm),
                soil_temperature_50cm = COALESCE(EXCLUDED.soil_temperature_50cm, measures.soil_temperature_50cm),
                provider_quality_flags = COALESCE(EXCLUDED.provider_quality_flags, measures.provider_quality_flags),
                weather_enrichment_version = 1;
        """
        bindings = []
        for measure in measures:
            values = [
                measure["time"],
                sensor_id,
                measure["temperature"],
                measure["humidity"],
                measure.get("precipitation"),
                measure.get("solar_radiation"),
                measure.get("wind_speed"),
                measure.get("wind_direction"),
                measure.get("wind_speed_10m"),
                measure.get("wind_speed_30m"),
                measure.get("wind_gust_speed"),
                measure.get("atmospheric_pressure"),
                measure.get("sun_duration_minutes"),
                measure.get("solar_direct_radiation"),
                measure.get("grass_temperature"),
                measure.get("bare_soil_temperature"),
                measure.get("soil_temperature_5cm"),
                measure.get("soil_temperature_10cm"),
                measure.get("soil_temperature_20cm"),
                measure.get("soil_temperature_50cm"),
            ]
            quality_flags = measure.get("provider_quality_flags")
            values.append(Jsonb(quality_flags) if quality_flags is not None else None)
            bindings.append(tuple(values))

        async with self.pool.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.executemany(query, bindings)

        logging.info(
            "[DATABASE] Inserted/refreshed %s weather measure(s) for sensor %s.",
            len(bindings),
            sensor_id,
        )
        return len(bindings)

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
                                INSERT INTO sensor_assignments (sensor_id, location_id)
                                VALUES (%s, %s);
                                """,
                                (sensor_id, sensor.location.db_id)
                            )

            logging.info(f"[DATABASE Info] Registered new hardware signature {sensor.ble_id} with database reference ID: {sensor_id}")
            return sensor_id
        except Exception as e:
            logging.info(f"[DATABASE ERROR] Critical sensor hardware registration sequence aborted: {e}")
            raise e

    async def assign_sensor_location(self, sensor_id: int, location: Location, effective_at: datetime) -> Location:
        """Assign a sensor while preserving the complete temporal history."""
        if EXECUTION_MODE in ("OFFLINE_SIMULATION", "MOCK_INSERT"):
            if location.db_id is None:
                await self.insert_location(location)
            logging.info(
                "[DB MOCK] Assigned sensor %s to %s from %s.",
                sensor_id,
                location.name,
                effective_at,
            )
            return location

        return await persist_sensor_location(
            self.pool,
            sensor_id,
            location.name,
            effective_at,
            changed_by=None,
        )

    async def get_last_timestamps_per_sensor(self) -> List[Sensor]:
        """
        Retrieves the latest measurement timestamp for each sensor
        and returns a list of Sensor objects.
        """
        if PERSISTENCE_MODE != "HEAVY" or self.pool is None:
            # Simulated environment fallback: bypass structural SQL query execution
            return []

        query = """
            SELECT
                s.id,
                s.ble_id,
                s.mac_address,
                MAX(m.time) AS last_time,
                MAX(m.received_at) AS last_received_at
            FROM public.measures AS m
            JOIN public.sensors AS s ON m.sensor_id = s.id
            GROUP BY s.id, s.ble_id, s.mac_address;
        """
        timestamps = []

        try:
            async with self.pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(query)
                    rows = await cur.fetchall()
                    for db_id, ble_id, mac_address, last_time, last_received_at in rows:
                        if last_time:
                            last_time_utc = (
                                last_time.replace(tzinfo=timezone.utc)
                                if last_time.tzinfo is None
                                else last_time.astimezone(timezone.utc)
                            )
                            received_at_utc = None
                            if last_received_at is not None:
                                received_at_utc = (
                                    last_received_at.replace(tzinfo=timezone.utc)
                                    if last_received_at.tzinfo is None
                                    else last_received_at.astimezone(timezone.utc)
                                )
                            timestamps.append(Sensor(
                                db_id=db_id,
                                ble_id=ble_id,
                                mac_address=mac_address,
                                location=None,
                                history_cursor_timestamp=last_time_utc,
                                last_measurement_time=last_time_utc,
                                last_ble_received_at=received_at_utc,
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
            ON CONFLICT (lower(name)) DO NOTHING
            RETURNING id;
            """,
            (location.name,)
        )
        row = await cur.fetchone()

        if row is None:
            await cur.execute(
                "SELECT id FROM locations WHERE lower(name) = lower(%s);",
                (location.name,)
            )
            row = await cur.fetchone()

        location.db_id = row[0]
        return location.db_id