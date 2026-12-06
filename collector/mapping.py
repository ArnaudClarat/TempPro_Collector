import asyncio, json, logging
from typing import List
from datetime import datetime

from models import Sensor, Location

class SensorRegistry:
    def __init__(self, database_batcher):
        self.db = database_batcher
        self._lock_mapping = asyncio.Lock()
        self._mapping_cache: List[Sensor] = []
        self._scheduled_refresh_tasks: set[asyncio.Task] = set()

    @staticmethod
    def _read_as_json(data: any) -> str:
        """Converts any dictionary or list into a formatted JSON string, handling datetime objects safely."""
        # The lambda function acts as the inline serializer, checking for 'isoformat'
        return json.dumps(data, indent=2, ensure_ascii=False, default=lambda o: o.isoformat() if hasattr(o, 'isoformat') else str(o))


    async def load_mapping(self) -> List[Sensor]:
        """
        Loads all active sensors and assignments from the database into the RAM cache.
        Optimized to bypass database queries if the cache is already initialized.
        """
        if self._mapping_cache:
            return self._mapping_cache

        if self.db.pool is None:
            logging.warning("[MAPPING] Database pool uninitialized, skipping cache load.")
            await self.db.get_conn()
            return []

        try:
            async with self.db.pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        SELECT
                            s.ble_id,
                            s.id AS db_id,
                            s.mac_address AS mac_address,
                            l.id AS location_id,
                            l.name AS location_name,
                            sa.assigned_at,
                            sa.removed_at
                        FROM sensors s
                        LEFT JOIN sensor_assignments sa
                            ON s.id = sa.sensor_id
                            AND sa.assigned_at <= NOW()
                            AND (sa.removed_at IS NULL OR sa.removed_at > NOW())
                        LEFT JOIN locations l ON sa.location_id = l.id;
                        """
                    )
                    rows = await cur.fetchall()

                    self._mapping_cache = []

                    for ble_id, db_id, mac_address, location_id, location_name, assigned_at, removed_at in rows:
                        self._mapping_cache.append(Sensor(
                            db_id=db_id,
                            ble_id=ble_id,
                            mac_address=mac_address,
                            location=Location(db_id=location_id, name=location_name) if location_id is not None else None,
                            last_ble_received_monotonic=None,
                            history_catchup_completed=False
                        ))

                    logging.info(f"[MAPPING] Successfully cached {len(self._mapping_cache)} active sensors.")
                    logging.debug(f"[MAPPING] List of cached sensors : {SensorRegistry._read_as_json(self._mapping_cache)}")

        except Exception as e:
            logging.error(f"[MAPPING ERROR] Failed to load schema mapping from database: {e}")
            raise e
        return self._mapping_cache

    async def get_sensor(self, ble_id: str, mac_address: str | None = None) -> Sensor:
        """
        Retrieves a sensor record from the RAM cache.
        If the device is unknown, it triggers an automated database registration
        and updates the memory cache dynamically for subsequent lookups.
        """

        async with self._lock_mapping:
            mapping_data = await self.load_mapping()
            sensor = next((s for s in mapping_data if s.ble_id == ble_id), None)

            if sensor is not None:
                if mac_address and not sensor.mac_address:
                    sensor.mac_address = mac_address

            elif mac_address is not None:
                logging.warning(f"[MAPPING] Unknown sensor detected ({ble_id}). Initiating auto-registration...")
                try:
                    sensor = Sensor(ble_id=ble_id, mac_address=mac_address)
                    db_id = await self.db.insert_sensor(sensor)

                    sensor.db_id = db_id
                    sensor.history_catchup_completed = True
                    mapping_data.append(sensor)

                    logging.warning(f"[MAPPING] Sensor {ble_id} registered with internal database ID: {db_id}")

                except Exception as e:
                    logging.error(f"[MAPPING] Automated registration failed for device {ble_id}: {e}")
                    raise e
            else:
                raise ValueError(f"[MAPPING] No mac_address given")

            return sensor

    def schedule_mapping_refresh(self, effective_at: datetime) -> None:
        """Refresh active assignments when a scheduled change becomes effective."""
        task = asyncio.create_task(self._refresh_mapping_at(effective_at))
        self._scheduled_refresh_tasks.add(task)
        task.add_done_callback(self._scheduled_refresh_tasks.discard)

    async def _refresh_mapping_at(self, effective_at: datetime) -> None:
        delay = max(0.0, (effective_at - datetime.now(effective_at.tzinfo)).total_seconds())
        if delay:
            # Wake slightly after the boundary so PostgreSQL CURRENT_TIMESTAMP
            # cannot still see the previous minute if the task resumes early.
            await asyncio.sleep(delay + 0.25)

        while True:
            try:
                await self.refresh_mapping()
                logging.info("[MAPPING] Scheduled assignment refresh completed at %s.", effective_at)
                return
            except asyncio.CancelledError:
                raise
            except Exception:
                logging.exception(
                    "[MAPPING] Scheduled assignment refresh failed; retrying in 5 seconds."
                )
                await asyncio.sleep(5)

    async def cancel_scheduled_refreshes(self) -> None:
        """Cancel pending assignment-boundary refresh tasks during shutdown."""
        tasks = list(self._scheduled_refresh_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._scheduled_refresh_tasks.clear()

    async def schedule_pending_mapping_refreshes(self) -> None:
        """Restore pending refresh timers after a collector restart."""
        if self.db.pool is None:
            await self.db.get_conn()
        if self.db.pool is None:
            return

        async with self.db.pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    SELECT DISTINCT assigned_at
                    FROM public.sensor_assignments
                    WHERE assigned_at > CURRENT_TIMESTAMP
                    ORDER BY assigned_at;
                    """
                )
                rows = await cur.fetchall()

        for (effective_at,) in rows:
            self.schedule_mapping_refresh(effective_at)

    async def refresh_mapping(self) -> List[Sensor]:
        """Force a reload of active database assignments while preserving runtime state."""
        if self.db.pool is None:
            await self.db.get_conn()
        if self.db.pool is None:
            logging.warning("[MAPPING] Database pool unavailable; mapping refresh skipped.")
            return await self.get_sensors()

        async with self._lock_mapping:
            async with self.db.pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        SELECT
                            s.ble_id,
                            s.id AS db_id,
                            s.mac_address,
                            l.id AS location_id,
                            l.name AS location_name
                        FROM public.sensors AS s
                        LEFT JOIN public.sensor_assignments AS sa
                            ON sa.sensor_id = s.id
                           AND sa.assigned_at <= CURRENT_TIMESTAMP
                           AND (sa.removed_at IS NULL OR sa.removed_at > CURRENT_TIMESTAMP)
                        LEFT JOIN public.locations AS l ON l.id = sa.location_id
                        ORDER BY s.id;
                        """
                    )
                    rows = await cur.fetchall()

            existing = {sensor.db_id: sensor for sensor in self._mapping_cache}
            refreshed: List[Sensor] = []
            for ble_id, db_id, mac_address, location_id, location_name in rows:
                sensor = existing.get(db_id)
                if sensor is None:
                    sensor = Sensor(ble_id=ble_id, db_id=db_id)
                sensor.ble_id = ble_id
                sensor.db_id = db_id
                sensor.mac_address = mac_address
                sensor.location = (
                    Location(db_id=location_id, name=location_name)
                    if location_id is not None else None
                )
                refreshed.append(sensor)

            self._mapping_cache = refreshed
            logging.info("[MAPPING] Forced refresh completed for %s sensor(s).", len(refreshed))
            return self._mapping_cache.copy()

    async def assign_sensor_location(self, sensor_id: int, location: Location, effective_at: datetime) -> None:
        await self.load_mapping()
        await self.db.assign_sensor_location(sensor_id, location, effective_at)
        self.schedule_mapping_refresh(effective_at)

    async def evict_sensor(self, sensor: Sensor) -> None:
        async with self._lock_mapping:
            if sensor in self._mapping_cache:
                self._mapping_cache.remove(sensor)
                logging.warning(f"[MAPPING] Sensor {sensor.ble_id} (ID: {sensor.db_id}) evicted from cache.")

    async def get_sensors(self) -> List[Sensor]:
        """
        Returns a safe shallow copy of the active sensors memory mapping cache.
        Prevents concurrent modification exceptions during asynchronous loops iterations.
        """
        async with self._lock_mapping:
            return self._mapping_cache.copy()

    async def get_up_sensors(self) -> List[Sensor]:
        """
        Returns a safe shallow copy of the sensors who didn't finished their history catchup.
        Prevents concurrent modification exceptions during asynchronous loops iterations.
        """
        async with self._lock_mapping:
            return [s for s in self._mapping_cache if not s.history_catchup_completed]