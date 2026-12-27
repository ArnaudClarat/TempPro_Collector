import asyncio, json, logging
from typing import List
from datetime import datetime

from models import Sensor, Location

class SensorRegistry:
    def __init__(self, sensor_store):
        self.db = sensor_store
        self._lock_mapping = asyncio.Lock()
        self._mapping_cache: List[Sensor] = []
        self._mapping_loaded = False
        self._scheduled_refresh_tasks: set[asyncio.Task] = set()

    @staticmethod
    def _read_as_json(data: any) -> str:
        """Converts any dictionary or list into a formatted JSON string, handling datetime objects safely."""
        # The lambda function acts as the inline serializer, checking for 'isoformat'
        return json.dumps(data, indent=2, ensure_ascii=False, default=lambda o: o.isoformat() if hasattr(o, 'isoformat') else str(o))


    async def load_mapping(self) -> List[Sensor]:
        """Load the local sensor catalogue into the in-memory cache."""
        async with self._lock_mapping:
            if self._mapping_loaded:
                return self._mapping_cache

            try:
                self._mapping_cache = await self.db.list_sensor_mappings()
                self._mapping_loaded = True

                logging.info(
                    "[MAPPING] Loaded %s sensor(s) from local catalogue.",
                    len(self._mapping_cache),
                )
                logging.debug(
                    "[MAPPING] Cached sensors: %s",
                    self._read_as_json(self._mapping_cache),
                )

                return self._mapping_cache

            except Exception:
                logging.exception(
                    "[MAPPING] Failed to load local sensor catalogue."
                )
                raise

    def get_cached_sensor(self, ble_id: str) -> Sensor | None:
        """Return an already loaded sensor without awaiting from a BLE callback."""
        return next((sensor for sensor in self._mapping_cache if sensor.ble_id == ble_id), None)

    async def get_sensor(self, ble_id: str, mac_address: str | None = None) -> Sensor:
        """Retrieve a known sensor or register a newly discovered one."""

        if not isinstance(ble_id, str):
            raise ValueError("BLE ID must be a string.")

        normalized_id = ble_id.strip().upper()

        if len(normalized_id) != 4 or any(
            char not in "0123456789ABCDEF" for char in normalized_id
        ):
            raise ValueError(f"Invalid BLE ID: {ble_id!r}")

        await self.load_mapping()

        async with self._lock_mapping:
            sensor = next(
                (
                    item for item in self._mapping_cache
                    if item.ble_id.upper() == normalized_id
                ),
                None,
            )

            if sensor is not None:
                if mac_address:
                    if not isinstance(mac_address, str):
                        raise ValueError("MAC address must be a string.")

                    normalized_mac = mac_address.strip().upper()

                    if sensor.mac_address != normalized_mac:
                        await self.db.update_sensor_mac(
                            sensor.db_id,
                            normalized_mac,
                        )
                        sensor.mac_address = normalized_mac

                return sensor

            if not mac_address:
                raise ValueError(
                    f"A MAC address is required to register unknown sensor {normalized_id}."
                )

            sensor = Sensor(
                ble_id=normalized_id,
                mac_address=mac_address,
            )
            sensor.db_id = await self.db.insert_sensor(sensor)

            self._mapping_cache.append(sensor)

            logging.info(
                "[MAPPING] Registered sensor %s with local ID %s; "
                "room assignment is pending.",
                normalized_id,
                sensor.db_id,
            )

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
        """Restore pending assignment refresh timers after a restart."""
        pending_times = await self.db.list_pending_assignment_times()

        for effective_at in pending_times:
            self.schedule_mapping_refresh(effective_at)

        logging.info(
            "[MAPPING] Restored %s pending assignment refresh(es).",
            len(pending_times),
        )

    async def refresh_mapping(self) -> List[Sensor]:
        """Reload the local catalogue while preserving runtime sensor state."""

        await self.load_mapping()
        database_sensors = await self.db.list_sensor_mappings()

        async with self._lock_mapping:
            existing = {
                sensor.db_id: sensor
                for sensor in self._mapping_cache
            }

            refreshed: List[Sensor] = []

            for current in database_sensors:
                sensor = existing.get(current.db_id)

                if sensor is None:
                    sensor = current
                else:
                    sensor.ble_id = current.ble_id
                    sensor.db_id = current.db_id
                    sensor.mac_address = current.mac_address
                    sensor.location = current.location

                refreshed.append(sensor)

            self._mapping_cache = refreshed
            self._mapping_loaded = True

            logging.info(
                "[MAPPING] Local catalogue refresh completed for %s sensor(s).",
                len(refreshed),
            )

            return self._mapping_cache.copy()

    async def assign_sensor_location(
        self,
        sensor_id: int,
        location: Location,
        effective_at: datetime,
        changed_by: str = "tempro-collector",
    ) -> None:
        await self.load_mapping()

        await self.db.assign_sensor_location(
            sensor_id,
            location,
            effective_at,
            changed_by=changed_by,
        )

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
