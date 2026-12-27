import time
import asyncio
import json
import logging
import math
from datetime import datetime, timezone

from config import PERSISTENCE_MODE
from models import Sensor, Measure


BLE_PACKET_TIMEOUT_SECONDS = 60
RECOVERY_RETRY_SECONDS = 60
MANUAL_RECOVERY_POLL_SECONDS = 2.0
MANUAL_RECOVERY_SCAN_TIMEOUT_SECONDS = 600.0
MANUAL_RECOVERY_RESPONSE_TIMEOUT_SECONDS = 3600.0


class Watchdog:
    def __init__(self, db, registry):
        self.db = db
        self.database_queue: asyncio.Queue = None
        self.registry = registry
        self.ble_scanner = None
        self._catchup_tasks: dict[str, asyncio.Task] = {}
        self._last_catchup_attempt: dict[str, float] = {}
        self._ble_fetch_lock = asyncio.Lock()
        self._manual_recovery_task: asyncio.Task | None = None
        self._last_manual_request_poll = 0.0
        self._last_manual_request_poll_error = 0.0
        self._startup_recovery: dict[str, tuple[datetime, float]] = {}

    def record_live_packet(
        self,
        ble_id: str,
        received_at: datetime,
        monotonic_time: float,
    ) -> None:
        """Update the liveness clock immediately from Bleak's sync callback."""
        sensor = self.registry.get_cached_sensor(ble_id)
        if sensor is not None:
            sensor.last_ble_received_at = received_at
            sensor.last_ble_received_monotonic = monotonic_time

    async def prepare_startup_recovery(self) -> None:
        mapping = await self.registry.load_mapping()
        persisted_sensors = await self.db.get_last_timestamps_per_sensor()
        persisted_by_ble_id = {s.ble_id: s for s in persisted_sensors}

        now_utc = datetime.now(timezone.utc)
        now_monotonic = time.monotonic()
        self._startup_recovery.clear()

        for sensor in mapping:
            if not sensor.mac_address:
                continue

            persisted = persisted_by_ble_id.get(sensor.ble_id)
            if persisted is None or persisted.history_cursor_timestamp is None:
                continue

            cursor = persisted.history_cursor_timestamp
            last_received = persisted.last_ble_received_at or cursor

            if last_received.tzinfo is None:
                last_received = last_received.replace(tzinfo=timezone.utc)
            else:
                last_received = last_received.astimezone(timezone.utc)

            age = max(0.0, (now_utc - last_received).total_seconds())

            sensor.history_cursor_timestamp = cursor
            sensor.last_measurement_time = persisted.last_measurement_time
            sensor.last_ble_received_at = last_received
            sensor.last_ble_received_monotonic = now_monotonic - age

            if age > BLE_PACKET_TIMEOUT_SECONDS:
                self._startup_recovery[sensor.ble_id] = (cursor, age)

    async def start_worker(self) -> None:
        """Recover a BLE sensor whenever no live packet has arrived for 60 seconds."""
        if PERSISTENCE_MODE != "HEAVY":
            logging.info(
                "[WATCHDOG] Watchdog disabled in LIGHT persistence mode."
            )
            return

        logging.info(
            "[WATCHDOG] Starting BLE liveness monitor (packet timeout: %ss).",
            BLE_PACKET_TIMEOUT_SECONDS,
        )

        try:
            await self._requeue_interrupted_manual_requests()
        except Exception:
            # Keep live BLE monitoring operational if the optional request table is not migrated yet.
            logging.exception("[WATCHDOG] Could not requeue interrupted manual requests.")
        mapping = await self.registry.load_mapping()

        for sensor in mapping:
            startup = self._startup_recovery.get(sensor.ble_id)
            if startup is None:
                continue

            cursor, age = startup
            logging.warning(
                "[WATCHDOG] Startup gap detected for %s (%s): %.1fs.",
                sensor.location.name if sensor.location else "Unassigned",
                sensor.ble_id,
                age,
            )
            await self.follow_up_history(sensor, cursor_override=cursor)

        self._startup_recovery.clear()

        try:
            while True:
                await self._check_sensor_liveness()
                await self._dispatch_manual_recovery_request()
                await asyncio.sleep(1.0)
        except asyncio.CancelledError:
            raise

    async def _check_sensor_liveness(self) -> None:
        now = time.monotonic()
        for sensor in await self.registry.get_sensors():
            if not sensor.mac_address or sensor.last_ble_received_monotonic is None:
                continue

            silence_seconds = max(0.0, now - sensor.last_ble_received_monotonic)
            if silence_seconds <= BLE_PACKET_TIMEOUT_SECONDS:
                continue

            last_attempt = self._last_catchup_attempt.get(sensor.ble_id)
            if (
                last_attempt is not None
                and now - last_attempt < RECOVERY_RETRY_SECONDS
            ):
                continue

            logging.warning(
                "[WATCHDOG] %s (%s) has received no BLE packet for %.1fs; starting history recovery.",
                sensor.location.name if sensor.location else "Unassigned",
                sensor.ble_id,
                silence_seconds,
            )
            await self.follow_up_history(sensor)

    async def stop(self) -> None:
        """Cancel all pending historical recovery tasks."""
        tasks = list(self._catchup_tasks.values())
        if self._manual_recovery_task is not None:
            tasks.append(self._manual_recovery_task)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._catchup_tasks.clear()
        self._manual_recovery_task = None
        logging.info("[WATCHDOG] All recovery tasks stopped.")

    async def _requeue_interrupted_manual_requests(self) -> None:
        """Return unfinished manual gap requests to the queue after a restart."""
        async with self.db.pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE public.ble_history_recovery_requests
                    SET status = 'pending',
                        started_at = NULL,
                        result = concat_ws('; ', NULLIF(result, ''), 'Requeued after collector restart.')
                    WHERE status = 'running';
                    """
                )
                if cur.rowcount:
                    logging.warning(
                        "[WATCHDOG] Requeued %s interrupted manual BLE recovery request(s).",
                        cur.rowcount,
                    )

    async def _claim_manual_recovery_request(self):
        """Atomically claim one pending request without holding a DB lock during BLE work."""
        async with self.db.pool.connection() as conn:
            async with conn.transaction():
                async with conn.cursor() as cur:
                    await cur.execute(
                        """
                        SELECT id, sensor_id, gaps
                        FROM public.ble_history_recovery_requests
                        WHERE status = 'pending'
                        ORDER BY requested_at, id
                        FOR UPDATE SKIP LOCKED
                        LIMIT 1;
                        """
                    )
                    request = await cur.fetchone()
                    if request is None:
                        return None

                    request_id, sensor_id, gaps = request
                    await cur.execute(
                        """
                        UPDATE public.ble_history_recovery_requests
                        SET status = 'running',
                            started_at = NOW(),
                            attempts = attempts + 1,
                            result = NULL
                        WHERE id = %s;
                        """,
                        (request_id,),
                    )
                    return request_id, sensor_id, gaps

    async def _set_manual_recovery_status(
        self,
        request_id: int,
        status: str,
        result: str,
    ) -> None:
        async with self.db.pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    UPDATE public.ble_history_recovery_requests
                    SET status = %s,
                        completed_at = CASE WHEN %s IN ('completed', 'failed') THEN NOW() ELSE NULL END,
                        started_at = CASE WHEN %s = 'pending' THEN NULL ELSE started_at END,
                        result = %s
                    WHERE id = %s;
                    """,
                    (status, status, status, result[:4000], request_id),
                )

    async def _dispatch_manual_recovery_request(self) -> None:
        """Poll the SQL request queue and run manual fetches inside this live BLE process."""
        if self._manual_recovery_task is not None and not self._manual_recovery_task.done():
            return

        now = time.monotonic()
        if now - self._last_manual_request_poll < MANUAL_RECOVERY_POLL_SECONDS:
            return
        self._last_manual_request_poll = now

        try:
            request = await self._claim_manual_recovery_request()
        except Exception:
            # Keep the watchdog alive even if the optional manual queue is unavailable.
            if now - self._last_manual_request_poll_error >= 60:
                logging.exception(
                    "[WATCHDOG] Could not poll the manual recovery queue; retrying."
                )
                self._last_manual_request_poll_error = now
            return

        if request is None:
            return

        request_id, sensor_id, gaps = request
        logging.info(
            "[WATCHDOG] Claimed manual gap recovery request %s for sensor %s.",
            request_id,
            sensor_id,
        )
        self._manual_recovery_task = asyncio.create_task(
            self._run_manual_recovery_request(request_id, sensor_id, gaps),
            name=f"manual-gap-recovery-{request_id}",
        )

    @staticmethod
    def _parse_manual_gaps(gaps_payload) -> list[tuple[datetime, datetime]]:
        if isinstance(gaps_payload, str):
            gaps_payload = json.loads(gaps_payload)
        if not isinstance(gaps_payload, list) or not gaps_payload:
            raise ValueError("Manual recovery request contains no gap intervals.")

        parsed = []
        for item in gaps_payload:
            start = datetime.fromisoformat(item["start"].replace("Z", "+00:00"))
            end = datetime.fromisoformat(item["end"].replace("Z", "+00:00"))
            if start.tzinfo is None or start.utcoffset() is None:
                start = start.replace(tzinfo=timezone.utc)
            else:
                start = start.astimezone(timezone.utc)
            if end.tzinfo is None or end.utcoffset() is None:
                end = end.replace(tzinfo=timezone.utc)
            else:
                end = end.astimezone(timezone.utc)
            if end <= start:
                raise ValueError(f"Invalid gap interval: {start!r} -> {end!r}")
            parsed.append((start, end))
        return sorted(parsed, key=lambda gap: gap[0])

    @staticmethod
    def _history_record_is_inside_gaps(timestamp: datetime, gaps) -> bool:
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError(f"pytp357s returned a naive history timestamp: {timestamp!r}")
        timestamp = timestamp.astimezone(timezone.utc)
        return any(start < timestamp < end for start, end in gaps)

    async def _read_existing_history_times(
        self,
        sensor_id: int,
        start: datetime,
        end: datetime,
    ) -> set[datetime]:
        start_naive = start.astimezone(timezone.utc).replace(tzinfo=None)
        end_naive = end.astimezone(timezone.utc).replace(tzinfo=None)
        async with self.db.pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    """
                    SELECT time
                    FROM public.measures
                    WHERE sensor_id = %s AND time >= %s AND time <= %s;
                    """,
                    (sensor_id, start_naive, end_naive),
                )
                rows = await cur.fetchall()
        return {
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
            for (value,) in rows
        }

    async def _recover_requested_gaps(self, sensor_id: int, gaps_payload) -> str:
        """Fetch history via the already-running scanner and insert only missing points."""
        from pytp357s.fetcher import process_devices

        gaps = self._parse_manual_gaps(gaps_payload)
        sensors = await self.registry.get_sensors()
        sensor = next((item for item in sensors if item.db_id == sensor_id), None)
        if sensor is None:
            raise RuntimeError(f"Sensor DB id {sensor_id} is not in the active mapping.")
        if not sensor.mac_address:
            raise RuntimeError(f"Sensor {sensor.ble_id} has no BLE MAC address.")
        if self.ble_scanner is None or self.ble_scanner.bleak_scanner is None:
            raise RuntimeError("The production BLE scanner is not available.")
        if self.database_queue is None:
            raise RuntimeError("The production database queue is not configured.")

        earliest_gap = min(start for start, _ in gaps)
        latest_gap = max(end for _, end in gaps)
        minutes_to_fetch = max(
            1,
            math.ceil((datetime.now(timezone.utc) - earliest_gap).total_seconds() / 60) + 1,
        )
        if minutes_to_fetch > 65535:
            raise ValueError(
                f"Requested history is {minutes_to_fetch} minutes; TP357S count limit is 65535."
            )

        logging.info(
            "[MANUAL RECOVERY] %s (%s): %s gap(s), fetching %s minute(s) using the live scanner.",
            sensor.location.name if sensor.location else "Unassigned",
            sensor.ble_id,
            len(gaps),
            minutes_to_fetch,
        )

        async with self._ble_fetch_lock:
            raw = await process_devices(
                devices={sensor.ble_id: {"mac": sensor.mac_address}},
                live=False,
                db_path=None,
                incremental=False,
                count=minutes_to_fetch,
                overlap=0,
                timeout=MANUAL_RECOVERY_RESPONSE_TIMEOUT_SECONDS,
                scan_timeout=MANUAL_RECOVERY_SCAN_TIMEOUT_SECONDS,
                parallelism=1,
                force=False,
                max_fetch_count=0,
                verbose=False,
                ble_scanner=self.ble_scanner.bleak_scanner,
                connect_timeout=60,
            )

        result = raw.get(sensor.ble_id) if isinstance(raw, dict) else None
        if result is None:
            raise RuntimeError("pytp357s returned no result for the requested sensor.")
        if getattr(result, "status", "error") != "ok":
            message = (
                getattr(result, "message", None)
                or "History fetch failed without a reason."
            )
            details = getattr(result, "extra", None) or {}

            if isinstance(details, dict):
                exception_type = details.get("exception_type")
                exception_repr = details.get("exception_repr")
                exception_traceback = details.get("exception_traceback")

                if exception_type or exception_repr or exception_traceback:
                    logging.error(
                        "[MANUAL RECOVERY] Original pytp357s exception for %s (%s): "
                        "type=%s, repr=%s\n%s",
                        sensor.location.name if sensor.location else "Unassigned",
                        sensor.ble_id,
                        exception_type or "unknown",
                        exception_repr or "unavailable",
                        exception_traceback or "Traceback unavailable.",
                    )
            raise RuntimeError(message)

        records = result.data or []
        candidates: dict[datetime, tuple[float, float]] = {}
        for record_time, temperature, humidity in records:
            if record_time.tzinfo is None or record_time.utcoffset() is None:
                raise ValueError(f"pytp357s returned a naive history timestamp: {record_time!r}")
            timestamp = record_time.astimezone(timezone.utc)
            if self._history_record_is_inside_gaps(timestamp, gaps):
                candidates[timestamp] = (float(temperature), float(humidity))

        logging.info(
            "[MANUAL RECOVERY] %s (%s): %s history record(s), %s fall inside the requested gaps.",
            sensor.location.name if sensor.location else "Unassigned",
            sensor.ble_id,
            len(records),
            len(candidates),
        )

        if not candidates:
            return "Fetch succeeded; no historical records were available inside the requested gaps."

        existing = await self._read_existing_history_times(
            sensor_id,
            earliest_gap,
            latest_gap,
        )
        missing = [
            Measure(
                time=timestamp,
                temperature=round(temperature, 2),
                humidity=round(humidity, 2),
                sensor_id=sensor.db_id,
                sensor=sensor,
                ble_id=sensor.ble_id,
                received_at=None,
            )
            for timestamp, (temperature, humidity) in sorted(candidates.items())
            if timestamp not in existing
        ]

        if not missing:
            return (
                f"Fetch succeeded; {len(candidates)} point(s) fell in the gaps, "
                "but all were already present. No rows changed."
            )

        for measure in missing:
            await self.database_queue.put(measure)
        await self.database_queue.join()

        after = await self._read_existing_history_times(
            sensor_id,
            earliest_gap,
            latest_gap,
        )
        inserted = sum(
            1 for measure in missing
            if measure.time.astimezone(timezone.utc) in after
            and measure.time.astimezone(timezone.utc) not in existing
        )
        if inserted != len(missing):
            raise RuntimeError(
                f"Only {inserted}/{len(missing)} new historical row(s) were confirmed in PostgreSQL."
            )

        logging.info(
            "[MANUAL RECOVERY] %s (%s): inserted %s missing historical row(s); existing rows were untouched.",
            sensor.location.name if sensor.location else "Unassigned",
            sensor.ble_id,
            inserted,
        )
        return f"Inserted {inserted} missing historical row(s); existing rows untouched."

    async def _run_manual_recovery_request(self, request_id: int, sensor_id: int, gaps_payload) -> None:
        try:
            result = await self._recover_requested_gaps(sensor_id, gaps_payload)
        except asyncio.CancelledError:
            try:
                await asyncio.shield(
                    self._set_manual_recovery_status(
                        request_id,
                        "pending",
                        "Interrupted by collector shutdown; will retry after restart.",
                    )
                )
            finally:
                raise
        except Exception as error:
            message = f"{type(error).__name__}: {error}"
            logging.exception(
                "[MANUAL RECOVERY] Request %s failed for DB sensor %s.",
                request_id,
                sensor_id,
            )
            await self._set_manual_recovery_status(request_id, "failed", message)
        else:
            logging.info("[MANUAL RECOVERY] Request %s completed: %s", request_id, result)
            await self._set_manual_recovery_status(request_id, "completed", result)

    async def _fetch_history(self, sensor: Sensor, cursor_override: datetime | None = None) -> None:
        """Fetch missing ThermoPro flash history and enqueue original observations."""
        from pytp357s.fetcher import process_devices

        location_name = sensor.location.name if sensor.location else "Unassigned"
        logging.info(
            "[RECOVERY] Initiating history catchup sequence for %s (%s)...",
            location_name,
            sensor.ble_id,
        )

        if not sensor.mac_address:
            logging.warning(
                "[RECOVERY] Skipping %s: no BLE MAC address is assigned.",
                sensor.ble_id,
            )
            return

        cursor = (cursor_override if cursor_override is not None else sensor.history_cursor_timestamp)
        if cursor is None:
            logging.warning(
                "[RECOVERY] Skipping %s: no persisted measurement timestamp is available.",
                sensor.ble_id,
            )
            return

        now_utc = datetime.now(timezone.utc)
        cursor_utc = (
            cursor.replace(tzinfo=timezone.utc)
            if cursor.tzinfo is None
            else cursor.astimezone(timezone.utc)
        )
        minutes_to_fetch = max(
            1,
            int((now_utc - cursor_utc).total_seconds() / 60),
        )
        device = {sensor.ble_id: {"mac": sensor.mac_address}}

        logging.info(
            "[RECOVERY] Submitting pipeline to fetch past %s minutes from %s (%s).",
            minutes_to_fetch,
            location_name,
            sensor.ble_id,
        )

        start_fetch = time.perf_counter()
        timeout = 600.0
        try:
            async with self._ble_fetch_lock:
                raw_responses = await process_devices(
                    devices=device,
                    live=False,
                    db_path=None,
                    incremental=False,
                    count=minutes_to_fetch,
                    overlap=0,
                    timeout=timeout,
                    scan_timeout=5.0,
                    parallelism=1,
                    force=False,
                    max_fetch_count=0,
                    verbose=False,
                    ble_scanner=(
                        self.ble_scanner.bleak_scanner
                        if self.ble_scanner else None
                    ),
                    connect_timeout=60,
                )
        except Exception as fetch_error:
            logging.warning(
                "[RECOVERY] Sensor %s link dropped or unreachable: %s",
                sensor.ble_id,
                fetch_error,
            )
            return

        elapsed_fetch = time.perf_counter() - start_fetch
        result = (
            raw_responses.get(sensor.ble_id)
            if isinstance(raw_responses, dict)
            else None
        )

        if not result or getattr(result, "status", "error") == "error":
            reason = getattr(result, "message", "Timeout/No response received.")
            logging.warning(
                "[RECOVERY] Skipping %s (%s): unreachable or out of range after %.1fs. Reason: %s",
                location_name,
                sensor.ble_id,
                timeout,
                reason,
            )
            return

        records = result.data if getattr(result, "data", None) is not None else []
        if not records:
            logging.info(
                "[RECOVERY] No historical flash records captured for %s (%s).",
                location_name,
                sensor.ble_id,
            )
            return

        logging.info(
            "[BENCHMARK] Fetch completed in %.2f seconds for %s requested minutes (%.1f minutes/s).",
            elapsed_fetch,
            minutes_to_fetch,
            minutes_to_fetch / elapsed_fetch if elapsed_fetch > 0 else 0.0,
        )

        buffer: list[Measure] = []
        for record_time, temperature, humidity in records:
            if record_time.tzinfo is None or record_time.utcoffset() is None:
                raise ValueError(
                    f"pytp357s returned a naive history timestamp: {record_time!r}"
                )

            buffer.append(
                Measure(
                    time=record_time.astimezone(timezone.utc),
                    sensor=sensor,
                    sensor_id=sensor.db_id,
                    ble_id=sensor.ble_id,
                    temperature=round(float(temperature), 2),
                    humidity=round(float(humidity), 2),
                )
            )

        if not buffer:
            return
        if self.database_queue is None:
            raise RuntimeError("Database queue is not configured for Watchdog recovery.")

        logging.info(
            "[RECOVERY] Queueing %s historical measures for %s (%s)...",
            len(buffer),
            location_name,
            sensor.ble_id,
        )
        for measure in buffer:
            await self.database_queue.put(measure)

        # Do not let the next recovery advance its cursor before these rows commit.
        await self.database_queue.join()
        logging.info(
            "[RECOVERY] Persisted historical catchup for %s (%s).",
            location_name,
            sensor.ble_id,
        )

    async def _run_history_catchup(self, sensor: Sensor, cursor_override=None) -> None:
        attempt_started = self._last_catchup_attempt.get(sensor.ble_id, time.monotonic())
        try:
            await self._fetch_history(sensor, cursor_override)
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.exception("[RECOVERY] History catchup failed for sensor %s.", sensor.ble_id)
        finally:
            # If a new live packet arrived during recovery, let the next 60-second
            # silence window be measured from that packet, not from recovery end.
            if (
                sensor.last_ble_received_monotonic is not None
                and sensor.last_ble_received_monotonic > attempt_started
            ):
                self._last_catchup_attempt.pop(sensor.ble_id, None)
            else:
                # Avoid retrying continuously when the sensor remains silent.
                self._last_catchup_attempt[sensor.ble_id] = time.monotonic()
            self._catchup_tasks.pop(sensor.ble_id, None)

    async def follow_up_history(self, sensor: Sensor, cursor_override=None) -> None:
        existing_task = self._catchup_tasks.get(sensor.ble_id)
        if existing_task and not existing_task.done():
            logging.debug("[WATCHDOG] Catchup already running for %s.", sensor.ble_id)
            return

        self._last_catchup_attempt[sensor.ble_id] = time.monotonic()
        self._catchup_tasks[sensor.ble_id] = asyncio.create_task(
            self._run_history_catchup(sensor, cursor_override),
            name=f"history-catchup-{sensor.ble_id}",
        )
