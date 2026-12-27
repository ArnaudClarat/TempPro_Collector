import struct, asyncio, logging, re, inspect
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, Callable
from uuid import uuid4

from models import Measure
from measurement_event import MeasurementEvent

class MeasureParser:
    def __init__(self, registry):
        self.raw_data_queue: asyncio.Queue = asyncio.Queue()
        self.database_queue: asyncio.Queue = None
        self.registry = registry
        self._measurement_listeners: list[Callable[[MeasurementEvent], None]] = []
        self.measurement_sink: Callable[[MeasurementEvent], Any] | None = None
        self.persistence_error_count = 0
        self.listener_error_count = 0

    def set_measurement_sink(self, sink: Callable[[MeasurementEvent], Any] | None) -> None:
        """Configure an optional measurement persistence sink."""
        self.measurement_sink = sink

    def add_measurement_listener(self, listener: Callable[[MeasurementEvent], None]) -> None:
        """Register an in-memory measurement observer."""
        if listener not in self._measurement_listeners:
            self._measurement_listeners.append(listener)

    def remove_measurement_listener(self, listener: Callable[[MeasurementEvent], None]) -> None:
        if listener in self._measurement_listeners:
            self._measurement_listeners.remove(listener)

    def _publish_measurement(self, event: MeasurementEvent) -> None:
        """Notify listeners independently; one failure must not block others."""
        for listener in tuple(self._measurement_listeners):
            try:
                listener(event)
            except Exception:
                self.listener_error_count += 1
                logging.exception("[DECODER] Measurement listener failed.")

    def _decode_tp357s(self, manufacturer_id: int, payload: bytes) -> Dict[str, Any]:
        """Decode a ThermoPro TP357S manufacturer-data payload."""
        if len(payload) != 5:
            raise ValueError(
                f"Expected 5 bytes in TP357S payload, received {len(payload)}."
            )
        
        raw = struct.pack("<H", manufacturer_id) + payload
        temp_raw, humidity, battery_raw = struct.unpack("<hBB", raw[1:5])

        return {
            "temperature": temp_raw / 10,
            "humidity": humidity,
            "battery_raw": battery_raw,
        }

    @staticmethod
    def _next_live_measurement_time(sensor, received_at: datetime) -> datetime:
        """Return a UTC-naive, whole-second timestamp unique per sensor.

        If multiple packets from the same sensor arrive within one second, advance
        the logical measurement timestamp by one second for each packet. The exact
        reception instant remains available separately in ``received_at``.
        """
        if received_at.tzinfo is None or received_at.utcoffset() is None:
            received_utc = received_at.replace(tzinfo=timezone.utc)
        else:
            received_utc = received_at.astimezone(timezone.utc)

        candidate = received_utc.replace(microsecond=0)
        previous = sensor.last_measurement_time or sensor.history_cursor_timestamp

        if previous is not None:
            if previous.tzinfo is None or previous.utcoffset() is None:
                previous_utc = previous.replace(tzinfo=timezone.utc)
            else:
                previous_utc = previous.astimezone(timezone.utc)
            previous_utc = previous_utc.replace(microsecond=0)

            if candidate <= previous_utc:
                candidate = previous_utc + timedelta(seconds=1)

        # measures.time is TIMESTAMP WITHOUT TIME ZONE, with UTC as its convention.
        sensor.last_measurement_time = candidate
        return candidate.replace(tzinfo=None)

    async def decoder_loop(self) -> None:
        """Decode validated advertisements and enqueue every measurement directly."""
        logging.info("[DECODER] Asynchronous worker pipeline initialized.")

        try:
            while True:
                packet = await self.raw_data_queue.get()
                try:
                    decoded = self._decode_tp357s(
                        packet["manufacturer_id"], packet["payload"]
                    )
                    ble_id = packet["ble_id"]
                    if not ble_id or not re.match(r"^[0-9A-Fa-f]{4}$", str(ble_id)):
                        logging.warning(
                            "[DECODER] Ignored packet with missing or empty ble_id: %s",
                            packet,
                        )
                        continue

                    mac_address = packet["mac_address"]
                    sensor = await self.registry.get_sensor(ble_id, mac_address)
                    received_at = packet["time"]
                    sensor.last_ble_received_at = received_at
                    sensor.last_ble_received_monotonic = packet["monotonic_time"]

                    measure = Measure(
                        time=self._next_live_measurement_time(sensor, received_at),
                        received_at=received_at,
                        sensor=sensor,
                        ble_id=ble_id,
                        temperature=round(float(decoded["temperature"]), 2),
                        humidity=round(float(decoded["humidity"]), 2),
                        battery_raw=decoded["battery_raw"],
                    )

                    logging.debug(
                        "[DECODER] Decoded packet => Sensor: %s | Time: %s | Temp: %.2f°C | Hum: %.2f%%",
                        measure.ble_id,
                        measure.time,
                        measure.temperature,
                        measure.humidity,
                    )
                    event = MeasurementEvent(
                        event_id=str(uuid4()),
                        sensor_id=sensor.db_id,
                        ble_id=str(ble_id).upper(),
                        room_id=(
                            sensor.location.db_id
                            if sensor.location is not None
                            else None
                        ),
                        room_name=(
                            sensor.location.name
                            if sensor.location is not None
                            else None
                        ),
                        temperature=measure.temperature,
                        humidity=measure.humidity,
                        measured_at=measure.time,
                        received_at=measure.received_at,
                        origin="LIVE",
                        battery=measure.battery_raw,
                    )
                    
                    self._publish_measurement(event)

                    if self.measurement_sink is not None:
                        try:
                            result = self.measurement_sink(event)
                            if inspect.isawaitable(result):
                                await result
                        except Exception:
                            self.persistence_error_count += 1
                            logging.exception("[DECODER] Measurement persistence failed.")
                    elif self.database_queue is not None:
                        await self.database_queue.put(measure)

                except Exception:
                    logging.exception("[DECODER] Failed to decode or enqueue BLE packet.")
                finally:
                    self.raw_data_queue.task_done()

        except asyncio.CancelledError:
            logging.warning("[DECODER] Worker pipeline shutdown signal received.")
            raise
