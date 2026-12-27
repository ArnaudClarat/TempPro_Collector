import sys, time, asyncio, logging, signal
from datetime import datetime, timezone
from bleak import BleakScanner
from typing import Optional

from config import (
    EXECUTION_MODE,
    PERSISTENCE_MODE,
    CURRENT_LOG_LEVEL,
    LOCAL_DB_PATH,
    UI_ENABLED,
    UI_PORT,
    AGROMET_ENABLED,
    APP_MODE,
    HEATING_ENGINE_MODE,
    HEATING_ROOM_SETPOINTS,
    HEATING_HYSTERESIS_C,
    HEATING_CONFIRMATION_MAX_GAP_SECONDS,
    HEATING_EVALUATION_INTERVAL_SECONDS,
    HEATING_SENSOR_STALE_SECONDS,
    COOLING_ACTUATION_ENABLED,
)
from decoder import MeasureParser
from db import Database
from mapping import SensorRegistry
from watchdog import Watchdog
from interface import supervise_interface
from weather import IRMCollector, AgrometCollector
from local_db import LocalSensorDatabase
from heating_engine import HeatingEngine

logging.basicConfig(
    level=CURRENT_LOG_LEVEL,
    format="%(asctime)s.%(msecs)03d [%(name)s] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stdout
)
logger = logging.getLogger("collector")

local_database = LocalSensorDatabase(LOCAL_DB_PATH)
database = Database()
sensor_registry = SensorRegistry(local_database)
measure_parser = MeasureParser(sensor_registry)
watchdog = Watchdog(database, sensor_registry)

heating_engine = HeatingEngine(
    app_mode=APP_MODE,
    mode=HEATING_ENGINE_MODE,
    room_setpoints=HEATING_ROOM_SETPOINTS,
    hysteresis_c=HEATING_HYSTERESIS_C,
    confirmation_max_gap_seconds=HEATING_CONFIRMATION_MAX_GAP_SECONDS,
    evaluation_interval_seconds=HEATING_EVALUATION_INTERVAL_SECONDS,
    stale_seconds=HEATING_SENSOR_STALE_SECONDS,
    cooling_actuation_enabled=COOLING_ACTUATION_ENABLED,
)

measure_parser.add_measurement_listener(
    heating_engine.on_measurement
)

class BleScanner:
    def __init__(self):
        self._scanner: Optional[BleakScanner] = None

    @property
    def bleak_scanner(self) -> Optional[BleakScanner]:
        return self._scanner

    def callback(self, device, advertisement_data):
        """
        Filters incoming BLE advertisements from ThermoPro sensors and processes payloads.
        """
        if (device.address or "").upper() == "CE:DB:59:15:8A:E3":
            logger.debug(
                "[BLE DIAG] name=%r | local_name=%r | RSSI=%s | manufacturer_data=%s",
                device.name,
                advertisement_data.local_name,
                getattr(advertisement_data, "rssi", None),
                {
                    f"0x{key:04X}": len(value)
                    for key, value in advertisement_data.manufacturer_data.items()
                }
            )
        # Quick guard clause: filter out any device that isn't a ThermoPro 357S
        if "TP357S" not in (device.name or ""):
            return

        # Extract manufacturer payload (skip empty background advertisements safely)
        for manufacturer_id, payload in advertisement_data.manufacturer_data.items():
            logger.debug(
                "[BLE SNOOP] sensor=%s | manufacturer_id=0x%04X | payload=%s | len=%d",
                device.name,
                manufacturer_id,
                payload.hex(" "),
                len(payload),
            )
            
            arrival_time = datetime.now(timezone.utc)
            arrival_monotonic = time.monotonic()

            # Robust ID extraction: use MAC address suffix if name split fails
            ble_id = device.name.split("(")[-1].replace(")", "")
            mac_address = device.address[-17:]

            watchdog.record_live_packet(ble_id, arrival_time, arrival_monotonic)

            packet = {
                "ble_id": ble_id,
                "manufacturer_id": manufacturer_id,
                "mac_address": mac_address,
                "payload": payload,
                "time": arrival_time,
                "monotonic_time": arrival_monotonic,
            }

            logger.debug(
                "[CALLBACK] BLE packet captured for sensor %s.",
                ble_id,
            )
            measure_parser.raw_data_queue.put_nowait(packet)

    async def start_scanning(self) -> None:
        """
        Starts the persistent BLE advertisement scanner.
        """
        self._scanner = BleakScanner(detection_callback=self.callback, bluez={"filters": {"DuplicateData": True}})
        logger.info("[SYSTEM] BLE Ingestion Engine online. Monitoring background packets...")
        await self._scanner.start()

    async def stop_scanning(self) -> None:
        """
        Stops the persistent BLE advertisement scanner.
        """
        if self._scanner is not None:
            await self._scanner.stop()
            self._scanner = None
            logger.info("[SYSTEM] BLE scanner stopped")

async def main():
    """
    Main pipeline entrypoint provisioning pools and background streaming threads.
    """

    logger.info(
        "[SYSTEM] Persistence mode: [%s] (Ctrl+C to terminate)",
        PERSISTENCE_MODE,
    )
    db_worker_task = None
    decoder_task = None
    watchdog_task = None
    ui_task = None
    heating_task = None
    weather_tasks = []
    stop_event = asyncio.Event()

    scanner = BleScanner()
    watchdog.ble_scanner = scanner

    def ask_for_shutdown():
        logger.warning("[SYSTEM] Intercepted Ctrl+C signal! Releasing main thread for cleanup...")
        stop_event.set()

    loop = asyncio.get_running_loop()
    if sys.platform == "win32":
        def windows_signal_handler(signum, frame):
            logger.warning("[SYSTEM] Windows signal received: %s", signum)
            loop.call_soon_threadsafe(ask_for_shutdown)
    
        signal.signal(signal.SIGINT, windows_signal_handler)
        signal.signal(signal.SIGTERM, windows_signal_handler)
        if hasattr(signal, "SIGBREAK"):
            signal.signal(signal.SIGBREAK, windows_signal_handler)

    def handle_task_result(t: asyncio.Task):
        if not t.cancelled() and t.exception():
            logger.error(
                f"[TASK CRASH] Background task {t.get_name()} collapsed: {t.exception()}",
                exc_info=t.exception()
            )

    async def cleanup_step(name, operation):
        """Execute one shutdown operation without blocking the remaining cleanup."""
        try:
            await operation()
            logger.info("[SHUTDOWN] %s: stopped.", name)
        except Exception:
            logger.exception("[SHUTDOWN] %s: shutdown failed.", name)

    async def cancel_background_task(name, task):
        """Cancel and await a background task, reporting unexpected failures."""
        if task is None:
            return

        task.cancel()
        results = await asyncio.gather(task, return_exceptions=True)

        for result in results:
            if isinstance(result, Exception) and not isinstance(
                result, asyncio.CancelledError
            ):
                logger.error(
                    "[SHUTDOWN] %s: task ended with an error: %s",
                    name,
                    result,
                    exc_info=(type(result), result, result.__traceback__),
                )

        logger.info("[SHUTDOWN] %s: task terminated.", name)

    try:
        await local_database.open()

        await sensor_registry.load_mapping()
        await sensor_registry.schedule_pending_mapping_refreshes()

        if PERSISTENCE_MODE == "HEAVY":
            database.registry = sensor_registry
            await database.get_conn()

            # The decoder and watchdog publish persistence work to the same
            # independent PostgreSQL consumer.  The queue is deliberately not
            # created or consumed in LIGHT mode.
            measure_parser.database_queue = database.db_queue
            watchdog.database_queue = database.db_queue
            db_worker_task = asyncio.create_task(
                database.db_worker(),
                name="postgres-measurement-writer",
            )
            db_worker_task.add_done_callback(handle_task_result)

            await watchdog.prepare_startup_recovery()
            watchdog_task = asyncio.create_task(
                watchdog.start_worker(),
                name="ble-watchdog",
            )
            watchdog_task.add_done_callback(handle_task_result)

            weather_tasks.append(
                asyncio.create_task(
                    IRMCollector(database).run(),
                    name="irm-weather-collector",
                )
            )
            if AGROMET_ENABLED:
                weather_tasks.append(
                    asyncio.create_task(
                        AgrometCollector(database).run(),
                        name="agromet-weather-collector",
                    )
                )
            for task in weather_tasks:
                task.add_done_callback(handle_task_result)
        elif AGROMET_ENABLED:
            logger.warning(
                "[AGROMET] Collection is enabled but PERSISTENCE_MODE is %s; "
                "weather writes require HEAVY persistence.",
                PERSISTENCE_MODE,
            )

        decoder_task = asyncio.create_task(
            measure_parser.decoder_loop(),
            name="ble-decoder",
        )
        decoder_task.add_done_callback(handle_task_result)

        if UI_ENABLED:
            ui_task = asyncio.create_task(
                supervise_interface(stop_event, UI_PORT, sensor_registry=sensor_registry),
                name="web-interface"
            )
            ui_task.add_done_callback(handle_task_result)
        else:
            logger.info("[UI] Web interface disabled (UI_ENABLED=false).")

        if HEATING_ENGINE_MODE != "DISABLED":
            heating_task = asyncio.create_task(
                heating_engine.run(),
                name="heating-engine",
            )
            heating_task.add_done_callback(handle_task_result)

        if APP_MODE == "PRODUCTION":
            await scanner.start_scanning()
        else:
            logger.info("[BLE] Physical scanning disabled in SIMULATION mode.")
        await stop_event.wait()

    except KeyboardInterrupt:
        ask_for_shutdown()

    except Exception as runtime_error:
        logger.error(f"[SYSTEM CRITICAL BREAKDOWN] Main loop collapsed unexpectedly: {runtime_error}")

    finally:
        # Stop the Web interface first, before tearing down shared services.
        logger.info("[SYSTEM] Shutdown instruction detected. Tearing down background tasks...")

        await cleanup_step("BLE scanner", scanner.stop_scanning)
        await cancel_background_task("Web interface", ui_task)

        for task in weather_tasks:
            await cancel_background_task(
                task.get_name(),
                task,
            )

        if watchdog_task is not None:
            await cleanup_step("Watchdog", watchdog.stop)

        if decoder_task is not None:
            decoder_task.cancel()
            try:
                await asyncio.wait_for(measure_parser.raw_data_queue.join(), timeout=10)
                logger.info("[SHUTDOWN] Decoder queue drained.")
            except TimeoutError:
                logger.warning("[SHUTDOWN] Decoder queue timeout; pending measurements may be lost.")
            await asyncio.gather(decoder_task, return_exceptions=True)

        await cancel_background_task("Decoder", decoder_task)

        await cancel_background_task("Heating engine", heating_task)
        
        if db_worker_task is not None:
            try:
                await asyncio.wait_for(database.db_queue.join(), timeout=30)
            except TimeoutError:
                logger.warning("[SYSTEM] Persistence queue timeout; pending writes may be lost.")

        await cancel_background_task(
            "PostgreSQL writer",
            db_worker_task,
        )
        
        await cleanup_step(
            "Scheduled mapping refreshes",
            sensor_registry.cancel_scheduled_refreshes,
        )

        if PERSISTENCE_MODE == "HEAVY":
            await cleanup_step(
                "PostgreSQL",
                database.close_db,
            )

        await cleanup_step(
            "Local SQLite",
            local_database.close_db,
        )
            
        logger.info("Subsystems terminated cleanly.")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("[SYSTEM] Application interrupted.", flush=True)