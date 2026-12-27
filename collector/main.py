import sys, time, asyncio, logging
from datetime import datetime, timezone
from bleak import BleakScanner
from typing import Optional

from config import (
    EXECUTION_MODE,
    CURRENT_LOG_LEVEL,
    UI_ENABLED,
    UI_PORT,
    AGROMET_ENABLED,
)
from decoder import MeasureParser
from db import Database
from mapping import SensorRegistry
from watchdog import Watchdog
from interface import supervise_interface
from weather import IRMCollector, AgrometCollector

logging.basicConfig(
    level=CURRENT_LOG_LEVEL,
    format="%(asctime)s.%(msecs)03d [%(name)s] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stdout
)
logger = logging.getLogger("collector")

database = Database()
sensor_registry = SensorRegistry(database)
measure_parser = MeasureParser(sensor_registry)
watchdog = Watchdog(database, sensor_registry)

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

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

            if EXECUTION_MODE == "OFFLINE_SIMULATION":
                # Direct streaming to stdout for standalone local validation
                decoded = measure_parser.decode_tp357(manufacturer_id, payload)
                logger.info(f"[OFFLINE TEST] Sensor: {ble_id} | Temp: {decoded['temperature']}°C | Hum: {decoded['humidity']}%")
            else:
                # Production pipeline: forward raw packet to the async decoder queue
                packet = {
                    "ble_id": ble_id,
                    "manufacturer_id": manufacturer_id,
                    "mac_address": mac_address,
                    "payload": payload,
                    "time": arrival_time,
                    "monotonic_time": arrival_monotonic
                }
                logger.info(f"[CALLBACK] Verified packet captured for sensor: {ble_id} -> Pushing to decoder queue.")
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

    logger.info(f"[SYSTEM] Active mode : [{EXECUTION_MODE}] (Ctrl+C to terminate)")

    db_worker_task = None
    decoder_task = None
    watchdog_task = None
    ui_task = None
    weather_tasks = []
    stop_event = asyncio.Event()

    scanner = BleScanner()
    watchdog.ble_scanner = scanner

    def ask_for_shutdown():
        logger.warning("[SYSTEM] Intercepted Ctrl+C signal! Releasing main thread for cleanup...")
        stop_event.set()

    loop = asyncio.get_running_loop()
    if sys.platform != "win32":
        import signal
        loop.add_signal_handler(signal.SIGINT, ask_for_shutdown)
        loop.add_signal_handler(signal.SIGTERM, ask_for_shutdown)

    def handle_task_result(t: asyncio.Task):
            if not t.cancelled() and t.exception():
                logger.error(
                    f"[TASK CRASH] Background task {t.get_name()} collapsed: {t.exception()}",
                    exc_info=t.exception()
                )
    try:
        if EXECUTION_MODE != "OFFLINE_SIMULATION":
            database.registry = sensor_registry

            await database.get_conn()
            await sensor_registry.load_mapping()
            await sensor_registry.schedule_pending_mapping_refreshes()

            measure_parser.database_queue = database.db_queue
            watchdog.database_queue = database.db_queue
    
            # Concurrently fire pipeline background processing threads
            db_worker_task = asyncio.create_task(database.db_worker())
            decoder_task = asyncio.create_task(measure_parser.decoder_loop())
    
            db_worker_task.add_done_callback(handle_task_result)
            decoder_task.add_done_callback(handle_task_result)

        if EXECUTION_MODE == "FULL_PRODUCTION":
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
                "[AGROMET] Collection is enabled but APP_EXECUTION_MODE is %s; "
                "weather writes require FULL_PRODUCTION.",
                EXECUTION_MODE,
            )

        if UI_ENABLED:
            ui_task = asyncio.create_task(
                supervise_interface(stop_event, UI_PORT, sensor_registry=sensor_registry),
                name="web-interface"
            )
            ui_task.add_done_callback(handle_task_result)
        else:
            logger.info("[UI] Web interface disabled (UI_ENABLED=false).")

        if EXECUTION_MODE != "OFFLINE_SIMULATION":
            await watchdog.prepare_startup_recovery()

        await scanner.start_scanning()

        if EXECUTION_MODE != "OFFLINE_SIMULATION":
            watchdog_task = asyncio.create_task(watchdog.start_worker())
            watchdog_task.add_done_callback(handle_task_result)

        await stop_event.wait()

    except KeyboardInterrupt:
        ask_for_shutdown()

    except Exception as runtime_error:
        logger.error(f"[SYSTEM CRITICAL BREAKDOWN] Main loop collapsed unexpectedly: {runtime_error}")

    finally:
        # Stop the Web interface first, before tearing down shared services.
        logger.info("[SYSTEM] Shutdown instruction detected. Tearing down background tasks...")

        if ui_task is not None:
            ui_task.cancel()
            await asyncio.gather(ui_task, return_exceptions=True)

        for task in weather_tasks:
            task.cancel()
        if weather_tasks:
            await asyncio.gather(*weather_tasks, return_exceptions=True)

        if scanner is not None:
            await scanner.stop_scanning()

        if watchdog_task is not None:
            watchdog_task.cancel()
            await asyncio.gather(watchdog_task, return_exceptions=True)
            await watchdog.stop()

        if decoder_task is not None:
            await measure_parser.raw_data_queue.join()
            decoder_task.cancel()
            await asyncio.gather(decoder_task, return_exceptions=True)

        if db_worker_task is not None:
            await database.db_queue.join()
            db_worker_task.cancel()
            await asyncio.gather(db_worker_task, return_exceptions=True)

        await sensor_registry.cancel_scheduled_refreshes()

        if EXECUTION_MODE != "OFFLINE_SIMULATION":
            await database.close_db()
            
        logger.info("Subsystems terminated cleanly.")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
