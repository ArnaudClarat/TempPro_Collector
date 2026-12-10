"""Shared polling infrastructure and adapters for external weather providers.

Weather sources write directly to the shared measures table. Their timestamps are
normalized to naive UTC because measures.time is TIMESTAMP WITHOUT TIME ZONE.
"""

import asyncio
import logging
import math
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from typing import Any

import aiohttp

from config import (
    AGROMET_API_TOKEN,
    AGROMET_INITIAL_BACKFILL_DAYS,
    AGROMET_POLL_INTERVAL_SECONDS,
    AGROMET_REFRESH_DAYS,
    AGROMET_REQUEST_TIMEOUT_SECONDS,
    AGROMET_STATION_ID,
    IRM_INITIAL_BACKFILL_DAYS,
    IRM_POLL_INTERVAL_SECONDS,
    IRM_REFRESH_DAYS,
    IRM_REQUEST_TIMEOUT_SECONDS,
    IRM_SENSOR_ID,
    IRM_STATION_CODE,
)

logger = logging.getLogger("collector.weather")


class WeatherCollector(ABC):
    """Template for a weather provider sharing the same polling and DB pipeline."""

    def __init__(
        self,
        database,
        *,
        source_name: str,
        sensor_id: int,
        poll_interval_seconds: int,
        initial_backfill_days: int,
        refresh_days: int,
        request_timeout_seconds: int,
        overlap_minutes: int = 60,
    ) -> None:
        self.database = database
        self.source_name = source_name
        self.sensor_id = sensor_id
        self.poll_interval_seconds = poll_interval_seconds
        self.initial_backfill_days = initial_backfill_days
        self.refresh_days = refresh_days
        self.request_timeout_seconds = request_timeout_seconds
        self.overlap_minutes = overlap_minutes

    @property
    def request_headers(self) -> dict[str, str]:
        return {"Accept": "application/json"}

    async def run(self) -> None:
        """Backfill once, then re-read a rolling window and fill any older gap."""
        timeout = aiohttp.ClientTimeout(total=self.request_timeout_seconds)
        initial_fetch_pending = True

        logger.info(
            "[%s] Weather collector started for sensor %s "
            "(poll=%ss, initial=%sd, refresh=%sd).",
            self.source_name,
            self.sensor_id,
            self.poll_interval_seconds,
            self.initial_backfill_days,
            self.refresh_days,
        )

        async with aiohttp.ClientSession(
            timeout=timeout,
            headers=self.request_headers,
        ) as session:
            while True:
                try:
                    end = datetime.now(timezone.utc)
                    latest = await self.database.get_latest_measure_time(self.sensor_id)

                    if latest is not None:
                        if latest.tzinfo is None:
                            latest = latest.replace(tzinfo=timezone.utc)
                        else:
                            latest = latest.astimezone(timezone.utc)
                        # Re-fetch recent history for provider-side corrections. If the
                        # stored cursor is older, start there instead to close the gap.
                        refresh_start = end - timedelta(days=self.refresh_days)
                        start = min(
                            refresh_start,
                            latest - timedelta(minutes=self.overlap_minutes),
                        )
                    elif initial_fetch_pending:
                        start = end - timedelta(days=self.initial_backfill_days)
                    else:
                        start = end - timedelta(days=self.refresh_days)

                    measures = await self.fetch_measures(session, start, end)
                    stored = await self.database.insert_weather_measures(
                        self.sensor_id, measures
                    )
                    # If a new virtual sensor has no data yet, keep trying the full
                    # initial window until the provider returns at least one measure.
                    if latest is not None or stored:
                        initial_fetch_pending = False

                    logger.info(
                        "[%s] Sensor %s: received %s observation(s), "
                        "inserted/refreshed %s measure(s), range %s to %s UTC.",
                        self.source_name,
                        self.sensor_id,
                        len(measures),
                        stored,
                        start.isoformat(),
                        end.isoformat(),
                    )

                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception(
                        "[%s] Collection failed; retrying in %s seconds.",
                        self.source_name,
                        self.poll_interval_seconds,
                    )

                await asyncio.sleep(self.poll_interval_seconds)

    @abstractmethod
    async def fetch_measures(
        self,
        session: aiohttp.ClientSession,
        start: datetime,
        end: datetime,
    ) -> list[tuple]:
        """Return DB-ready rows: time, temperature, humidity, rain, solar, wind."""
        raise NotImplementedError

    @staticmethod
    def parse_timestamp(value: Any) -> datetime:
        """Return a naive UTC timestamp suitable for measures.time."""
        if isinstance(value, datetime):
            parsed = value
        elif isinstance(value, (int, float)):
            epoch = float(value)
            if abs(epoch) >= 1_000_000_000_000:
                epoch /= 1000.0
            parsed = datetime.fromtimestamp(epoch, tz=timezone.utc)
        elif isinstance(value, str) and value.strip():
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        else:
            raise ValueError(f"Invalid weather timestamp: {value!r}")

        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).replace(tzinfo=None)

    @staticmethod
    def parse_number(value: Any) -> float | None:
        if value is None or (isinstance(value, str) and not value.strip()):
            return None
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"Non-finite weather measurement: {value!r}")
        return number

    @classmethod
    def make_measure(
        cls,
        timestamp: Any,
        temperature: Any,
        humidity: Any,
        precipitation: Any = None,
        solar_radiation: Any = None,
        wind_speed: Any = None,
    ) -> tuple | None:
        """Build a DB row; temperature and humidity are mandatory in the schema."""
        temperature_value = cls.parse_number(temperature)
        humidity_value = cls.parse_number(humidity)
        if temperature_value is None or humidity_value is None:
            return None

        return (
            cls.parse_timestamp(timestamp),
            temperature_value,
            humidity_value,
            cls.parse_number(precipitation),
            cls.parse_number(solar_radiation),
            cls.parse_number(wind_speed),
        )


class IRMCollector(WeatherCollector):
    """IRM WFS adapter for the Ernage automatic weather station."""

    API_URL = "https://opendata.meteo.be/service/ows"
    MAX_REQUEST_WINDOW = timedelta(days=3)

    def __init__(self, database) -> None:
        super().__init__(
            database,
            source_name="IRM",
            sensor_id=IRM_SENSOR_ID,
            poll_interval_seconds=IRM_POLL_INTERVAL_SECONDS,
            initial_backfill_days=IRM_INITIAL_BACKFILL_DAYS,
            refresh_days=IRM_REFRESH_DAYS,
            request_timeout_seconds=IRM_REQUEST_TIMEOUT_SECONDS,
            overlap_minutes=20,
        )
        self.station_code = IRM_STATION_CODE

    async def fetch_measures(
        self,
        session: aiohttp.ClientSession,
        start: datetime,
        end: datetime,
    ) -> list[tuple]:
        cursor = start
        by_timestamp: dict[datetime, tuple] = {}
        skipped = 0

        while cursor < end:
            window_end = min(cursor + self.MAX_REQUEST_WINDOW, end)
            params = {
                "service": "WFS",
                "version": "2.0.0",
                "request": "GetFeature",
                "typeNames": "aws:aws_10min",
                "outputFormat": "json",
                "propertyName": (
                    "timestamp,temp_dry_shelter_avg,humidity_rel_shelter_avg"
                ),
                "cql_filter": (
                    f"timestamp BETWEEN '{cursor.strftime('%Y-%m-%dT%H:%M:%S')}' "
                    f"AND '{window_end.strftime('%Y-%m-%dT%H:%M:%S')}' "
                    f"AND code = {self.station_code}"
                ),
            }

            async with session.get(self.API_URL, params=params) as response:
                if response.status >= 400:
                    detail = (await response.text())[:500]
                    raise RuntimeError(
                        f"IRM API returned HTTP {response.status}: {detail}"
                    )
                payload = await response.json(content_type=None)

            features = payload.get("features") if isinstance(payload, dict) else None
            if not isinstance(features, list):
                raise ValueError("IRM WFS response has no 'features' list.")

            for feature in features:
                properties = feature.get("properties") or {}
                row = self.make_measure(
                    properties.get("timestamp"),
                    properties.get("temp_dry_shelter_avg"),
                    properties.get("humidity_rel_shelter_avg"),
                )
                if row is None:
                    skipped += 1
                    continue
                by_timestamp[row[0]] = row

            cursor = window_end

        if skipped:
            logger.warning("[IRM] Skipped %s incomplete observation(s).", skipped)

        return [by_timestamp[key] for key in sorted(by_timestamp)]


class AgrometCollector(WeatherCollector):
    """Agromet PAMESeb adapter for the Floriffoux station."""

    API_URL = "https://agromet.be/fr/agromet/api/v3/get_pameseb_hourly"
    API_SENSORS = "tsa,hra,plu,ens,vvt"

    def __init__(self, database) -> None:
        if not AGROMET_API_TOKEN:
            raise ValueError(
                "AGROMET_API_TOKEN is required when Agromet collection is enabled."
            )

        super().__init__(
            database,
            source_name="Agromet",
            sensor_id=AGROMET_STATION_ID,
            poll_interval_seconds=AGROMET_POLL_INTERVAL_SECONDS,
            initial_backfill_days=AGROMET_INITIAL_BACKFILL_DAYS,
            refresh_days=AGROMET_REFRESH_DAYS,
            request_timeout_seconds=AGROMET_REQUEST_TIMEOUT_SECONDS,
            overlap_minutes=60,
        )
        self.token = AGROMET_API_TOKEN

    @property
    def request_headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Token {self.token}",
            "Accept": "application/json",
        }

    async def fetch_measures(
        self,
        session: aiohttp.ClientSession,
        start: datetime,
        end: datetime,
    ) -> list[tuple]:
        url = (
            f"{self.API_URL}/{self.API_SENSORS}/{self.sensor_id}/"
            f"{start.date().isoformat()}/{end.date().isoformat()}/"
        )

        async with session.get(url) as response:
            if response.status >= 400:
                detail = (await response.text())[:500]
                raise RuntimeError(
                    f"Agromet API returned HTTP {response.status}: {detail}"
                )
            payload = await response.json(content_type=None)

        if isinstance(payload, list):
            records = payload
        elif isinstance(payload, dict):
            records = payload.get("results")
            if not isinstance(records, list):
                records = payload.get("data")
            if not isinstance(records, list):
                records = payload.get("features")
        else:
            records = None

        if not isinstance(records, list):
            top_level = sorted(payload.keys()) if isinstance(payload, dict) else type(payload).__name__
            raise ValueError(
                f"Unrecognized Agromet response structure: {top_level}"
            )

        by_timestamp: dict[datetime, tuple] = {}
        skipped = 0
        for record in records:
            if not isinstance(record, dict):
                raise ValueError("Agromet response contains a non-object observation.")

            record_sid = record.get("sid", self.sensor_id)
            try:
                if int(record_sid) != self.sensor_id:
                    continue
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"Invalid Agromet station SID: {record_sid!r}"
                ) from exc

            row = self.make_measure(
                record.get("mtime"),
                record.get("tsa"),
                record.get("hra"),
                record.get("plu"),
                record.get("ens"),
                record.get("vvt"),
            )
            if row is None:
                skipped += 1
                continue
            by_timestamp[row[0]] = row

        if skipped:
            logger.warning(
                "[Agromet] Skipped %s observation(s) without temperature or humidity.",
                skipped,
            )

        return [by_timestamp[key] for key in sorted(by_timestamp)]
