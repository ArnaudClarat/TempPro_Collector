"""Shared polling infrastructure and adapters for external weather providers.

Weather sources write directly to the shared measures table. Their timestamps are
normalized to naive UTC because measures.time is TIMESTAMP WITHOUT TIME ZONE.
"""

import asyncio
import json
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
        enrich_history: bool = False,
    ) -> None:
        self.database = database
        self.source_name = source_name
        self.sensor_id = sensor_id
        self.poll_interval_seconds = poll_interval_seconds
        self.initial_backfill_days = initial_backfill_days
        self.refresh_days = refresh_days
        self.request_timeout_seconds = request_timeout_seconds
        self.overlap_minutes = overlap_minutes
        self.enrich_history = enrich_history

    @property
    def request_headers(self) -> dict[str, str]:
        return {"Accept": "application/json"}

    async def run(self) -> None:
        """Enrich opted-in history in bounded batches, then refresh recent observations."""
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
                    first_unenriched = (
                        await self.database.get_first_unenriched_weather_time(self.sensor_id)
                        if self.enrich_history
                        else None
                    )
                    history_batch = first_unenriched is not None

                    if first_unenriched is not None:
                        if first_unenriched.tzinfo is None:
                            first_unenriched = first_unenriched.replace(tzinfo=timezone.utc)
                        else:
                            first_unenriched = first_unenriched.astimezone(timezone.utc)
                        start = first_unenriched - timedelta(minutes=self.overlap_minutes)
                        end = min(
                            end,
                            start + getattr(self, "MAX_REQUEST_WINDOW", timedelta(days=7)),
                        )
                        logger.info(
                            "[%s] Enriching historic rows for sensor %s from %s UTC.",
                            self.source_name,
                            self.sensor_id,
                            start.isoformat(),
                        )
                    elif latest is not None:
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
                    marked = 0
                    if self.enrich_history:
                        marked = await self.database.mark_weather_range_enriched(
                            self.sensor_id, start, end
                        )
                    # If a new virtual sensor has no data yet, keep trying the full
                    # initial window until the provider returns at least one measure.
                    if latest is not None or stored:
                        initial_fetch_pending = False

                    logger.info(
                        "[%s] Sensor %s: received %s observation(s), "
                        "upserted %s measure(s), marked %s existing row(s), "
                        "range %s to %s UTC.",
                        self.source_name,
                        self.sensor_id,
                        len(measures),
                        stored,
                        marked,
                        start.isoformat(),
                        end.isoformat(),
                    )

                    # A successful historical batch is committed and marked. Move
                    # straight to the next batch; failures retry the same unmarked range.
                    if history_batch and marked:
                        continue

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
    ) -> list[dict[str, Any]]:
        """Return database-ready observation dictionaries."""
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
        **optional_values: Any,
    ) -> dict[str, Any] | None:
        """Build a normalized weather observation with optional provider metrics."""
        temperature_value = cls.parse_number(temperature)
        humidity_value = cls.parse_number(humidity)
        if temperature_value is None or humidity_value is None:
            return None

        measure: dict[str, Any] = {
            "time": cls.parse_timestamp(timestamp),
            "temperature": temperature_value,
            "humidity": humidity_value,
            "precipitation": cls.parse_number(precipitation),
            "solar_radiation": cls.parse_number(solar_radiation),
            "wind_speed": cls.parse_number(wind_speed),
        }
        for metric in (
            "wind_direction",
            "wind_speed_10m",
            "wind_speed_30m",
            "wind_gust_speed",
            "atmospheric_pressure",
            "sun_duration_minutes",
            "solar_direct_radiation",
            "grass_temperature",
            "bare_soil_temperature",
            "soil_temperature_5cm",
            "soil_temperature_10cm",
            "soil_temperature_20cm",
            "soil_temperature_50cm",
        ):
            measure[metric] = cls.parse_number(optional_values.get(metric))

        quality_flags = optional_values.get("provider_quality_flags")
        if isinstance(quality_flags, str) and quality_flags.strip():
            try:
                quality_flags = json.loads(quality_flags)
            except json.JSONDecodeError:
                # Preserve an opaque provider value as a JSON string.
                pass
        measure["provider_quality_flags"] = quality_flags
        return measure


class IRMCollector(WeatherCollector):
    """IRM WFS adapter for the Ernage automatic weather station."""

    API_URL = "https://opendata.meteo.be/service/ows"
    # Seven days contain at most 1,008 ten-minute observations, below WFS_LIMIT.
    MAX_REQUEST_WINDOW = timedelta(days=7)
    WFS_LIMIT = 1500
    PROPERTY_FIELDS = (
        "timestamp",
        "precip_quantity",
        "temp_dry_shelter_avg",
        "temp_grass_pt100_avg",
        "temp_soil_avg",
        "temp_soil_avg_5cm",
        "temp_soil_avg_10cm",
        "temp_soil_avg_20cm",
        "temp_soil_avg_50cm",
        "wind_speed_10m",
        "wind_speed_avg_30m",
        "wind_direction",
        "wind_gusts_speed",
        "humidity_rel_shelter_avg",
        "pressure",
        "sun_duration",
        "short_wave_from_sky_avg",
        "sun_int_avg",
        "qc_flags",
    )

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
            enrich_history=True,
        )
        self.station_code = IRM_STATION_CODE

    async def fetch_measures(
        self,
        session: aiohttp.ClientSession,
        start: datetime,
        end: datetime,
    ) -> list[dict[str, Any]]:
        cursor = start
        by_timestamp: dict[datetime, dict[str, Any]] = {}
        skipped = 0

        while cursor < end:
            window_end = min(cursor + self.MAX_REQUEST_WINDOW, end)
            params = {
                "service": "WFS",
                "version": "2.0.0",
                "request": "GetFeature",
                "typeNames": "aws:aws_10min",
                "outputFormat": "json",
                "propertyName": ",".join(self.PROPERTY_FIELDS),
                "cql_filter": (
                    f"timestamp BETWEEN '{cursor.strftime('%Y-%m-%dT%H:%M:%S')}' "
                    f"AND '{window_end.strftime('%Y-%m-%dT%H:%M:%S')}' "
                    f"AND code = {self.station_code}"
                ),
                "count": self.WFS_LIMIT,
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
                    precipitation=properties.get("precip_quantity"),
                    # IRM reports global horizontal irradiance, not hourly energy.
                    solar_radiation=properties.get("short_wave_from_sky_avg"),
                    wind_direction=properties.get("wind_direction"),
                    wind_speed_10m=properties.get("wind_speed_10m"),
                    wind_speed_30m=properties.get("wind_speed_avg_30m"),
                    wind_gust_speed=properties.get("wind_gusts_speed"),
                    atmospheric_pressure=properties.get("pressure"),
                    sun_duration_minutes=properties.get("sun_duration"),
                    solar_direct_radiation=properties.get("sun_int_avg"),
                    grass_temperature=properties.get("temp_grass_pt100_avg"),
                    bare_soil_temperature=properties.get("temp_soil_avg"),
                    soil_temperature_5cm=properties.get("temp_soil_avg_5cm"),
                    soil_temperature_10cm=properties.get("temp_soil_avg_10cm"),
                    soil_temperature_20cm=properties.get("temp_soil_avg_20cm"),
                    soil_temperature_50cm=properties.get("temp_soil_avg_50cm"),
                    provider_quality_flags=properties.get("qc_flags"),
                )
                if row is None:
                    skipped += 1
                    continue
                by_timestamp[row["time"]] = row

            cursor = window_end
            await asyncio.sleep(0.1)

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
    ) -> list[dict[str, Any]]:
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

        by_timestamp: dict[datetime, dict[str, Any]] = {}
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
            by_timestamp[row["time"]] = row

        if skipped:
            logger.warning(
                "[Agromet] Skipped %s observation(s) without temperature or humidity.",
                skipped,
            )

        return [by_timestamp[key] for key in sorted(by_timestamp)]
