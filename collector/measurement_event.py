"""Independent measurement event contract."""

from dataclasses import dataclass
from datetime import datetime
from typing import Literal


MeasurementOrigin = Literal["LIVE", "RECOVERY", "REPLAY"]


@dataclass(frozen=True, slots=True)
class MeasurementEvent:
    """Immutable measurement shared between independent consumers.

    sensor_id and room_id refer to the local SQLite catalogue.
    They must never be treated as PostgreSQL identifiers.
    """

    event_id: str
    sensor_id: int
    ble_id: str
    room_id: int | None
    temperature: float
    humidity: float
    measured_at: datetime
    received_at: datetime
    origin: MeasurementOrigin
    battery: int
    room_name: str | None = None