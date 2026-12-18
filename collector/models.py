from dataclasses import dataclass
from datetime import datetime


@dataclass(slots=True)
class Location:
    """Represents the location where a sensor is assigned."""
    db_id: int = None
    name: str = None


@dataclass(slots=True)
class Sensor:
    """Runtime and database identity of a physical sensor."""
    ble_id: str
    db_id: int = None
    mac_address: str = None
    location: Location | None = None
    last_ble_received_monotonic: float = None
    last_ble_received_at: datetime = None
    last_measurement_time: datetime = None
    history_cursor_timestamp: datetime = None


@dataclass(slots=True)
class Measure:
    """One decoded environmental measurement."""
    time: datetime
    temperature: float
    humidity: float
    sensor_id: int = None
    sensor: Sensor = None
    ble_id: str = None
    battery_raw: int = None
    received_at: datetime = None
