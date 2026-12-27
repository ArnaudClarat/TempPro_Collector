import json
import logging
import math
import os
from pathlib import Path

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Shell and container variables take precedence over the local .env file.
load_dotenv(PROJECT_ROOT / ".env", override=False)


# ---------------------------------------------------------------------------
# Configuration helpers
# ---------------------------------------------------------------------------

def _enum_setting(name: str, default: str, allowed: set[str]) -> str:
    value = os.getenv(name, default).strip().upper()
    if value not in allowed:
        choices = ", ".join(sorted(allowed))
        raise ValueError(
            f"{name} must be one of: {choices} (received {value!r})."
        )
    return value


def _bool_setting(name: str, default: bool = False) -> bool:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default

    value = raw_value.strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False

    raise ValueError(
        f"{name} must be a boolean value (true/false, yes/no, 1/0)."
    )


def _positive_int(name: str, default: str) -> int:
    value = int(os.getenv(name, default))
    if value < 1:
        raise ValueError(f"{name} must be greater than zero.")
    return value


def _positive_float(name: str, default: str) -> float:
    value = float(os.getenv(name, default))
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be positive and finite.")
    return value

# Application operating mode
APP_MODE = _enum_setting(
    "APP_MODE",
    "SIMULATION",
    {"SIMULATION", "PRODUCTION"},
)

# ---------------------------------------------------------------------------
# Persistence mode
# ---------------------------------------------------------------------------

if os.getenv("APP_EXECUTION_MODE") is not None:
    raise ValueError(
        "APP_EXECUTION_MODE is obsolete. Remove it and use "
        "APP_MODE and PERSISTENCE_MODE."
    )

PERSISTENCE_MODE = _enum_setting(
    "PERSISTENCE_MODE",
    "LIGHT",
    {"LIGHT", "HEAVY"},
)

# Temporary internal compatibility for modules not yet migrated.
# This value is derived from PERSISTENCE_MODE, never from the environment.
EXECUTION_MODE = (
    "FULL_PRODUCTION"
    if PERSISTENCE_MODE == "HEAVY"
    else "OFFLINE_SIMULATION"
)


# Local SQLite catalogue and, in HEAVY mode, durable measurement outbox.
_local_db_path_value = os.getenv(
    "LOCAL_DB_PATH", "data/temppro.sqlite3"
).strip()

if not _local_db_path_value:
    raise ValueError("LOCAL_DB_PATH must not be empty.")

LOCAL_DB_PATH = Path(_local_db_path_value).expanduser()

if not LOCAL_DB_PATH.is_absolute():
    LOCAL_DB_PATH = PROJECT_ROOT / LOCAL_DB_PATH


# ---------------------------------------------------------------------------
# Heating engine
# ---------------------------------------------------------------------------

HEATING_ENGINE_MODE = _enum_setting(
    "HEATING_ENGINE_MODE",
    "DISABLED",
    {"DISABLED", "SIMULATION", "PRODUCTION"},
)

COOLING_ACTUATION_ENABLED = _bool_setting(
    "COOLING_ACTUATION_ENABLED",
    False,
)

if HEATING_ENGINE_MODE == "PRODUCTION" and APP_MODE != "PRODUCTION":
    raise ValueError("HEATING_ENGINE_MODE=PRODUCTION requires APP_MODE=PRODUCTION.")

if COOLING_ACTUATION_ENABLED and (
    APP_MODE != "PRODUCTION"
    or HEATING_ENGINE_MODE != "PRODUCTION"
):
    raise ValueError(
        "COOLING_ACTUATION_ENABLED requires "
        "APP_MODE=PRODUCTION and HEATING_ENGINE_MODE=PRODUCTION."
    )

if COOLING_ACTUATION_ENABLED and HEATING_ENGINE_MODE != "PRODUCTION":
    raise ValueError(
        "COOLING_ACTUATION_ENABLED requires "
        "HEATING_ENGINE_MODE=PRODUCTION."
    )

HEATING_ROOM_SETPOINTS_JSON = os.getenv(
    "HEATING_ROOM_SETPOINTS_JSON", "{}"
).strip()

try:
    _setpoints = json.loads(HEATING_ROOM_SETPOINTS_JSON)
except json.JSONDecodeError as exc:
    raise ValueError(
        "HEATING_ROOM_SETPOINTS_JSON must be a valid JSON object."
    ) from exc

if not isinstance(_setpoints, dict):
    raise ValueError(
        "HEATING_ROOM_SETPOINTS_JSON must be an object "
        "mapping room names to temperatures."
    )

HEATING_ROOM_SETPOINTS: dict[str, float] = {}
_seen_heating_rooms: set[str] = set()

for _room, _target in _setpoints.items():
    if not isinstance(_room, str) or not _room.strip():
        raise ValueError(
            "Heating setpoint room names must be non-empty strings."
        )

    if isinstance(_target, bool) or not isinstance(_target, (int, float)):
        raise ValueError(
            f"Heating setpoint for {_room!r} must be numeric."
        )

    if not math.isfinite(float(_target)) or not 5.0 <= float(_target) <= 35.0:
        raise ValueError(
            f"Heating setpoint for {_room!r} must be between 5 and 35 °C."
        )

    _room_key = _room.strip().casefold()

    if _room_key in _seen_heating_rooms:
        raise ValueError(
            f"Duplicate heating room name (case-insensitive): {_room!r}."
        )

    _seen_heating_rooms.add(_room_key)
    HEATING_ROOM_SETPOINTS[_room.strip()] = float(_target)

HEATING_HYSTERESIS_C = float(
    os.getenv("HEATING_HYSTERESIS_C", "0.5")
)

if (
    not math.isfinite(HEATING_HYSTERESIS_C)
    or not 0 <= HEATING_HYSTERESIS_C <= 5
):
    raise ValueError(
        "HEATING_HYSTERESIS_C must be between 0 and 5 °C."
    )

HEATING_CONFIRMATION_MAX_GAP_SECONDS = _positive_int(
    "HEATING_CONFIRMATION_MAX_GAP_SECONDS", "120"
)

HEATING_SENSOR_STALE_SECONDS = _positive_int(
    "HEATING_SENSOR_STALE_SECONDS", "300"
)

HEATING_EVALUATION_INTERVAL_SECONDS = _positive_float(
    "HEATING_EVALUATION_INTERVAL_SECONDS", "5"
)


# ---------------------------------------------------------------------------
# Timezone and logging
# ---------------------------------------------------------------------------

# Keep the current UTC fallback temporarily because interface.py still
# expects a timezone name. This will be aligned with timeutils.py later.
LOCAL_TZ_NAME = os.getenv("TZ", "UTC")

_log_level_name = os.getenv("APP_LOG_LEVEL", "INFO").strip().upper()
CURRENT_LOG_LEVEL = getattr(logging, _log_level_name, None)

if not isinstance(CURRENT_LOG_LEVEL, int):
    raise ValueError(f"Invalid APP_LOG_LEVEL={_log_level_name!r}.")


# ---------------------------------------------------------------------------
# Local and remote database settings
# ---------------------------------------------------------------------------

PG_HOST = os.getenv("PG_HOST", "localhost").strip()
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "thermopro").strip()
PG_USER = os.getenv("PG_USER", "postgres").strip()
PG_PASSWORD = os.getenv("PG_PASSWORD", "")

if PERSISTENCE_MODE == "HEAVY":
    if not PG_HOST or not PG_DB or not PG_USER:
        raise ValueError(
            "PG_HOST, PG_DB and PG_USER are required for HEAVY persistence."
        )

    if not 1 <= PG_PORT <= 65535:
        raise ValueError("PG_PORT must be between 1 and 65535.")

DB_CHUNK_SIZE = _positive_int("DB_CHUNK_SIZE", "1000")
DB_INSERT_INTERVAL_SECONDS = _positive_float(
    "DB_INSERT_INTERVAL_SECONDS", "1"
)


# ---------------------------------------------------------------------------
# External weather sources
# ---------------------------------------------------------------------------

AGROMET_ENABLED = _bool_setting("AGROMET_ENABLED", False)
AGROMET_API_TOKEN = os.getenv("AGROMET_API_TOKEN", "").strip()
AGROMET_STATION_ID = _positive_int("AGROMET_STATION_ID", "19")
AGROMET_INITIAL_BACKFILL_DAYS = _positive_int(
    "AGROMET_INITIAL_BACKFILL_DAYS", "30"
)
AGROMET_REFRESH_DAYS = _positive_int("AGROMET_REFRESH_DAYS", "7")
AGROMET_POLL_INTERVAL_SECONDS = _positive_int(
    "AGROMET_POLL_INTERVAL_SECONDS", "600"
)
AGROMET_REQUEST_TIMEOUT_SECONDS = _positive_int(
    "AGROMET_REQUEST_TIMEOUT_SECONDS", "60"
)

IRM_SENSOR_ID = _positive_int("IRM_SENSOR_ID", "6459")
IRM_STATION_CODE = os.getenv("IRM_STATION_CODE", "6459").strip()
IRM_INITIAL_BACKFILL_DAYS = _positive_int(
    "IRM_INITIAL_BACKFILL_DAYS", "30"
)
IRM_REFRESH_DAYS = _positive_int("IRM_REFRESH_DAYS", "3")
IRM_POLL_INTERVAL_SECONDS = _positive_int(
    "IRM_POLL_INTERVAL_SECONDS", "600"
)
IRM_REQUEST_TIMEOUT_SECONDS = _positive_int(
    "IRM_REQUEST_TIMEOUT_SECONDS", "60"
)

if AGROMET_ENABLED and not AGROMET_API_TOKEN:
    raise ValueError(
        "AGROMET_API_TOKEN is required when AGROMET_ENABLED is true."
    )

if not IRM_STATION_CODE:
    raise ValueError("IRM_STATION_CODE must not be empty.")


# ---------------------------------------------------------------------------
# Optional Web interface
# ---------------------------------------------------------------------------

UI_ENABLED = _bool_setting("UI_ENABLED", False)
UI_HOST = os.getenv("UI_HOST", "127.0.0.1").strip()
UI_PORT = int(os.getenv("UI_PORT", "8080"))

_DEFAULT_UI_ALLOWED_HOSTS = (
    "mimirsbrunn,100.89.205.95,127.0.0.1,localhost"
)

_ui_allowed_hosts_value = os.getenv(
    "UI_ALLOWED_HOSTS", _DEFAULT_UI_ALLOWED_HOSTS
).strip()

if not _ui_allowed_hosts_value:
    _ui_allowed_hosts_value = _DEFAULT_UI_ALLOWED_HOSTS

UI_ALLOWED_HOSTS = {
    host.strip().lower()
    for host in _ui_allowed_hosts_value.split(",")
    if host.strip()
}

# Web authentication. Store an Argon2 encoded password hash.
UI_USERNAME = os.getenv("UI_USERNAME", "admin").strip()
UI_PASSWORD_HASH = os.getenv("UI_PASSWORD_HASH", "").strip()
UI_SESSION_IDLE_MINUTES = _positive_int(
    "UI_SESSION_IDLE_MINUTES", "30"
)
UI_SESSION_MAX_HOURS = _positive_int(
    "UI_SESSION_MAX_HOURS", "12"
)
UI_STALE_AFTER_MINUTES = _positive_int(
    "UI_STALE_AFTER_MINUTES", "5"
)

# Dedicated PostgreSQL accounts used by the current dashboard.
# These will be replaced by local SQLite catalogue access later.
UI_DB_USER = os.getenv("UI_DB_USER", "").strip()
UI_DB_PASSWORD = os.getenv("UI_DB_PASSWORD", "")

UI_ASSIGN_DB_USER = os.getenv("UI_ASSIGN_DB_USER", "").strip()
UI_ASSIGN_DB_PASSWORD = os.getenv("UI_ASSIGN_DB_PASSWORD", "")

if UI_ASSIGN_DB_USER and UI_ASSIGN_DB_USER == UI_DB_USER:
    raise ValueError(
        "UI_ASSIGN_DB_USER must be different from the read-only UI_DB_USER."
    )

if not UI_HOST or UI_HOST in {"0.0.0.0", "::", "[::]"}:
    raise ValueError(
        "UI_HOST must be a specific interface address, not a wildcard."
    )

if not 1 <= UI_PORT <= 65535:
    raise ValueError("UI_PORT must be between 1 and 65535.")

if not UI_ALLOWED_HOSTS:
    raise ValueError("UI_ALLOWED_HOSTS must contain at least one host.")

if not UI_USERNAME:
    raise ValueError("UI_USERNAME must not be empty.")