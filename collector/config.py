import logging
import os
from pathlib import Path

from dotenv import load_dotenv


# Locate and load the environment variables immediately.
load_dotenv(Path(__file__).resolve().parents[1] / ".env", override=True)

# Application execution settings.
EXECUTION_MODE = os.getenv("APP_EXECUTION_MODE", "OFFLINE_SIMULATION").upper()
LOCAL_TZ_NAME = os.getenv("TZ", "UTC")

# Logging configuration.
CURRENT_LOG_LEVEL = logging.getLevelName(os.getenv("APP_LOG_LEVEL", "INFO").upper())

# Collector database settings.
DB_CHUNK_SIZE = int(os.getenv("DB_CHUNK_SIZE", 1000))
DB_INSERT_INTERVAL_SECONDS = int(os.getenv("DB_INSERT_INTERVAL_SECONDS", 1))

# External weather sources. Both collectors share collector/weather.py;
# source-specific settings remain configurable through the environment.
AGROMET_ENABLED = os.getenv("AGROMET_ENABLED", "false").strip().lower() in {
    "1", "true", "yes", "on"
}
AGROMET_API_TOKEN = os.getenv("AGROMET_API_TOKEN", "").strip()
AGROMET_STATION_ID = int(os.getenv("AGROMET_STATION_ID", "19"))
AGROMET_INITIAL_BACKFILL_DAYS = int(os.getenv("AGROMET_INITIAL_BACKFILL_DAYS", "30"))
AGROMET_REFRESH_DAYS = int(os.getenv("AGROMET_REFRESH_DAYS", "7"))
AGROMET_POLL_INTERVAL_SECONDS = int(os.getenv("AGROMET_POLL_INTERVAL_SECONDS", "600"))
AGROMET_REQUEST_TIMEOUT_SECONDS = int(os.getenv("AGROMET_REQUEST_TIMEOUT_SECONDS", "60"))

# IRM remains enabled in FULL_PRODUCTION, as it was in the Watchdog recovery path.
IRM_SENSOR_ID = int(os.getenv("IRM_SENSOR_ID", "6459"))
IRM_STATION_CODE = os.getenv("IRM_STATION_CODE", "6459").strip()
IRM_INITIAL_BACKFILL_DAYS = int(os.getenv("IRM_INITIAL_BACKFILL_DAYS", "30"))
IRM_REFRESH_DAYS = int(os.getenv("IRM_REFRESH_DAYS", "3"))
IRM_POLL_INTERVAL_SECONDS = int(os.getenv("IRM_POLL_INTERVAL_SECONDS", "600"))
IRM_REQUEST_TIMEOUT_SECONDS = int(os.getenv("IRM_REQUEST_TIMEOUT_SECONDS", "60"))

if AGROMET_ENABLED and not AGROMET_API_TOKEN:
    raise ValueError("AGROMET_API_TOKEN is required when AGROMET_ENABLED is true.")

_positive_weather_settings = {
    "AGROMET_STATION_ID": AGROMET_STATION_ID,
    "AGROMET_INITIAL_BACKFILL_DAYS": AGROMET_INITIAL_BACKFILL_DAYS,
    "AGROMET_REFRESH_DAYS": AGROMET_REFRESH_DAYS,
    "AGROMET_POLL_INTERVAL_SECONDS": AGROMET_POLL_INTERVAL_SECONDS,
    "AGROMET_REQUEST_TIMEOUT_SECONDS": AGROMET_REQUEST_TIMEOUT_SECONDS,
    "IRM_SENSOR_ID": IRM_SENSOR_ID,
    "IRM_INITIAL_BACKFILL_DAYS": IRM_INITIAL_BACKFILL_DAYS,
    "IRM_REFRESH_DAYS": IRM_REFRESH_DAYS,
    "IRM_POLL_INTERVAL_SECONDS": IRM_POLL_INTERVAL_SECONDS,
    "IRM_REQUEST_TIMEOUT_SECONDS": IRM_REQUEST_TIMEOUT_SECONDS,
}
_invalid_weather_settings = [
    name for name, value in _positive_weather_settings.items() if value < 1
]
if _invalid_weather_settings or not IRM_STATION_CODE:
    raise ValueError(
        "Invalid weather configuration: "
        + ", ".join(_invalid_weather_settings or ["IRM_STATION_CODE"])
    )

# Optional Web interface.
UI_ENABLED = os.getenv("UI_ENABLED", "false").strip().lower() in {"1", "true", "yes", "on"}
UI_HOST = os.getenv("UI_HOST", "127.0.0.1").strip()
UI_PORT = int(os.getenv("UI_PORT", "8080"))
UI_ALLOWED_HOSTS = {
    host.strip().lower()
    for host in os.getenv(
        "UI_ALLOWED_HOSTS",
        "mimirsbrunn,100.89.205.95,127.0.0.1,localhost",
    ).split(",")
    if host.strip()
}

# Web authentication. Store an Argon2 encoded password hash, never a cleartext password.
UI_USERNAME = os.getenv("UI_USERNAME", "admin").strip()
UI_PASSWORD_HASH = os.getenv("UI_PASSWORD_HASH", "").strip()
UI_SESSION_IDLE_MINUTES = int(os.getenv("UI_SESSION_IDLE_MINUTES", "30"))
UI_SESSION_MAX_HOURS = int(os.getenv("UI_SESSION_MAX_HOURS", "12"))
UI_STALE_AFTER_MINUTES = int(os.getenv("UI_STALE_AFTER_MINUTES", "5"))

# The Web interface uses its own restricted PostgreSQL role. It deliberately does not
# inherit PG_USER / PG_PASSWORD, which belong to the collector's privileged connection.
UI_DB_USER = os.getenv("UI_DB_USER", "").strip()
UI_DB_PASSWORD = os.getenv("UI_DB_PASSWORD", "")

# Separate, narrowly scoped account for sensor-location assignment changes.
UI_ASSIGN_DB_USER = os.getenv("UI_ASSIGN_DB_USER", "").strip()
UI_ASSIGN_DB_PASSWORD = os.getenv("UI_ASSIGN_DB_PASSWORD", "")
if UI_ASSIGN_DB_USER and UI_ASSIGN_DB_USER == UI_DB_USER:
    raise ValueError("UI_ASSIGN_DB_USER must be different from the read-only UI_DB_USER.")

if not UI_HOST or UI_HOST in {"0.0.0.0", "::", "[::]"}:
    raise ValueError("UI_HOST must be a specific interface address, not a wildcard.")
if not 1 <= UI_PORT <= 65535:
    raise ValueError("UI_PORT must be between 1 and 65535.")
if not UI_ALLOWED_HOSTS:
    raise ValueError("UI_ALLOWED_HOSTS must contain at least one host.")
if not UI_USERNAME:
    raise ValueError("UI_USERNAME must not be empty.")
if UI_SESSION_IDLE_MINUTES < 1 or UI_SESSION_MAX_HOURS < 1:
    raise ValueError("UI session durations must be positive.")
if UI_STALE_AFTER_MINUTES < 1:
    raise ValueError("UI_STALE_AFTER_MINUTES must be positive.")
