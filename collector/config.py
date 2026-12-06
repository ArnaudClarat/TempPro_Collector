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
