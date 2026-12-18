# TempPro Collector

## Overview

**TempPro Collector** is a lightweight Python service that collects temperature and humidity data from ThermoPro TP357S Bluetooth Low Energy (BLE) sensors and prepares it for storage in a PostgreSQL database and visualization in Grafana.

It was built as a minimal, reliable pipeline for real-time environmental monitoring.

---

## Features

* BLE scanning of TP357 sensors (via `bleak`)
* Real-time decoding of temperature, humidity, and battery data
* Historical data recovery from sensor memory
* Stable multi-sensor support
* Sensor ID mapping (renamable display names and locations)
* PostgreSQL/TimescaleDB persistence
* Grafana-ready time-series output structure
* Graceful shutdown (Ctrl+C safe)
* Docker deployment on Linux

---

## Architecture

```
TP357 Sensors (BLE)
        ↓
Python BLE Scanner (Bleak)
        ↓
Decoder (custom TP357 protocol)
        ↓
Python Collector
        ↓
PostgreSQL / TimescaleDB
        ↓
Grafana Dashboard
```

---

## Requirements

### Local development

* Python 3.11+
* Windows or Linux with BLE support
* Bluetooth enabled
* PostgreSQL with TimescaleDB (required outside OFFLINE_SIMULATION mode)

### Docker deployment (Linux)

* Docker Engine and Docker Compose
* A Linux host with a working Bluetooth adapter managed by BlueZ
* Host system D-Bus socket available at `/run/dbus/system_bus_socket`
* PostgreSQL with TimescaleDB (required outside OFFLINE_SIMULATION mode)

---

## Installation
1. Install dependencies:
```bash
pip install -r requirements.txt
```

---

## Usage

### Configuration

Create your configuration file:
```bash
cp .env.example .env
```
Edit .env to configure the execution mode, database connection and timezone.

### Docker deployment (Linux)

Build and start the collector:
```bash
docker compose build
docker compose up -d 
```

### Local
Create and activate a virtual environment.

Windows (PowerShell):
```bash
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
py -m pip install --upgrade pip
pip install -r requirements.txt
```

---

## Sensor Mapping

Sensors are identified using their hardware BLE ID. Sensor names and location assignments are managed through the database.

---

## Database 

The collector uses PostgreSQL with TimescaleDB in production modes.

Database connection settings are configured through .env:
* PG_HOST
* PG_PORT
* PG_DB
* PG_USER
* PG_PASSWORD

Create the target database, then initialize its schema using:

```sql
psql -d thermopro -f SQL/init.sql
```

The SQL directory also contains optional analytical views:
SQL/analytics_views.sql
SQL/v_measures_enhanced.sql

These scripts can be applied manually when needed. They are not included in the Docker image.

---

---

## Web Dashboard (optional)

The optional Web dashboard is enabled with `UI_ENABLED=true`. Bind `UI_HOST` to the NAS Tailscale address (for example `100.89.205.95`) so it is not exposed on the LAN, and set `UI_PORT` to the chosen port. `UI_ALLOWED_HOSTS` must include the hostnames/IPs used in the browser.

The dashboard uses an Argon2 password hash for the Web login (`UI_PASSWORD_HASH`) and a dedicated PostgreSQL read-only role (`UI_DB_USER` / `UI_DB_PASSWORD`). Do not reuse the collector's `PG_USER` credentials. Provision the read-only role with `SQL/create_ui_role.sql`. The role can only read sensor, location, assignment and measurement data.

Sensor-location changes use a second PostgreSQL account (`UI_ASSIGN_DB_USER` / `UI_ASSIGN_DB_PASSWORD`). Provision it with `SQL/create_ui_assignment_role.sql`. This account can read sensors and locations, insert locations, insert assignment periods, update only `location_id` / `removed_at` on assignment periods, and append audit records; it cannot modify sensors or measurements and cannot delete records. Set its password interactively inside the database container with `\password tempro_ui_assign`.

The SQL scripts can be run without installing `psql` on the NAS host. For example, create the assignment role and audit table with:

```bash
docker exec -i timescaledb sh -lc 'psql -v ON_ERROR_STOP=1 -U "${POSTGRES_USER:-postgres}" -d thermopro' < SQL/create_ui_assignment_role.sql
```

Then set the password interactively:

```bash
docker exec -it timescaledb sh -lc 'psql -U "${POSTGRES_USER:-postgres}" -d thermopro'
```

Inside `psql`, run `\password tempro_ui_assign` and then `\q`. Add `UI_ASSIGN_DB_USER=tempro_ui_assign` and the chosen password as `UI_ASSIGN_DB_PASSWORD` to `.env`.

Generate the Web password hash from inside the collector container with:

```bash
docker exec -it temppro-collector python -c "from getpass import getpass; from argon2 import PasswordHasher; print(PasswordHasher().hash(getpass('Dashboard password: ')))"
```

Store the printed hash in `.env` as a single-quoted `UI_PASSWORD_HASH='...'` value. Assignment changes are effective from the next UTC minute boundary. The collector refreshes its in-memory sensor mapping at that boundary, including pending refreshes restored after a restart. Existing measurement rows are not rewritten.

## Data Format

Each accepted live ThermoPro BLE advertisement is stored as its own row. `measures.time` is a UTC timestamp without timezone information and has whole-second precision; if multiple packets from the same sensor arrive in one second, later packets receive successive logical seconds to keep `(sensor_id, time)` unique. `measures.received_at` preserves the actual UTC reception instant at full timestamp precision. New historical, weather and CSV-imported observations leave it NULL. Legacy rows also remain NULL because their original reception instant cannot be reconstructed; at startup, the Watchdog falls back to their measurement time as an approximate baseline until a live packet arrives.

Each measurement contains:

```json
{
    "sensor_id": "3DE5",
    "temperature": 24.2,
    "humidity": 46,
    "battery_raw": 33
}
```

---

## Notes

* Live measurements are received through BLE advertising packets.
* Historical data recovery uses BLE connections to retrieve records stored in sensor memory.
* Battery value is raw and may require calibration depending on device firmware.
* Designed for continuous streaming into time-series databases

---

## Future Improvements

* MQTT support
* InfluxDB compatibility
* Better battery calibration model

---

## License

For personal / educational use. Based on reverse-engineered TP357s BLE protocol behavior.
