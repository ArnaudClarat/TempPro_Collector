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

## Data Format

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
* Web dashboard for sensor status
* Better battery calibration model

---

## License

For personal / educational use. Based on reverse-engineered TP357s BLE protocol behavior.
