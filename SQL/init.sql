-- Target Database Configuration
-- CREATE DATABASE thermopro;
-- \connect thermopro

-- TempPro Collector
-- PostgreSQL 14 / TimescaleDB 2.19
-- Schema for fresh installations.
-- Existing databases must be upgraded through migrations.

-- Extensions
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;
CREATE EXTENSION IF NOT EXISTS btree_gist;

-- 1. Locations
CREATE TABLE public.locations (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL
);

-- Location names are unique regardless of capitalization.
CREATE UNIQUE INDEX uq_locations_name_ci
    ON public.locations (lower(name));

-- 2. Hardware sensors
CREATE TABLE public.sensors (
    id SERIAL PRIMARY KEY,
    ble_id VARCHAR(50) NOT NULL UNIQUE,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    mac_address VARCHAR(17) UNIQUE
);

-- 2.1 Sources and brands associated with sensors
CREATE TABLE public.sensor_sources (
    id SERIAL PRIMARY KEY,
    sensor_id INT NOT NULL
        REFERENCES public.sensors(id) ON DELETE CASCADE,
    source_type TEXT NOT NULL
        CHECK (source_type IN ('brand', 'provider', 'network')),
    name TEXT NOT NULL,
    stale_after_minutes INTEGER,
        CHECK (stale_after_minutes IS NULL OR stale_after_minutes > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT uq_sensor_sources
        UNIQUE (sensor_id, source_type, name)
);

CREATE INDEX idx_sensor_sources_sensor
    ON public.sensor_sources (sensor_id);

-- 3. Temporal sensor assignments
CREATE TABLE public.sensor_assignments (
    id SERIAL PRIMARY KEY,
    sensor_id INT NOT NULL
        REFERENCES public.sensors(id) ON DELETE CASCADE,
    location_id INT NOT NULL
        REFERENCES public.locations(id) ON DELETE CASCADE,
    assigned_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    removed_at TIMESTAMPTZ,

    CONSTRAINT sensor_assignments_valid_period
        CHECK (removed_at IS NULL OR removed_at > assigned_at),

    CONSTRAINT sensor_assignments_sensor_no_overlap
        EXCLUDE USING gist (
            sensor_id WITH =,
            tstzrange(assigned_at, removed_at, '[)') WITH &&
        ),

    CONSTRAINT sensor_assignments_location_no_overlap
        EXCLUDE USING gist (
            location_id WITH =,
            tstzrange(assigned_at, removed_at, '[)') WITH &&
        )
);

-- Assignment lookup index
CREATE INDEX idx_assignments_lookup
    ON public.sensor_assignments (sensor_id, assigned_at, removed_at);

-- 4. Measurements
CREATE TABLE public.measures (
    id SERIAL NOT NULL,
    sensor_id INT NOT NULL
        REFERENCES public.sensors(id) ON DELETE CASCADE,
    time TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    received_at TIMESTAMPTZ,
    temperature REAL NOT NULL,
    humidity DOUBLE PRECISION NOT NULL,
    precipitation DOUBLE PRECISION,
    solar_radiation DOUBLE PRECISION,
    wind_speed DOUBLE PRECISION,
    battery_raw INT,

    PRIMARY KEY (id, time),
    UNIQUE (sensor_id, time)
);

-- Convention: measures.time always contains a UTC timestamp,
-- stored without timezone information.
COMMENT ON COLUMN public.measures.time IS
    'UTC timestamp stored without timezone information. Live BLE values use whole-second unique timestamps per sensor.';

COMMENT ON COLUMN public.measures.received_at IS
    'Exact UTC reception timestamp for live BLE packets. NULL for legacy, historical, weather and imported observations.';

COMMENT ON COLUMN public.measures.precipitation IS
    'Hourly accumulated precipitation in millimeters (mm).';

COMMENT ON COLUMN public.measures.solar_radiation IS
    'Hourly solar radiation value in W/m².';

COMMENT ON COLUMN public.measures.wind_speed IS
    'Wind speed at 2m in meters per second (m/s).';

-- 5. TimescaleDB hypertable
SELECT create_hypertable(
    'public.measures',
    'time',
    chunk_time_interval => INTERVAL '7 days',
    create_default_indexes => TRUE
);

CREATE INDEX idx_measures_sensor_received_at_desc
    ON public.measures (sensor_id, received_at DESC)
    WHERE received_at IS NOT NULL;
