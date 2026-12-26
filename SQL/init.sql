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
    wind_direction DOUBLE PRECISION,
    wind_speed_10m DOUBLE PRECISION,
    wind_speed_30m DOUBLE PRECISION,
    wind_gust_speed DOUBLE PRECISION,
    atmospheric_pressure DOUBLE PRECISION,
    sun_duration_minutes DOUBLE PRECISION,
    solar_direct_radiation DOUBLE PRECISION,
    grass_temperature DOUBLE PRECISION,
    bare_soil_temperature DOUBLE PRECISION,
    soil_temperature_5cm DOUBLE PRECISION,
    soil_temperature_10cm DOUBLE PRECISION,
    soil_temperature_20cm DOUBLE PRECISION,
    soil_temperature_50cm DOUBLE PRECISION,
    provider_quality_flags JSONB,
    weather_enrichment_version SMALLINT,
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
    'Accumulated precipitation in mm over the provider interval (IRM 10 min; Agromet hourly).';

COMMENT ON COLUMN public.measures.solar_radiation IS
    'Mean global horizontal solar irradiance in W/m² (10-min IRM or hourly Agromet interval).';

COMMENT ON COLUMN public.measures.wind_speed IS
    'Wind speed at 2 m in m/s (Agromet). IRM wind at 10 m is stored separately.';

COMMENT ON COLUMN public.measures.wind_direction IS
    'Mean wind direction in degrees clockwise from north (IRM 10-minute interval).';
COMMENT ON COLUMN public.measures.wind_speed_10m IS
    'Mean wind speed at 10 m in m/s (IRM 10-minute interval).';
COMMENT ON COLUMN public.measures.wind_speed_30m IS
    'Mean wind speed at 30 m in m/s (IRM 10-minute interval; may be unavailable).';
COMMENT ON COLUMN public.measures.wind_gust_speed IS
    'Maximum 3-second wind gust in m/s during the IRM 10-minute interval.';
COMMENT ON COLUMN public.measures.atmospheric_pressure IS
    'Atmospheric pressure at station altitude in hPa (IRM; not sea-level pressure).';
COMMENT ON COLUMN public.measures.sun_duration_minutes IS
    'Sunshine duration in minutes during the preceding IRM 10-minute interval.';
COMMENT ON COLUMN public.measures.solar_direct_radiation IS
    'Mean direct solar irradiance on a surface perpendicular to the sun, W/m².';
COMMENT ON COLUMN public.measures.grass_temperature IS
    'Mean grass temperature measured by PT100, °C (IRM).';
COMMENT ON COLUMN public.measures.bare_soil_temperature IS
    'Mean temperature measured on bare ground, °C (IRM).';
COMMENT ON COLUMN public.measures.soil_temperature_5cm IS
    'Mean soil temperature at 5 cm depth, °C (IRM).';
COMMENT ON COLUMN public.measures.soil_temperature_10cm IS
    'Mean soil temperature at 10 cm depth, °C (IRM).';
COMMENT ON COLUMN public.measures.soil_temperature_20cm IS
    'Mean soil temperature at 20 cm depth, °C (IRM).';
COMMENT ON COLUMN public.measures.soil_temperature_50cm IS
    'Mean soil temperature at 50 cm depth, °C (IRM).';
COMMENT ON COLUMN public.measures.provider_quality_flags IS
    'Provider-supplied quality metadata, including IRM qc_flags when available.';
COMMENT ON COLUMN public.measures.weather_enrichment_version IS
    'Weather-history marker; 1 means provider data for this timestamp was checked.';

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
