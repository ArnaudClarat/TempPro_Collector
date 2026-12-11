-- Create the dedicated read-only account used by the TempPro Web dashboard.
-- Run this while connected to the thermopro database as a database administrator.
-- Set its password interactively afterwards with:  \password tempro_ui

CREATE ROLE tempro_ui LOGIN;
GRANT CONNECT ON DATABASE thermopro TO tempro_ui;
GRANT USAGE ON SCHEMA public TO tempro_ui;
GRANT SELECT ON TABLE
    public.sensors,
    public.locations,
    public.sensor_assignments,
    public.sensor_sources,
    public.measures
TO tempro_ui;

-- Enforce read-only behavior and keep accidental long-running queries bounded.
ALTER ROLE tempro_ui SET default_transaction_read_only = on;
ALTER ROLE tempro_ui SET statement_timeout = '5s';
ALTER ROLE tempro_ui SET idle_in_transaction_session_timeout = '15s';
