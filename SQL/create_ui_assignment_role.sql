-- Create the narrowly scoped database account used by the TempPro assignment UI.
-- Run against the thermopro database as its administrator, then set the password
-- interactively with: \password tempro_ui_assign

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'tempro_ui_assign'
    ) THEN
        CREATE ROLE tempro_ui_assign
            LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
    END IF;
END;
$$;

CREATE TABLE IF NOT EXISTS public.sensor_assignment_audit (
    id BIGSERIAL PRIMARY KEY,
    changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    changed_by VARCHAR(128) NOT NULL,
    sensor_id INT REFERENCES public.sensors(id) ON DELETE SET NULL,
    previous_location_id INT REFERENCES public.locations(id) ON DELETE SET NULL,
    new_location_id INT NOT NULL REFERENCES public.locations(id) ON DELETE RESTRICT,
    effective_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sensor_assignment_audit_changed_at
    ON public.sensor_assignment_audit (changed_at DESC);

GRANT CONNECT ON DATABASE thermopro TO tempro_ui_assign;
GRANT USAGE ON SCHEMA public TO tempro_ui_assign;

-- Read access needed to validate sensor/location IDs and preserve assignment history.
GRANT SELECT ON TABLE
    public.sensors,
    public.locations,
    public.sensor_assignments
TO tempro_ui_assign;

-- The account can create/reuse locations and maintain assignment periods only.
GRANT INSERT ON TABLE public.locations TO tempro_ui_assign;
GRANT INSERT ON TABLE public.sensor_assignments TO tempro_ui_assign;
GRANT UPDATE (location_id, removed_at) ON TABLE public.sensor_assignments TO tempro_ui_assign;
GRANT USAGE, SELECT ON SEQUENCE
    public.sensors_id_seq,
    public.sensor_assignments_id_seq
TO tempro_ui_assign;

-- The audit trail is append-only for the Web account.
GRANT INSERT ON TABLE public.sensor_assignment_audit TO tempro_ui_assign;
GRANT USAGE, SELECT ON SEQUENCE public.sensor_assignment_audit_id_seq TO tempro_ui_assign;

ALTER ROLE tempro_ui_assign SET default_transaction_read_only = off;
ALTER ROLE tempro_ui_assign SET statement_timeout = '5s';
ALTER ROLE tempro_ui_assign SET idle_in_transaction_session_timeout = '15s';
