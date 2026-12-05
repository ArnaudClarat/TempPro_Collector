-- Continuous aggregate: 10-minute outdoor temperature average.
CREATE MATERIALIZED VIEW public.cagg_temp_ext
WITH (
    timescaledb.continuous,
    timescaledb.materialized_only = TRUE
) AS
SELECT
    time_bucket(INTERVAL '10 minutes', m.time) AS bucket,
    AVG(m.temperature) AS temp_ext
FROM public.measures m
JOIN public.sensor_assignments sa
    ON m.sensor_id = sa.sensor_id
    AND m.time >= (sa.assigned_at AT TIME ZONE 'UTC')
    AND (
        sa.removed_at IS NULL
        OR m.time < (sa.removed_at AT TIME ZONE 'UTC')
    )
JOIN public.locations l
    ON sa.location_id = l.id
WHERE l.name IN ('Ernage', 'Extérieur')
GROUP BY 1
WITH DATA;

-- Keep the existing production refresh policy.
SELECT add_continuous_aggregate_policy(
    'public.cagg_temp_ext',
    start_offset => INTERVAL '3 days',
    end_offset => INTERVAL '10 minutes',
    schedule_interval => INTERVAL '10 minutes'
);

-- Enhanced environmental metrics.
CREATE OR REPLACE VIEW public.v_measures_enhanced AS
WITH smoothed_ext AS (
    SELECT
        bucket,
        temp_ext,
        AVG(temp_ext) OVER (
            ORDER BY bucket
            RANGE BETWEEN INTERVAL '6 hours' PRECEDING AND CURRENT ROW
        ) AS temp_ext_smooth
    FROM public.cagg_temp_ext
),
base_data AS (
    SELECT
        m.time,
        m.sensor_id,
        s.ble_id,
        l.name AS location_name,
        m.temperature,
        m.humidity,
        m.battery_raw AS battery,
        6.112 * EXP(
            17.67 * m.temperature / (m.temperature + 243.5)
        ) AS es,
        m.humidity::double precision / 100.0 AS rh_ratio,
        ext.temp_ext_smooth AS temp_ext
    FROM public.measures m
    JOIN public.sensors s
        ON m.sensor_id = s.id
    JOIN public.sensor_assignments sa
        ON m.sensor_id = sa.sensor_id
        AND m.time >= (sa.assigned_at AT TIME ZONE 'UTC')
        AND (
            sa.removed_at IS NULL
            OR m.time < (sa.removed_at AT TIME ZONE 'UTC')
        )
    JOIN public.locations l
        ON sa.location_id = l.id
    LEFT JOIN smoothed_ext ext
        ON ext.bucket = time_bucket(INTERVAL '10 minutes', m.time)
        AND l.name NOT IN ('Ernage', 'Extérieur')
),
intermediate_metrics AS (
    SELECT
        base_data.*,
        CASE
            WHEN rh_ratio > 0 THEN
                LN(rh_ratio)
                + 17.67 * temperature / (243.5 + temperature)
            ELSE NULL
        END AS gamma,
        temp_ext + 0.3 * (temperature - temp_ext) AS t_paroi
    FROM base_data
),
health_metrics AS (
    SELECT
        intermediate_metrics.*,
        6.112 * EXP(
            17.67 * t_paroi / (t_paroi + 243.5)
        ) AS es_paroi
    FROM intermediate_metrics
),
calculated_metrics AS (
    SELECT
        health_metrics.*,
        rh_ratio * (es / es_paroi) * 100.0 AS rh_paroi
    FROM health_metrics
)
SELECT
    time,
    sensor_id,
    ble_id,
    location_name,
    temperature,
    humidity,
    battery,
    ROUND(
        (243.5 * gamma / (17.67 - gamma))::numeric,
        2
    ) AS dew_point,
    ROUND(
        (
            temperature
            + (5.0 / 9.0) * (es * rh_ratio - 10.0)
        )::numeric,
        1
    ) AS humidex,
    ROUND(
        (
            es * rh_ratio * 216.7
            / (temperature + 273.15)
        )::numeric,
        2
    ) AS absolute_humidity,
    ROUND(t_paroi::numeric, 2) AS t_paroi,
    ROUND(rh_paroi::numeric, 1) AS rh_paroi,
    CASE
        WHEN temp_ext IS NULL
            OR location_name IN ('Ernage', 'Extérieur')
        THEN NULL::integer
        ELSE GREATEST(
            0,
            LEAST(100, ROUND(400.0 - 4.0 * rh_paroi))
        )::integer
    END AS health_score
FROM calculated_metrics;