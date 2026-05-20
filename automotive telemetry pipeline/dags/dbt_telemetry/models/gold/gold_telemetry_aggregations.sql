{{ config(
    materialized='table'
) }}

SELECT
    vehicle_id,
    COUNT(event_id) AS total_events,
    AVG(speed_kmh) AS avg_speed_kmh,
    MAX(speed_kmh) AS max_speed_kmh,
    AVG(fuel_level_percent) AS avg_fuel_level,
    COUNTIF(diagnostic_error_code IS NOT NULL) AS error_code_count
FROM
    {{ ref('silver_telemetry') }}
GROUP BY
    vehicle_id
