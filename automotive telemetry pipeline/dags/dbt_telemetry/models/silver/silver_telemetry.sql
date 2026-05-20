{{ config(
    materialized='incremental',
    unique_key='event_id'
) }}

WITH raw_data AS (
    SELECT
        *
    FROM
        {{ source('bronze', 'raw_telemetry') }}
)

SELECT
    event_id,
    vehicle_id,
    CAST(timestamp AS TIMESTAMP) AS timestamp,
    location.latitude AS latitude,
    location.longitude AS longitude,
    metrics.speed_kmh AS speed_kmh,
    metrics.engine_rpm AS engine_rpm,
    metrics.fuel_level_percent AS fuel_level_percent,
    diagnostic_error_code
FROM
    raw_data
WHERE
    vehicle_id IS NOT NULL
    AND location.latitude IS NOT NULL
    AND location.longitude IS NOT NULL

{% if is_incremental() %}
    -- this filter will only be applied on an incremental run
    AND CAST(timestamp AS TIMESTAMP) > (SELECT MAX(timestamp) FROM {{ this }})
{% endif %}
