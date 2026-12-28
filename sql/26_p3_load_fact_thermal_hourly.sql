-- =====================================================================================
-- 26  fact_thermal_exposure_hourly - aggregate fact (one logger per hour)
--   Summarises the sensor readings into "thermal exposure" per logger per hour: how warm or
--   cold it was, how many readings were outside the medicines' allowed range, for how many
--   minutes, and how badly (degree-minutes = degrees outside x minutes).
--   Incremental: only hours that received new readings since the last run are re-calculated
--   (own watermark on fact_sensor_reading.ingest_id), so late-arriving readings are included.
-- =====================================================================================
INSERT INTO audit.etl_watermark(target) VALUES ('fact_thermal_exposure_hourly') ON CONFLICT DO NOTHING;

CREATE TEMP TABLE _hours ON COMMIT DROP AS
SELECT DISTINCT date_trunc('hour', f.event_ts) AS hour_start, f.device_key
FROM dwh.fact_sensor_reading f
WHERE f.ingest_id > (SELECT last_ingest_id FROM audit.etl_watermark WHERE target = 'fact_thermal_exposure_hourly');

INSERT INTO dwh.fact_thermal_exposure_hourly (hour_start, device_key, date_key, hour_of_day, warehouse_key,
       storage_zone_key, shipment_key, carrier_key, readings, min_temp_c, avg_temp_c, max_temp_c, avg_humidity_pct,
       max_humidity_pct, excursion_readings, high_readings, low_readings, humidity_excursions, shock_events,
       critical_readings, door_open_readings, exposure_minutes, degree_minutes, max_degrees_outside, refreshed_at)
SELECT h.hour_start, h.device_key, to_char(h.hour_start AT TIME ZONE 'UTC', 'YYYYMMDD')::int,
       extract(hour FROM h.hour_start AT TIME ZONE 'UTC')::smallint,
       max(f.warehouse_key), max(f.storage_zone_key), max(f.shipment_key), max(f.carrier_key),
       count(*), min(f.temperature_c), round(avg(f.temperature_c), 2), max(f.temperature_c),
       round(avg(f.humidity_pct), 2), max(f.humidity_pct),
       sum(f.temp_excursion_ind), sum(f.temp_high_ind), sum(f.temp_low_ind), sum(f.humidity_excursion_ind),
       sum(f.shock_event_ind), sum(f.critical_ind), sum(f.door_open_ind),
       sum(f.exposure_minutes), round(sum(f.degrees_outside * d.reading_interval_min), 1), max(f.degrees_outside), now()
FROM _hours h
JOIN dwh.fact_sensor_reading f ON f.device_key = h.device_key
                              AND f.event_ts >= h.hour_start AND f.event_ts < h.hour_start + INTERVAL '1 hour'
                              AND f.event_date = (h.hour_start AT TIME ZONE 'UTC')::date
JOIN dwh.dim_device d ON d.device_key = h.device_key
GROUP BY h.hour_start, h.device_key
ON CONFLICT (hour_start, device_key) DO UPDATE SET
    warehouse_key = EXCLUDED.warehouse_key, storage_zone_key = EXCLUDED.storage_zone_key,
    shipment_key = EXCLUDED.shipment_key, carrier_key = EXCLUDED.carrier_key, readings = EXCLUDED.readings,
    min_temp_c = EXCLUDED.min_temp_c, avg_temp_c = EXCLUDED.avg_temp_c, max_temp_c = EXCLUDED.max_temp_c,
    avg_humidity_pct = EXCLUDED.avg_humidity_pct, max_humidity_pct = EXCLUDED.max_humidity_pct,
    excursion_readings = EXCLUDED.excursion_readings, high_readings = EXCLUDED.high_readings,
    low_readings = EXCLUDED.low_readings, humidity_excursions = EXCLUDED.humidity_excursions,
    shock_events = EXCLUDED.shock_events, critical_readings = EXCLUDED.critical_readings,
    door_open_readings = EXCLUDED.door_open_readings, exposure_minutes = EXCLUDED.exposure_minutes,
    degree_minutes = EXCLUDED.degree_minutes, max_degrees_outside = EXCLUDED.max_degrees_outside,
    refreshed_at = now();

UPDATE audit.etl_watermark
SET last_ingest_id = COALESCE((SELECT max(ingest_id) FROM dwh.fact_sensor_reading), last_ingest_id), updated_at = now()
WHERE target = 'fact_thermal_exposure_hourly';
