-- =====================================================================================
-- 32  PHASE 3 query layer (idempotent): indexes + summary tables for the Phase 3 dashboards
--   mv_cold_chain_daily   one logger per day (from the hourly exposure fact), with names attached,
--                          so the dashboards never scan the raw readings (trucks carry the warehouse
--                          they deliver to, so the Warehouse filter works for them too)
-- =====================================================================================
CREATE INDEX IF NOT EXISTS ix_fsr_ingest        ON dwh.fact_sensor_reading (ingest_id);
CREATE INDEX IF NOT EXISTS ix_fsr_device_ts     ON dwh.fact_sensor_reading (device_key, event_ts);
CREATE INDEX IF NOT EXISTS ix_fsr_shipment      ON dwh.fact_sensor_reading (shipment_key) WHERE shipment_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_fsr_zone_date     ON dwh.fact_sensor_reading (storage_zone_key, event_date) WHERE storage_zone_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_fteh_date         ON dwh.fact_thermal_exposure_hourly (date_key);
CREATE INDEX IF NOT EXISTS ix_fteh_zone_hour    ON dwh.fact_thermal_exposure_hourly (storage_zone_key, hour_start);
CREATE INDEX IF NOT EXISTS ix_fteh_shipment     ON dwh.fact_thermal_exposure_hourly (shipment_key);
CREATE INDEX IF NOT EXISTS ix_fscc_carrier      ON dwh.fact_shipment_cold_chain (carrier_key, delivery_date);

CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_cold_chain_daily AS
SELECT (h.hour_start AT TIME ZONE 'UTC')::date               AS day,
       date_trunc('month', h.hour_start AT TIME ZONE 'UTC')::date AS month_start,
       h.device_key, d.device_id, d.asset_type,
       w.warehouse_name, z.storage_zone_id, z.zone_type,
       s.shipment_id, c.carrier_name,
       CASE WHEN COALESCE(z.temp_max_c, s.allowed_max_c) <= 8 THEN 'Cold chain (2-8 C)' ELSE 'Ambient (15-25 C)' END AS temperature_profile,
       sum(h.readings) AS readings, sum(h.excursion_readings) AS excursion_readings,
       sum(h.high_readings) AS high_readings, sum(h.low_readings) AS low_readings,
       sum(h.humidity_excursions) AS humidity_excursions, sum(h.shock_events) AS shock_events,
       sum(h.critical_readings) AS critical_readings, sum(h.door_open_readings) AS door_open_readings,
       sum(h.exposure_minutes) AS exposure_minutes, sum(h.degree_minutes) AS degree_minutes,
       min(h.min_temp_c) AS min_temp_c, max(h.max_temp_c) AS max_temp_c,
       round(sum(h.avg_temp_c * h.readings) / NULLIF(sum(h.readings), 0), 2) AS avg_temp_c,
       max(h.max_humidity_pct) AS max_humidity_pct
FROM dwh.fact_thermal_exposure_hourly h
JOIN dwh.dim_device d               ON d.device_key = h.device_key
LEFT JOIN dwh.dim_storage_zone z    ON z.storage_zone_key = h.storage_zone_key
LEFT JOIN dwh.dim_shipment s        ON s.shipment_key = h.shipment_key
LEFT JOIN dwh.dim_warehouse w       ON w.warehouse_key = COALESCE(h.warehouse_key, z.warehouse_key, s.destination_warehouse_key)
LEFT JOIN dwh.dim_carrier c         ON c.carrier_key = COALESCE(h.carrier_key, s.carrier_key)
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_ccd ON dwh.mv_cold_chain_daily (day, device_key);
CREATE INDEX IF NOT EXISTS ix_mv_ccd_month ON dwh.mv_cold_chain_daily (month_start);

DROP MATERIALIZED VIEW IF EXISTS dwh.mv_batch_traceability;   -- removed together with its dashboard
