-- =====================================================================================
-- 14  PHASE 3 - dimensions: shipment (truck trip), device (IoT logger), alert profile (junk)
--   dim_shipment : built from ALL delivery lines (staging.v_delivery), one row per shipment, Type 1.
--                  The allowed temperature range is the STRICTEST range of the medicines on board
--                  (highest minimum, lowest maximum, from the conformed dim_medicine).
--                  Late-arriving dimension: if sensor readings arrive for a shipment whose delivery
--                  record has not been loaded yet, an "inferred" row is created from the reading
--                  (logger thresholds as the range) and completed later when the delivery arrives.
--   dim_device   : one row per logger from the new readings, Type 1 (latest values win).
--   dim_alert_profile : new combinations of the small reading flags.
--   dim_storage_zone (shared, Phase 2): zones seen only in the sensor data are added, flagged is_sensor_only.
-- =====================================================================================

-- ---------- dim_shipment from the delivery lines ----------------------------------------
INSERT INTO dwh.dim_shipment (shipment_id, sscc18, carrier_key, origin_plant_key, destination_warehouse_key,
       transport_mode, cold_chain_required, temp_monitoring_required, dispatch_date, promised_date, delivery_date,
       transit_hours, distance_miles, line_count, medicine_count, allowed_min_c, allowed_max_c, temperature_profile,
       is_inferred, updated_at)
SELECT s.shipment_id, s.sscc18, c.carrier_key, p.plant_key, w.warehouse_key, s.transport_mode, s.cold_chain_required,
       s.temp_monitoring_required, s.dispatch_date, s.promised_date, s.delivery_date, s.transit_hours, s.distance_miles,
       s.line_count, s.medicine_count, s.allowed_min_c, s.allowed_max_c,
       CASE WHEN s.allowed_max_c <= 8 THEN 'Cold chain (2-8 C)' ELSE 'Ambient (15-25 C)' END,
       FALSE, now()
FROM (
    SELECT d.shipment_id,
           min(d.sscc18) AS sscc18, min(d.carrier_id) AS carrier_id, min(d.origin_plant_id) AS origin_plant_id,
           min(d.destination_warehouse_id) AS destination_warehouse_id, min(d.transport_mode) AS transport_mode,
           bool_or(d.cold_chain_required) AS cold_chain_required, bool_or(d.temp_monitoring_required) AS temp_monitoring_required,
           min(d.dispatch_date) AS dispatch_date, min(d.promised_date) AS promised_date, max(d.delivery_date) AS delivery_date,
           max(d.transit_hours) AS transit_hours, max(d.distance_miles) AS distance_miles,
           count(*) AS line_count, count(DISTINCT d.medicine_id) AS medicine_count,
           max(m.storage_temp_min_c) AS allowed_min_c, min(m.storage_temp_max_c) AS allowed_max_c
    FROM staging.v_delivery d
    LEFT JOIN dwh.dim_medicine m ON m.medicine_id = d.medicine_id AND m.is_current
    WHERE d.shipment_id IS NOT NULL
    GROUP BY d.shipment_id
) s
LEFT JOIN dwh.dim_carrier c   ON c.carrier_id = s.carrier_id
LEFT JOIN dwh.dim_plant p     ON p.plant_id = s.origin_plant_id
LEFT JOIN dwh.dim_warehouse w ON w.warehouse_id = s.destination_warehouse_id
ON CONFLICT (shipment_id) DO UPDATE SET
    sscc18 = EXCLUDED.sscc18, carrier_key = EXCLUDED.carrier_key, origin_plant_key = EXCLUDED.origin_plant_key,
    destination_warehouse_key = EXCLUDED.destination_warehouse_key, transport_mode = EXCLUDED.transport_mode,
    cold_chain_required = EXCLUDED.cold_chain_required, temp_monitoring_required = EXCLUDED.temp_monitoring_required,
    dispatch_date = EXCLUDED.dispatch_date, promised_date = EXCLUDED.promised_date, delivery_date = EXCLUDED.delivery_date,
    transit_hours = EXCLUDED.transit_hours, distance_miles = EXCLUDED.distance_miles, line_count = EXCLUDED.line_count,
    medicine_count = EXCLUDED.medicine_count, allowed_min_c = EXCLUDED.allowed_min_c, allowed_max_c = EXCLUDED.allowed_max_c,
    temperature_profile = EXCLUDED.temperature_profile, is_inferred = FALSE, updated_at = now()
WHERE dwh.dim_shipment.is_inferred
   OR (dwh.dim_shipment.delivery_date, dwh.dim_shipment.line_count, dwh.dim_shipment.carrier_key)
      IS DISTINCT FROM (EXCLUDED.delivery_date, EXCLUDED.line_count, EXCLUDED.carrier_key);

-- ---------- the new readings (above the fact watermark) -----------------------------------
CREATE TEMP TABLE _new_iot ON COMMIT DROP AS
SELECT * FROM staging.v_iot
WHERE _ingest_id > (SELECT last_ingest_id FROM audit.etl_watermark WHERE target = 'fact_sensor_reading')
  AND sensor_reading_id IS NOT NULL AND device_id IS NOT NULL AND event_ts IS NOT NULL;

-- ---------- zones that only exist in the sensor data (cold rooms without stock yet) ------------
INSERT INTO dwh.dim_storage_zone (storage_zone_id, warehouse_key, zone_type, storage_condition, temp_min_c, temp_max_c,
       is_refrigerated, is_sensor_only)
SELECT n.storage_zone_id, w.warehouse_key, split_part(n.storage_zone_id, '-', 2),
       trim(to_char(max(n.configured_min_c), 'FM990')) || '-' || trim(to_char(min(n.configured_max_c), 'FM990')) || ' C',
       max(n.configured_min_c), min(n.configured_max_c), min(n.configured_max_c) <= 8, TRUE
FROM _new_iot n JOIN dwh.dim_warehouse w ON w.warehouse_id = n.warehouse_id
WHERE n.asset_type = 'WarehouseZone' AND n.storage_zone_id IS NOT NULL
GROUP BY n.storage_zone_id, w.warehouse_key
ON CONFLICT (storage_zone_id) DO NOTHING;

-- ---------- inferred shipments (late-arriving dimension members) --------------------------
INSERT INTO dwh.dim_shipment (shipment_id, sscc18, allowed_min_c, allowed_max_c, temperature_profile, is_inferred)
SELECT n.shipment_id, min(n.sscc18), max(n.configured_min_c), min(n.configured_max_c),
       CASE WHEN min(n.configured_max_c) <= 8 THEN 'Cold chain (2-8 C)' ELSE 'Ambient (15-25 C)' END, TRUE
FROM _new_iot n
WHERE n.asset_type = 'Shipment' AND n.shipment_id IS NOT NULL
GROUP BY n.shipment_id
ON CONFLICT (shipment_id) DO NOTHING;

-- ---------- dim_device ----------------------------------------------------------------------
INSERT INTO dwh.dim_device (device_id, device_type, asset_type, source_stream, warehouse_key, storage_zone_key,
       shipment_key, configured_min_c, configured_max_c, configured_max_humidity_pct, reading_interval_min,
       first_reading_at, last_reading_at, updated_at)
SELECT d.device_id, d.device_type, d.asset_type, d.source_stream, w.warehouse_key, z.storage_zone_key, s.shipment_key,
       d.configured_min_c, d.configured_max_c, d.configured_max_humidity_pct,
       CASE WHEN d.asset_type = 'WarehouseZone' THEN 180 ELSE 60 END,   -- first guess, measured below
       d.first_ts, d.last_ts, now()
FROM (
    SELECT DISTINCT ON (device_id) device_id, device_type, asset_type, source_stream, warehouse_id, storage_zone_id,
           shipment_id, configured_min_c, configured_max_c, configured_max_humidity_pct,
           min(event_ts) OVER (PARTITION BY device_id) AS first_ts, max(event_ts) OVER (PARTITION BY device_id) AS last_ts
    FROM _new_iot ORDER BY device_id, event_ts DESC
) d
LEFT JOIN dwh.dim_warehouse w    ON w.warehouse_id = d.warehouse_id
LEFT JOIN dwh.dim_storage_zone z ON z.storage_zone_id = d.storage_zone_id
LEFT JOIN dwh.dim_shipment s     ON s.shipment_id = d.shipment_id
ON CONFLICT (device_id) DO UPDATE SET
    device_type = EXCLUDED.device_type, asset_type = EXCLUDED.asset_type, source_stream = EXCLUDED.source_stream,
    warehouse_key = COALESCE(EXCLUDED.warehouse_key, dwh.dim_device.warehouse_key),
    storage_zone_key = COALESCE(EXCLUDED.storage_zone_key, dwh.dim_device.storage_zone_key),
    shipment_key = COALESCE(EXCLUDED.shipment_key, dwh.dim_device.shipment_key),
    configured_min_c = EXCLUDED.configured_min_c, configured_max_c = EXCLUDED.configured_max_c,
    configured_max_humidity_pct = EXCLUDED.configured_max_humidity_pct,
    first_reading_at = LEAST(dwh.dim_device.first_reading_at, EXCLUDED.first_reading_at),
    last_reading_at = GREATEST(dwh.dim_device.last_reading_at, EXCLUDED.last_reading_at),
    updated_at = now();

-- ---------- reading interval: measured from each logger's own readings ---------------------------
-- Room loggers read every 3 hours; truck loggers every 30 OR 60 minutes (it differs per logger), so the interval
-- is the most common gap between a logger's readings, not a fixed number per logger type. It drives the minutes
-- out of range, the degree-minutes and the expected number of readings per truck trip.
CREATE TEMP TABLE _iv ON COMMIT DROP AS
SELECT device_id, mode() WITHIN GROUP (ORDER BY gap) AS interval_min
FROM (SELECT device_id,
             round(extract(epoch FROM event_ts - lag(event_ts) OVER (PARTITION BY device_id ORDER BY event_ts)) / 60)::int AS gap
      FROM _new_iot) g
WHERE gap > 0
GROUP BY device_id;
-- loggers loaded before the interval was measured: measure them once from the readings already in the fact table
INSERT INTO _iv
SELECT d.device_id, mode() WITHIN GROUP (ORDER BY g.gap)
FROM dwh.dim_device d
JOIN LATERAL (SELECT round(extract(epoch FROM f.event_ts - lag(f.event_ts) OVER (ORDER BY f.event_ts)) / 60)::int AS gap
              FROM dwh.fact_sensor_reading f WHERE f.device_key = d.device_key) g ON g.gap > 0
WHERE NOT d.interval_measured AND d.device_id NOT IN (SELECT device_id FROM _iv)
GROUP BY d.device_id;

CREATE TEMP TABLE _iv_changed ON COMMIT DROP AS
WITH u AS (
    UPDATE dwh.dim_device d SET reading_interval_min = i.interval_min, interval_measured = TRUE, updated_at = now()
    FROM _iv i
    WHERE i.device_id = d.device_id AND (d.reading_interval_min IS DISTINCT FROM i.interval_min OR NOT d.interval_measured)
    RETURNING d.device_key)
SELECT device_key FROM u;
-- readings already loaded for a logger whose interval changed: correct their minutes out of range (and the hours)
UPDATE dwh.fact_sensor_reading f SET exposure_minutes = d.reading_interval_min
FROM dwh.dim_device d
WHERE d.device_key = f.device_key AND f.device_key IN (SELECT device_key FROM _iv_changed)
  AND f.temp_excursion_ind = 1 AND f.exposure_minutes IS DISTINCT FROM d.reading_interval_min;
UPDATE dwh.fact_thermal_exposure_hourly h SET exposure_minutes = x.e, degree_minutes = x.dm, refreshed_at = now()
FROM (SELECT date_trunc('hour', f.event_ts) AS hs, f.device_key, sum(f.exposure_minutes) AS e,
             round(sum(f.degrees_outside * d.reading_interval_min), 1) AS dm
      FROM dwh.fact_sensor_reading f JOIN dwh.dim_device d ON d.device_key = f.device_key
      WHERE f.device_key IN (SELECT device_key FROM _iv_changed)
      GROUP BY 1, 2) x
WHERE h.hour_start = x.hs AND h.device_key = x.device_key
  AND (h.exposure_minutes, h.degree_minutes) IS DISTINCT FROM (x.e, x.dm);

-- ---------- dim_alert_profile (junk) ----------------------------------------------------------
INSERT INTO dwh.dim_alert_profile (alert_severity, reading_quality, late_arrival_flag, door_open_flag)
SELECT DISTINCT alert_severity, reading_quality, late_arrival, door_open FROM _new_iot
ON CONFLICT DO NOTHING;
