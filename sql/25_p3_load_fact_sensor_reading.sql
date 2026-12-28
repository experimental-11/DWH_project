-- =====================================================================================
-- 25  fact_sensor_reading - transaction fact (one IoT reading), partitioned by month
--   Incremental (watermark on the staging _ingest_id).
--   Validation (row rejected with a reason):
--     * reading id, device id and timestamp present; date inside the calendar
--     * temperature present and physically possible (-40 to 70 C); humidity 0-100 %
--     * a zone logger must name its zone, a shipment logger its shipment
--   Dynamic range validation: every reading is checked against the ALLOWED range of the
--   medicines it protects - the storage zone's range (warehouse loggers) or the strictest range
--   of the medicines on the truck (shipment loggers, from dim_shipment). The logger's own breach
--   flag is only compared (source_flag_mismatch_ind), not trusted.
--   Derived: degrees outside the range, excursion / high / low / humidity / shock / critical
--   indicators, minutes of exposure, and a check that the logger was set to the right range.
--   Reconciliation: staged = loaded + rejected + duplicates, otherwise the load fails.
-- =====================================================================================
CREATE TEMP TABLE _new ON COMMIT DROP AS
SELECT v.*,
       CASE
         WHEN v.sensor_reading_id IS NULL                       THEN 'null reading id'
         WHEN v.event_ts IS NULL                                THEN 'invalid or missing timestamp'
         WHEN v.event_ts::date NOT BETWEEN DATE '2020-01-01' AND DATE '2030-12-31' THEN 'date outside calendar'
         WHEN v.device_id IS NULL                               THEN 'null device id'
         WHEN v.temperature_c IS NULL                           THEN 'missing temperature'
         WHEN v.temperature_c NOT BETWEEN -40 AND 70            THEN 'temperature physically impossible'
         WHEN v.humidity_pct IS NOT NULL AND v.humidity_pct NOT BETWEEN 0 AND 100 THEN 'humidity outside 0-100%'
         WHEN v.asset_type NOT IN ('WarehouseZone', 'Shipment') OR v.asset_type IS NULL THEN 'unknown asset type'
         WHEN v.asset_type = 'WarehouseZone' AND v.storage_zone_id IS NULL THEN 'zone logger without a zone'
         WHEN v.asset_type = 'Shipment' AND v.shipment_id IS NULL THEN 'shipment logger without a shipment'
       END AS reject_reason
FROM staging.v_iot v
WHERE v._ingest_id > (SELECT last_ingest_id FROM audit.etl_watermark WHERE target = 'fact_sensor_reading');

CREATE TEMP TABLE _keyed ON COMMIT DROP AS
SELECT n.*, n.event_ts::date AS event_date, dv.device_key, dv.reading_interval_min, ap.alert_profile_key,
       z.storage_zone_key, COALESCE(z.warehouse_key, w.warehouse_key) AS warehouse_key,
       s.shipment_key, s.carrier_key,
       COALESCE(CASE WHEN n.asset_type = 'WarehouseZone' THEN z.temp_min_c ELSE s.allowed_min_c END, n.configured_min_c) AS allowed_min_c,
       COALESCE(CASE WHEN n.asset_type = 'WarehouseZone' THEN z.temp_max_c ELSE s.allowed_max_c END, n.configured_max_c) AS allowed_max_c
FROM _new n
LEFT JOIN dwh.dim_device dv        ON dv.device_id = n.device_id
LEFT JOIN dwh.dim_alert_profile ap ON ap.alert_severity = n.alert_severity AND ap.reading_quality = n.reading_quality
                                  AND ap.late_arrival_flag = n.late_arrival AND ap.door_open_flag = n.door_open
LEFT JOIN dwh.dim_storage_zone z   ON z.storage_zone_id = n.storage_zone_id
LEFT JOIN dwh.dim_warehouse w      ON w.warehouse_id = n.warehouse_id
LEFT JOIN dwh.dim_shipment s       ON s.shipment_id = n.shipment_id;

UPDATE _keyed
SET reject_reason = CASE WHEN device_key IS NULL        THEN 'no dim_device row'
                         WHEN alert_profile_key IS NULL THEN 'no dim_alert_profile row'
                         WHEN asset_type = 'WarehouseZone' AND storage_zone_key IS NULL THEN 'no dim_storage_zone row'
                         WHEN asset_type = 'Shipment' AND shipment_key IS NULL THEN 'no dim_shipment row'
                         ELSE 'no allowed temperature range' END
WHERE reject_reason IS NULL
  AND (device_key IS NULL OR alert_profile_key IS NULL
       OR (asset_type = 'WarehouseZone' AND storage_zone_key IS NULL)
       OR (asset_type = 'Shipment' AND shipment_key IS NULL)
       OR allowed_min_c IS NULL OR allowed_max_c IS NULL);

INSERT INTO audit.rejected_rows (source_table, record_id, reject_reason, raw_row, ingest_id)
SELECT 'staging.iot_readings', k.sensor_reading_id, k.reject_reason, to_jsonb(k), k._ingest_id
FROM _keyed k WHERE k.reject_reason IS NOT NULL;

SELECT dwh.ensure_sensor_partitions(min(event_date), max(event_date)) FROM _keyed WHERE reject_reason IS NULL;

CREATE TEMP TABLE _recon ON COMMIT DROP AS
SELECT count(*)                                                  AS staged,
       count(*) FILTER (WHERE reject_reason IS NOT NULL)         AS rejected,
       count(*) FILTER (WHERE reject_reason IS NULL)
         - count(DISTINCT (event_date, sensor_reading_id)) FILTER (WHERE reject_reason IS NULL) AS dup_in_batch,
       (SELECT count(DISTINCT (k.event_date, k.sensor_reading_id)) FROM _keyed k
         WHERE k.reject_reason IS NULL AND EXISTS (SELECT 1 FROM dwh.fact_sensor_reading f
               WHERE f.event_date = k.event_date AND f.sensor_reading_id = k.sensor_reading_id)) AS already_loaded
FROM _keyed;

WITH calc AS (
    SELECT k.*, GREATEST(k.allowed_min_c - k.temperature_c, k.temperature_c - k.allowed_max_c, 0) AS dev
    FROM _keyed k WHERE k.reject_reason IS NULL
), ins AS (
    INSERT INTO dwh.fact_sensor_reading (event_date, sensor_reading_id, event_ts, event_date_key, event_hour, device_key,
           alert_profile_key, warehouse_key, storage_zone_key, shipment_key, carrier_key, event_sequence_no, temperature_c,
           humidity_pct, shock_g, battery_pct, signal_dbm, latitude, longitude, data_latency_s, allowed_min_c,
           allowed_max_c, max_humidity_pct, degrees_outside, temp_excursion_ind, temp_high_ind, temp_low_ind,
           humidity_excursion_ind, shock_event_ind, critical_ind, door_open_ind, late_arrival_ind, config_mismatch_ind,
           source_flag_mismatch_ind, exposure_minutes, ingest_id)
    SELECT DISTINCT ON (c.event_date, c.sensor_reading_id)
           c.event_date, c.sensor_reading_id, c.event_ts, to_char(c.event_date, 'YYYYMMDD')::int,
           extract(hour FROM c.event_ts AT TIME ZONE 'UTC')::smallint, c.device_key, c.alert_profile_key,
           c.warehouse_key, c.storage_zone_key, c.shipment_key, c.carrier_key, c.event_sequence_no, c.temperature_c,
           c.humidity_pct, c.shock_g, c.battery_pct, c.signal_dbm, c.latitude, c.longitude, c.data_latency_s,
           c.allowed_min_c, c.allowed_max_c, c.configured_max_humidity_pct, round(c.dev, 2),
           (c.dev > 0)::int, (c.temperature_c > c.allowed_max_c)::int, (c.temperature_c < c.allowed_min_c)::int,
           COALESCE(c.humidity_pct > c.configured_max_humidity_pct, FALSE)::int,
           COALESCE(c.shock_g >= 2.5, FALSE)::int,
           (c.dev >= 3 OR COALESCE(c.shock_g >= 3.5, FALSE))::int,
           c.door_open::int, c.late_arrival::int,
           ((c.configured_min_c, c.configured_max_c) IS DISTINCT FROM (c.allowed_min_c, c.allowed_max_c))::int,
           (c.src_temp_breach <> (c.dev > 0))::int,
           CASE WHEN c.dev > 0 THEN c.reading_interval_min ELSE 0 END,
           c._ingest_id
    FROM calc c
    ORDER BY c.event_date, c.sensor_reading_id, c._ingest_id DESC
    ON CONFLICT DO NOTHING
    RETURNING 1
)
INSERT INTO audit.load_reconciliation (target, staged_rows, loaded_rows, rejected_rows, duplicate_rows, unexplained_rows)
SELECT 'fact_sensor_reading', r.staged, (SELECT count(*) FROM ins), r.rejected, r.dup_in_batch + r.already_loaded,
       r.staged - (SELECT count(*) FROM ins) - r.rejected - r.dup_in_batch - r.already_loaded
FROM _recon r WHERE r.staged > 0;

DO $$
DECLARE u BIGINT;
BEGIN
    SELECT unexplained_rows INTO u FROM audit.load_reconciliation
    WHERE target = 'fact_sensor_reading' AND checked_at = now();
    IF u <> 0 THEN
        RAISE EXCEPTION 'fact_sensor_reading reconciliation failed: % rows unexplained', u;
    END IF;
END $$;

UPDATE audit.etl_watermark
SET last_ingest_id = COALESCE((SELECT max(_ingest_id) FROM _new), last_ingest_id), updated_at = now()
WHERE target = 'fact_sensor_reading';
