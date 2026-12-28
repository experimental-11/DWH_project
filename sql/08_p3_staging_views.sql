-- =====================================================================================
-- 08  PHASE 3 - cleaned view over the raw IoT readings (staging.iot_readings, all text)
--   Safe casts: a value that cannot be read becomes NULL instead of failing the load.
--   Timestamps arrive as UTC ('2025-12-31T23:30:00Z').
-- =====================================================================================
CREATE OR REPLACE VIEW staging.v_iot AS
SELECT
    _ingest_id,
    NULLIF(btrim(sensor_reading_id), '')                          AS sensor_reading_id,
    NULLIF(btrim(device_id), '')                                  AS device_id,
    NULLIF(btrim(device_type), '')                                AS device_type,
    NULLIF(btrim(asset_type), '')                                 AS asset_type,
    NULLIF(btrim(shipment_id), '')                                AS shipment_id,
    NULLIF(btrim(sscc18), '')                                     AS sscc18,
    NULLIF(btrim(warehouse_id), '')                               AS warehouse_id,
    NULLIF(btrim(storage_zone_id), '')                            AS storage_zone_id,
    audit.try_timestamp(event_timestamp_utc) AT TIME ZONE 'UTC'   AS event_ts,
    audit.try_timestamp(ingestion_timestamp_utc) AT TIME ZONE 'UTC' AS ingestion_ts,
    audit.try_int(event_sequence_number)                          AS event_sequence_no,
    audit.try_numeric(temperature_c)                              AS temperature_c,
    audit.try_numeric(relative_humidity_pct)                      AS humidity_pct,
    audit.try_numeric(latitude)                                   AS latitude,
    audit.try_numeric(longitude)                                  AS longitude,
    COALESCE(upper(btrim(door_open_flag)) = 'Y', FALSE)           AS door_open,
    audit.try_numeric(shock_g)                                    AS shock_g,
    audit.try_numeric(battery_level_pct)                          AS battery_pct,
    audit.try_numeric(signal_strength_dbm)                        AS signal_dbm,
    audit.try_numeric(storage_min_temp_c)                         AS configured_min_c,
    audit.try_numeric(storage_max_temp_c)                         AS configured_max_c,
    audit.try_numeric(max_humidity_pct)                           AS configured_max_humidity_pct,
    COALESCE(upper(btrim(temperature_breach_flag)) = 'Y', FALSE)  AS src_temp_breach,
    COALESCE(upper(btrim(humidity_breach_flag)) = 'Y', FALSE)     AS src_humidity_breach,
    COALESCE(NULLIF(btrim(alert_severity), ''), 'Unknown')        AS alert_severity,
    COALESCE(NULLIF(btrim(reading_quality), ''), 'Unknown')       AS reading_quality,
    audit.try_int(data_latency_seconds)                           AS data_latency_s,
    COALESCE(upper(btrim(late_arrival_flag)) = 'Y', FALSE)        AS late_arrival,
    NULLIF(btrim(source_stream), '')                              AS source_stream
FROM staging.iot_readings;
