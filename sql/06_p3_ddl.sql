-- =====================================================================================
-- 06  PHASE 3 - End-to-End Traceability & Cold Chain Performance data mart (idempotent)
--   Joins the fact constellation: shares dim_date, dim_medicine (Phase 1) and dim_warehouse,
--   dim_storage_zone, dim_carrier, dim_plant, dim_batch (Phase 2), and adds:
--     dim_device          one IoT logger (24 warehouse-zone loggers + one GPS logger per shipment)
--     dim_shipment        one truck trip (plant -> warehouse); plays the "vehicle" role, because the
--                         source data has no vehicle ID - a shipment's logger travels with the load
--     dim_alert_profile   junk dimension: alert severity, reading quality, late arrival, door open
--   Facts:
--     fact_sensor_reading         transaction    one sensor reading (partitioned by month)
--     fact_thermal_exposure_hourly aggregate      one logger per hour (thermal exposure summary)
--     fact_shipment_cold_chain    accumulating   one shipment: cold-chain record + OTIF + freight cost
-- =====================================================================================

-- ---------- dimensions ----------------------------------------------------------------
-- zones that have a sensor but no stock yet are added to the shared zone dimension, flagged
ALTER TABLE dwh.dim_storage_zone ADD COLUMN IF NOT EXISTS is_sensor_only BOOLEAN DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS dwh.dim_shipment (
    shipment_key              SERIAL PRIMARY KEY,
    shipment_id               TEXT NOT NULL UNIQUE,
    sscc18                    TEXT,                  -- GS1 serial shipping container code (pallet label)
    carrier_key               INT REFERENCES dwh.dim_carrier(carrier_key),
    origin_plant_key          INT REFERENCES dwh.dim_plant(plant_key),
    destination_warehouse_key INT REFERENCES dwh.dim_warehouse(warehouse_key),
    transport_mode            TEXT,
    cold_chain_required       BOOLEAN,
    temp_monitoring_required  BOOLEAN,
    dispatch_date             DATE,
    promised_date             DATE,
    delivery_date             DATE,
    transit_hours             NUMERIC(8,1),
    distance_miles            NUMERIC(10,1),
    line_count                INT,
    medicine_count            INT,
    allowed_min_c             NUMERIC(5,1),          -- strictest range of the medicines on board
    allowed_max_c             NUMERIC(5,1),
    temperature_profile       TEXT,                  -- 'Cold chain (2-8 C)' / 'Ambient (15-25 C)'
    is_inferred               BOOLEAN DEFAULT FALSE, -- late-arriving: readings came before the delivery record
    updated_at                TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dwh.dim_device (
    device_key           SERIAL PRIMARY KEY,
    device_id            TEXT NOT NULL UNIQUE,
    device_type          TEXT,                       -- Temperature-humidity logger / Multi-sensor GPS logger
    asset_type           TEXT,                       -- WarehouseZone / Shipment
    source_stream        TEXT,                       -- MQTT topic
    warehouse_key        INT REFERENCES dwh.dim_warehouse(warehouse_key),
    storage_zone_key     INT REFERENCES dwh.dim_storage_zone(storage_zone_key),
    shipment_key         INT REFERENCES dwh.dim_shipment(shipment_key),
    configured_min_c     NUMERIC(5,1),               -- thresholds set on the logger
    configured_max_c     NUMERIC(5,1),
    configured_max_humidity_pct NUMERIC(5,1),
    reading_interval_min INT,                        -- minutes between readings, measured from the logger's own readings
                                                     -- (warehouse loggers 180; truck loggers 30 or 60)
    first_reading_at     TIMESTAMPTZ,
    last_reading_at      TIMESTAMPTZ,
    updated_at           TIMESTAMPTZ DEFAULT now()
);

ALTER TABLE dwh.dim_device ADD COLUMN IF NOT EXISTS interval_measured BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS dwh.dim_alert_profile (                       -- junk dimension
    alert_profile_key SERIAL PRIMARY KEY,
    alert_severity    TEXT NOT NULL,                 -- Normal / Warning / Critical (as sent by the logger)
    reading_quality   TEXT NOT NULL,                 -- Valid / Suspect
    late_arrival_flag BOOLEAN NOT NULL,
    door_open_flag    BOOLEAN NOT NULL,
    UNIQUE (alert_severity, reading_quality, late_arrival_flag, door_open_flag)
);

-- ---------- fact: one sensor reading (transaction, partitioned by month) ------------------
CREATE TABLE IF NOT EXISTS dwh.fact_sensor_reading (
    event_date            DATE NOT NULL,
    sensor_reading_id     TEXT NOT NULL,             -- degenerate
    event_ts              TIMESTAMPTZ NOT NULL,
    event_date_key        INT NOT NULL REFERENCES dwh.dim_date(date_key),
    event_hour            SMALLINT NOT NULL,
    device_key            INT NOT NULL REFERENCES dwh.dim_device(device_key),
    alert_profile_key     INT NOT NULL REFERENCES dwh.dim_alert_profile(alert_profile_key),
    warehouse_key         INT REFERENCES dwh.dim_warehouse(warehouse_key),      -- warehouse loggers
    storage_zone_key      INT REFERENCES dwh.dim_storage_zone(storage_zone_key),
    shipment_key          INT REFERENCES dwh.dim_shipment(shipment_key),        -- shipment loggers
    carrier_key           INT REFERENCES dwh.dim_carrier(carrier_key),
    event_sequence_no     INT,
    temperature_c         NUMERIC(6,2),
    humidity_pct          NUMERIC(6,2),
    shock_g               NUMERIC(6,3),
    battery_pct           NUMERIC(5,1),
    signal_dbm            NUMERIC(6,1),
    latitude              NUMERIC(9,6),
    longitude             NUMERIC(9,6),
    data_latency_s        INT,
    allowed_min_c         NUMERIC(5,1),              -- from the medicines' allowed range (dynamic validation)
    allowed_max_c         NUMERIC(5,1),
    max_humidity_pct      NUMERIC(5,1),
    degrees_outside       NUMERIC(6,2),              -- how far outside the allowed range (0 = inside)
    temp_excursion_ind    SMALLINT,                  -- 0/1: outside the medicines' allowed range
    temp_high_ind         SMALLINT,
    temp_low_ind          SMALLINT,
    humidity_excursion_ind SMALLINT,
    shock_event_ind       SMALLINT,                  -- shock >= 2.5 g
    critical_ind          SMALLINT,                  -- >= 3 C outside the range or shock >= 3.5 g
    door_open_ind         SMALLINT,
    late_arrival_ind      SMALLINT,
    config_mismatch_ind   SMALLINT,                  -- logger thresholds differ from the medicines' range
    source_flag_mismatch_ind SMALLINT,               -- logger's own breach flag disagrees with our check
    exposure_minutes      NUMERIC(8,1),              -- minutes counted as out of range (interval if excursion)
    ingest_id             BIGINT,
    loaded_at             TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (event_date, sensor_reading_id)
) PARTITION BY RANGE (event_date);

CREATE OR REPLACE FUNCTION dwh.ensure_sensor_partitions(from_date DATE, to_date DATE)
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE m DATE; n INT := 0; part TEXT;
BEGIN
    IF from_date IS NULL OR to_date IS NULL THEN RETURN 0; END IF;
    m := date_trunc('month', from_date)::date;
    WHILE m <= to_date LOOP
        part := 'fact_sensor_reading_' || to_char(m, 'YYYYMM');
        IF to_regclass('dwh.' || part) IS NULL THEN
            EXECUTE format('CREATE TABLE dwh.%I PARTITION OF dwh.fact_sensor_reading FOR VALUES FROM (%L) TO (%L)',
                           part, m, (m + INTERVAL '1 month')::date);
            n := n + 1;
        END IF;
        m := (m + INTERVAL '1 month')::date;
    END LOOP;
    RETURN n;
END $$;

-- ---------- fact: hourly thermal exposure (aggregate of the readings) ---------------------
CREATE TABLE IF NOT EXISTS dwh.fact_thermal_exposure_hourly (
    hour_start           TIMESTAMPTZ NOT NULL,
    device_key           INT NOT NULL REFERENCES dwh.dim_device(device_key),
    date_key             INT NOT NULL REFERENCES dwh.dim_date(date_key),
    hour_of_day          SMALLINT NOT NULL,
    warehouse_key        INT REFERENCES dwh.dim_warehouse(warehouse_key),
    storage_zone_key     INT REFERENCES dwh.dim_storage_zone(storage_zone_key),
    shipment_key         INT REFERENCES dwh.dim_shipment(shipment_key),
    carrier_key          INT REFERENCES dwh.dim_carrier(carrier_key),
    readings             INT,
    min_temp_c           NUMERIC(6,2),
    avg_temp_c           NUMERIC(6,2),
    max_temp_c           NUMERIC(6,2),
    avg_humidity_pct     NUMERIC(6,2),
    max_humidity_pct     NUMERIC(6,2),
    excursion_readings   INT,
    high_readings        INT,
    low_readings         INT,
    humidity_excursions  INT,
    shock_events         INT,
    critical_readings    INT,
    door_open_readings   INT,
    exposure_minutes     NUMERIC(8,1),               -- time out of the allowed range
    degree_minutes       NUMERIC(10,1),              -- degrees outside x minutes (size AND length of an excursion)
    max_degrees_outside  NUMERIC(6,2),
    refreshed_at         TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (hour_start, device_key)
);

-- ---------- fact: one shipment's cold-chain record + delivery performance + freight -------
CREATE TABLE IF NOT EXISTS dwh.fact_shipment_cold_chain (
    shipment_key              INT PRIMARY KEY REFERENCES dwh.dim_shipment(shipment_key),
    shipment_id               TEXT NOT NULL,         -- degenerate
    carrier_key               INT REFERENCES dwh.dim_carrier(carrier_key),
    origin_plant_key          INT REFERENCES dwh.dim_plant(plant_key),
    destination_warehouse_key INT REFERENCES dwh.dim_warehouse(warehouse_key),
    dispatch_date_key         INT REFERENCES dwh.dim_date(date_key),
    promised_date_key         INT REFERENCES dwh.dim_date(date_key),
    delivery_date_key         INT REFERENCES dwh.dim_date(date_key),
    delivery_date             DATE,
    line_count                INT,
    shipped_qty               INT,
    received_qty              INT,
    damaged_qty               INT,
    short_qty                 INT,
    distance_miles            NUMERIC(10,1),
    transit_hours             NUMERIC(8,1),
    delivery_delay_days       INT,
    freight_cost_usd          NUMERIC(12,2),
    freight_cost_per_pack_usd NUMERIC(10,4),
    freight_cost_per_mile_usd NUMERIC(10,4),
    on_time_ind               SMALLINT,
    in_full_ind               SMALLINT,
    otif_ind                  SMALLINT,
    readings                  INT,
    expected_readings         INT,                   -- transit minutes / logger interval (+1)
    monitoring_coverage_pct   NUMERIC(6,2),
    excursion_readings        INT,
    critical_readings         INT,
    exposure_minutes          NUMERIC(8,1),
    degree_minutes            NUMERIC(10,1),
    min_temp_c                NUMERIC(6,2),
    avg_temp_c                NUMERIC(6,2),
    max_temp_c                NUMERIC(6,2),
    max_shock_g               NUMERIC(6,3),
    late_upload_readings      INT,
    cold_chain_intact_ind     SMALLINT,              -- monitored and no reading outside the allowed range
    refreshed_at              TIMESTAMPTZ DEFAULT now()
);

INSERT INTO audit.etl_watermark(target) VALUES ('fact_sensor_reading') ON CONFLICT DO NOTHING;
