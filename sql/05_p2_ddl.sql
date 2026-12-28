-- =====================================================================================
-- 05  PHASE 2 - Inventory, Expiry & Replenishment data mart: tables (idempotent)
--   Fact constellation: 3 facts that share the conformed dim_date and dim_medicine from
--   Phase 1, plus new dimensions (warehouse, storage zone, plant, batch, carrier, expiry band)
--   and 3 junk dimensions.
--     fact_inventory_snapshot   periodic snapshot   one warehouse lot per day (partitioned by month)
--     fact_manufacturing_batch  accumulating snapshot  one production order / batch
--     fact_inbound_delivery     transaction         one shipment line (plant -> warehouse)
-- =====================================================================================

-- ---------- dimensions ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dwh.dim_plant (
    plant_key     SERIAL PRIMARY KEY,
    plant_id      TEXT NOT NULL UNIQUE,
    plant_name    TEXT,
    plant_gln     TEXT,
    plant_region  TEXT,                         -- derived from the name (Central / West / ...)
    updated_at    TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dwh.dim_warehouse (
    warehouse_key        SERIAL PRIMARY KEY,
    warehouse_id         TEXT NOT NULL UNIQUE,
    warehouse_name       TEXT,
    warehouse_gln        TEXT,
    city                 TEXT,
    state                TEXT,
    region               TEXT,                  -- derived from the state (Northeast / Midwest / South / West)
    total_capacity_packs INT,
    is_cold_chain_hub    BOOLEAN DEFAULT FALSE, -- has refrigerated (2-8 C) zones
    zone_count           INT,
    updated_at           TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dwh.dim_storage_zone (             -- snowflaked to dim_warehouse
    storage_zone_key  SERIAL PRIMARY KEY,
    storage_zone_id   TEXT NOT NULL UNIQUE,
    warehouse_key     INT REFERENCES dwh.dim_warehouse(warehouse_key),
    zone_type         TEXT,                     -- AMB / COLD (from the zone ID)
    storage_condition TEXT,                     -- '15-25 C' / '2-8 C'
    temp_min_c        NUMERIC(4,1),
    temp_max_c        NUMERIC(4,1),
    is_refrigerated   BOOLEAN,
    updated_at        TIMESTAMPTZ DEFAULT now()
);
-- Phase 3: zones that only appear in the IoT data (sensor installed, no stock stored yet) are added too;
-- they are flagged so that Phase 2 measures (zone count, cold-chain hub) count only zones that hold stock.
ALTER TABLE dwh.dim_storage_zone ADD COLUMN IF NOT EXISTS is_sensor_only BOOLEAN DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS dwh.dim_batch (
    batch_key                  SERIAL PRIMARY KEY,
    production_batch_id        TEXT NOT NULL UNIQUE,
    manufacturing_order_id     TEXT,
    plant_key                  INT REFERENCES dwh.dim_plant(plant_key),   -- outrigger
    medicine_id                TEXT,
    batch_status               TEXT,
    quality_test_status        TEXT,
    deviation_flag             BOOLEAN,
    deviation_category         TEXT,
    manufacture_date           DATE,            -- actual completion date
    release_date               DATE,
    expiry_date                DATE,
    shelf_life_days            INT,             -- expiry - manufacture
    standard_batch_size_packs  INT,
    cost_per_released_pack_usd NUMERIC(10,4),
    updated_at                 TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dwh.dim_carrier (
    carrier_key               SERIAL PRIMARY KEY,
    carrier_id                TEXT NOT NULL UNIQUE,
    carrier_name              TEXT,
    transport_mode            TEXT,
    is_temperature_controlled BOOLEAN,
    updated_at                TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dwh.dim_expiry_band (            -- static banding dimension
    expiry_band_key SMALLINT PRIMARY KEY,
    band_label      TEXT NOT NULL,
    min_days        INT,
    max_days        INT,
    risk_level      TEXT,
    sort_order      SMALLINT
);
INSERT INTO dwh.dim_expiry_band VALUES
    (1, 'Expired',       -100000,      0, 'Expired',  1),
    (2, '1-30 days',           1,     30, 'Critical', 2),
    (3, '31-60 days',         31,     60, 'High',     3),
    (4, '61-90 days',         61,     90, 'Medium',   4),
    (5, '91-180 days',        91,    180, 'Low',      5),
    (6, 'Over 180 days',     181, 100000, 'None',     6)
ON CONFLICT (expiry_band_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dwh.dim_inventory_profile (       -- junk dimension
    inventory_profile_key      SERIAL PRIMARY KEY,
    inventory_status           TEXT NOT NULL,
    warehouse_activity_status  TEXT NOT NULL,
    stockout_flag              BOOLEAN NOT NULL,
    near_expiry_flag           BOOLEAN NOT NULL,
    fefo_compliance_flag       BOOLEAN NOT NULL,
    cycle_count_performed_flag BOOLEAN NOT NULL,
    UNIQUE (inventory_status, warehouse_activity_status, stockout_flag, near_expiry_flag,
            fefo_compliance_flag, cycle_count_performed_flag)
);

CREATE TABLE IF NOT EXISTS dwh.dim_production_profile (      -- junk dimension
    production_profile_key SERIAL PRIMARY KEY,
    demand_signal_source   TEXT NOT NULL,
    planning_run_type      TEXT NOT NULL,
    manufacturing_priority TEXT NOT NULL,
    delay_reason           TEXT NOT NULL,
    UNIQUE (demand_signal_source, planning_run_type, manufacturing_priority, delay_reason)
);

CREATE TABLE IF NOT EXISTS dwh.dim_delivery_profile (        -- junk dimension
    delivery_profile_key                SERIAL PRIMARY KEY,
    on_time_flag                        BOOLEAN NOT NULL,
    in_full_flag                        BOOLEAN NOT NULL,
    otif_flag                           BOOLEAN NOT NULL,
    delivery_exception_reason           TEXT NOT NULL,
    cold_chain_required_flag            BOOLEAN NOT NULL,
    temperature_monitoring_required_flag BOOLEAN NOT NULL,
    UNIQUE (on_time_flag, in_full_flag, otif_flag, delivery_exception_reason, cold_chain_required_flag,
            temperature_monitoring_required_flag)
);

-- ---------- fact: inventory snapshot (periodic snapshot, monthly partitions) -----------
CREATE TABLE IF NOT EXISTS dwh.fact_inventory_snapshot (
    snapshot_date               DATE NOT NULL,                  -- partition key
    warehouse_lot_id            TEXT NOT NULL,                  -- degenerate (grain: lot x day)
    snapshot_date_key           INT NOT NULL REFERENCES dwh.dim_date(date_key),
    expiry_date_key             INT REFERENCES dwh.dim_date(date_key),
    medicine_key                INT NOT NULL REFERENCES dwh.dim_medicine(medicine_key),
    warehouse_key               INT NOT NULL REFERENCES dwh.dim_warehouse(warehouse_key),
    storage_zone_key            INT NOT NULL REFERENCES dwh.dim_storage_zone(storage_zone_key),
    batch_key                   INT NOT NULL REFERENCES dwh.dim_batch(batch_key),
    inventory_profile_key       INT NOT NULL REFERENCES dwh.dim_inventory_profile(inventory_profile_key),
    expiry_band_key             SMALLINT NOT NULL REFERENCES dwh.dim_expiry_band(expiry_band_key),
    inventory_snapshot_id       TEXT,                           -- degenerate
    inbound_shipment_id         TEXT,                           -- degenerate (drill-across to deliveries)
    inbound_line_no             SMALLINT,
    opening_qty                 INT,
    received_qty                INT,
    putaway_qty                 INT,
    quarantine_qty              INT,
    available_qty               INT,
    reserved_qty                INT,
    picked_qty                  INT,
    shipped_qty                 INT,
    transfer_in_qty             INT,
    transfer_out_qty            INT,
    damaged_qty                 INT,
    expired_qty                 INT,
    adjustment_qty              INT,
    closing_qty                 INT,
    cycle_count_variance_qty    INT,
    days_to_expiry              INT,                            -- re-calculated: expiry - snapshot date
    dock_to_stock_hours         NUMERIC(6,1),
    picking_accuracy_pct        NUMERIC(5,2),
    allocated_bin_capacity_packs INT,
    bin_utilisation_pct         NUMERIC(7,2),
    unit_cost_usd               NUMERIC(10,4),
    inventory_value_usd         NUMERIC(14,2),                  -- closing x unit cost
    at_risk_value_usd           NUMERIC(14,2),                  -- value expiring within 90 days
    stockout_ind                SMALLINT,
    fefo_compliant_ind          SMALLINT,
    picked_day_ind              SMALLINT,
    ingest_id                   BIGINT,
    loaded_at                   TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (snapshot_date, warehouse_lot_id)
) PARTITION BY RANGE (snapshot_date);

CREATE OR REPLACE FUNCTION dwh.ensure_inventory_partitions(from_date DATE, to_date DATE)
RETURNS INT LANGUAGE plpgsql AS $$
DECLARE m DATE; n INT := 0; part TEXT;
BEGIN
    IF from_date IS NULL OR to_date IS NULL THEN RETURN 0; END IF;
    m := date_trunc('month', from_date)::date;
    WHILE m <= to_date LOOP
        part := 'fact_inventory_snapshot_' || to_char(m, 'YYYYMM');
        IF to_regclass('dwh.' || part) IS NULL THEN
            EXECUTE format('CREATE TABLE dwh.%I PARTITION OF dwh.fact_inventory_snapshot FOR VALUES FROM (%L) TO (%L)',
                           part, m, (m + INTERVAL '1 month')::date);
            n := n + 1;
        END IF;
        m := (m + INTERVAL '1 month')::date;
    END LOOP;
    RETURN n;
END $$;

-- ---------- fact: manufacturing batch (accumulating snapshot) --------------------------
CREATE TABLE IF NOT EXISTS dwh.fact_manufacturing_batch (
    manufacturing_order_id       TEXT PRIMARY KEY,               -- degenerate
    medicine_key                 INT NOT NULL REFERENCES dwh.dim_medicine(medicine_key),
    plant_key                    INT NOT NULL REFERENCES dwh.dim_plant(plant_key),
    batch_key                    INT NOT NULL REFERENCES dwh.dim_batch(batch_key),
    production_profile_key       INT NOT NULL REFERENCES dwh.dim_production_profile(production_profile_key),
    order_date_key               INT REFERENCES dwh.dim_date(date_key),
    planned_start_date_key       INT REFERENCES dwh.dim_date(date_key),
    planned_completion_date_key  INT REFERENCES dwh.dim_date(date_key),
    actual_start_date_key        INT REFERENCES dwh.dim_date(date_key),
    actual_completion_date_key   INT REFERENCES dwh.dim_date(date_key),
    quality_sample_date_key      INT REFERENCES dwh.dim_date(date_key),
    release_date_key             INT REFERENCES dwh.dim_date(date_key),
    expiry_date_key              INT REFERENCES dwh.dim_date(date_key),
    order_date                   DATE,
    release_date                 DATE,
    planned_qty                  INT,
    actual_qty                   INT,
    rejected_qty                 INT,
    released_qty                 INT,
    yield_pct                    NUMERIC(5,2),
    standard_batch_size_packs    INT,
    lead_time_days               SMALLINT,
    setup_hours                  NUMERIC(6,1),
    run_hours                    NUMERIC(6,1),
    downtime_hours               NUMERIC(6,1),
    delay_days                   SMALLINT,
    completion_delay_days        SMALLINT,                       -- actual - planned completion
    order_to_release_days        SMALLINT,                       -- replenishment lead time
    labor_cost_usd               NUMERIC(12,2),
    material_cost_usd            NUMERIC(12,2),
    overhead_cost_usd            NUMERIC(12,2),
    total_cost_usd               NUMERIC(12,2),
    cost_per_released_pack_usd   NUMERIC(10,4),
    ingest_id                    BIGINT,
    loaded_at                    TIMESTAMPTZ DEFAULT now()
);

-- ---------- fact: inbound delivery (transaction) ---------------------------------------
CREATE TABLE IF NOT EXISTS dwh.fact_inbound_delivery (
    shipment_id                  TEXT NOT NULL,                  -- degenerate
    shipment_line_no             SMALLINT NOT NULL,              -- degenerate
    medicine_key                 INT NOT NULL REFERENCES dwh.dim_medicine(medicine_key),
    batch_key                    INT NOT NULL REFERENCES dwh.dim_batch(batch_key),
    origin_plant_key             INT NOT NULL REFERENCES dwh.dim_plant(plant_key),
    destination_warehouse_key    INT NOT NULL REFERENCES dwh.dim_warehouse(warehouse_key),
    carrier_key                  INT NOT NULL REFERENCES dwh.dim_carrier(carrier_key),
    delivery_profile_key         INT NOT NULL REFERENCES dwh.dim_delivery_profile(delivery_profile_key),
    dispatch_date_key            INT REFERENCES dwh.dim_date(date_key),
    promised_date_key            INT REFERENCES dwh.dim_date(date_key),
    delivery_date_key            INT REFERENCES dwh.dim_date(date_key),
    dispatch_date                DATE,
    delivery_date                DATE,
    sscc18                       TEXT,                           -- degenerate (traceability)
    seal_number                  TEXT,                           -- degenerate
    shipped_qty                  INT,
    received_qty                 INT,
    damaged_qty                  INT,
    short_qty                    INT,
    distance_miles               INT,
    transit_hours                SMALLINT,
    delivery_delay_days          SMALLINT,                       -- actual - promised
    freight_cost_usd             NUMERIC(10,2),
    freight_cost_per_pack_usd    NUMERIC(8,4),
    on_time_ind                  SMALLINT,
    in_full_ind                  SMALLINT,
    otif_ind                     SMALLINT,
    remaining_shelf_life_pct_at_receipt NUMERIC(5,2),
    ingest_id                    BIGINT,
    loaded_at                    TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (shipment_id, shipment_line_no)
);

-- ---------- incremental-load watermarks for the 3 new facts ---------------------------
INSERT INTO audit.etl_watermark(target) VALUES
    ('fact_inventory_snapshot'), ('fact_manufacturing_batch'), ('fact_inbound_delivery')
ON CONFLICT DO NOTHING;
