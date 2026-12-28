-- =====================================================================================
-- 13  PHASE 2 dimensions (SCD Type 1 = overwrite; junk dimensions = insert new combinations)
--   Small dimensions, so they are rebuilt from all staging rows on every run (idempotent):
--   plants (4), warehouses (6), storage zones (84), carriers (5), batches (~1 per order).
--   Order matters: plant -> warehouse -> zone (snowflake) -> batch (outrigger to plant).
-- =====================================================================================

-- ---------- dim_plant: IDs from both files, names / GLN only exist in the delivery file
INSERT INTO dwh.dim_plant (plant_id, plant_name, plant_gln, plant_region)
SELECT p.plant_id, d.origin_plant_name, d.origin_plant_gln,
       COALESCE(substring(d.origin_plant_name from 'Pharma (\w+) Plant'), 'Unknown')
FROM (SELECT plant_id FROM staging.v_manufacturing WHERE plant_id IS NOT NULL
      UNION SELECT origin_plant_id FROM staging.v_delivery WHERE origin_plant_id IS NOT NULL) p
LEFT JOIN LATERAL (SELECT origin_plant_name, origin_plant_gln FROM staging.v_delivery v
                   WHERE v.origin_plant_id = p.plant_id AND v.origin_plant_name IS NOT NULL
                   ORDER BY v._ingest_id DESC LIMIT 1) d ON TRUE
ON CONFLICT (plant_id) DO UPDATE
SET plant_name = COALESCE(EXCLUDED.plant_name, dwh.dim_plant.plant_name),
    plant_gln = COALESCE(EXCLUDED.plant_gln, dwh.dim_plant.plant_gln),
    plant_region = EXCLUDED.plant_region, updated_at = now();

-- ---------- dim_warehouse: name/GLN/capacity from snapshots, city/state from deliveries
INSERT INTO dwh.dim_warehouse (warehouse_id, warehouse_name, warehouse_gln, city, state, region, total_capacity_packs)
SELECT w.warehouse_id, w.warehouse_name, w.warehouse_gln, d.destination_city, d.destination_state,
       CASE d.destination_state
            WHEN 'PA' THEN 'Northeast' WHEN 'MA' THEN 'Northeast' WHEN 'NY' THEN 'Northeast'
            WHEN 'IL' THEN 'Midwest'   WHEN 'MI' THEN 'Midwest'   WHEN 'OH' THEN 'Midwest'
            WHEN 'TX' THEN 'South'     WHEN 'GA' THEN 'South'     WHEN 'FL' THEN 'South'
            WHEN 'CA' THEN 'West'      WHEN 'NV' THEN 'West'      ELSE 'Other' END,
       w.cap
FROM (SELECT DISTINCT ON (warehouse_id) warehouse_id, warehouse_name, warehouse_gln, warehouse_capacity_packs AS cap
      FROM staging.v_inventory WHERE warehouse_id IS NOT NULL
      ORDER BY warehouse_id, _ingest_id DESC) w
LEFT JOIN (SELECT DISTINCT ON (destination_warehouse_id) destination_warehouse_id, destination_city, destination_state
           FROM staging.v_delivery WHERE destination_warehouse_id IS NOT NULL
           ORDER BY destination_warehouse_id, _ingest_id DESC) d ON d.destination_warehouse_id = w.warehouse_id
ON CONFLICT (warehouse_id) DO UPDATE
SET warehouse_name = EXCLUDED.warehouse_name, warehouse_gln = EXCLUDED.warehouse_gln,
    city = COALESCE(EXCLUDED.city, dwh.dim_warehouse.city), state = COALESCE(EXCLUDED.state, dwh.dim_warehouse.state),
    region = EXCLUDED.region, total_capacity_packs = EXCLUDED.total_capacity_packs, updated_at = now();

-- ---------- dim_storage_zone (snowflaked to dim_warehouse)
INSERT INTO dwh.dim_storage_zone (storage_zone_id, warehouse_key, zone_type, storage_condition, temp_min_c, temp_max_c, is_refrigerated)
SELECT z.storage_zone_id, w.warehouse_key,
       split_part(z.storage_zone_id, '-', 2),
       z.storage_condition,
       substring(z.storage_condition from '^(\d+)')::numeric,
       substring(z.storage_condition from '-(\d+)')::numeric,
       substring(z.storage_condition from '-(\d+)')::numeric <= 8
FROM (SELECT DISTINCT ON (storage_zone_id) storage_zone_id, warehouse_id, storage_condition
      FROM staging.v_inventory WHERE storage_zone_id IS NOT NULL
      ORDER BY storage_zone_id, _ingest_id DESC) z
JOIN dwh.dim_warehouse w ON w.warehouse_id = z.warehouse_id
ON CONFLICT (storage_zone_id) DO UPDATE
SET warehouse_key = EXCLUDED.warehouse_key, zone_type = EXCLUDED.zone_type, storage_condition = EXCLUDED.storage_condition,
    temp_min_c = EXCLUDED.temp_min_c, temp_max_c = EXCLUDED.temp_max_c, is_refrigerated = EXCLUDED.is_refrigerated,
    is_sensor_only = FALSE, updated_at = now();

UPDATE dwh.dim_warehouse w
SET zone_count = z.n, is_cold_chain_hub = z.cold
FROM (SELECT warehouse_key, count(*) AS n, bool_or(is_refrigerated) AS cold
      FROM dwh.dim_storage_zone WHERE NOT COALESCE(is_sensor_only, FALSE) GROUP BY warehouse_key) z
WHERE z.warehouse_key = w.warehouse_key;

-- ---------- dim_batch (plant_key = outrigger to dim_plant)
INSERT INTO dwh.dim_batch (production_batch_id, manufacturing_order_id, plant_key, medicine_id, batch_status,
       quality_test_status, deviation_flag, deviation_category, manufacture_date, release_date, expiry_date,
       shelf_life_days, standard_batch_size_packs, cost_per_released_pack_usd)
SELECT DISTINCT ON (m.production_batch_id)
       m.production_batch_id, m.manufacturing_order_id, p.plant_key, m.medicine_id, m.batch_status,
       m.quality_test_status, m.deviation_flag, m.deviation_category, m.actual_completion_date, m.release_date,
       m.expiry_date, m.expiry_date - m.actual_completion_date, m.standard_batch_size_packs,
       m.cost_per_released_pack_usd
FROM staging.v_manufacturing m
LEFT JOIN dwh.dim_plant p ON p.plant_id = m.plant_id
WHERE m.production_batch_id IS NOT NULL AND m.expiry_date IS NOT NULL
ORDER BY m.production_batch_id, m._ingest_id DESC
ON CONFLICT (production_batch_id) DO UPDATE
SET batch_status = EXCLUDED.batch_status, quality_test_status = EXCLUDED.quality_test_status,
    deviation_flag = EXCLUDED.deviation_flag, deviation_category = EXCLUDED.deviation_category,
    cost_per_released_pack_usd = EXCLUDED.cost_per_released_pack_usd, updated_at = now();

-- ---------- dim_carrier
INSERT INTO dwh.dim_carrier (carrier_id, carrier_name, transport_mode, is_temperature_controlled)
SELECT DISTINCT ON (carrier_id) carrier_id, carrier_name, transport_mode, transport_mode ILIKE '%refrigerated%'
FROM staging.v_delivery WHERE carrier_id IS NOT NULL
ORDER BY carrier_id, _ingest_id DESC
ON CONFLICT (carrier_id) DO UPDATE
SET carrier_name = EXCLUDED.carrier_name, transport_mode = EXCLUDED.transport_mode,
    is_temperature_controlled = EXCLUDED.is_temperature_controlled, updated_at = now();

-- ---------- junk dimensions: every new combination gets a row
INSERT INTO dwh.dim_inventory_profile (inventory_status, warehouse_activity_status, stockout_flag, near_expiry_flag,
       fefo_compliance_flag, cycle_count_performed_flag)
SELECT DISTINCT inventory_status, activity_status, stockout_flag, near_expiry_flag, fefo_flag, cycle_count_flag
FROM staging.v_inventory
ON CONFLICT DO NOTHING;

INSERT INTO dwh.dim_production_profile (demand_signal_source, planning_run_type, manufacturing_priority, delay_reason)
SELECT DISTINCT demand_signal_source, planning_run_type, manufacturing_priority, delay_reason
FROM staging.v_manufacturing
ON CONFLICT DO NOTHING;

INSERT INTO dwh.dim_delivery_profile (on_time_flag, in_full_flag, otif_flag, delivery_exception_reason,
       cold_chain_required_flag, temperature_monitoring_required_flag)
SELECT DISTINCT COALESCE(on_time, FALSE), COALESCE(in_full, FALSE), COALESCE(otif, FALSE), exception_reason,
       cold_chain_required, temp_monitoring_required
FROM staging.v_delivery
ON CONFLICT DO NOTHING;
