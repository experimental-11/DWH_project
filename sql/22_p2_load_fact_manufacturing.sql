-- =====================================================================================
-- 22  fact_manufacturing_batch  -  accumulating snapshot (one row per production order)
--   Incremental (watermark). Validation: order / batch / medicine IDs present, order and
--   release dates valid, expiry after completion, no negative quantities, released <= actual.
--   Accumulating snapshot: if an order arrives again with new milestone dates, the row is
--   UPDATED (milestones filled in), not duplicated.
--   Reconciliation: staged = loaded + rejected + duplicates, otherwise the load fails.
-- =====================================================================================
CREATE TEMP TABLE _new ON COMMIT DROP AS
SELECT v.*,
       CASE
         WHEN v.manufacturing_order_id IS NULL                      THEN 'null manufacturing order id'
         WHEN v.production_batch_id IS NULL                         THEN 'null batch id'
         WHEN v.medicine_id IS NULL                                 THEN 'null medicine id'
         WHEN v.order_date IS NULL OR v.release_date IS NULL        THEN 'invalid or missing order/release date'
         WHEN v.order_date NOT BETWEEN DATE '2020-01-01' AND DATE '2030-12-31' THEN 'date outside calendar'
         WHEN v.expiry_date IS NULL OR v.expiry_date <= v.actual_completion_date THEN 'expiry date missing or not after manufacture'
         WHEN least(v.planned_qty, v.actual_qty, v.rejected_qty, v.released_qty) < 0 THEN 'negative quantity'
         WHEN v.released_qty > v.actual_qty                         THEN 'released more than produced'
       END AS reject_reason
FROM staging.v_manufacturing v
WHERE v._ingest_id > (SELECT last_ingest_id FROM audit.etl_watermark WHERE target = 'fact_manufacturing_batch');

CREATE TEMP TABLE _keyed ON COMMIT DROP AS
SELECT n.*, m.medicine_key, p.plant_key, b.batch_key, pp.production_profile_key
FROM _new n
LEFT JOIN dwh.dim_medicine m ON m.medicine_id = n.medicine_id AND n.order_date BETWEEN m.valid_from AND m.valid_to
LEFT JOIN dwh.dim_plant p    ON p.plant_id = n.plant_id
LEFT JOIN dwh.dim_batch b    ON b.production_batch_id = n.production_batch_id
LEFT JOIN dwh.dim_production_profile pp
  ON pp.demand_signal_source = n.demand_signal_source AND pp.planning_run_type = n.planning_run_type
 AND pp.manufacturing_priority = n.manufacturing_priority AND pp.delay_reason = n.delay_reason;

UPDATE _keyed
SET reject_reason = CASE WHEN medicine_key IS NULL THEN 'no dim_medicine version valid on the order date'
                         WHEN plant_key IS NULL    THEN 'no dim_plant row'
                         WHEN batch_key IS NULL    THEN 'no dim_batch row'
                         ELSE 'no dim_production_profile row' END
WHERE reject_reason IS NULL
  AND (medicine_key IS NULL OR plant_key IS NULL OR batch_key IS NULL OR production_profile_key IS NULL);

INSERT INTO audit.rejected_rows (source_table, record_id, reject_reason, raw_row, ingest_id)
SELECT 'staging.manufacturing', k.manufacturing_order_id, k.reject_reason, to_jsonb(k), k._ingest_id
FROM _keyed k WHERE k.reject_reason IS NOT NULL;

CREATE TEMP TABLE _recon ON COMMIT DROP AS
SELECT count(*)                                                                    AS staged,
       count(*) FILTER (WHERE reject_reason IS NOT NULL)                           AS rejected,
       count(*) FILTER (WHERE reject_reason IS NULL)
         - count(DISTINCT manufacturing_order_id) FILTER (WHERE reject_reason IS NULL) AS dup_in_batch
FROM _keyed;

WITH ins AS (
    INSERT INTO dwh.fact_manufacturing_batch (manufacturing_order_id, medicine_key, plant_key, batch_key,
           production_profile_key, order_date_key, planned_start_date_key, planned_completion_date_key,
           actual_start_date_key, actual_completion_date_key, quality_sample_date_key, release_date_key,
           expiry_date_key, order_date, release_date, planned_qty, actual_qty, rejected_qty, released_qty,
           yield_pct, standard_batch_size_packs, lead_time_days, setup_hours, run_hours, downtime_hours,
           delay_days, completion_delay_days, order_to_release_days, labor_cost_usd, material_cost_usd,
           overhead_cost_usd, total_cost_usd, cost_per_released_pack_usd, ingest_id)
    SELECT DISTINCT ON (k.manufacturing_order_id)
           k.manufacturing_order_id, k.medicine_key, k.plant_key, k.batch_key, k.production_profile_key,
           to_char(k.order_date, 'YYYYMMDD')::int, to_char(k.planned_start_date, 'YYYYMMDD')::int,
           to_char(k.planned_completion_date, 'YYYYMMDD')::int, to_char(k.actual_start_date, 'YYYYMMDD')::int,
           to_char(k.actual_completion_date, 'YYYYMMDD')::int, to_char(k.quality_sample_date, 'YYYYMMDD')::int,
           to_char(k.release_date, 'YYYYMMDD')::int, to_char(k.expiry_date, 'YYYYMMDD')::int,
           k.order_date, k.release_date, k.planned_qty, k.actual_qty, k.rejected_qty, k.released_qty,
           round(100.0 * k.released_qty / NULLIF(k.actual_qty, 0), 2),           -- re-calculated yield
           k.standard_batch_size_packs, k.lead_time_days, k.setup_hours, k.run_hours, k.downtime_hours,
           k.delay_days, k.actual_completion_date - k.planned_completion_date, k.release_date - k.order_date,
           k.labor_cost_usd, k.material_cost_usd, k.overhead_cost_usd, k.total_cost_usd, k.cost_per_released_pack_usd,
           k._ingest_id
    FROM _keyed k
    WHERE k.reject_reason IS NULL
    ORDER BY k.manufacturing_order_id, k._ingest_id DESC
    ON CONFLICT (manufacturing_order_id) DO UPDATE                                  -- accumulating snapshot
    SET actual_start_date_key = EXCLUDED.actual_start_date_key, actual_completion_date_key = EXCLUDED.actual_completion_date_key,
        quality_sample_date_key = EXCLUDED.quality_sample_date_key, release_date_key = EXCLUDED.release_date_key,
        release_date = EXCLUDED.release_date, actual_qty = EXCLUDED.actual_qty, rejected_qty = EXCLUDED.rejected_qty,
        released_qty = EXCLUDED.released_qty, yield_pct = EXCLUDED.yield_pct, delay_days = EXCLUDED.delay_days,
        completion_delay_days = EXCLUDED.completion_delay_days, order_to_release_days = EXCLUDED.order_to_release_days,
        total_cost_usd = EXCLUDED.total_cost_usd, cost_per_released_pack_usd = EXCLUDED.cost_per_released_pack_usd,
        ingest_id = EXCLUDED.ingest_id, loaded_at = now()
    RETURNING 1
)
INSERT INTO audit.load_reconciliation (target, staged_rows, loaded_rows, rejected_rows, duplicate_rows, unexplained_rows)
SELECT 'fact_manufacturing_batch', r.staged, (SELECT count(*) FROM ins), r.rejected, r.dup_in_batch,
       r.staged - (SELECT count(*) FROM ins) - r.rejected - r.dup_in_batch
FROM _recon r WHERE r.staged > 0;

DO $$
DECLARE u BIGINT;
BEGIN
    SELECT unexplained_rows INTO u FROM audit.load_reconciliation
    WHERE target = 'fact_manufacturing_batch' AND checked_at = now();
    IF u <> 0 THEN
        RAISE EXCEPTION 'fact_manufacturing_batch reconciliation failed: % rows unexplained', u;
    END IF;
END $$;

UPDATE audit.etl_watermark
SET last_ingest_id = COALESCE((SELECT max(_ingest_id) FROM _new), last_ingest_id), updated_at = now()
WHERE target = 'fact_manufacturing_batch';
ANALYZE dwh.fact_manufacturing_batch;
