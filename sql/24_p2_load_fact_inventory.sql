-- =====================================================================================
-- 24  fact_inventory_snapshot  -  periodic snapshot (one warehouse lot per day)
--   Incremental (watermark), monthly partitions created on demand.
--   Validation:
--     * snapshot id, lot id, date present and inside the calendar
--     * no negative quantities (adjustments / count variances may be negative)
--     * stock balance: opening + received + transfer in - shipped - transfer out - damaged
--       - expired + adjustment = closing
--     * available = closing - quarantine - reserved
--     * the lot's batch exists and its expiry date matches the batch expiry date
--   days_to_expiry is RE-CALCULATED from the batch expiry date (the source value is only checked).
--   Derived: expiry band, unit cost (batch cost per pack), inventory value, at-risk value
--   (expiring within 90 days), bin utilisation, 0/1 indicators for rates.
--   Reconciliation: staged = loaded + rejected + duplicates, otherwise the load fails.
-- =====================================================================================
CREATE TEMP TABLE _new ON COMMIT DROP AS
SELECT v.*,
       CASE
         WHEN v.inventory_snapshot_id IS NULL OR v.warehouse_lot_id IS NULL THEN 'null snapshot or lot id'
         WHEN v.snapshot_date IS NULL                                  THEN 'invalid or missing snapshot date'
         WHEN v.snapshot_date NOT BETWEEN DATE '2020-01-01' AND DATE '2030-12-31' THEN 'date outside calendar'
         WHEN v.medicine_id IS NULL OR v.production_batch_id IS NULL   THEN 'null medicine or batch id'
         WHEN least(v.opening_qty, v.received_qty, v.quarantine_qty, v.available_qty, v.reserved_qty, v.picked_qty,
                    v.shipped_qty, v.transfer_in_qty, v.transfer_out_qty, v.damaged_qty, v.expired_qty, v.closing_qty) < 0
                                                                       THEN 'negative quantity'
         WHEN v.opening_qty + v.received_qty + v.transfer_in_qty - v.shipped_qty - v.transfer_out_qty
              - v.damaged_qty - v.expired_qty + v.adjustment_qty <> v.closing_qty THEN 'stock balance does not add up'
         WHEN v.closing_qty - v.quarantine_qty - v.reserved_qty <> v.available_qty THEN 'available <> closing - quarantine - reserved'
       END AS reject_reason
FROM staging.v_inventory v
WHERE v._ingest_id > (SELECT last_ingest_id FROM audit.etl_watermark WHERE target = 'fact_inventory_snapshot');

CREATE TEMP TABLE _keyed ON COMMIT DROP AS
SELECT n.*, m.medicine_key, w.warehouse_key, z.storage_zone_key, b.batch_key, b.expiry_date AS batch_expiry,
       COALESCE(b.cost_per_released_pack_usd, m.unit_cost) AS unit_cost, ip.inventory_profile_key,
       GREATEST(b.expiry_date - n.snapshot_date, 0) AS days_to_expiry
FROM _new n
LEFT JOIN dwh.dim_medicine m     ON m.medicine_id = n.medicine_id AND n.snapshot_date BETWEEN m.valid_from AND m.valid_to
LEFT JOIN dwh.dim_warehouse w    ON w.warehouse_id = n.warehouse_id
LEFT JOIN dwh.dim_storage_zone z ON z.storage_zone_id = n.storage_zone_id
LEFT JOIN dwh.dim_batch b        ON b.production_batch_id = n.production_batch_id
LEFT JOIN dwh.dim_inventory_profile ip
  ON ip.inventory_status = n.inventory_status AND ip.warehouse_activity_status = n.activity_status
 AND ip.stockout_flag = n.stockout_flag AND ip.near_expiry_flag = n.near_expiry_flag
 AND ip.fefo_compliance_flag = n.fefo_flag AND ip.cycle_count_performed_flag = n.cycle_count_flag;

UPDATE _keyed
SET reject_reason = CASE WHEN batch_key IS NULL         THEN 'no dim_batch row'
                         WHEN expiry_date IS DISTINCT FROM batch_expiry THEN 'expiry date does not match the batch'
                         WHEN medicine_key IS NULL      THEN 'no dim_medicine version valid on the snapshot date'
                         WHEN warehouse_key IS NULL     THEN 'no dim_warehouse row'
                         WHEN storage_zone_key IS NULL  THEN 'no dim_storage_zone row'
                         ELSE 'no dim_inventory_profile row' END
WHERE reject_reason IS NULL
  AND (batch_key IS NULL OR expiry_date IS DISTINCT FROM batch_expiry OR medicine_key IS NULL OR warehouse_key IS NULL
       OR storage_zone_key IS NULL OR inventory_profile_key IS NULL);

INSERT INTO audit.rejected_rows (source_table, record_id, reject_reason, raw_row, ingest_id)
SELECT 'staging.warehouse_inventory', k.inventory_snapshot_id, k.reject_reason, to_jsonb(k), k._ingest_id
FROM _keyed k WHERE k.reject_reason IS NOT NULL;

SELECT dwh.ensure_inventory_partitions(min(snapshot_date), max(snapshot_date))
FROM _keyed WHERE reject_reason IS NULL;

CREATE TEMP TABLE _recon ON COMMIT DROP AS
SELECT count(*)                                                        AS staged,
       count(*) FILTER (WHERE reject_reason IS NOT NULL)               AS rejected,
       count(*) FILTER (WHERE reject_reason IS NULL)
         - count(DISTINCT (snapshot_date, warehouse_lot_id)) FILTER (WHERE reject_reason IS NULL) AS dup_in_batch,
       (SELECT count(DISTINCT (k.snapshot_date, k.warehouse_lot_id)) FROM _keyed k
         WHERE k.reject_reason IS NULL AND EXISTS (SELECT 1 FROM dwh.fact_inventory_snapshot f
               WHERE f.snapshot_date = k.snapshot_date AND f.warehouse_lot_id = k.warehouse_lot_id)) AS already_loaded
FROM _keyed;

WITH ins AS (
    INSERT INTO dwh.fact_inventory_snapshot (snapshot_date, warehouse_lot_id, snapshot_date_key, expiry_date_key,
           medicine_key, warehouse_key, storage_zone_key, batch_key, inventory_profile_key, expiry_band_key,
           inventory_snapshot_id, inbound_shipment_id, inbound_line_no, opening_qty, received_qty, putaway_qty,
           quarantine_qty, available_qty, reserved_qty, picked_qty, shipped_qty, transfer_in_qty, transfer_out_qty,
           damaged_qty, expired_qty, adjustment_qty, closing_qty, cycle_count_variance_qty, days_to_expiry,
           dock_to_stock_hours, picking_accuracy_pct, allocated_bin_capacity_packs, bin_utilisation_pct,
           unit_cost_usd, inventory_value_usd, at_risk_value_usd, stockout_ind, fefo_compliant_ind, picked_day_ind,
           ingest_id)
    SELECT DISTINCT ON (k.snapshot_date, k.warehouse_lot_id)
           k.snapshot_date, k.warehouse_lot_id, to_char(k.snapshot_date, 'YYYYMMDD')::int,
           to_char(k.expiry_date, 'YYYYMMDD')::int, k.medicine_key, k.warehouse_key, k.storage_zone_key, k.batch_key,
           k.inventory_profile_key,
           (SELECT e.expiry_band_key FROM dwh.dim_expiry_band e
             WHERE CASE WHEN k.closing_qty = 0 AND k.expired_qty > 0 THEN 0 ELSE k.days_to_expiry END
                   BETWEEN e.min_days AND e.max_days),
           k.inventory_snapshot_id, k.inbound_shipment_id, k.inbound_line_no, k.opening_qty, k.received_qty,
           k.putaway_qty, k.quarantine_qty, k.available_qty, k.reserved_qty, k.picked_qty, k.shipped_qty,
           k.transfer_in_qty, k.transfer_out_qty, k.damaged_qty, k.expired_qty, k.adjustment_qty, k.closing_qty,
           k.cycle_count_variance_qty, k.days_to_expiry, k.dock_to_stock_hours, k.picking_accuracy_pct,
           k.bin_capacity_packs, round(100.0 * k.closing_qty / NULLIF(k.bin_capacity_packs, 0), 2),
           k.unit_cost, round(k.closing_qty * k.unit_cost, 2),
           CASE WHEN k.days_to_expiry <= 90 THEN round(k.closing_qty * k.unit_cost, 2) ELSE 0 END,
           k.stockout_flag::int, CASE WHEN k.picked_qty > 0 THEN k.fefo_flag::int ELSE 0 END,
           (k.picked_qty > 0)::int, k._ingest_id
    FROM _keyed k
    WHERE k.reject_reason IS NULL
    ORDER BY k.snapshot_date, k.warehouse_lot_id, k._ingest_id DESC
    ON CONFLICT DO NOTHING
    RETURNING 1
)
INSERT INTO audit.load_reconciliation (target, staged_rows, loaded_rows, rejected_rows, duplicate_rows, unexplained_rows)
SELECT 'fact_inventory_snapshot', r.staged, (SELECT count(*) FROM ins), r.rejected, r.dup_in_batch + r.already_loaded,
       r.staged - (SELECT count(*) FROM ins) - r.rejected - r.dup_in_batch - r.already_loaded
FROM _recon r WHERE r.staged > 0;

DO $$
DECLARE u BIGINT;
BEGIN
    SELECT unexplained_rows INTO u FROM audit.load_reconciliation
    WHERE target = 'fact_inventory_snapshot' AND checked_at = now();
    IF u <> 0 THEN
        RAISE EXCEPTION 'fact_inventory_snapshot reconciliation failed: % rows unexplained', u;
    END IF;
END $$;

UPDATE audit.etl_watermark
SET last_ingest_id = COALESCE((SELECT max(_ingest_id) FROM _new), last_ingest_id), updated_at = now()
WHERE target = 'fact_inventory_snapshot';
ANALYZE dwh.fact_inventory_snapshot;
