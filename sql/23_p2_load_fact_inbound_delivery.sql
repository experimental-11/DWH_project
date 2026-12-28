-- =====================================================================================
-- 23  fact_inbound_delivery  -  transaction fact (one row per shipment line)
--   Incremental (watermark). Validation: shipment id + line, dispatch and delivery dates
--   valid and in order, no negative quantities, received = shipped - damaged - short.
--   Derived: delivery delay, OTIF indicators, shelf life left on arrival (% of batch shelf life).
--   Reconciliation: staged = loaded + rejected + duplicates, otherwise the load fails.
-- =====================================================================================
CREATE TEMP TABLE _new ON COMMIT DROP AS
SELECT v.*,
       CASE
         WHEN v.shipment_id IS NULL OR v.shipment_line_no IS NULL      THEN 'null shipment id or line'
         WHEN v.production_batch_id IS NULL OR v.medicine_id IS NULL   THEN 'null batch or medicine id'
         WHEN v.dispatch_date IS NULL OR v.delivery_date IS NULL       THEN 'invalid or missing dispatch/delivery date'
         WHEN v.dispatch_date NOT BETWEEN DATE '2020-01-01' AND DATE '2030-12-31' THEN 'date outside calendar'
         WHEN v.delivery_date < v.dispatch_date                        THEN 'delivered before dispatch'
         WHEN least(v.shipped_qty, v.received_qty, v.damaged_qty, v.short_qty) < 0 THEN 'negative quantity'
         WHEN v.received_qty <> v.shipped_qty - v.damaged_qty - v.short_qty THEN 'received <> shipped - damaged - short'
       END AS reject_reason
FROM staging.v_delivery v
WHERE v._ingest_id > (SELECT last_ingest_id FROM audit.etl_watermark WHERE target = 'fact_inbound_delivery');

CREATE TEMP TABLE _keyed ON COMMIT DROP AS
SELECT n.*, m.medicine_key, b.batch_key, b.expiry_date AS batch_expiry, b.shelf_life_days,
       p.plant_key, w.warehouse_key, c.carrier_key, dp.delivery_profile_key
FROM _new n
LEFT JOIN dwh.dim_medicine m ON m.medicine_id = n.medicine_id AND n.dispatch_date BETWEEN m.valid_from AND m.valid_to
LEFT JOIN dwh.dim_batch b     ON b.production_batch_id = n.production_batch_id
LEFT JOIN dwh.dim_plant p     ON p.plant_id = n.origin_plant_id
LEFT JOIN dwh.dim_warehouse w ON w.warehouse_id = n.destination_warehouse_id
LEFT JOIN dwh.dim_carrier c   ON c.carrier_id = n.carrier_id
LEFT JOIN dwh.dim_delivery_profile dp
  ON dp.on_time_flag = COALESCE(n.on_time, FALSE) AND dp.in_full_flag = COALESCE(n.in_full, FALSE)
 AND dp.otif_flag = COALESCE(n.otif, FALSE) AND dp.delivery_exception_reason = n.exception_reason
 AND dp.cold_chain_required_flag = n.cold_chain_required
 AND dp.temperature_monitoring_required_flag = n.temp_monitoring_required;

UPDATE _keyed
SET reject_reason = CASE WHEN medicine_key IS NULL  THEN 'no dim_medicine version valid on the dispatch date'
                         WHEN batch_key IS NULL     THEN 'no dim_batch row'
                         WHEN plant_key IS NULL     THEN 'no dim_plant row'
                         WHEN warehouse_key IS NULL THEN 'no dim_warehouse row'
                         WHEN carrier_key IS NULL   THEN 'no dim_carrier row'
                         ELSE 'no dim_delivery_profile row' END
WHERE reject_reason IS NULL
  AND (medicine_key IS NULL OR batch_key IS NULL OR plant_key IS NULL OR warehouse_key IS NULL
       OR carrier_key IS NULL OR delivery_profile_key IS NULL);

INSERT INTO audit.rejected_rows (source_table, record_id, reject_reason, raw_row, ingest_id)
SELECT 'staging.manufacturer_delivery', k.shipment_id || '/' || COALESCE(k.shipment_line_no::text, '?'),
       k.reject_reason, to_jsonb(k), k._ingest_id
FROM _keyed k WHERE k.reject_reason IS NOT NULL;

CREATE TEMP TABLE _recon ON COMMIT DROP AS
SELECT count(*)                                                        AS staged,
       count(*) FILTER (WHERE reject_reason IS NOT NULL)               AS rejected,
       count(*) FILTER (WHERE reject_reason IS NULL)
         - count(DISTINCT (shipment_id, shipment_line_no)) FILTER (WHERE reject_reason IS NULL) AS dup_in_batch,
       (SELECT count(DISTINCT (k.shipment_id, k.shipment_line_no)) FROM _keyed k
         WHERE k.reject_reason IS NULL AND EXISTS (SELECT 1 FROM dwh.fact_inbound_delivery f
               WHERE f.shipment_id = k.shipment_id AND f.shipment_line_no = k.shipment_line_no)) AS already_loaded
FROM _keyed;

WITH ins AS (
    INSERT INTO dwh.fact_inbound_delivery (shipment_id, shipment_line_no, medicine_key, batch_key, origin_plant_key,
           destination_warehouse_key, carrier_key, delivery_profile_key, dispatch_date_key, promised_date_key,
           delivery_date_key, dispatch_date, delivery_date, sscc18, seal_number, shipped_qty, received_qty,
           damaged_qty, short_qty, distance_miles, transit_hours, delivery_delay_days, freight_cost_usd,
           freight_cost_per_pack_usd, on_time_ind, in_full_ind, otif_ind, remaining_shelf_life_pct_at_receipt, ingest_id)
    SELECT DISTINCT ON (k.shipment_id, k.shipment_line_no)
           k.shipment_id, k.shipment_line_no, k.medicine_key, k.batch_key, k.plant_key, k.warehouse_key,
           k.carrier_key, k.delivery_profile_key,
           to_char(k.dispatch_date, 'YYYYMMDD')::int, to_char(k.promised_date, 'YYYYMMDD')::int,
           to_char(k.delivery_date, 'YYYYMMDD')::int, k.dispatch_date, k.delivery_date, k.sscc18, k.seal_number,
           k.shipped_qty, k.received_qty, k.damaged_qty, k.short_qty, k.distance_miles, k.transit_hours,
           k.delivery_date - k.promised_date, k.freight_cost_usd,
           round(k.freight_cost_usd / NULLIF(k.shipped_qty, 0), 4),
           COALESCE(k.on_time, FALSE)::int, COALESCE(k.in_full, FALSE)::int, COALESCE(k.otif, FALSE)::int,
           round(100.0 * (k.batch_expiry - k.delivery_date) / NULLIF(k.shelf_life_days, 0), 2),
           k._ingest_id
    FROM _keyed k
    WHERE k.reject_reason IS NULL
    ORDER BY k.shipment_id, k.shipment_line_no, k._ingest_id DESC
    ON CONFLICT DO NOTHING
    RETURNING 1
)
INSERT INTO audit.load_reconciliation (target, staged_rows, loaded_rows, rejected_rows, duplicate_rows, unexplained_rows)
SELECT 'fact_inbound_delivery', r.staged, (SELECT count(*) FROM ins), r.rejected, r.dup_in_batch + r.already_loaded,
       r.staged - (SELECT count(*) FROM ins) - r.rejected - r.dup_in_batch - r.already_loaded
FROM _recon r WHERE r.staged > 0;

DO $$
DECLARE u BIGINT;
BEGIN
    SELECT unexplained_rows INTO u FROM audit.load_reconciliation
    WHERE target = 'fact_inbound_delivery' AND checked_at = now();
    IF u <> 0 THEN
        RAISE EXCEPTION 'fact_inbound_delivery reconciliation failed: % rows unexplained', u;
    END IF;
END $$;

UPDATE audit.etl_watermark
SET last_ingest_id = COALESCE((SELECT max(_ingest_id) FROM _new), last_ingest_id), updated_at = now()
WHERE target = 'fact_inbound_delivery';
ANALYZE dwh.fact_inbound_delivery;
