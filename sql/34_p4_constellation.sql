-- =====================================================================================
-- 34  PHASE 4 - Enterprise Fact Constellation: query layer (idempotent)
--
-- The three data marts already share their dimensions (conformed dimensions), so together they form one
-- fact constellation:
--                      dim_date  dim_medicine  dim_warehouse  dim_batch  dim_plant  dim_storage_zone
--   fact_sales             x          x              .             (x)        .            .
--   fact_hospital_demand   x          x              .              .         .            .
--   fact_manufacturing     x          x              .              x         x            .
--   fact_inbound_delivery  x          x              x              x         x            .
--   fact_inventory_snap    x          x              x              x         .            x
--   fact_sensor_reading    x          .              x              .         .            x
--   fact_thermal_hourly    x          .              x              .         .            x
--   ((x) = degenerate batch id on the sales line)
--
-- Drill-across summary tables built here (one pass over each fact, joined on the conformed keys):
--   mv_enterprise_360_monthly     month x warehouse x medicine: stock (inventory snapshot fact) + deliveries
--                                 (inbound delivery fact). Feeds BI 9 and the warehouse scorecard.
--   mv_enterprise_demand_monthly  month x medicine: pharmacy sales + hospital demand (Phase 1) + plant releases
--                                 and warehouse shipments (Phase 2). Feeds the demand / fill-rate panels.
--   mv_replenishment_actions      latest day x warehouse x medicine: days of cover incl. stock on the way and a
--                                 recommended action (reorder, transfer from another warehouse, sell first ...)
-- Months are capped at the newest stock month, so deliveries planned for the future do not create empty months.
-- =====================================================================================

-- extra indexes for the multi-fact joins (conformed keys + dates)
CREATE INDEX IF NOT EXISTS ix_fs_medicine_date   ON dwh.fact_sales (medicine_key, date_key);
CREATE INDEX IF NOT EXISTS ix_fhd_medicine_month ON dwh.fact_hospital_demand (medicine_key, month_date_key);
CREATE INDEX IF NOT EXISTS ix_fid_batch          ON dwh.fact_inbound_delivery (batch_key);
CREATE INDEX IF NOT EXISTS ix_fid_wh_med_date    ON dwh.fact_inbound_delivery (destination_warehouse_key, medicine_key, delivery_date);
CREATE INDEX IF NOT EXISTS ix_fis_wh_med_date    ON dwh.fact_inventory_snapshot (warehouse_key, medicine_key, snapshot_date);

-- ---------- month x warehouse x medicine: stock + deliveries ---------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_enterprise_360_monthly AS
WITH last AS (SELECT max(snapshot_date) AS d FROM dwh.fact_inventory_snapshot),
pair_day AS (            -- one warehouse x medicine x day (lots added up)
    SELECT f.snapshot_date, f.warehouse_key, m.medicine_id,
           sum(f.available_qty) AS a, sum(f.closing_qty) AS c, sum(f.shipped_qty) AS s, sum(f.received_qty) AS r,
           sum(f.inventory_value_usd) AS v, sum(f.at_risk_value_usd) AS ar,
           sum(f.expired_qty) AS eq, sum(f.damaged_qty) AS dq,
           sum(f.expired_qty * f.unit_cost_usd) AS ev, sum(f.damaged_qty * f.unit_cost_usd) AS dv
    FROM dwh.fact_inventory_snapshot f
    JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key
    GROUP BY 1, 2, 3),
stock AS (
    SELECT date_trunc('month', snapshot_date)::date AS month_start, warehouse_key, medicine_id,
           count(*)                                   AS days_with_data,
           count(*) FILTER (WHERE a = 0)              AS stockout_days,
           sum(a)                                     AS available_qty_sum,     -- sum of daily stock (avg = / days)
           sum(c)                                     AS closing_qty_sum,
           (array_agg(a ORDER BY snapshot_date DESC))[1] AS month_end_available,
           sum(s)                                     AS shipped_qty,
           sum(r)                                     AS received_qty,
           round(sum(v), 2)                           AS inventory_value_sum,
           round(sum(ar), 2)                          AS at_risk_value_sum,
           sum(eq)                                    AS expired_qty,
           sum(dq)                                    AS damaged_qty,
           round(sum(ev), 2)                          AS expired_value_usd,
           round(sum(dv), 2)                          AS damaged_value_usd
    FROM pair_day GROUP BY 1, 2, 3),
dlv AS (
    SELECT date_trunc('month', f.delivery_date)::date AS month_start, f.destination_warehouse_key AS warehouse_key,
           m.medicine_id,
           count(*)                     AS delivery_lines,
           sum(f.received_qty)          AS delivered_packs,
           sum(f.damaged_qty)           AS delivered_damaged,
           sum(f.short_qty)             AS delivered_short,
           round(avg(f.remaining_shelf_life_pct_at_receipt), 1) AS shelf_life_left_pct_at_receipt
    FROM dwh.fact_inbound_delivery f
    JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key, last
    WHERE f.delivery_date <= last.d
    GROUP BY 1, 2, 3)
SELECT x.month_start,
       w.warehouse_id, w.warehouse_name, w.region, w.total_capacity_packs, w.is_cold_chain_hub,
       cur.medicine_id, cur.medicine_name,
       COALESCE(cur.therapeutic_category, 'Unknown') AS therapeutic_category,
       COALESCE(cur.disease_category, 'Unknown')     AS disease_category,
       COALESCE(cur.is_cold_chain, FALSE)            AS is_cold_chain,
       COALESCE(x.days_with_data, 0)      AS days_with_data,
       COALESCE(x.stockout_days, 0)       AS stockout_days,
       COALESCE(x.available_qty_sum, 0)   AS available_qty_sum,
       COALESCE(x.closing_qty_sum, 0)     AS closing_qty_sum,
       x.month_end_available,
       COALESCE(x.shipped_qty, 0)         AS shipped_qty,
       COALESCE(x.received_qty, 0)        AS received_qty,
       COALESCE(x.inventory_value_sum, 0) AS inventory_value_sum,
       COALESCE(x.at_risk_value_sum, 0)   AS at_risk_value_sum,
       COALESCE(x.expired_qty, 0)         AS expired_qty,
       COALESCE(x.damaged_qty, 0)         AS damaged_qty,
       COALESCE(x.expired_value_usd, 0)   AS expired_value_usd,
       COALESCE(x.damaged_value_usd, 0)   AS damaged_value_usd,
       COALESCE(x.delivery_lines, 0)      AS delivery_lines,
       COALESCE(x.delivered_packs, 0)     AS delivered_packs,
       COALESCE(x.delivered_damaged, 0)   AS delivered_damaged,
       COALESCE(x.delivered_short, 0)     AS delivered_short,
       x.shelf_life_left_pct_at_receipt
FROM (SELECT * FROM stock FULL JOIN dlv USING (month_start, warehouse_key, medicine_id)) x   -- USING merges the keys
JOIN dwh.dim_warehouse w  ON w.warehouse_key = x.warehouse_key
JOIN dwh.dim_medicine cur ON cur.medicine_id = x.medicine_id AND cur.is_current;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_e360 ON dwh.mv_enterprise_360_monthly (month_start, warehouse_id, medicine_id);
CREATE INDEX IF NOT EXISTS ix_mv_e360_wh ON dwh.mv_enterprise_360_monthly (warehouse_name, month_start);

-- ---------- month x medicine: demand (Phase 1) + supply (Phase 2) ------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_enterprise_demand_monthly AS
WITH last AS (SELECT date_trunc('month', max(snapshot_date))::date AS m FROM dwh.fact_inventory_snapshot),
sales AS (
    SELECT d.month_start, m.medicine_id,
           sum(f.quantity) AS pharmacy_packs_sold, sum(f.returned_qty) AS pharmacy_packs_returned,
           round(sum(f.net_revenue), 2) AS pharmacy_net_revenue
    FROM dwh.fact_sales f
    JOIN dwh.dim_date d     ON d.date_key = f.date_key
    JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key
    GROUP BY 1, 2),
hosp AS (
    SELECT d.month_start, m.medicine_id,
           sum(f.forecast_qty) AS hospital_forecast, sum(f.requested_qty) AS hospital_requested,
           sum(f.received_qty) AS hospital_received, sum(f.actual_qty) AS hospital_consumed,
           sum(f.unfulfilled_qty) AS hospital_unfulfilled, sum(f.stockout_days) AS hospital_stockout_days
    FROM dwh.fact_hospital_demand f
    JOIN dwh.dim_date d     ON d.date_key = f.month_date_key
    JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key
    GROUP BY 1, 2),
prod AS (
    SELECT date_trunc('month', f.release_date)::date AS month_start, m.medicine_id,
           count(*) AS batches_released, sum(f.released_qty) AS packs_released
    FROM dwh.fact_manufacturing_batch f
    JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key
    WHERE f.release_date IS NOT NULL
    GROUP BY 1, 2),
wh AS (
    SELECT date_trunc('month', f.snapshot_date)::date AS month_start, m.medicine_id,
           sum(f.shipped_qty) AS warehouse_packs_shipped, sum(f.received_qty) AS warehouse_packs_received
    FROM dwh.fact_inventory_snapshot f
    JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key
    GROUP BY 1, 2),
k AS (SELECT month_start, medicine_id FROM sales UNION SELECT month_start, medicine_id FROM hosp
      UNION SELECT month_start, medicine_id FROM prod UNION SELECT month_start, medicine_id FROM wh)
SELECT k.month_start, cur.medicine_id, cur.medicine_name,
       COALESCE(cur.therapeutic_category, 'Unknown') AS therapeutic_category,
       COALESCE(cur.disease_category, 'Unknown')     AS disease_category,
       COALESCE(cur.is_cold_chain, FALSE)            AS is_cold_chain,
       COALESCE(s.pharmacy_packs_sold, 0)      AS pharmacy_packs_sold,
       COALESCE(s.pharmacy_packs_returned, 0)  AS pharmacy_packs_returned,
       COALESCE(s.pharmacy_net_revenue, 0)     AS pharmacy_net_revenue,
       COALESCE(h.hospital_forecast, 0)        AS hospital_forecast,
       COALESCE(h.hospital_requested, 0)       AS hospital_requested,
       COALESCE(h.hospital_received, 0)        AS hospital_received,
       COALESCE(h.hospital_consumed, 0)        AS hospital_consumed,
       COALESCE(h.hospital_unfulfilled, 0)     AS hospital_unfulfilled,
       COALESCE(h.hospital_stockout_days, 0)   AS hospital_stockout_days,
       COALESCE(p.batches_released, 0)         AS batches_released,
       COALESCE(p.packs_released, 0)           AS packs_released,
       COALESCE(w.warehouse_packs_shipped, 0)  AS warehouse_packs_shipped,
       COALESCE(w.warehouse_packs_received, 0) AS warehouse_packs_received
FROM k
JOIN last ON k.month_start <= last.m
JOIN dwh.dim_medicine cur ON cur.medicine_id = k.medicine_id AND cur.is_current
LEFT JOIN sales s ON s.month_start = k.month_start AND s.medicine_id = k.medicine_id
LEFT JOIN hosp h ON h.month_start = k.month_start AND h.medicine_id = k.medicine_id
LEFT JOIN prod p ON p.month_start = k.month_start AND p.medicine_id = k.medicine_id
LEFT JOIN wh w ON w.month_start = k.month_start AND w.medicine_id = k.medicine_id;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_edm ON dwh.mv_enterprise_demand_monthly (month_start, medicine_id);

-- ---------- latest day x warehouse x medicine: what to do -----------------------------------------------------
-- days of cover = stock today / average daily shipments over the last 90 days (same rule as BI 3);
-- "with stock on the way" adds deliveries already dispatched or in production that arrive after today.
-- A warehouse that is short can be refilled from another warehouse that holds more than 180 days of the same medicine.
CREATE MATERIALIZED VIEW IF NOT EXISTS dwh.mv_replenishment_actions AS
WITH last AS (SELECT max(snapshot_date) AS d FROM dwh.fact_inventory_snapshot),
p AS (
    SELECT f.warehouse_key, m.medicine_id,
           sum(f.available_qty)       FILTER (WHERE f.snapshot_date = last.d) AS available_today,
           sum(f.inventory_value_usd) FILTER (WHERE f.snapshot_date = last.d) AS stock_value_today,
           sum(f.at_risk_value_usd)   FILTER (WHERE f.snapshot_date = last.d) AS at_risk_value_today,
           round(sum(f.shipped_qty)::numeric / 90, 1)                         AS avg_daily_shipped
    FROM dwh.fact_inventory_snapshot f
    JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key, last
    WHERE f.snapshot_date > last.d - 90
    GROUP BY 1, 2
    HAVING sum(f.available_qty) FILTER (WHERE f.snapshot_date = last.d) IS NOT NULL),
way AS (
    SELECT f.destination_warehouse_key AS warehouse_key, m.medicine_id,
           sum(f.shipped_qty) AS on_the_way, min(f.delivery_date) AS next_arrival
    FROM dwh.fact_inbound_delivery f
    JOIN dwh.fact_manufacturing_batch mb ON mb.batch_key = f.batch_key
    JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key, last
    WHERE f.delivery_date > last.d AND mb.order_date <= last.d
    GROUP BY 1, 2),
c AS (
    SELECT p.*, COALESCE(way.on_the_way, 0) AS on_the_way, way.next_arrival,
           round(p.available_today / NULLIF(p.avg_daily_shipped, 0), 1) AS cover_days,
           round((p.available_today + COALESCE(way.on_the_way, 0)) / NULLIF(p.avg_daily_shipped, 0), 1) AS cover_with_way
    FROM p LEFT JOIN way USING (warehouse_key, medicine_id)),
donor AS (               -- per medicine: the warehouse with the most stock above 90 days of cover
    SELECT DISTINCT ON (medicine_id) medicine_id, warehouse_key AS donor_key,
           floor(available_today - 90 * avg_daily_shipped)::int AS spare
    FROM c
    WHERE cover_days > 180 OR (COALESCE(avg_daily_shipped, 0) = 0 AND available_today > 0)
    ORDER BY medicine_id, available_today - 90 * avg_daily_shipped DESC),
a AS (
    SELECT c.*, d.donor_key, d.spare,
           GREATEST(ceil(60 * c.avg_daily_shipped - c.available_today - c.on_the_way), 0)::int AS need_to_60_days,
           CASE
             WHEN COALESCE(c.avg_daily_shipped, 0) = 0 THEN 'No shipments in 90 days'
             WHEN c.cover_with_way < 14 AND COALESCE(d.spare, 0) > 0 THEN 'Transfer in now'
             WHEN c.cover_with_way < 14 THEN 'Reorder now'
             WHEN c.cover_with_way < 30 AND COALESCE(d.spare, 0) > 0 THEN 'Transfer in soon'
             WHEN c.cover_with_way < 30 THEN 'Reorder soon'
             WHEN c.cover_days > 180 THEN 'Too much stock'
             WHEN c.at_risk_value_today >= 0.2 * NULLIF(c.stock_value_today, 0) THEN 'Sell first (expiring)'
             ELSE 'OK' END AS action
    FROM c LEFT JOIN donor d ON d.medicine_id = c.medicine_id AND d.donor_key <> c.warehouse_key)
SELECT (SELECT d FROM last) AS as_of_date,
       w.warehouse_id, w.warehouse_name, w.region,
       cur.medicine_id, cur.medicine_name,
       COALESCE(cur.therapeutic_category, 'Unknown') AS therapeutic_category,
       COALESCE(cur.is_cold_chain, FALSE)            AS is_cold_chain,
       a.available_today, a.avg_daily_shipped, a.cover_days, a.on_the_way, a.next_arrival, a.cover_with_way,
       a.stock_value_today, a.at_risk_value_today,
       a.action,
       CASE a.action WHEN 'Reorder now' THEN 1 WHEN 'Transfer in now' THEN 1 WHEN 'Reorder soon' THEN 2
                     WHEN 'Transfer in soon' THEN 2 WHEN 'Sell first (expiring)' THEN 3 WHEN 'Too much stock' THEN 4
                     WHEN 'No shipments in 90 days' THEN 5 ELSE 6 END AS priority,
       CASE WHEN a.action LIKE 'Transfer%' THEN LEAST(a.need_to_60_days, a.spare)
            WHEN a.action LIKE 'Reorder%'  THEN a.need_to_60_days
            WHEN a.action = 'Too much stock' THEN floor(a.available_today - 90 * a.avg_daily_shipped)::int
       END AS suggested_packs,
       CASE WHEN a.action LIKE 'Transfer%' THEN dw.warehouse_name END AS transfer_from
FROM a
JOIN dwh.dim_warehouse w  ON w.warehouse_key = a.warehouse_key
JOIN dwh.dim_medicine cur ON cur.medicine_id = a.medicine_id AND cur.is_current
LEFT JOIN dwh.dim_warehouse dw ON dw.warehouse_key = a.donor_key;
CREATE UNIQUE INDEX IF NOT EXISTS ux_mv_ra ON dwh.mv_replenishment_actions (warehouse_id, medicine_id);
