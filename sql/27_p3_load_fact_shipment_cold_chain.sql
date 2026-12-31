-- =====================================================================================
-- 27  fact_shipment_cold_chain - accumulating snapshot (one shipment / truck trip)
--   Brings together, per shipment: the delivery result (packs, on time, in full, OTIF, delay),
--   the freight cost (total, per pack, per mile) and the cold-chain record from its logger
--   (readings, monitoring coverage, excursions, minutes and degree-minutes out of range,
--   min / max temperature, shocks, late uploads). Expected readings use the truck logger's own interval (30 or 60 min). A shipment row is updated every run, so it
--   "fills in" as the delivery record and the sensor readings arrive (they come from different
--   pipelines and at different times). Only 897 shipments: a full upsert is cheap.
--   Delivery numbers come from the Phase 2 fact_inbound_delivery (shared, not re-loaded).
-- =====================================================================================
INSERT INTO dwh.fact_shipment_cold_chain (shipment_key, shipment_id, carrier_key, origin_plant_key,
       destination_warehouse_key, dispatch_date_key, promised_date_key, delivery_date_key, delivery_date, line_count,
       shipped_qty, received_qty, damaged_qty, short_qty, distance_miles, transit_hours, delivery_delay_days,
       freight_cost_usd, freight_cost_per_pack_usd, freight_cost_per_mile_usd, on_time_ind, in_full_ind, otif_ind,
       readings, expected_readings, monitoring_coverage_pct, excursion_readings, critical_readings, exposure_minutes,
       degree_minutes, min_temp_c, avg_temp_c, max_temp_c, max_shock_g, late_upload_readings, cold_chain_intact_ind,
       refreshed_at)
SELECT s.shipment_key, s.shipment_id, s.carrier_key, s.origin_plant_key, s.destination_warehouse_key,
       to_char(s.dispatch_date, 'YYYYMMDD')::int, to_char(s.promised_date, 'YYYYMMDD')::int,
       to_char(s.delivery_date, 'YYYYMMDD')::int, s.delivery_date, s.line_count,
       l.shipped, l.received, l.damaged, l.short, s.distance_miles, s.transit_hours, s.delivery_date - s.promised_date,
       l.freight, round(l.freight / NULLIF(l.shipped, 0), 4), round(l.freight / NULLIF(s.distance_miles, 0), 4),
       l.on_time, l.in_full, l.otif,
       COALESCE(r.readings, 0),
       -- expected readings = one at the start + one per reading interval of the trip (the logger's own interval:
       -- 30 or 60 minutes; 60 if the trip has no readings yet)
       floor(s.transit_hours * 60 / COALESCE(r.interval_min, 60))::int + 1,
       round(LEAST(100.0 * COALESCE(r.readings, 0)
                   / NULLIF(floor(s.transit_hours * 60 / COALESCE(r.interval_min, 60)) + 1, 0), 100), 2),
       COALESCE(r.excursions, 0), COALESCE(r.critical, 0), COALESCE(r.exposure, 0), COALESCE(r.degree_minutes, 0),
       r.min_t, r.avg_t, r.max_t, r.max_shock, COALESCE(r.late, 0),
       CASE WHEN COALESCE(r.readings, 0) > 0 AND COALESCE(r.excursions, 0) = 0 THEN 1 ELSE 0 END, now()
FROM dwh.dim_shipment s
LEFT JOIN (
    SELECT shipment_id, sum(shipped_qty) AS shipped, sum(received_qty) AS received, sum(damaged_qty) AS damaged,
           sum(short_qty) AS short, sum(freight_cost_usd) AS freight,
           min(on_time_ind) AS on_time, min(in_full_ind) AS in_full, min(otif_ind) AS otif   -- all lines must succeed
    FROM dwh.fact_inbound_delivery GROUP BY shipment_id
) l ON l.shipment_id = s.shipment_id
LEFT JOIN (
    SELECT f.shipment_key, count(*) AS readings, sum(f.temp_excursion_ind) AS excursions, sum(f.critical_ind) AS critical,
           sum(f.exposure_minutes) AS exposure, round(sum(f.degrees_outside * d.reading_interval_min), 1) AS degree_minutes,
           max(d.reading_interval_min) AS interval_min,
           min(f.temperature_c) AS min_t, round(avg(f.temperature_c), 2) AS avg_t, max(f.temperature_c) AS max_t,
           max(f.shock_g) AS max_shock, sum(f.late_arrival_ind) AS late
    FROM dwh.fact_sensor_reading f JOIN dwh.dim_device d ON d.device_key = f.device_key
    WHERE f.shipment_key IS NOT NULL GROUP BY f.shipment_key
) r ON r.shipment_key = s.shipment_key
ON CONFLICT (shipment_key) DO UPDATE SET
    carrier_key = EXCLUDED.carrier_key, origin_plant_key = EXCLUDED.origin_plant_key,
    destination_warehouse_key = EXCLUDED.destination_warehouse_key, dispatch_date_key = EXCLUDED.dispatch_date_key,
    promised_date_key = EXCLUDED.promised_date_key, delivery_date_key = EXCLUDED.delivery_date_key,
    delivery_date = EXCLUDED.delivery_date, line_count = EXCLUDED.line_count, shipped_qty = EXCLUDED.shipped_qty,
    received_qty = EXCLUDED.received_qty, damaged_qty = EXCLUDED.damaged_qty, short_qty = EXCLUDED.short_qty,
    distance_miles = EXCLUDED.distance_miles, transit_hours = EXCLUDED.transit_hours,
    delivery_delay_days = EXCLUDED.delivery_delay_days, freight_cost_usd = EXCLUDED.freight_cost_usd,
    freight_cost_per_pack_usd = EXCLUDED.freight_cost_per_pack_usd, freight_cost_per_mile_usd = EXCLUDED.freight_cost_per_mile_usd,
    on_time_ind = EXCLUDED.on_time_ind, in_full_ind = EXCLUDED.in_full_ind, otif_ind = EXCLUDED.otif_ind,
    readings = EXCLUDED.readings, expected_readings = EXCLUDED.expected_readings,
    monitoring_coverage_pct = EXCLUDED.monitoring_coverage_pct, excursion_readings = EXCLUDED.excursion_readings,
    critical_readings = EXCLUDED.critical_readings, exposure_minutes = EXCLUDED.exposure_minutes,
    degree_minutes = EXCLUDED.degree_minutes, min_temp_c = EXCLUDED.min_temp_c, avg_temp_c = EXCLUDED.avg_temp_c,
    max_temp_c = EXCLUDED.max_temp_c, max_shock_g = EXCLUDED.max_shock_g,
    late_upload_readings = EXCLUDED.late_upload_readings, cold_chain_intact_ind = EXCLUDED.cold_chain_intact_ind,
    refreshed_at = now();
