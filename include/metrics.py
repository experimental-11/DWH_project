"""Storage & query-layer observability.

capture_storage_metrics : row counts + physical size per table, date coverage -> storage dashboard
benchmark_queries       : runs every dashboard widget query twice (raw star join vs
                          materialized view), times it, logs to audit.query_log -> query dashboard
"""
from __future__ import annotations

import time

from config import SOURCES
from db import cursor, get_conn

STAGING_DOMAIN = {spec["table"]: key for key, spec in SOURCES.items()}
DWH_DOMAIN = {
    "fact_sales": "05_pharmacy_sales_data",
    "fact_hospital_demand": "06_hospital_demand_data",
    "dim_medicine": "01_master_data",
    # Phase 2
    "fact_manufacturing_batch": "02_manufacturing_data",
    "dim_batch": "02_manufacturing_data",
    "dim_plant": "02_manufacturing_data",
    "fact_inbound_delivery": "03_manufacturer_delivery_data",
    "dim_carrier": "03_manufacturer_delivery_data",
    "fact_inventory_snapshot": "04_warehouse_data",
    "dim_warehouse": "04_warehouse_data",
    "dim_storage_zone": "04_warehouse_data",
    "mv_inventory_daily": "04_warehouse_data",
    # Phase 3
    "fact_sensor_reading": "07_iot_sensor_data",
    "fact_thermal_exposure_hourly": "07_iot_sensor_data",
    "dim_device": "07_iot_sensor_data",
    "mv_cold_chain_daily": "07_iot_sensor_data",
    "fact_shipment_cold_chain": "03_manufacturer_delivery_data",
    "dim_shipment": "03_manufacturer_delivery_data",
    "mv_batch_traceability": "02/03/04 batch traceability",
}


def capture_storage_metrics(**context):
    run_id = context.get("run_id") if context else "manual"
    with cursor() as cur:
        cur.execute("""
            SELECT n.nspname, c.relname,
                   CASE WHEN c.relkind = 'p'
                        THEN (SELECT COALESCE(sum(pg_total_relation_size(t.relid)), 0)
                              FROM pg_partition_tree(c.oid) t)
                        ELSE pg_total_relation_size(c.oid) END AS size_bytes
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname IN ('staging', 'dwh', 'audit')
              AND c.relkind IN ('r', 'p', 'm') AND NOT c.relispartition
            ORDER BY 1, 2""")
        tables = cur.fetchall()
        rows = []
        for schema, table, size in tables:
            cur.execute(f'SELECT count(*) FROM "{schema}"."{table}"')
            count = cur.fetchone()[0]
            if schema == "staging":
                domain = STAGING_DOMAIN.get(table, "other")
            elif schema == "dwh":
                domain = DWH_DOMAIN.get(table, "dimensions / aggregates")
            else:
                domain = "pipeline metadata"
            rows.append((run_id, schema, table, domain, count, size))
        cur.executemany("""INSERT INTO audit.storage_metrics
                           (run_id, schema_name, table_name, source_domain, row_count, size_bytes)
                           VALUES (%s,%s,%s,%s,%s,%s)""", rows)

        cur.execute("""
            INSERT INTO audit.date_coverage (run_id, table_name, min_date, max_date, span_days, distinct_months)
            SELECT %s, 'dwh.fact_sales', min(sale_date), max(sale_date), max(sale_date) - min(sale_date),
                   count(DISTINCT date_trunc('month', sale_date))
            FROM dwh.fact_sales
            UNION ALL
            SELECT %s, 'dwh.fact_hospital_demand', min(d.full_date), max(d.full_date),
                   max(d.full_date) - min(d.full_date), count(DISTINCT d.month_start)
            FROM dwh.fact_hospital_demand f JOIN dwh.dim_date d ON d.date_key = f.month_date_key
            UNION ALL
            SELECT %s, 'dwh.fact_inventory_snapshot', min(snapshot_date), max(snapshot_date),
                   max(snapshot_date) - min(snapshot_date), count(DISTINCT date_trunc('month', snapshot_date))
            FROM dwh.fact_inventory_snapshot
            UNION ALL
            SELECT %s, 'dwh.fact_sensor_reading', min(event_date), max(event_date),
                   max(event_date) - min(event_date), count(DISTINCT date_trunc('month', event_date))
            FROM dwh.fact_sensor_reading""",
                    (run_id, run_id, run_id, run_id))
    print(f"captured {len(rows)} tables")
    return len(rows)


# widget name -> {variant: sql}
WIDGET_QUERIES = {
    "Channel revenue & margin (monthly)": {
        "raw_star_join": """
            SELECT d.year_month, c.channel_name, sum(f.net_revenue), sum(f.gross_margin)
            FROM dwh.fact_sales f JOIN dwh.dim_date d ON d.date_key = f.date_key
            JOIN dwh.dim_channel c ON c.channel_key = f.channel_key
            GROUP BY 1, 2 ORDER BY 1, 2""",
        "materialized_view": """
            SELECT year_month, channel_name, net_revenue, gross_margin
            FROM dwh.mv_channel_revenue_monthly ORDER BY 1, 2""",
    },
    "Top 10 fast / slow movers": {
        "raw_star_join": """
            WITH b AS (SELECT max(sale_date) e FROM dwh.fact_sales)
            SELECT m.medicine_id, m.therapeutic_category, sum(f.quantity) u
            FROM dwh.fact_sales f JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key, b
            WHERE f.sale_date > b.e - 90
            GROUP BY 1, 2 ORDER BY u DESC""",
        "materialized_view": """
            SELECT medicine_id, therapeutic_category, units_90d, velocity_class
            FROM dwh.mv_medicine_velocity WHERE velocity_class <> 'Normal' ORDER BY units_90d DESC""",
    },
    "Hospital forecast vs actual": {
        "raw_star_join": """
            SELECT d.year_month, h.hospital_id, sum(f.forecast_qty), sum(f.actual_qty), sum(f.unfulfilled_qty)
            FROM dwh.fact_hospital_demand f JOIN dwh.dim_date d ON d.date_key = f.month_date_key
            JOIN dwh.dim_hospital h ON h.hospital_key = f.hospital_key
            JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key
            GROUP BY 1, 2 ORDER BY 1, 2""",
        "materialized_view": """
            SELECT year_month, hospital_id, sum(forecast_qty), sum(actual_qty), sum(unfulfilled_qty)
            FROM dwh.mv_hospital_forecast_accuracy GROUP BY 1, 2 ORDER BY 1, 2""",
    },
    "KPI card: revenue last 30 days": {
        "raw_star_join": """
            SELECT sum(net_revenue) FROM dwh.fact_sales
            WHERE sale_date > (SELECT max(sale_date) - 30 FROM dwh.fact_sales)""",
        "materialized_view": """
            SELECT sum(net_revenue) FROM dwh.mv_sales_daily
            WHERE sale_date > (SELECT max(sale_date) - 30 FROM dwh.mv_sales_daily)""",
    },
    # Phase 2: stock and expiry widgets (lot-level snapshot fact vs the daily summary table)
    "Stock on hand & value by warehouse (latest day)": {
        "raw_star_join": """
            SELECT w.warehouse_name, sum(f.closing_qty), sum(f.inventory_value_usd)
            FROM dwh.fact_inventory_snapshot f JOIN dwh.dim_warehouse w ON w.warehouse_key = f.warehouse_key
            WHERE f.snapshot_date = (SELECT max(snapshot_date) FROM dwh.fact_inventory_snapshot)
            GROUP BY 1 ORDER BY 1""",
        "materialized_view": """
            SELECT warehouse_name, sum(closing_qty), sum(inventory_value_usd) FROM dwh.mv_inventory_daily
            WHERE snapshot_date = (SELECT max(snapshot_date) FROM dwh.mv_inventory_daily)
            GROUP BY 1 ORDER BY 1""",
    },
    "Monthly value at risk by expiry band": {
        "raw_star_join": """
            SELECT date_trunc('month', f.snapshot_date), e.band_label, sum(f.at_risk_value_usd)
            FROM dwh.fact_inventory_snapshot f JOIN dwh.dim_expiry_band e ON e.expiry_band_key = f.expiry_band_key
            GROUP BY 1, 2 ORDER BY 1, 2""",
        "materialized_view": """
            SELECT month_start, band_label, sum(at_risk_value_usd) FROM dwh.mv_inventory_daily
            GROUP BY 1, 2 ORDER BY 1, 2""",
    },
    # Phase 3: cold-chain widgets (raw sensor readings vs the daily cold-chain summary table)
    "Monthly excursions by storage room": {
        "raw_star_join": """
            SELECT date_trunc('month', f.event_date), z.storage_zone_id, sum(f.temp_excursion_ind)
            FROM dwh.fact_sensor_reading f JOIN dwh.dim_storage_zone z ON z.storage_zone_key = f.storage_zone_key
            GROUP BY 1, 2 ORDER BY 1, 2""",
        "materialized_view": """
            SELECT month_start, storage_zone_id, sum(excursion_readings) FROM dwh.mv_cold_chain_daily
            WHERE asset_type = 'WarehouseZone' GROUP BY 1, 2 ORDER BY 1, 2""",
    },
    "Daily revenue trend by channel": {
        "raw_star_join": """
            SELECT f.sale_date, c.channel_name, sum(f.net_revenue)
            FROM dwh.fact_sales f JOIN dwh.dim_channel c ON c.channel_key = f.channel_key
            GROUP BY 1, 2 ORDER BY 1""",
        "materialized_view": """
            SELECT sale_date, channel_name, sum(net_revenue)
            FROM dwh.mv_sales_daily GROUP BY 1, 2 ORDER BY 1""",
    },
}


def benchmark_queries(repeats: int = 3, **context):
    run_id = context.get("run_id") if context else "manual"
    log = []
    for widget, variants in WIDGET_QUERIES.items():
        for variant, sql in variants.items():
            for _ in range(repeats):
                conn = get_conn()
                t0 = time.perf_counter()
                status, err, n = "success", None, None
                try:
                    with conn.cursor() as cur:
                        cur.execute("SET statement_timeout = '60s'")
                        cur.execute(sql)
                        n = len(cur.fetchall())
                except Exception as exc:
                    status, err = "failed", str(exc)[:1000]
                finally:
                    conn.close()
                ms = (time.perf_counter() - t0) * 1000
                log.append((run_id, widget, variant, ms, n, status, err))
    with cursor() as cur:
        cur.executemany("""INSERT INTO audit.query_log
                           (run_id, widget_name, variant, duration_ms, rows_returned, status, error_message)
                           VALUES (%s,%s,%s,%s,%s,%s,%s)""", log)
    for row in log[::repeats]:
        print(f"{row[1]:<40} {row[2]:<18} {row[3]:8.1f} ms  {row[5]}")
    return len(log)
