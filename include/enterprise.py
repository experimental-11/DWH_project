"""Phase 4: Enterprise Fact Constellation helpers for the master DAG (05_enterprise_master).

  unpause_children      makes sure the DAGs the master triggers are switched on (a triggered run of a paused DAG
                        would wait for ever)
  sdi_marts_ready       cross-mart dependency sensor: Phase 1 + Phase 2 marts have loaded every landed file and
                        refreshed their summary tables after the last load
  cold_chain_mart_ready cross-mart dependency sensor: same for the Phase 3 (IoT) mart
  run_quality_checks    cross-mart data-quality checks after the constellation refresh -> audit.dq_check_log
"""
from __future__ import annotations

from config import INCOMING_DIR, STREAM_DIR


def unpause_children(dag_ids):
    from airflow.models import DagModel
    from airflow.utils.session import create_session
    switched = []
    with create_session() as session:
        for dag_id in dag_ids:
            dm = session.query(DagModel).filter(DagModel.dag_id == dag_id).one_or_none()
            if dm is None:
                raise RuntimeError(f"DAG {dag_id} not found - is the file in dags/?")
            if dm.is_paused:
                dm.is_paused = False
                switched.append(dag_id)
    print(f"switched on: {switched or 'nothing (all were on)'}")
    return switched


def _pending(directory) -> int:
    from ingestion import pending_files
    from pathlib import Path
    return len(pending_files(Path(directory)))


def _one(sql: str):
    from db import cursor
    with cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()


def sdi_marts_ready() -> bool:
    waiting = _pending(INCOMING_DIR)
    last_load, last_refresh = _one("""
        SELECT (SELECT max(finished_at) FROM audit.batch_load_log WHERE status = 'success'),
               (SELECT max(executed_at) FROM audit.etl_step_log
                WHERE step_name = '31_refresh_materialized_views.sql' AND status = 'success')""")
    ready = waiting == 0 and (last_load is None or (last_refresh is not None and last_refresh >= last_load))
    print(f"files waiting: {waiting}, last load: {last_load}, last refresh: {last_refresh} -> ready: {ready}")
    return ready


def cold_chain_mart_ready() -> bool:
    waiting = _pending(STREAM_DIR)
    last_stream, last_refresh = _one("""
        SELECT (SELECT max(window_end) FROM audit.stream_metrics),
               (SELECT max(executed_at) FROM audit.etl_step_log
                WHERE step_name = '33_p3_refresh_materialized_views.sql' AND status = 'success')""")
    ready = waiting == 0 and (last_stream is None or (last_refresh is not None and last_refresh >= last_stream))
    print(f"stream files waiting: {waiting}, last micro-batch: {last_stream}, last refresh: {last_refresh} "
          f"-> ready: {ready}")
    return ready


# name, severity, SQL returning (passed boolean, detail text)
CHECKS = [
    ("Constellation stock = inventory fact (packs shipped)", "critical", """
        SELECT a = b, 'summary ' || a || ' / fact ' || b FROM
        (SELECT (SELECT COALESCE(sum(shipped_qty), 0) FROM dwh.mv_enterprise_360_monthly) a,
                (SELECT COALESCE(sum(shipped_qty), 0) FROM dwh.fact_inventory_snapshot) b) x"""),
    ("Constellation deliveries = delivery fact (packs received)", "critical", """
        SELECT a = b, 'summary ' || a || ' / fact ' || b FROM
        (SELECT (SELECT COALESCE(sum(delivered_packs), 0) FROM dwh.mv_enterprise_360_monthly) a,
                (SELECT COALESCE(sum(received_qty), 0) FROM dwh.fact_inbound_delivery
                 WHERE delivery_date <= (SELECT max(snapshot_date) FROM dwh.fact_inventory_snapshot)) b) x"""),
    ("Demand summary = sales fact (packs sold)", "critical", """
        SELECT a = b, 'summary ' || a || ' / fact ' || b FROM
        (SELECT (SELECT COALESCE(sum(pharmacy_packs_sold), 0) FROM dwh.mv_enterprise_demand_monthly) a,
                (SELECT COALESCE(sum(f.quantity), 0) FROM dwh.fact_sales f JOIN dwh.dim_date d ON d.date_key = f.date_key
                 WHERE d.month_start <= (SELECT date_trunc('month', max(snapshot_date)) FROM dwh.fact_inventory_snapshot)) b) x"""),
    ("Demand summary = hospital demand fact (packs consumed)", "critical", """
        SELECT a = b, 'summary ' || a || ' / fact ' || b FROM
        (SELECT (SELECT COALESCE(sum(hospital_consumed), 0) FROM dwh.mv_enterprise_demand_monthly) a,
                (SELECT COALESCE(sum(f.actual_qty), 0) FROM dwh.fact_hospital_demand f
                 JOIN dwh.dim_date d ON d.date_key = f.month_date_key
                 WHERE d.month_start <= (SELECT date_trunc('month', max(snapshot_date)) FROM dwh.fact_inventory_snapshot)) b) x"""),
    ("Conformed dim_medicine: every fact medicine has a current version", "critical", """
        WITH ids AS (
            SELECT DISTINCT m.medicine_id FROM dwh.dim_medicine m
            WHERE m.medicine_key IN (SELECT medicine_key FROM dwh.fact_sales UNION SELECT medicine_key FROM dwh.fact_hospital_demand
                                     UNION SELECT medicine_key FROM dwh.fact_inventory_snapshot
                                     UNION SELECT medicine_key FROM dwh.fact_manufacturing_batch
                                     UNION SELECT medicine_key FROM dwh.fact_inbound_delivery))
        SELECT count(*) = 0, count(*) || ' medicine(s) without a current version'
        FROM ids WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_medicine c WHERE c.medicine_id = ids.medicine_id AND c.is_current)"""),
    ("Load reconciliation: no unexplained rows", "critical", """
        SELECT COALESCE(sum(unexplained_rows), 0) = 0, COALESCE(sum(unexplained_rows), 0) || ' unexplained rows'
        FROM audit.load_reconciliation"""),
    ("Marts in sync: sales, hospital and stock end in the same month", "warning", """
        SELECT count(DISTINCT m) = 1, string_agg(t || ' ' || to_char(m, 'Mon YYYY'), ', ') FROM (
            SELECT 'sales' t, date_trunc('month', max(sale_date)) m FROM dwh.fact_sales
            UNION ALL SELECT 'hospital', max(d.month_start) FROM dwh.fact_hospital_demand f
                      JOIN dwh.dim_date d ON d.date_key = f.month_date_key
            UNION ALL SELECT 'stock', date_trunc('month', max(snapshot_date)) FROM dwh.fact_inventory_snapshot) x"""),
    ("Sensors and stock end on the same day", "warning", """
        SELECT s = e, 'stock up to ' || s || ', sensors up to ' || e FROM
        (SELECT (SELECT max(snapshot_date) FROM dwh.fact_inventory_snapshot) s,
                (SELECT max(event_date) FROM dwh.fact_sensor_reading) e) x"""),
    ("Every warehouse-medicine pair in stock has an action", "warning", """
        SELECT a = b, a || ' actions / ' || b || ' pairs' FROM
        (SELECT (SELECT count(*) FROM dwh.mv_replenishment_actions) a,
                (SELECT count(*) FROM (SELECT DISTINCT warehouse_key, medicine_key FROM dwh.fact_inventory_snapshot
                 WHERE snapshot_date = (SELECT max(snapshot_date) FROM dwh.fact_inventory_snapshot)) p) b) x"""),
]


def _run_checks(run_id):
    from db import cursor
    results = []
    with cursor() as cur:
        for name, severity, sql in CHECKS:
            cur.execute(sql)
            passed, detail = cur.fetchone()
            results.append((run_id, name, severity, bool(passed), detail))
    return results


def run_quality_checks(**context):
    from db import cursor, run_sql_file
    run_id = context.get("run_id", "manual")
    results = _run_checks(run_id)
    if any(not r[3] and r[2] == "critical" for r in results):
        # a mart may have loaded new rows between the refresh and the checks: refresh once more and check again
        run_sql_file("35_p4_refresh_constellation.sql", run_id)
        results = _run_checks(run_id)
    with cursor() as cur:
        cur.executemany("""INSERT INTO audit.dq_check_log (run_id, check_name, severity, passed, detail)
                           VALUES (%s,%s,%s,%s,%s)""", results)
    for r in results:
        print(f"{'PASS' if r[3] else 'FAIL'}  [{r[2]}] {r[1]}: {r[4]}")
    failed = [r[1] for r in results if not r[3] and r[2] == "critical"]
    if failed:
        raise ValueError(f"critical data-quality checks failed: {failed}")
    return sum(r[3] for r in results)
