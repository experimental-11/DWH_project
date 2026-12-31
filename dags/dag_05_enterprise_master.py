"""DAG 05 - Phase 4 master workflow: Enterprise Fact Constellation (360-degree inventory intelligence).

One DAG that runs the whole platform in the right order:
  setup                       : audit + Phase 4 tables (idempotent)
  switch_on_child_dags        : DAGs 02 and 03 (and 01 if a new month is requested) must be on, or their
                                triggered runs would wait for ever
  new_month_requested         : only when the run is started with {"generate_month": true}
  run_01_generate_month       : triggers DAG 01 (one new month of the 6 batch files) and waits for it
  run_02_sdi_inventory_marts  : triggers DAG 02 (Phase 1 sales & demand + Phase 2 inventory marts) and waits
  stream_sensors_to_batch_end : only with generate_month: streams the IoT sensors up to the last day of the new
                                month (same generator as DAG 04, capped at the end of the batch data), so the
                                cold-chain mart ends on the same day as the stock
  run_03_cold_chain_mart      : triggers DAG 03 (Phase 3 IoT / cold-chain mart) and waits; runs after 02 because
                                its shipment fact uses the deliveries loaded by 02
  sensor_*_ready              : cross-mart dependency sensors - wait until every landed file is loaded AND the
                                mart's summary tables were refreshed after the last load
  build / refresh constellation: 34 / 35 - the drill-across summary tables over all three marts
  cross_mart_quality_checks   : reconciliation + conformed-dimension checks (audit.dq_check_log); critical = fail
  observability               : storage metrics + query benchmarks for the DE dashboards

Retry policy: 3 retries with exponential back-off (1 -> 2 -> 4 min, at most 10), 30-minute time-out per task.
SLA: every task should finish within 20 minutes of the scheduled time (Airflow SLA checker -> audit.sla_miss_log),
and the whole run within 30 minutes (config.SLA_SECONDS -> audit.pipeline_run_log).
Hourly schedule (paused when first created); it never creates data unless generate_month is true.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

from observability import DAG_CALLBACKS, TASK_CALLBACKS, sla_miss_callback

default_args = {
    "owner": "dwh-team",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=30),
    "sla": timedelta(minutes=20),
    **TASK_CALLBACKS,
}


def sql_task(*filenames):
    def _run(**context):
        from db import run_sql_file
        for f in filenames:
            print(f"{f} finished in {run_sql_file(f, context['run_id']):.2f}s")
    return _run


def _children(**context):
    from enterprise import unpause_children
    ids = ["02_sdi_pipeline", "03_iot_stream_ingestion"]
    if context["params"].get("generate_month"):
        ids.insert(0, "01_generate_source_data")
    return unpause_children(ids)


def _want_month(**context):
    return bool(context["params"].get("generate_month"))


def _catch_up_sensors(**context):
    if not context["params"].get("generate_month"):
        print("no new month requested: sensors are not moved")
        return None
    from db import cursor
    from generator import generate_source
    s = generate_source("07_iot_streaming_data", scale=60, run_id=context["run_id"])   # capped at the batch end
    print(s)
    if s.get("output_file"):
        with cursor() as cur:
            cur.execute("""INSERT INTO audit.generation_log
                (run_id, source_key, rows_before, rows_generated, bad_rows_injected, rows_after,
                 growth_pct, target_period, method, output_file) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (context["run_id"], s["source"], s["rows_before"], s["rows_generated"], s["bad_rows_injected"],
                 s["rows_after"], s["growth_pct"], s["target_period"], s["method"], s["output_file"]))
    return s


def _sdi_ready():
    from enterprise import sdi_marts_ready
    return sdi_marts_ready()


def _cc_ready():
    from enterprise import cold_chain_mart_ready
    return cold_chain_mart_ready()


def _dq(**context):
    from enterprise import run_quality_checks
    return run_quality_checks(**context)


def _storage(**context):
    from metrics import capture_storage_metrics
    return capture_storage_metrics(**context)


def _bench(**context):
    from metrics import benchmark_queries
    return benchmark_queries(**context)


with DAG(
    dag_id="05_enterprise_master",
    description="Phase 4: master workflow over all marts -> enterprise fact constellation (360 inventory intelligence)",
    start_date=datetime(2026, 11, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    dagrun_timeout=timedelta(hours=1),
    params={"generate_month": Param(False, type="boolean",
                                    description="true = first create one new month of batch data (DAG 01)")},
    default_args=default_args,
    sla_miss_callback=sla_miss_callback,
    tags=["phase4", "master", "constellation"],
    **DAG_CALLBACKS,
) as dag:
    setup = PythonOperator(task_id="setup_schemas",
                           python_callable=sql_task("01_schemas_and_audit.sql", "09_p4_ddl.sql"))
    children = PythonOperator(task_id="switch_on_child_dags", python_callable=_children)
    want = ShortCircuitOperator(task_id="new_month_requested", python_callable=_want_month,
                                ignore_downstream_trigger_rules=False)   # only skips DAG 01, not the rest
    gen = TriggerDagRunOperator(task_id="run_01_generate_month", trigger_dag_id="01_generate_source_data",
                                wait_for_completion=True, poke_interval=20, allowed_states=["success"],
                                failed_states=["failed"])

    with TaskGroup("run_marts") as marts:
        sdi = TriggerDagRunOperator(task_id="run_02_sdi_inventory_marts", trigger_dag_id="02_sdi_pipeline",
                                    wait_for_completion=True, poke_interval=20, allowed_states=["success"],
                                    failed_states=["failed"], trigger_rule=TriggerRule.NONE_FAILED)
        sensors_up = PythonOperator(task_id="stream_sensors_to_batch_end", python_callable=_catch_up_sensors)
        iot = TriggerDagRunOperator(task_id="run_03_cold_chain_mart", trigger_dag_id="03_iot_stream_ingestion",
                                    wait_for_completion=True, poke_interval=20, allowed_states=["success"],
                                    failed_states=["failed"])
        sdi >> sensors_up >> iot

    with TaskGroup("cross_mart_sensors") as sensors:
        PythonSensor(task_id="sensor_sdi_inventory_marts_ready", python_callable=_sdi_ready,
                     poke_interval=30, timeout=1200, mode="reschedule")
        PythonSensor(task_id="sensor_cold_chain_mart_ready", python_callable=_cc_ready,
                     poke_interval=30, timeout=1200, mode="reschedule")

    with TaskGroup("constellation") as constellation:
        build = PythonOperator(task_id="build_constellation_indexes_and_mvs",
                               python_callable=sql_task("34_p4_constellation.sql"))
        refresh = PythonOperator(task_id="refresh_constellation", python_callable=sql_task("35_p4_refresh_constellation.sql"))
        dq = PythonOperator(task_id="cross_mart_quality_checks", python_callable=_dq)
        build >> refresh >> dq

    with TaskGroup("observability") as observability:
        PythonOperator(task_id="capture_storage_metrics", python_callable=_storage)
        PythonOperator(task_id="benchmark_dashboard_queries", python_callable=_bench)

    setup >> children >> want >> gen >> marts
    children >> marts
    marts >> sensors >> constellation >> observability
