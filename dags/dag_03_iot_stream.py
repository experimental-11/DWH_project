"""DAG 03 - Phase 3 pipeline: IoT streaming + End-to-End Traceability & Cold Chain Performance mart.

Runs every 2 minutes (micro-batch):
  setup / create_phase3_schema : schemas, audit tables and the Phase 3 tables (idempotent)
  wait_for_stream_files        : file watcher on data/incoming_stream/ (skips quietly if nothing landed)
  stream_micro_batches         : streams the files into staging.iot_readings in micro-batches and records
                                 throughput, latency and malformed rows (audit.stream_metrics)
  transform_phase3             : cleaned IoT view -> shipment (truck trip), device, alert-profile dimensions
                                 -> sensor-reading fact (dynamic range validation against the medicines'
                                 allowed temperatures) -> hourly thermal-exposure fact -> shipment cold-chain
                                 fact (with OTIF and freight cost from Phase 2 deliveries)
  query_layer_phase3           : indexes and the daily cold-chain summary table -> refresh

The transform also runs when no new sensor file arrived (trigger rule "none failed"), so new deliveries loaded
by DAG 02 appear in the shipment and traceability tables within 2 minutes.
New readings are produced by the streaming generator DAG 04 (04_iot_sensor_simulator).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

from observability import DAG_CALLBACKS, TASK_CALLBACKS


def sql_task(filename):
    def _run(**context):
        from db import run_sql_file
        secs = run_sql_file(filename, context["run_id"])
        print(f"{filename} finished in {secs:.2f}s")
    return _run


def _waiting():
    from config import STREAM_DIR
    from ingestion import files_waiting
    return files_waiting(str(STREAM_DIR))


def _stream(**context):
    from streaming import stream_pending
    return stream_pending(**context)


with DAG(
    dag_id="03_iot_stream_ingestion",
    description="Phase 3: micro-batch IoT streaming -> traceability & cold-chain mart (every 2 minutes)",
    start_date=datetime(2026, 11, 1),
    schedule="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "dwh-team", "retries": 1, "retry_delay": timedelta(seconds=20), **TASK_CALLBACKS},
    tags=["phase3", "streaming", "cold-chain"],
    **DAG_CALLBACKS,
) as dag:
    setup = PythonOperator(task_id="setup_schemas", python_callable=sql_task("01_schemas_and_audit.sql"))
    ddl3 = PythonOperator(task_id="create_phase3_schema", python_callable=sql_task("06_p3_ddl.sql"))
    wait = PythonSensor(task_id="wait_for_stream_files", python_callable=_waiting,
                        poke_interval=15, timeout=100, mode="reschedule", soft_fail=True)
    stream = PythonOperator(task_id="stream_micro_batches", python_callable=_stream)

    with TaskGroup("transform_phase3") as transform_phase3:
        views3 = PythonOperator(task_id="build_iot_staging_view", python_callable=sql_task("08_p3_staging_views.sql"),
                                trigger_rule=TriggerRule.NONE_FAILED)
        dims3 = PythonOperator(task_id="load_shipment_device_alert_dims", python_callable=sql_task("14_p3_load_dims.sql"))
        f_read = PythonOperator(task_id="load_fact_sensor_reading",
                                python_callable=sql_task("25_p3_load_fact_sensor_reading.sql"))
        f_hour = PythonOperator(task_id="load_fact_thermal_exposure_hourly",
                                python_callable=sql_task("26_p3_load_fact_thermal_hourly.sql"))
        f_ship = PythonOperator(task_id="load_fact_shipment_cold_chain",
                                python_callable=sql_task("27_p3_load_fact_shipment_cold_chain.sql"))
        views3 >> dims3 >> f_read >> f_hour >> f_ship

    with TaskGroup("query_layer_phase3") as query_layer_phase3:
        build3 = PythonOperator(task_id="build_phase3_indexes_and_mvs", python_callable=sql_task("32_p3_query_layer.sql"))
        refresh3 = PythonOperator(task_id="refresh_phase3_materialized_views",
                                  python_callable=sql_task("33_p3_refresh_materialized_views.sql"))
        build3 >> refresh3

    setup >> ddl3 >> wait >> stream >> transform_phase3 >> query_layer_phase3
