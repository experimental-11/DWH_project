"""DAG 04 - Streaming data generator (IoT sensor simulator).

The streaming counterpart of DAG 01. Every 2 minutes it creates a small file of NEW sensor
readings (temperature, humidity, door, shock, GPS) for the 24 warehouse-zone loggers and for the
shipments on the road, and drops it into data/incoming_stream/. DAG 03 picks the file up and
streams it into staging.iot_readings in micro-batches. Details: include/sensor_sim.py.

Each tick moves the sensor clock forward STREAM_SIM["hours_per_tick"] hours (default 24, so one
month of sensor time takes about one hour). It is PAUSED when first created: switch it on only
when you want live sensor data (for example in the demo), and off again afterwards.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from observability import DAG_CALLBACKS, TASK_CALLBACKS

KEY = "07_iot_streaming_data"


def _emit(**context):
    from generator import generate_source
    scale = float(context["params"].get("scale", 1.0))
    # run_id makes a retry finish the same tick instead of emitting another one
    return generate_source(KEY, scale=scale, run_id=context["run_id"])


def _log(**context):
    from db import cursor
    s = context["ti"].xcom_pull(task_ids="emit_sensor_readings")
    with cursor() as cur:
        cur.execute("""INSERT INTO audit.generation_log
            (run_id, source_key, rows_before, rows_generated, bad_rows_injected, rows_after,
             growth_pct, target_period, method, output_file)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (context["run_id"], s["source"], s["rows_before"], s["rows_generated"], s["bad_rows_injected"],
             s["rows_after"], s["growth_pct"], s["target_period"], s["method"], s["output_file"]))
    print(s)


with DAG(
    dag_id="04_iot_sensor_simulator",
    description="Streaming generator: emits new IoT sensor readings every 2 minutes for DAG 03",
    start_date=datetime(2026, 11, 1),
    schedule="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    params={"scale": 1.0},
    default_args={"owner": "dwh-team", "retries": 1, **TASK_CALLBACKS},
    tags=["streaming", "generator"],
    **DAG_CALLBACKS,
) as dag:
    emit = PythonOperator(task_id="emit_sensor_readings", python_callable=_emit)
    log = PythonOperator(task_id="log_generation_stats", python_callable=_log)
    emit >> log
