"""Phase 4: pipeline-run, retry and SLA logging shared by every DAG.

Attached to all DAGs (01-05):
  on_dag_success / on_dag_failure : one row per finished DAG run in audit.pipeline_run_log, with its duration and
                                    whether it met its SLA (config.SLA_SECONDS)
  on_task_retry / on_task_failure : one row per task retry or failure in audit.task_event_log (retry policy evidence)
  sla_miss_callback               : SLA misses found by Airflow's own SLA checker (scheduled runs) -> audit.sla_miss_log
Logging must never break a pipeline, so every callback swallows its own errors (they still show in the task log).
"""
from __future__ import annotations

from datetime import datetime, timezone

from config import SLA_SECONDS


def _insert(sql: str, params: tuple):
    from db import cursor, run_sql_file
    try:
        with cursor() as cur:
            cur.execute(sql, params)
    except Exception as exc:                       # first run: the Phase 4 audit tables may not exist yet
        if "does not exist" not in str(exc):
            raise
        run_sql_file("09_p4_ddl.sql")
        with cursor() as cur:
            cur.execute(sql, params)


def _log_run(context, state: str):
    try:
        dr = context["dag_run"]
        start = dr.start_date or datetime.now(timezone.utc)
        end = dr.end_date or datetime.now(timezone.utc)
        duration = max((end - start).total_seconds(), 0)
        target = SLA_SECONDS.get(dr.dag_id)
        failed = ""
        try:
            failed = ", ".join(sorted(ti.task_id for ti in dr.get_task_instances(state="failed")))
        except Exception:
            pass
        run_type = getattr(dr.run_type, "value", str(dr.run_type))
        _insert("""INSERT INTO audit.pipeline_run_log
                   (dag_id, run_id, run_type, state, started_at, finished_at, duration_s, sla_target_s, sla_met,
                    failed_tasks)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (dr.dag_id, dr.run_id, run_type, state, start, end, round(duration, 1), target,
                 None if target is None else (state == "success" and duration <= target), failed or None))
    except Exception as exc:
        print(f"pipeline_run_log not written: {exc}")


def on_dag_success(context):
    _log_run(context, "success")


def on_dag_failure(context):
    _log_run(context, "failed")


def _log_task(context, event: str):
    try:
        ti = context["task_instance"]
        _insert("""INSERT INTO audit.task_event_log (dag_id, task_id, run_id, event, try_number, error)
                   VALUES (%s,%s,%s,%s,%s,%s)""",
                (ti.dag_id, ti.task_id, ti.run_id, event, ti.try_number, str(context.get("exception") or "")[:1000]))
    except Exception as exc:
        print(f"task_event_log not written: {exc}")


def on_task_retry(context):
    _log_task(context, "retry")


def on_task_failure(context):
    _log_task(context, "failed")


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    try:
        for sla in slas:
            _insert("""INSERT INTO audit.sla_miss_log (dag_id, task_id, run_id, expected_by)
                       VALUES (%s,%s,%s,%s)""",
                    (sla.dag_id, sla.task_id, str(sla.execution_date), sla.timestamp))
    except Exception as exc:
        print(f"sla_miss_log not written: {exc}")


# retry policy + callbacks for default_args (DAGs merge this into their own default_args)
TASK_CALLBACKS = {"on_retry_callback": on_task_retry, "on_failure_callback": on_task_failure}
DAG_CALLBACKS = {"on_success_callback": on_dag_success, "on_failure_callback": on_dag_failure}
