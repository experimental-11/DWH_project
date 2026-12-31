-- =====================================================================================
-- 09  PHASE 4 (Enterprise Fact Constellation) - observability tables, idempotent
--   pipeline_run_log     one row per finished DAG run (all DAGs): duration, state and whether it met its SLA
--   task_event_log       task retries and failures (retry policy evidence)
--   sla_miss_log         SLA misses reported by Airflow's own SLA checker (scheduled runs)
--   dq_check_log         cross-mart data-quality checks run by the master DAG after every constellation build
-- =====================================================================================
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.pipeline_run_log (
    id            BIGSERIAL PRIMARY KEY,
    dag_id        TEXT,
    run_id        TEXT,
    run_type      TEXT,              -- scheduled | manual (triggered by a person or by the master DAG)
    state         TEXT,              -- success | failed
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,
    duration_s    NUMERIC(12,1),
    sla_target_s  INT,
    sla_met       BOOLEAN,
    failed_tasks  TEXT,
    logged_at     TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_prl_dag_time ON audit.pipeline_run_log (dag_id, finished_at);

CREATE TABLE IF NOT EXISTS audit.task_event_log (
    id          BIGSERIAL PRIMARY KEY,
    dag_id      TEXT,
    task_id     TEXT,
    run_id      TEXT,
    event       TEXT,                -- retry | failed
    try_number  INT,
    error       TEXT,
    logged_at   TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit.sla_miss_log (
    id          BIGSERIAL PRIMARY KEY,
    dag_id      TEXT,
    task_id     TEXT,
    run_id      TEXT,
    expected_by TIMESTAMPTZ,
    logged_at   TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit.dq_check_log (
    id          BIGSERIAL PRIMARY KEY,
    run_id      TEXT,
    check_name  TEXT,
    severity    TEXT,                -- critical (fails the run) | warning
    passed      BOOLEAN,
    detail      TEXT,
    checked_at  TIMESTAMPTZ DEFAULT now()
);

