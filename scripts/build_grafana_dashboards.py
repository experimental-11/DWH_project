"""Build the Phase 1 data-engineering dashboards for Grafana (provisioned JSON).

    py -3.12 scripts/build_grafana_dashboards.py

Writes one JSON file per dashboard into grafana/provisioning/dashboards/json/ (old JSON files
there are removed first). Grafana loads them automatically (see dashboards.yml next to them);
restart Grafana (`docker compose restart grafana`) after rebuilding. Panels read the audit.*
and dwh.* tables that the pipeline fills, so the dashboards move after every pipeline run.

Dashboards (plan document, Core DE requirements):
  1. Batch ingestion      - load duration per file, rows per batch, success rate
  2. Streaming ingestion  - throughput (events/s), end-to-end latency, malformed rows
  3. Storage & staging    - row counts, storage footprint (MB) per source domain, date coverage
  4. Transformation       - step durations, rows per dim/fact, validation rejects, SCD2 history
  5. Query layer          - queries executed, query error rate, avg execution time per dashboard
                            widget, daily active query count, and the 3 business queries (Q1-Q3)

BI dashboards (Milestone 2, folder "Pharma BI - Phase 1 SDI"), all read from materialized views:
  BI 1. Sales performance   - revenue, margin, selling price, channels, states, top medicines, disease areas
  BI 2. Demand & supply risk - hospital forecast vs actual, unfulfilled demand, fast vs slow movers
Phase 2 BI (folder "Pharma BI - Phase 2 Inventory"): BI 3 stock health, BI 4 expiry risk, BI 5 FEFO & operations.
Phase 3 BI (folder "Pharma BI - Phase 3 Cold Chain"): BI 6 cold-chain excursions (heat maps), BI 7 carrier OTIF &
freight cost, BI 8 batch traceability - read dwh.mv_cold_chain_daily, fact_shipment_cold_chain, mv_batch_traceability.
KPI cards show the last 12 months, the change vs the 12 months before, and whether the target is met.
Every BI panel logs its own fetch (time + rows) to audit.query_log (variant 'bi_dashboard'),
which feeds the Daily Active Query Count and per-widget execution time on dashboard 5.
"""
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "grafana/provisioning/dashboards/json"
BI_DIR = ROOT / "grafana/provisioning/dashboards/bi"
BI2_DIR = ROOT / "grafana/provisioning/dashboards/bi_phase2"
BI3_DIR = ROOT / "grafana/provisioning/dashboards/bi_phase3"
DS = {"type": "grafana-postgresql-datasource", "uid": "pharma_dwh"}

# categorical slots (validated reference palette, dark-surface steps - Grafana's default theme)
BLUE, ORANGE, PLUM, YELLOW = "#257de0", "#d95926", "#a3399a", "#c98500"
AMBER = "#c98500"   # BI dashboards use amber instead of orange: orange looked too close to the status red
# Extra BI colours: every chart in a BI dashboard gets its own colour so unrelated charts never look related.
# Chosen by OKLab distance (all colours on a dashboard >= 10 apart, no greens/reds); multi-line sets pass the CVD checks.
TEAL, SIENNA, VIOLET = "#0089a8", "#a0522d", "#6a4ce2"
NAVY_DK, BROWN_DK, LAVENDER = "#24367d", "#5e3a1a", "#8e7cc3"
PLUM_DK = "#5b2150"
# Series colours carry identity only. Green and red are reserved for status (good / bad, target met / missed)
# so a chart line can never be mistaken for "target met". Blue, amber and plum pass the colour-blind and
# normal-vision separation checks as a set on the light (white) surface.
GOOD, CRITICAL = "#0ca30c", "#e66767"   # status colours: success / failure only
# urgency scale for the BI 4 expiry-band donut only (most urgent = darkest red)
RISK_1_30, RISK_31_60, RISK_61_90 = "#b2182b", "#e66101", "#f2b134"


# ----------------------------------------------------------------------------- panel helpers
def _target(sql, fmt="table", ds=DS):
    return {"refId": "A", "datasource": ds, "editorMode": "code", "rawQuery": True,
            "format": fmt, "rawSql": sql.strip()}


def _base(title, desc, kind, x, y, w, h, sql, fmt="table", ds=DS):
    return {"type": kind, "title": title, "description": desc, "datasource": ds,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [_target(sql, fmt, ds)],
            "fieldConfig": {"defaults": {}, "overrides": []}, "options": {}}


def stat(title, desc, x, y, sql, unit="none", color=BLUE, decimals=None, w=6, h=4, thresholds=None, text_value=False):
    p = _base(title, desc, "stat", x, y, w, h, sql)
    d = p["fieldConfig"]["defaults"]
    d["unit"] = unit
    if decimals is not None:
        d["decimals"] = decimals
    if thresholds:
        d["color"] = {"mode": "thresholds"}
        d["thresholds"] = {"mode": "absolute", "steps": thresholds}
    else:
        d["color"] = {"mode": "fixed", "fixedColor": color}
    # a stat shows only numeric fields by default; text values (e.g. a date span) need "/.*/"
    p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/" if text_value else "", "values": False},
                    "colorMode": "value", "graphMode": "none", "textMode": "value_and_name",
                    "justifyMode": "center", "wideLayout": True}
    return p


def bar(title, desc, x, y, w, h, sql, x_field, unit="none", horizontal=True,
        colors=None, stacked=False, value_labels="auto", color_one=BLUE):
    p = _base(title, desc, "barchart", x, y, w, h, sql)
    p["fieldConfig"]["defaults"] = {
        "unit": unit,
        "color": {"mode": "fixed", "fixedColor": color_one},
        "custom": {"fillOpacity": 85, "lineWidth": 0, "gradientMode": "none",
                   "axisGridShow": True, "axisSoftMin": 0},
    }
    p["fieldConfig"]["overrides"] = [
        {"matcher": {"id": "byName", "options": name},
         "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
        for name, c in (colors or {}).items()]
    p["options"] = {"orientation": "horizontal" if horizontal else "vertical", "xField": x_field,
                    "showValue": value_labels, "stacking": "normal" if stacked else "none",
                    "groupWidth": 0.7, "barWidth": 0.85, "barRadius": 0.1,
                    "legend": {"showLegend": bool(colors and len(colors) > 1),
                               "displayMode": "list", "placement": "bottom"},
                    "tooltip": {"mode": "multi", "sort": "desc"},
                    "xTickLabelRotation": 0, "xTickLabelSpacing": 0}
    return p


def timeseries(title, desc, x, y, w, h, sql, unit="none", color=BLUE, draw="line", multi=False, colors=None,
               shades=False, area=False):
    """colors: {series name: colour} for a fixed colour per series; shades=True: shades of `color` (series
    names unknown in advance); otherwise multi-series use Grafana's classic palette (engineering dashboards)."""
    p = _base(title, desc, "timeseries", x, y, w, h, sql, fmt="time_series")
    if shades:
        mode = {"mode": "shades", "fixedColor": color}
    elif multi and not colors:
        mode = {"mode": "palette-classic"}
    else:
        mode = {"mode": "fixed", "fixedColor": color}
    p["fieldConfig"]["overrides"] = [
        {"matcher": {"id": "byName", "options": name},
         "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
        for name, c in (colors or {}).items()]
    p["fieldConfig"]["defaults"] = {
        "unit": unit,
        "color": mode,
        "custom": {"drawStyle": draw, "lineWidth": 2, "fillOpacity": (35 if area else 8) if draw == "line" else 80,
                   "pointSize": 8, "showPoints": "auto", "spanNulls": True,
                   "axisSoftMin": 0, "lineInterpolation": "linear"},
    }
    p["options"] = {"legend": {"showLegend": multi, "displayMode": "list", "placement": "bottom"},
                    "tooltip": {"mode": "multi", "sort": "desc"}}
    return p


def stacked(panel):
    """Stack the series of a trend chart (e.g. expired + damaged = the month's total)."""
    panel["fieldConfig"]["defaults"]["custom"]["stacking"] = {"mode": "normal", "group": "A"}
    return panel


def table(title, desc, x, y, w, h, sql, overrides=None, ds=DS):
    p = _base(title, desc, "table", x, y, w, h, sql, ds=ds)
    p["fieldConfig"]["defaults"] = {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}}
    p["fieldConfig"]["overrides"] = overrides or []
    p["options"] = {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}}
    return p


def status_colors(field):
    """Colour the text of a status column: success = green, anything else = red (+ the word)."""
    return [{"matcher": {"id": "byName", "options": field}, "properties": [
        {"id": "custom.cellOptions", "value": {"type": "color-text"}},
        {"id": "mappings", "value": [{"type": "value", "options": {
            "success": {"color": GOOD, "index": 0, "text": "✔ success"},
            "failed": {"color": CRITICAL, "index": 1, "text": "✖ failed"}}}]}]}]


def row(title, y):
    """Section header that groups the panels below it (click to collapse)."""
    return {"type": "row", "title": title, "collapsed": False, "panels": [],
            "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}}


def text(md, x, y, w=24, h=3):
    return {"type": "text", "title": "", "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "options": {"mode": "markdown", "content": md}}


def dashboard(uid, title, panels, time_from="now-24h", tags=(), refresh="10s", variables=()):
    for i, p in enumerate(panels, 1):
        p["id"] = i
    return {"uid": uid, "title": title, "tags": ["phase1", "pharma", *tags], "timezone": "browser",
            "schemaVersion": 39, "version": 1, "editable": True, "graphTooltip": 1,
            "refresh": refresh, "time": {"from": time_from, "to": "now"},
            "templating": {"list": list(variables)},
            "timepicker": {"refresh_intervals": ["5s", "10s", "30s", "1m", "5m"]},
            "panels": panels}


def variable(name, label, sql, multi=False):
    """Dropdown filled by a SQL query (first value selected by default; multi = pick several or All)."""
    v = {"name": name, "label": label, "type": "query", "datasource": DS, "query": sql,
         "definition": sql, "refresh": 1, "sort": 0, "multi": multi, "includeAll": multi,
         "current": {}, "hide": 0}
    if multi:
        v["current"] = {"selected": True, "text": ["All"], "value": ["$__all"]}
    return v


def pie(title, desc, x, y, w, h, sql, colors=None, unit="none", labels=("name", "percent"), legend_sort=None):
    p = _base(title, desc, "piechart", x, y, w, h, sql)
    p["fieldConfig"]["defaults"] = {"unit": unit, "color": {"mode": "palette-classic"}}
    p["fieldConfig"]["overrides"] = [
        {"matcher": {"id": "byName", "options": name},
         "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
        for name, c in (colors or {}).items()]
    legend_sort = legend_sort or {}
    p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": True},
                    "pieType": "donut", "displayLabels": list(labels),
                    "legend": {"showLegend": True, "displayMode": "table", "placement": "right",
                               "values": ["value", "percent"], **legend_sort},
                    "tooltip": {"mode": "single"}}
    return p


def logged(widget, sql):
    """Wrap a BI panel query so every fetch is timed and counted in audit.query_log.

    The panel query runs once (MATERIALIZED CTE); the data-modifying CTE always executes, counts the
    rows (which forces the panel query to finish first) and then reads the clock, so duration_ms is
    the real time of this fetch. This is the 'counter incremented every time a BI component fetches
    data' behind the Daily Active Query Count."""
    w = widget.replace("'", "''")
    return (f"WITH r AS MATERIALIZED (\n{sql.strip()}\n),\n_log AS (\n"
            "  INSERT INTO audit.query_log (run_id, widget_name, variant, started_at, duration_ms, rows_returned, status)\n"
            f"  SELECT 'grafana', '{w}', 'bi_dashboard', statement_timestamp(),\n"
            "         extract(epoch FROM clock_timestamp() - statement_timestamp()) * 1000, c.n, 'success'\n"
            "  FROM (SELECT count(*) AS n FROM r) c\n)\nSELECT * FROM r")


# ----------------------------------------------------------------------------- 1. batch ingestion
batch = dashboard("pharma-batch-ingestion", "1 · Batch Ingestion", [
    text("**Batch ingestion.** A Python file watcher (Airflow sensor) picks up CSVs landing in `data/incoming/` and "
         "COPYs each one into `staging.<table>`. Every file load is timed and logged to `audit.batch_load_log`.", 0, 0),
    stat("Batch success rate", "successful file loads / attempted file loads x 100", 0, 3, """
SELECT round(100.0 * count(*) FILTER (WHERE status = 'success') / NULLIF(count(*), 0), 1) AS "success rate"
FROM audit.batch_load_log""", unit="percent", decimals=1,
         thresholds=[{"color": CRITICAL, "value": None}, {"color": YELLOW, "value": 90}, {"color": GOOD, "value": 99.9}]),
    stat("Files loaded", "Number of file loads attempted", 6, 3,
         "SELECT count(*) AS files FROM audit.batch_load_log"),
    stat("Rows loaded to staging", "Total rows read from CSV and inserted into staging (len(df))", 12, 3,
         "SELECT COALESCE(sum(rows_loaded),0) AS rows FROM audit.batch_load_log WHERE status='success'", unit="short"),
    stat("Total load time", "Sum of batch load durations (end - start timestamp per file)", 18, 3,
         "SELECT COALESCE(sum(duration_s),0) AS seconds FROM audit.batch_load_log", unit="s", decimals=1),
    bar("Load duration per source file (s)", "Recommended chart: latest load duration of each source "
        "(Timestamp_end - Timestamp_start). Shows at a glance which large file takes the longest.", 0, 7, 12, 10, """
SELECT DISTINCT ON (source_key) source_key AS source, round(duration_s, 2) AS "load seconds"
FROM audit.batch_load_log ORDER BY source_key, finished_at DESC""", "source", unit="s"),
    bar("Rows processed per batch (latest load per source)", "Exact record count loaded from each file", 12, 7, 12, 10, """
SELECT DISTINCT ON (source_key) source_key AS source, rows_loaded AS "rows"
FROM audit.batch_load_log ORDER BY source_key, finished_at DESC""", "source", unit="short"),
    timeseries("Load throughput over time (rows/s)", "rows loaded / load seconds, one point per file load",
               0, 17, 12, 8, """
SELECT finished_at AS time, source_key AS metric, rows_loaded / NULLIF(duration_s, 0) AS value
FROM audit.batch_load_log WHERE status = 'success' AND $__timeFilter(finished_at) ORDER BY 1""",
               unit="short", draw="points", multi=True),
    table("File load log", "Every file the watcher picked up, newest first", 12, 17, 12, 8, """
SELECT finished_at AS "finished", source_file AS file, target_table AS "table", rows_loaded AS rows,
       round(duration_s, 2) AS seconds, round(file_size_mb, 1) AS "MB", status, error_message AS error
FROM audit.batch_load_log ORDER BY finished_at DESC LIMIT 100""", overrides=status_colors("status")),
], tags=["ingestion"])

# ----------------------------------------------------------------------------- 2. streaming
stream = dashboard("pharma-stream-ingestion", "2 · Streaming Ingestion (IoT)", [
    text("**Streaming ingestion.** IoT readings landing in `data/incoming_stream/` are replayed as micro-batches "
         "(2,000 rows, throttled to 5,000 events/s) into `staging.iot_readings`. Rows with a null reading ID or an "
         "unparsable timestamp are dropped to `audit.rejected_rows`.", 0, 0),
    stat("Overall throughput", "Total records ingested / total stream seconds", 0, 3, """
SELECT round(sum(events_ingested) / NULLIF(sum(duration_s), 0), 0) AS "events/s" FROM audit.stream_metrics""",
         unit="short"),
    stat("Events ingested", "Total good IoT records committed", 6, 3,
         "SELECT COALESCE(sum(events_ingested),0) AS events FROM audit.stream_metrics", unit="short"),
    stat("Avg end-to-end latency", "Mean of (commit timestamp - emit timestamp) per micro-batch", 12, 3,
         "SELECT round(avg(avg_latency_s), 3) AS latency FROM audit.stream_metrics", unit="s", decimals=3),
    stat("Malformed / dropped records", "Rows rejected during stream parsing (null key or bad timestamp)", 18, 3,
         "SELECT COALESCE(sum(malformed_count),0) AS malformed FROM audit.stream_metrics", unit="short",
         thresholds=[{"color": GOOD, "value": None}, {"color": YELLOW, "value": 1}]),
    timeseries("Stream throughput (events/s)", "Recommended chart: events per second for every micro-batch, "
               "to observe pipeline stability over the simulation run", 0, 7, 24, 9, """
SELECT window_end AS time, events_per_sec AS "events/s"
FROM audit.stream_metrics WHERE $__timeFilter(window_end) ORDER BY 1""", unit="short"),
    timeseries("End-to-end latency per micro-batch (s)", "Timestamp_db_commit - Timestamp_emit", 0, 16, 12, 8, """
SELECT window_end AS time, avg_latency_s AS "latency s"
FROM audit.stream_metrics WHERE $__timeFilter(window_end) ORDER BY 1""", unit="s", color=PLUM),
    timeseries("Malformed records per micro-batch", "Dropped rows per micro-batch", 0, 24, 12, 8, """
SELECT window_end AS time, malformed_count AS "malformed"
FROM audit.stream_metrics WHERE $__timeFilter(window_end) ORDER BY 1""", color=ORANGE, draw="bars"),
    table("Stream runs", "One row per stream file replayed", 12, 16, 12, 16, """
SELECT max(window_end) AS "finished", source_file AS file, count(*) AS "micro-batches",
       sum(events_ingested) AS events, sum(malformed_count) AS malformed,
       round(sum(events_ingested) / NULLIF(sum(duration_s), 0), 0) AS "events/s",
       round(avg(avg_latency_s), 3) AS "avg latency s"
FROM audit.stream_metrics GROUP BY run_id, source_file ORDER BY 1 DESC"""),
], time_from="now-24h", tags=["ingestion", "streaming"])

# ----------------------------------------------------------------------------- 3. storage
LATEST_STORAGE = "(SELECT run_id FROM audit.storage_metrics ORDER BY captured_at DESC LIMIT 1)"
storage = dashboard("pharma-storage", "3 · Storage & Staging", [
    text("**Storage & staging layer (PostgreSQL).** Raw files land in schema `staging` (all TEXT, append-only, with "
         "lineage columns); the star schema lives in `dwh`; pipeline metrics in `audit`. Snapshot captured after "
         "every pipeline run.", 0, 0),
    stat("Database size", "Physical size of the pharma_dwh database on disk (pg_database_size)", 0, 3,
         "SELECT round(pg_database_size('pharma_dwh') / 1048576.0, 1) AS \"MB\"", unit="decmbytes", decimals=1),
    stat("Rows in dimension + fact tables", "Total cumulative records stored across dwh.dim_* and dwh.fact_* (COUNT(*))",
         6, 3, f"""
SELECT COALESCE(sum(row_count),0) AS rows FROM audit.storage_metrics
WHERE run_id = {LATEST_STORAGE} AND schema_name = 'dwh' AND (table_name LIKE 'dim\\_%' OR table_name LIKE 'fact\\_%')""",
         unit="short"),
    stat("Rows in staging (ODS)", "Total raw rows in the staging schema", 12, 3, f"""
SELECT COALESCE(sum(row_count),0) AS rows FROM audit.storage_metrics
WHERE run_id = {LATEST_STORAGE} AND schema_name = 'staging'""", unit="short"),
    stat("Sales date coverage", "MAX(sale_date) - MIN(sale_date) in fact_sales; should span 2023-2025 (+ refreshes)",
         18, 3, """
SELECT DISTINCT ON (table_name) to_char(min_date,'YYYY-MM-DD') || ' → ' || to_char(max_date,'YYYY-MM-DD') AS span
FROM audit.date_coverage WHERE table_name = 'dwh.fact_sales' ORDER BY table_name, captured_at DESC""", text_value=True),
    bar("Storage footprint by source domain (MB)", "Recommended chart: storage contributed by each of the 7 source "
        "domains (staging + warehouse tables built from it); pipeline metadata shown separately", 0, 7, 12, 10, f"""
SELECT source_domain AS domain, round(sum(size_bytes) / 1048576.0, 2) AS "MB"
FROM audit.storage_metrics WHERE run_id = {LATEST_STORAGE}
GROUP BY source_domain ORDER BY 2 DESC""", "domain", unit="decmbytes"),
    bar("Share of stored rows by source domain (%)", "% of all stored rows contributed by each source domain",
        12, 7, 12, 10, f"""
SELECT source_domain AS domain,
       round(100.0 * sum(row_count) / NULLIF(sum(sum(row_count)) OVER (), 0), 2) AS "% of rows"
FROM audit.storage_metrics WHERE run_id = {LATEST_STORAGE} AND schema_name <> 'audit'
GROUP BY source_domain ORDER BY 2 DESC""", "domain", unit="percent"),
    bar("Row count per table", "SELECT COUNT(*) FROM each staging and warehouse table (latest snapshot)",
        0, 17, 12, 12, f"""
SELECT schema_name || '.' || table_name AS "table", row_count AS rows
FROM audit.storage_metrics WHERE run_id = {LATEST_STORAGE} AND schema_name <> 'audit'
ORDER BY row_count DESC""", "table", unit="short"),
    table("Date coverage span", "Validation that the 2023-2025 range is fully represented "
          "(MAX - MIN, distinct year-month partitions)", 12, 17, 12, 5, """
SELECT DISTINCT ON (table_name) table_name AS "table", min_date AS "from", max_date AS "to",
       span_days AS "span (days)", distinct_months AS "distinct months"
FROM audit.date_coverage ORDER BY table_name, captured_at DESC"""),
    timeseries("Fact table growth across pipeline runs", "Row counts captured after every run: the warehouse keeps "
               "its history and grows with each refresh", 12, 22, 12, 7, """
SELECT captured_at AS time, table_name AS metric, row_count AS value
FROM audit.storage_metrics
WHERE schema_name = 'dwh' AND table_name IN ('fact_sales', 'fact_hospital_demand', 'fact_inventory_snapshot',
      'fact_manufacturing_batch', 'fact_inbound_delivery', 'fact_sensor_reading', 'fact_thermal_exposure_hourly',
      'fact_shipment_cold_chain') AND $__timeFilter(captured_at)
ORDER BY 1""", unit="short", multi=True),
], time_from="now-7d", tags=["storage"])

# ----------------------------------------------------------------------------- 5. query layer
perf_panels = [
    stat("Queries executed", "Total analytical queries executed (benchmarks after each pipeline run, business "
         "queries Q1-Q3 and every BI dashboard panel fetch)", 0, 0, "SELECT count(*) AS queries FROM audit.query_log",
         w=8),
    stat("Daily active query count (today)", "Queries executed since midnight: a counter incremented every time "
         "a BI component or business query fetches data, plus the post-load benchmarks", 8, 0, """
SELECT count(*) AS "queries today" FROM audit.query_log WHERE started_at >= date_trunc('day', now())""", w=8),
    stat("Query error rate", "failed queries / executed queries x 100", 16, 0, """
SELECT round(100.0 * count(*) FILTER (WHERE status <> 'success') / NULLIF(count(*), 0), 2) AS "error rate"
FROM audit.query_log""", unit="percent", decimals=2, w=8,
         thresholds=[{"color": GOOD, "value": None}, {"color": CRITICAL, "value": 0.01}]),
    bar("Avg execution time per dashboard widget (ms)", "Average query time per widget/KPI card, raw star join vs "
        "materialized view - spots unoptimised joins", 0, 4, 24, 10, """
SELECT widget_name AS widget,
       round(avg(duration_ms) FILTER (WHERE variant = 'raw_star_join'), 1)     AS "raw star join",
       round(avg(duration_ms) FILTER (WHERE variant = 'materialized_view'), 1) AS "materialized view"
FROM audit.query_log WHERE status = 'success' AND variant IN ('raw_star_join', 'materialized_view')
GROUP BY widget_name ORDER BY 2 DESC NULLS LAST""",
        "widget", unit="ms", horizontal=False,
        colors={"raw star join": ORANGE, "materialized view": BLUE}),
    timeseries("Daily active query count", "Queries executed per day, by who asked: BI dashboard panels, business "
               "queries Q1-Q3, and the benchmarks run after each pipeline load", 0, 14, 12, 10, """
SELECT date_trunc('day', started_at) AS time,
       CASE variant WHEN 'bi_dashboard' THEN 'BI dashboards' WHEN 'live_dashboard' THEN 'Business queries Q1-Q3'
                    ELSE 'Post-load benchmarks' END AS metric,
       count(*) AS value
FROM audit.query_log WHERE $__timeFilter(started_at) GROUP BY 1, 2 ORDER BY 1""", draw="bars", multi=True),
    bar("Avg execution time per BI widget (ms)", "Average fetch time of every BI dashboard panel and business query "
        "(slowest first). A long bar points to a panel that needs a summary table or index", 12, 14, 12, 10, """
SELECT widget_name AS widget, round(avg(duration_ms), 1) AS "avg ms"
FROM audit.query_log WHERE status = 'success' AND variant IN ('bi_dashboard', 'live_dashboard')
GROUP BY widget_name ORDER BY 2 DESC LIMIT 25""", "widget", unit="ms", color_one=PLUM),
]


# ----------------------------------------------------------------------------- 4. transformation
STEPS = ("('03_staging_views.sql','10_load_dim_medicine.sql','11_load_dim_hospital.sql',"
         "'12_load_dim_sales_misc.sql','20_load_fact_sales.sql','21_load_fact_hospital_demand.sql',"
         "'07_p2_staging_views.sql','13_p2_load_dims.sql','22_p2_load_fact_manufacturing.sql',"
         "'23_p2_load_fact_inbound_delivery.sql','24_p2_load_fact_inventory.sql')")
P3_STEPS = ("('08_p3_staging_views.sql','14_p3_load_dims.sql','25_p3_load_fact_sensor_reading.sql',"
            "'26_p3_load_fact_thermal_hourly.sql','27_p3_load_fact_shipment_cold_chain.sql',"
            "'32_p3_query_layer.sql','33_p3_refresh_materialized_views.sql')")
LATEST_P3 = ("(SELECT run_id FROM audit.etl_step_log WHERE step_name = '25_p3_load_fact_sensor_reading.sql' "
             "ORDER BY executed_at DESC LIMIT 1)")
FACT_COUNT = ("(SELECT count(*) FROM dwh.fact_sales) + (SELECT count(*) FROM dwh.fact_hospital_demand) + "
              "(SELECT count(*) FROM dwh.fact_inventory_snapshot) + (SELECT count(*) FROM dwh.fact_manufacturing_batch) + "
              "(SELECT count(*) FROM dwh.fact_inbound_delivery) + (SELECT count(*) FROM dwh.fact_sensor_reading) + "
              "(SELECT count(*) FROM dwh.fact_thermal_exposure_hourly) + (SELECT count(*) FROM dwh.fact_shipment_cold_chain)")
LATEST_TRANSFORM = ("(SELECT run_id FROM audit.etl_step_log WHERE step_name = '20_load_fact_sales.sql' "
                    "ORDER BY executed_at DESC LIMIT 1)")
transform = dashboard("pharma-transformation", "4 · Transformation & Dimensional Modeling", [
    text("**Transformation & dimensional modeling.** Staging views rename + type-cast the raw TEXT columns; then "
         "`dim_medicine` (**SCD Type 2**, price history), `dim_hospital` / `dim_location` / `dim_channel` (**SCD Type 1**), "
         "`dim_sales_profile` (**junk dimension**: payment x discount x order size x customer segment x payer x promotion) and `dim_date` (**role-playing**: "
         "sale date / demand month) are loaded, followed by `fact_sales` (**transaction fact**, partitioned by month, "
         "degenerate dimension `mfg_batch_id`) and `fact_hospital_demand` (**periodic snapshot**, hospital x medicine "
         "x month). **Phase 2** adds `fact_inventory_snapshot` (periodic snapshot, lot x day, partitioned by month), "
         "`fact_manufacturing_batch` (accumulating snapshot) and `fact_inbound_delivery` (transaction) with warehouse, "
         "storage zone (snowflaked), batch, plant (outrigger), carrier, expiry band and 3 junk dimensions; it reuses "
         "`dim_date` and `dim_medicine` (conformed). **Phase 3** (streamed every 2 minutes by DAG 03) adds "
         "`fact_sensor_reading` (transaction, partitioned by month, each reading checked against the medicines' allowed "
         "range), `fact_thermal_exposure_hourly` (aggregate, device x hour) and `fact_shipment_cold_chain` (accumulating "
         "snapshot per truck trip) with `dim_shipment`, `dim_device` and the junk `dim_alert_profile`. Loads are "
         "incremental (watermarks); rows failing validation go to `audit.rejected_rows`.", 0, 0, h=4),
    stat("Last transform duration", "Sum of the transformation steps (views -> dims -> facts) in the latest load",
         0, 4, f"""
SELECT round(sum(duration_s), 1) AS seconds FROM audit.etl_step_log
WHERE run_id = {LATEST_TRANSFORM} AND step_name IN {STEPS}""", unit="s", decimals=1),
    stat("Fact rows in the marts", "All 8 facts: sales, hospital demand (Phase 1) + inventory snapshot, manufacturing, "
         "inbound delivery (Phase 2) + sensor reading, hourly thermal exposure, shipment cold chain (Phase 3)", 6, 4, f"""
SELECT {FACT_COUNT} AS rows""",
         unit="short"),
    stat("Validation pass rate", "fact rows / (fact rows + rejected rows) x 100 for all 8 facts", 12, 4, f"""
WITH r AS (SELECT count(*) n FROM audit.rejected_rows),
     f AS (SELECT {FACT_COUNT} n)
SELECT round(100.0 * f.n / NULLIF(f.n + r.n, 0), 2) AS "pass rate" FROM f, r""", unit="percent", decimals=2,
         thresholds=[{"color": CRITICAL, "value": None}, {"color": YELLOW, "value": 95},
                     {"color": GOOD, "value": 99}]),
    stat("SCD2 history versions", "dim_medicine rows that are closed historical versions; grows when prices change",
         18, 4, """
SELECT count(*) FILTER (WHERE NOT is_current) AS "closed versions" FROM dwh.dim_medicine""", unit="short"),
    bar("Duration per transformation step (latest load, s)", "Time of each SQL step of the latest load",
        0, 8, 12, 9, f"""
SELECT step_name AS step, round(duration_s, 2) AS seconds FROM audit.etl_step_log
WHERE run_id = {LATEST_TRANSFORM} AND step_name IN {STEPS} ORDER BY executed_at""", "step", unit="s"),
    bar("Rows per dimension & fact table", "Current row count of every star-schema table", 12, 8, 12, 9, """
SELECT t AS "table", n AS rows FROM (
  SELECT 'fact_sales' t, count(*) n FROM dwh.fact_sales UNION ALL
  SELECT 'fact_hospital_demand', count(*) FROM dwh.fact_hospital_demand UNION ALL
  SELECT 'dim_medicine', count(*) FROM dwh.dim_medicine UNION ALL
  SELECT 'dim_location', count(*) FROM dwh.dim_location UNION ALL
  SELECT 'dim_sales_profile (junk)', count(*) FROM dwh.dim_sales_profile UNION ALL
  SELECT 'dim_hospital', count(*) FROM dwh.dim_hospital UNION ALL
  SELECT 'dim_channel', count(*) FROM dwh.dim_channel UNION ALL
  SELECT 'fact_inventory_snapshot (P2)', count(*) FROM dwh.fact_inventory_snapshot UNION ALL
  SELECT 'fact_inbound_delivery (P2)', count(*) FROM dwh.fact_inbound_delivery UNION ALL
  SELECT 'fact_manufacturing_batch (P2)', count(*) FROM dwh.fact_manufacturing_batch UNION ALL
  SELECT 'dim_batch (P2)', count(*) FROM dwh.dim_batch UNION ALL
  SELECT 'dim_storage_zone (P2)', count(*) FROM dwh.dim_storage_zone UNION ALL
  SELECT 'dim_warehouse (P2)', count(*) FROM dwh.dim_warehouse UNION ALL
  SELECT 'dim_plant (P2)', count(*) FROM dwh.dim_plant UNION ALL
  SELECT 'dim_carrier (P2)', count(*) FROM dwh.dim_carrier UNION ALL
  SELECT 'junk dims (P2)', (SELECT count(*) FROM dwh.dim_inventory_profile) + (SELECT count(*) FROM dwh.dim_production_profile)
                            + (SELECT count(*) FROM dwh.dim_delivery_profile) UNION ALL
  SELECT 'fact_sensor_reading (P3)', count(*) FROM dwh.fact_sensor_reading UNION ALL
  SELECT 'fact_thermal_exposure_hourly (P3)', count(*) FROM dwh.fact_thermal_exposure_hourly UNION ALL
  SELECT 'fact_shipment_cold_chain (P3)', count(*) FROM dwh.fact_shipment_cold_chain UNION ALL
  SELECT 'dim_shipment (P3)', count(*) FROM dwh.dim_shipment UNION ALL
  SELECT 'dim_device (P3)', count(*) FROM dwh.dim_device UNION ALL
  SELECT 'dim_alert_profile (P3 junk)', count(*) FROM dwh.dim_alert_profile) x ORDER BY n DESC""", "table", unit="short"),
    table("Rejected rows by validation rule", "price > 0, valid dates, non-null SKU IDs, known medicine ... "
          "(empty = no rejects)", 0, 17, 12, 8, """
SELECT source_table AS source, reject_reason AS rule, count(*) AS rows, max(rejected_at) AS "last seen"
FROM audit.rejected_rows GROUP BY 1, 2 ORDER BY 3 DESC"""),
    table("Incremental load watermarks", "Last staging _ingest_id processed per target (next run starts after it)",
          12, 17, 12, 8, """
SELECT target, last_ingest_id AS "last ingest id", updated_at AS updated FROM audit.etl_watermark ORDER BY target"""),
    table("Load reconciliation (staged = loaded + rejected + duplicates)", "Every fact load counts its rows; "
          "'unexplained' must be 0, otherwise the load fails and nothing is saved", 0, 34, 24, 7, """
SELECT checked_at AS "checked", target, staged_rows AS staged, loaded_rows AS loaded, rejected_rows AS rejected,
       duplicate_rows AS duplicates, unexplained_rows AS unexplained
FROM audit.load_reconciliation ORDER BY checked_at DESC, target LIMIT 50"""),
    table("SCD Type 2 history: dim_medicine versions", "Medicines with more than one version (price/cost changes "
          "from the generator). Empty until the first refresh with price changes.", 0, 25, 12, 9, """
SELECT medicine_id, version_no AS version, medicine_name, unit_cost, unit_price, valid_from, valid_to, is_current
FROM dwh.dim_medicine
WHERE medicine_id IN (SELECT medicine_id FROM dwh.dim_medicine GROUP BY 1 HAVING count(*) > 1)
ORDER BY medicine_id, version_no"""),
    timeseries("Transformation step duration across runs (s)", "One point per step per load", 12, 25, 12, 9, f"""
SELECT executed_at AS time, step_name AS metric, duration_s AS value FROM audit.etl_step_log
WHERE step_name IN {STEPS} AND $__timeFilter(executed_at) ORDER BY 1""", unit="s", draw="points", multi=True),
    bar("Phase 3 streaming micro-batch: duration per step (latest run, s)", "DAG 03 runs every 2 minutes: build the "
        "sensor staging view, load the shipment / device / alert dimensions, the 3 cold-chain facts, then refresh the "
        "2 summary tables", 0, 41, 24, 8, f"""
SELECT step_name AS step, round(duration_s, 2) AS seconds FROM audit.etl_step_log
WHERE run_id = {LATEST_P3} AND step_name IN {P3_STEPS} ORDER BY executed_at""", "step", unit="s", color_one=TEAL),
], time_from="now-7d", tags=["transformation"])

# ----------------------------------------------------------------------------- 5b. business queries (part of dashboard 5)
YEARS = "SELECT DISTINCT extract(year FROM sale_date)::int FROM dwh.mv_sales_daily ORDER BY 1 DESC"
DISEASES = "SELECT DISTINCT disease_category FROM dwh.dim_medicine WHERE is_current ORDER BY 1"
QUARTERS = ("SELECT DISTINCT d.year_no || '-Q' || d.quarter_no FROM dwh.fact_hospital_demand f "
            "JOIN dwh.dim_date d ON d.date_key = f.month_date_key ORDER BY 1 DESC")
business_panels = [
    text("**Stakeholder queries on the SDI data mart.** Pick the parameters at the top; every panel calls a SQL "
         "function (`dwh.q1_…`, `dwh.q2_…`, `dwh.q3_…`) that runs the dimensional query and logs its execution time "
         "to `audit.query_log` (see dashboard 5). For free-form SQL use **Explore** (left menu) → data source "
         "*PharmaDWH* → *Code*.", 0, 0),
    table("Q1 · Most common $disease medicine per city ($year)", "fact_sales → dim_date (year), dim_medicine "
          "(disease category), dim_location (city); ranked by packs sold", 0, 3, 12, 12, """
SELECT city, medicine_name AS medicine, packs_sold AS "packs sold", share_of_city_pct AS "% of city's packs"
FROM dwh.q1_top_medicine_per_city($year, '$disease')"""),
    bar("Q1 · Packs sold of the top medicine per city", "Same query as the table", 12, 3, 12, 12, """
SELECT city || ' · ' || medicine_name AS "city · medicine", packs_sold AS "packs sold"
FROM dwh.q1_top_medicine_per_city($year, '$disease') ORDER BY packs_sold DESC""", "city · medicine",
        unit="short"),
    bar("Q2 · Net sales by therapeutic class: Physical vs E-commerce ($q2_year, top 15)", "fact_sales → dim_date, "
        "dim_channel, dim_medicine (therapeutic class)", 0, 15, 12, 13, """
SELECT therapeutic_class AS class,
       sum(net_sales_usd) FILTER (WHERE channel = 'Physical Pharmacy') AS "Physical Pharmacy",
       sum(net_sales_usd) FILTER (WHERE channel = 'E-commerce')        AS "E-commerce"
FROM dwh.q2_channel_by_therapeutic_class($q2_year)
GROUP BY therapeutic_class ORDER BY 2 DESC NULLS LAST LIMIT 15""", "class", unit="currencyUSD",
        colors={"Physical Pharmacy": BLUE, "E-commerce": ORANGE}, value_labels="never"),
    table("Q2 · Net sales & gross margin by channel and therapeutic class ($q2_year)", "All classes",
          12, 15, 12, 13, """
SELECT channel, therapeutic_class AS "therapeutic class", net_sales_usd AS "net sales $",
       gross_margin_usd AS "gross margin $", margin_pct AS "margin %"
FROM dwh.q2_channel_by_therapeutic_class($q2_year)"""),
    bar("Q3 · Controlled-medicine packs requested per state ($quarter)", "fact_hospital_demand → dim_date (role: "
        "demand month), dim_medicine (controlled flag), dim_hospital (state)", 0, 28, 12, 10, """
SELECT state, sum(requested_packs) AS "requested packs"
FROM dwh.q3_controlled_requests_by_state('$quarter') GROUP BY state ORDER BY 2 DESC""", "state", unit="short",
        color_one=PLUM),
    table("Q3 · Requested packs per state and controlled medicine ($quarter)", "requested / forecast > 1 means "
          "hospitals asked for more than they forecast", 12, 28, 12, 10, """
SELECT state, medicine_name AS medicine, requested_packs AS "requested packs",
       requested_vs_forecast AS "requested / forecast"
FROM dwh.q3_controlled_requests_by_state('$quarter')"""),
]

def _shift(panels, dy):
    for p in panels:
        p["gridPos"]["y"] += dy
    return panels


# one dashboard: query performance (y 0-14) | business queries Q1-Q3
_biz = [p for p in business_panels if p["type"] != "text"]          # Q1-Q3 panels, y 3..38
query = dashboard("pharma-query-layer", "5 · Analytical Query Layer", [
    row("Query performance", 0),
    *_shift(perf_panels, 1),
    row("Business queries (Q1-Q3): pick the parameters in the dropdowns at the top", 25),
    *_shift(_biz, 23),
], time_from="now-7d", tags=["query", "business"], refresh="",
   variables=[variable("year", "Q1 year", YEARS), variable("disease", "Q1 disease category", DISEASES),
              variable("q2_year", "Q2 year", YEARS), variable("quarter", "Q3 quarter", QUARTERS)])

# ============================================================================= BI dashboards (Milestone 2)
# Two business dashboards on the SDI data mart, one per half of "Sales & Demand Intelligence":
#   BI 1 Sales Performance   - what we sell and what we earn        (sales / finance)
#   BI 2 Demand & Supply Risk - what is needed and what moves        (supply planners / stock managers)
# Reading order on both: KPI cards -> trends -> breakdowns -> details (collapsed row).
# Grafana runs with the light (white) theme (GF_USERS_DEFAULT_THEME=light in docker-compose.yml).
# They read the materialized views built in sql/30_query_layer.sql; charts use the Grafana time picker
# (default 2023-01-01 -> now, so every refresh that adds a month shows up automatically) and every
# panel is wrapped in logged() so its fetches count towards the query metrics on dashboard 5.
CHANNEL_COLORS = {"Retail Pharmacy": BLUE, "Hospital Pharmacy": AMBER, "E-commerce": PLUM}
BI_TIME = "2023-01-01T00:00:00.000Z"
CHANNELS = "SELECT channel_name FROM dwh.dim_channel ORDER BY 1"
HOSPITALS = "SELECT DISTINCT hospital_name FROM dwh.mv_hospital_service_monthly ORDER BY 1"
COLD = "SELECT 'All' UNION ALL SELECT 'Cold chain only' UNION ALL SELECT 'Not cold chain'"
COLD_FILTER = "('$cold' = 'All' OR m.is_cold_chain = ('$cold' = 'Cold chain only'))"
MEDICINES = ("SELECT m.medicine_name FROM dwh.mv_medicine_monthly s JOIN dwh.dim_medicine m "
             "ON m.medicine_id = s.medicine_id AND m.is_current GROUP BY 1 ORDER BY sum(s.units_sold) DESC")
UP, DOWN = "▲", "▼"
KPI_INK = "#1f4e78"          # dark blue for the KPI numbers: high contrast on the white (light) theme


def bi(kind, title, desc, *args, **kw):
    """Build a BI panel whose SQL is logged under its own title."""
    args = list(args)
    i = 4 if kind.__name__ in ("bar", "timeseries", "table", "pie", "status_history", "trend") else 2   # sql position
    args[i] = logged(title, args[i])
    return kind(title, desc, *args, **kw)


TARGET_INK = "#3d4450"   # dashed target lines: dark neutral ink, so they never look like a data series or a status


def target_line(panel, values, soft_max=None, soft_min=None):
    """Draw the KPI target as a dashed line on a trend or bar chart (lecture: 'trend with target line').
    soft_max keeps the target inside the axis when all values are below it."""
    d = panel["fieldConfig"]["defaults"]
    d["thresholds"] = {"mode": "absolute",
                       "steps": [{"color": TARGET_INK, "value": None}] + [{"color": TARGET_INK, "value": v} for v in values]}
    d["custom"]["thresholdsStyle"] = {"mode": "dashed"}
    if soft_max is not None:
        d["custom"]["axisSoftMax"] = soft_max
    if soft_min is not None:      # line charts only (bars always start at 0)
        d["custom"]["axisSoftMin"] = soft_min
    return panel


def record_accuracy_with_counts(panel):
    """BI 5: the cycle counts behind each monthly record-accuracy % are invisible on the chart (no second axis),
    they only appear in the hover box next to the %, so a month based on a few counts is easy to spot."""
    panel["fieldConfig"]["overrides"].append(
        {"matcher": {"id": "byName", "options": "cycle counts"},
         # Grafana leaves series hidden from the chart (hideFrom.viz) out of the tooltip too, so the series is
         # "drawn" but invisible: no line, no points, transparent, own hidden axis (does not change the % scale)
         "properties": [{"id": "unit", "value": "short"},
                        {"id": "displayName", "value": "cycle counts"},
                        {"id": "color", "value": {"mode": "fixed", "fixedColor": "transparent"}},
                        {"id": "custom.lineWidth", "value": 0},
                        {"id": "custom.fillOpacity", "value": 0},
                        {"id": "custom.showPoints", "value": "never"},
                        {"id": "custom.pointSize", "value": 1},
                        {"id": "custom.hideFrom", "value": {"viz": False, "legend": True, "tooltip": False}},
                        {"id": "custom.axisPlacement", "value": "hidden"}]})
    panel["options"]["tooltip"] = {"mode": "multi", "sort": "none"}
    return panel


def batch_links(panel):
    """BI 8: the batch number in the table is a link that opens that batch (sets the Batch filter, keeps the time
    range); the medicine is set too, so the batch is always in the Batch dropdown."""
    panel["fieldConfig"]["overrides"].append(
        {"matcher": {"id": "byName", "options": "batch"},
         "properties": [{"id": "links", "value": [{
             "title": "Open the journey of this batch",
             "url": "/d/pharma-bi-trace/?var-area=${area:percentencode}&var-medicine=${__data.fields.medicine:percentencode}"
                    "&var-show=${show:percentencode}&var-batch=${__value.raw}&${__url_time_range}"}]}]})
    return panel


def drill_links(panel, field):
    """BI 8 drill-down: clicking a bar of the disease-area chart sets the Disease area filter (medicine back to All);
    clicking a bar of the medicine chart sets the Medicine filter, so the batch list below shows its batches."""
    if field == "area":
        url = ("/d/pharma-bi-trace/?var-area=${__data.fields.area:percentencode}&var-medicine=All"
               "&var-show=${show:percentencode}&${__url_time_range}")
        title = "Show the medicines of this disease area"
    else:
        url = ("/d/pharma-bi-trace/?var-area=${area:percentencode}&var-medicine=${__data.fields.medicine:percentencode}"
               "&var-show=${show:percentencode}&${__url_time_range}")
        title = "List the batches of this medicine"
    panel["fieldConfig"]["defaults"]["links"] = [{"title": title, "url": url}]
    panel["options"]["tooltip"] = {"mode": "multi", "sort": "none"}
    panel["options"]["legend"] = {"showLegend": True, "displayMode": "list", "placement": "bottom"}
    return panel


def collapsed_row(title, y, panels):
    """A section that starts closed; its panels sit inside the row (click the title to open)."""
    r = row(title, y)
    r["collapsed"] = True
    r["panels"] = panels
    return r


# ----------------------------------------------------------------------------- KPI cards
# A KPI card shows three things: the value for the LAST 12 MONTHS of data, the change against the
# 12 months before (green = better, red = worse) and whether the target is met (✔ / ✖).
# "Last 12 months" is counted back from the newest month in the warehouse, so after every refresh
# the window moves forward by one month and the cards change.
def _win(which):
    if which == "cur":
        return "month_start > b.last - interval '12 months'"
    return "month_start > b.last - interval '24 months' AND month_start <= b.last - interval '12 months'"


FMT = {"usd": ("'FM\"$\"999,999,999,990'", "pct"), "count": ("'FM999,999,990'", "pct"),
       "usd2": ("'FM\"$\"990.00'", "pct"),
       "pct": ("'FM990.0\"%\"'", "pts"), "ratio": ("'FM0.000'", "abs"), "int": ("'FM990'", "abs"),
       "pct2": ("'FM990.00\"%\"'", "pts"), "dec1": ("'FM999,990.0'", "abs"),
       "days1": ("'FM999,990.0\" days\"'", "abs"), "hours1": ("'FM990.0\" h\"'", "abs"),
       "hours0": ("'FM999,990\" h\"'", "abs"),
       "usd_day": ("'FM\"$\"999,999,990\"/day\"'", "pct"), "count_day": ("'FM999,999,990\"/day\"'", "pct")}


def kpi(title, desc, x, y, last_src, value_sql, fmt, higher_better, target=None, w=6, h=7, value_h=4, card_label=None):
    """value_sql: 'SELECT <expr> AS v FROM ..., b WHERE ... AND {win}' (b.last = newest month).
    target: None, 'no_decline', or (op, number, label) with op in '>=', '<=', '=', 'between'.
    higher_better: True / False colours the change green or red; None shows the direction only (grey).
    Returns ONE card (Grafana canvas panel) showing, top to bottom: the KPI name, the value for the last 12 months
    (large), the change vs the 12 months before and whether the target is met - all inside the same box.
    value_h is kept for compatibility (no longer used)."""
    num_fmt, change = FMT[fmt]
    cur = value_sql.replace("{win}", _win("cur"))
    prev = value_sql.replace("{win}", _win("prev"))
    if change == "pct":
        delta = "to_char(abs(100 * (c.v::numeric / p.v - 1)), 'FM9990.0') || '%'"
    elif change == "pts":
        delta = f"to_char(abs(c.v - p.v), '{'FM990.00' if fmt == 'pct2' else 'FM990.0'}') || ' pts'"
    else:
        delta = f"to_char(abs(c.v - p.v), {num_fmt})"
    if target is None:
        tgt = "'No target (tracked for direction)'"
    elif target == "no_decline":
        tgt = "CASE WHEN c.v >= p.v THEN '✔ Target met: no decline' ELSE '✖ Target missed: no decline' END"
    else:
        op, val, label = target
        cond = f"c.v BETWEEN {val[0]} AND {val[1]}" if op == "between" else f"c.v {op} {val}"
        tgt = f"CASE WHEN {cond} THEN '✔ Target met: {label}' ELSE '✖ Target missed: {label}' END"
    sql = f"""
WITH b AS (SELECT max(month_start) AS last FROM {last_src}),
c AS ({cur}),
p AS ({prev})
SELECT to_char(c.v, {num_fmt}) AS "last 12 months",
       CASE WHEN p.v IS NULL OR p.v = 0 THEN 'No earlier data to compare'
            WHEN c.v = p.v THEN '= No change vs previous 12 months'
            WHEN c.v > p.v THEN '{UP} ' || {delta} || ' vs previous 12 months'
            ELSE '{DOWN} ' || {delta} || ' vs previous 12 months' END AS "vs previous 12 months",
       {tgt} AS "target"
FROM c, p"""
    regex = lambda pat, col, i: {"type": "regex", "options": {"pattern": pat, "result": {"color": col, "index": i}}}
    good, bad = (UP, DOWN) if higher_better else (DOWN, UP)    # higher_better=None: direction only, grey
    p = _base("", desc, "canvas", x, y, w, h, logged(title, sql))
    p["fieldConfig"]["defaults"] = {"color": {"mode": "fixed", "fixedColor": "#6e7681"}}
    p["fieldConfig"]["overrides"] = [
        {"matcher": {"id": "byName", "options": "vs previous 12 months"}, "properties": [
            {"id": "mappings", "value": [] if higher_better is None else
             [regex(f"^{good}.*", GOOD, 0), regex(f"^{bad}.*", CRITICAL, 1)]}]},
        {"matcher": {"id": "byName", "options": "target"}, "properties": [
            {"id": "mappings", "value": [regex("^✔.*", GOOD, 0), regex("^✖.*", CRITICAL, 1)]}]},
    ]

    def el(name, kind, text_cfg, size, color, top, bottom):
        return {"type": kind, "name": name, "constraint": {"horizontal": "scale", "vertical": "scale"},
                "placement": {"top": top, "bottom": bottom, "left": 2, "right": 2, "rotation": 0},
                "background": {"color": {"fixed": "transparent"}}, "border": {"color": {"fixed": "transparent"}},
                "config": {"align": "center", "valign": "middle", "size": size, "color": color, "text": text_cfg},
                "links": [], "oneClickMode": "off"}
    label = card_label or title
    elements = [
        el("label", "text", {"mode": "fixed", "fixed": label, "field": ""}, 15, {"fixed": "#3d4450"}, 3, 75),
        el("value", "metric-value", {"mode": "field", "field": "last 12 months", "fixed": ""}, 32,
           {"fixed": KPI_INK}, 25, 38),
        el("change", "metric-value", {"mode": "field", "field": "vs previous 12 months", "fixed": ""}, 12,
           {"field": "vs previous 12 months", "fixed": "#6e7681"}, 63, 19),
        el("target", "metric-value", {"mode": "field", "field": "target", "fixed": ""}, 12,
           {"field": "target", "fixed": "#6e7681"}, 81, 2),
    ]
    p["options"] = {"inlineEditing": False, "showAdvancedTypes": True, "panZoom": False, "infinitePan": False,
                    "root": {"type": "frame", "name": "Element root", "elements": elements,
                             "background": {"color": {"fixed": "transparent"}},
                             "border": {"color": {"fixed": "transparent"}},
                             "constraint": {"horizontal": "left", "vertical": "top"},
                             "placement": {"top": 0, "left": 0, "width": 100, "height": 100, "rotation": 0}}}
    return [p]


def bi_dashboard(uid, title, panels, variables=()):
    flat = []
    for p in panels:
        flat.extend(p if isinstance(p, list) else [p])
    board = dashboard(uid, title, flat, time_from=BI_TIME, tags=["bi", "sdi"], refresh="1m",
                      variables=variables)
    for p in board["panels"]:
        src = p.pop("_kpi_source", None)
        if src is not None:
            p["targets"][0]["panelId"] = src["id"]
    board["tags"] = ["phase1", "pharma", "bi", "sdi"]
    # number the panels inside collapsed rows too
    nxt = max(p["id"] for p in board["panels"]) + 1
    for p in board["panels"]:
        for q in p.get("panels", []):
            q["id"] = nxt
            nxt += 1
    return board


# ----------------------------------------------------------------------------- BI 1. sales performance
# One combined monthly table (dwh.mv_sales_detail_monthly) feeds every panel, so all four filters
# (time, channel, state, disease category) apply to every panel.
SD = "dwh.mv_sales_detail_monthly"
STATES = "SELECT DISTINCT state FROM dwh.mv_sales_detail_monthly ORDER BY 1"
DISEASES_BI = "SELECT DISTINCT disease_category FROM dwh.mv_sales_detail_monthly ORDER BY 1"
SW = "channel_name IN ($channel) AND state IN ($state) AND disease_category IN ($disease)"
SF = f"{SW} AND $__timeFilter(month_start)"
sales_bi = bi_dashboard("pharma-bi-sales", "BI 1 · Sales Performance: What We Sell and What We Earn", [
    text("**Sales performance.** How much do we sell, are we growing, and what do we really earn? KPI cards compare "
         "the **last 12 months** with the 12 months before and show whether the target is met; the charts follow the "
         "time range at the top right. Filters at the top: channel, state and disease category.", 0, 0, h=2),
    # 1. KPI cards
    row("1 · Sales KPIs (last 12 months vs the 12 months before)", 2),
    kpi("Net revenue", "Net sales after discounts. Target: no decline against the previous 12 months", 0, 3, SD,
        f"SELECT sum(net_revenue) AS v FROM {SD}, b WHERE {SW} AND {{win}}", "usd", True, "no_decline"),
    kpi("Gross margin %", "gross margin / net revenue x 100, from the totals (not an average of percentages). "
        "Target: at least 23.4%, the 3-year average", 6, 3, SD,
        f"SELECT round(100 * sum(gross_margin) / NULLIF(sum(net_revenue), 0), 2) AS v FROM {SD}, b "
        f"WHERE {SW} AND {{win}}", "pct", True, (">=", 23.4, "≥ 23.4%")),
    kpi("Packs sold", "Units sold. Target: no decline against the previous 12 months", 12, 3, SD,
        f"SELECT sum(units_sold) AS v FROM {SD}, b WHERE {SW} AND {{win}}", "count", True, "no_decline"),
    kpi("Gross profit", "Money actually earned: net revenue minus the cost of the medicines sold. Target: no decline "
        "against the previous 12 months", 18, 3, SD,
        f"SELECT sum(gross_margin) AS v FROM {SD}, b WHERE {SW} AND {{win}}", "usd", True, "no_decline"),
    # 2. trends
    row("2 · Trends", 10),
    bi(timeseries, "Monthly net revenue by channel", "Net revenue per month for each sales channel", 0, 11, 12, 9, f"""
SELECT month_start::timestamp AS time, channel_name AS metric, sum(net_revenue) AS value
FROM {SD} WHERE {SF} GROUP BY 1, 2 ORDER BY 1""", unit="currencyUSD", multi=True, colors=CHANNEL_COLORS),
    bi(timeseries, "Monthly gross margin %: full price vs discounted", "Margin % per month for full-price and "
       "discounted sales, each calculated from its total revenue and cost. The gap is the cost of discounting; it is "
       "the same in every channel (use the Channel filter to check)",
       12, 11, 12, 9, f"""
SELECT month_start::timestamp AS time, discount_flag AS metric,
       round(100 * sum(gross_margin) / NULLIF(sum(net_revenue), 0), 2) AS value
FROM {SD} WHERE {SF} GROUP BY 1, 2 ORDER BY 1""", unit="percent", multi=True,
       colors={"Full price": TEAL, "Discounted": SIENNA}),
    # 3. where revenue comes from
    row("3 · Where revenue comes from", 20),
    bi(pie, "Revenue split by channel", "Share of net revenue per channel", 0, 21, 6, 11, f"""
SELECT channel_name AS channel, sum(net_revenue) AS "net revenue" FROM {SD} WHERE {SF} GROUP BY 1 ORDER BY 2 DESC""",
       colors=CHANNEL_COLORS, unit="currencyUSD"),
    bi(bar, "Net revenue by state", "Where the sales come from (pharmacy location)", 6, 21, 9, 11, f"""
SELECT state, sum(net_revenue) AS "net revenue" FROM {SD} WHERE {SF} GROUP BY state ORDER BY 2 DESC""",
       "state", unit="currencyUSD", color_one=VIOLET),
    bi(bar, "Top 10 medicines by revenue", "The products that bring in the most money (expensive medicines can be "
       "here even when they sell few packs)", 15, 21, 9, 11, f"""
SELECT m.medicine_name AS medicine, sum(s.net_revenue) AS "net revenue"
FROM {SD} s JOIN dwh.dim_medicine m ON m.medicine_id = s.medicine_id AND m.is_current
WHERE s.channel_name IN ($channel) AND s.state IN ($state) AND s.disease_category IN ($disease)
  AND $__timeFilter(s.month_start) GROUP BY 1 ORDER BY 2 DESC LIMIT 10""", "medicine",
       unit="currencyUSD", color_one=BROWN_DK),
    # 4. profitability
    row("4 · Profitability", 32),
    bi(bar, "Gross profit by disease category", "Gross profit (revenue minus cost) per disease area: where the "
       "profit comes from", 0, 33, 12, 10, f"""
SELECT disease_category AS "disease category", sum(gross_margin) AS "gross profit"
FROM {SD} WHERE {SF} GROUP BY 1 ORDER BY 2 DESC""", "disease category", unit="currencyUSD", color_one=NAVY_DK),
    bi(table, "Promotions: what each code costs", "One row per promotion code (None = full price): sales, revenue, "
       "discount and the profit left. The margin % column runs from green (keeps most profit) to red (costs most)",
       12, 33, 12, 10, f"""
SELECT promotion_code AS promotion,
       round(100 * sum(gross_margin) / NULLIF(sum(net_revenue), 0), 1) AS "margin %",
       round(100 * sum(discount_amount) / NULLIF(sum(gross_amount), 0), 1) AS "discount %",
       sum(discount_amount) AS "discount $", sum(net_revenue) AS "net revenue $", sum(txn_count) AS sales
FROM {SD} WHERE {SF} GROUP BY 1 ORDER BY 2 DESC""",
       overrides=[{"matcher": {"id": "byName", "options": "margin %"}, "properties": [
           {"id": "color", "value": {"mode": "continuous-RdYlGr"}},
           {"id": "min", "value": 15}, {"id": "max", "value": 25},
           {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "gradient"}}]},
           {"matcher": {"id": "byRegexp", "options": "^(discount \\$|net revenue \\$)$"},
            "properties": [{"id": "unit", "value": "currencyUSD"}, {"id": "decimals", "value": 0}]}]),
    # 5. seasonality
    row("5 · Seasonality", 43),
    bi(bar, "Seasonality: average net revenue by calendar month", "Average revenue of each calendar month across "
       "the years in range (all Januaries, all Februaries, ...): the months to prepare for. Note: the source file "
       "dates 110,749 sales (22%) exactly on 1 Jan 2024 / 1 Jan 2025, which inflates January", 0, 44, 24, 9, f"""
SELECT to_char(month_start, 'Mon') AS month, round(avg(rev), 0) AS "avg net revenue"
FROM (SELECT month_start, sum(net_revenue) AS rev FROM {SD} WHERE {SF} GROUP BY 1) x
GROUP BY to_char(month_start, 'Mon'), extract(month FROM month_start) ORDER BY extract(month FROM month_start)""",
       "month", unit="currencyUSD", horizontal=False, color_one=LAVENDER),
], variables=[variable("channel", "Channel", CHANNELS, multi=True),
              variable("state", "State", STATES, multi=True),
              variable("disease", "Disease category", DISEASES_BI, multi=True)])

# ----------------------------------------------------------------------------- BI 2. demand & supply risk
H = "dwh.mv_hospital_service_monthly"
HW = "hospital_name IN ($hospital)"
HF = f"{HW} AND $__timeFilter(month_start)"
MM = "dwh.mv_medicine_monthly s JOIN dwh.dim_medicine m ON m.medicine_id = s.medicine_id AND m.is_current"
MF = f"s.channel_name IN ($channel) AND $__timeFilter(s.month_start) AND {COLD_FILTER}"
RANKED = f"""
SELECT m.medicine_name AS medicine, COALESCE(m.therapeutic_category, 'Unknown') AS class,
       CASE WHEN m.is_cold_chain THEN 'yes' ELSE 'no' END AS "cold chain",
       COALESCE(sum(s.units_sold) FILTER (WHERE s.channel_name IN ($channel) AND $__timeFilter(s.month_start)), 0)
           AS "packs sold"
FROM dwh.dim_medicine m LEFT JOIN dwh.mv_medicine_monthly s ON s.medicine_id = m.medicine_id
WHERE m.is_current AND {COLD_FILTER}
GROUP BY 1, 2, 3"""
COLD_SLOW = """
SELECT count(*) FILTER (WHERE z.cold) AS v FROM (
  SELECT m.is_cold_chain AS cold, COALESCE(sum(s.units_sold), 0) AS packs
  FROM dwh.dim_medicine m CROSS JOIN b
  LEFT JOIN dwh.mv_medicine_monthly s ON s.medicine_id = m.medicine_id AND s.channel_name IN ($channel)
       AND {win}
  WHERE m.is_current GROUP BY m.medicine_id, m.is_cold_chain ORDER BY packs, m.medicine_id LIMIT 10) z, b"""
demand_bi = bi_dashboard("pharma-bi-demand", "BI 2 · Demand & Supply Risk: What Is Needed and What Moves", [
    text("**Demand & supply risk.** Do hospitals get what they need, are their orders in line with their forecasts, "
         "and which medicines risk running out (fast movers) or expiring (slow movers)? The 6 KPI cards compare the "
         "**last 12 months** with the 12 months before. Filters: hospital (hospital panels), channel, cold chain "
         "and medicine (medicine panels).", 0, 0, h=2),
    # KPI cards (6)
    kpi("Hospital demand (actual use, packs)", "Packs the hospitals actually used. The arrow is the demand growth "
        "against the previous 12 months. No target: more or less demand is not good or bad in itself", 0, 2, H,
        f"SELECT sum(actual_qty) AS v FROM {H}, b WHERE {HW} AND {{win}}", "count", None, w=4),
    kpi("Requested ÷ forecast", "requested packs / forecast packs. Target: at most 1.05 (orders up to 5% above "
        "forecast as a safety buffer; more is over-ordering)", 4, 2, H,
        f"SELECT round(sum(requested_qty) / NULLIF(sum(forecast_qty), 0), 3) AS v FROM {H}, b WHERE {HW} AND {{win}}",
        "ratio", False, ("<=", 1.05, "≤ 1.05"), w=4),
    kpi("Forecast accuracy (actual use ÷ forecast)", "actual consumption / forecast packs. Target: between 0.95 "
        "and 1.05: in total, the forecast is within 5% of what was really used (direction of the error)", 8, 2, H,
        f"SELECT round(sum(actual_qty) / NULLIF(sum(forecast_qty), 0), 3) AS v FROM {H}, b WHERE {HW} AND {{win}}",
        "ratio", False, ("between", (0.95, 1.05), "0.95 - 1.05"), w=4),
    kpi("Forecast error (WAPE)", "Weighted absolute percentage error: the size of every forecast miss (hospital x "
        "medicine x month), added up without letting misses in opposite directions cancel, divided by actual use. "
        "Target: at most 10%", 12, 2, H,
        f"SELECT round(100 * sum(abs_error_qty) / NULLIF(sum(actual_qty), 0), 2) AS v FROM {H}, b WHERE {HW} AND {{win}}",
        "pct", False, ("<=", 10, "≤ 10%"), w=4),
    kpi("Unfulfilled packs", "Hospital demand that could not be supplied. Target: 0, because every unfulfilled "
        "pack is a patient waiting", 16, 2, H,
        f"SELECT sum(unfulfilled_qty) AS v FROM {H}, b WHERE {HW} AND {{win}}", "count", False, ("=", 0, "0"), w=4),
    kpi("Cold-chain medicines among the 10 slowest sellers", "How many refrigerated (expensive, perishable) "
        "medicines are among the 10 slowest sellers. Target: 0, because these are the costliest expiry risks",
        20, 2, "dwh.mv_medicine_monthly", COLD_SLOW, "int", False, ("=", 0, "0"), w=4),
    # trends
    bi(timeseries, "Monthly packs: forecast vs requested vs actual use", "Hospital packs per month (all in packs)",
       0, 9, 8, 9, f"""
SELECT month_start::timestamp AS time, m.metric, m.value FROM (
  SELECT month_start, sum(forecast_qty) AS f, sum(requested_qty) AS r, sum(actual_qty) AS a
  FROM {H} WHERE {HF} GROUP BY 1) x
CROSS JOIN LATERAL (VALUES ('forecast', f), ('requested', r), ('actual use', a)) AS m(metric, value)
ORDER BY 1""", unit="short", multi=True, colors={"forecast": BLUE, "requested": AMBER, "actual use": PLUM}),
    bi(timeseries, "Monthly packs sold for selected medicines", "Pick medicines in the 'Medicine' dropdown",
       8, 9, 8, 9, f"""
SELECT s.month_start::timestamp AS time, m.medicine_name AS metric, sum(s.units_sold) AS value FROM {MM}
WHERE s.channel_name IN ($channel) AND $__timeFilter(s.month_start) AND m.medicine_name IN ($medicine)
GROUP BY 1, 2 ORDER BY 1""", unit="short", multi=True, shades=True, color=NAVY_DK),
    bi(timeseries, "Monthly packs sold: cold-chain medicines", "One line per refrigerated medicine, to plan cold "
       "storage and stock for each. Note: the source file dates 22% of all sales on 1 Jan 2024 / 1 Jan 2025, "
       "so January jumps up", 16, 9, 8, 9, f"""
SELECT s.month_start::timestamp AS time, m.medicine_name AS metric, sum(s.units_sold) AS value FROM {MM}
WHERE s.channel_name IN ($channel) AND $__timeFilter(s.month_start) AND m.is_cold_chain
GROUP BY 1, 2 ORDER BY 1""", unit="short", multi=True,
       colors={"Insulin Aspart": TEAL, "Insulin Glargine": SIENNA, "Semaglutide": VIOLET}),
    # breakdowns: hospital side
    bi(bar, "Unfulfilled packs by hospital", "Where the shortages happen", 0, 18, 12, 10, f"""
SELECT hospital_name AS hospital, sum(unfulfilled_qty) AS "unfulfilled packs" FROM {H} WHERE {HF}
GROUP BY 1 ORDER BY 2 DESC""", "hospital", unit="short", color_one=CRITICAL),
    bi(bar, "Stockout days by therapeutic class (top 10)", "Which kinds of medicine run out most", 12, 18, 12, 10, f"""
SELECT therapeutic_category AS class, sum(stockout_days) AS "stockout days" FROM {H} WHERE {HF}
GROUP BY 1 HAVING sum(stockout_days) > 0 ORDER BY 2 DESC LIMIT 10""", "class", color_one=BROWN_DK),
    # breakdowns: medicine side
    bi(bar, "Top 10 fast-moving medicines (packs)", "Most packs sold in the selected period: need safety stock",
       0, 28, 12, 11, RANKED + ' ORDER BY "packs sold" DESC, medicine LIMIT 10', "medicine", unit="short",
       color_one=LAVENDER),
    bi(bar, "Top 10 slow-moving medicines (packs)", "Fewest packs sold in the selected period: expiry risk",
       12, 28, 12, 11, RANKED + ' ORDER BY "packs sold", medicine LIMIT 10', "medicine", unit="short",
       color_one=PLUM_DK),
    # details (collapsed)
    collapsed_row("Details: hospital scorecard, velocity list, price history (click to open)", 39, [
        bi(table, "Hospital scorecard", "One row per hospital: forecast quality, supply and shortages for the "
           "selected time range; the last two columns always compare the last 12 months with the 12 before",
           0, 40, 24, 10, f"""
WITH b AS (SELECT max(month_start) AS last FROM {H})
SELECT hospital_name AS hospital, state,
       sum(forecast_qty) FILTER (WHERE $__timeFilter(month_start)) AS forecast,
       sum(requested_qty) FILTER (WHERE $__timeFilter(month_start)) AS requested,
       sum(actual_qty) FILTER (WHERE $__timeFilter(month_start)) AS "actual use",
       round(sum(requested_qty) FILTER (WHERE $__timeFilter(month_start)) / NULLIF(sum(forecast_qty) FILTER (WHERE $__timeFilter(month_start)), 0), 3) AS "requested ÷ forecast",
       round(sum(actual_qty) FILTER (WHERE $__timeFilter(month_start)) / NULLIF(sum(forecast_qty) FILTER (WHERE $__timeFilter(month_start)), 0), 3) AS "actual ÷ forecast",
       round(100 * sum(abs_error_qty) FILTER (WHERE $__timeFilter(month_start)) / NULLIF(sum(actual_qty) FILTER (WHERE $__timeFilter(month_start)), 0), 1) AS "forecast error (WAPE) %",
       round(100 * sum(received_qty) FILTER (WHERE $__timeFilter(month_start)) / NULLIF(sum(approved_qty) FILTER (WHERE $__timeFilter(month_start)), 0), 1) AS "received % of approved",
       sum(unfulfilled_qty) FILTER (WHERE $__timeFilter(month_start)) AS unfulfilled,
       sum(stockout_days) FILTER (WHERE $__timeFilter(month_start)) AS "stockout days",
       sum(unfulfilled_qty) FILTER (WHERE month_start > b.last - interval '12 months') AS "unfulfilled, last 12 m",
       CASE WHEN sum(unfulfilled_qty) FILTER (WHERE month_start > b.last - interval '12 months') > COALESCE(sum(unfulfilled_qty) FILTER (WHERE month_start > b.last - interval '24 months' AND month_start <= b.last - interval '12 months'), 0) THEN '▲ worse'
            WHEN sum(unfulfilled_qty) FILTER (WHERE month_start > b.last - interval '12 months') < sum(unfulfilled_qty) FILTER (WHERE month_start > b.last - interval '24 months' AND month_start <= b.last - interval '12 months') THEN '▼ better'
            ELSE '= same' END AS "vs previous 12 m"
FROM {H}, b WHERE {HW} GROUP BY 1, 2, b.last ORDER BY unfulfilled DESC, 1""",
           overrides=[{"matcher": {"id": "byName", "options": "vs previous 12 m"}, "properties": [
               {"id": "custom.cellOptions", "value": {"type": "color-text"}},
               {"id": "mappings", "value": [
                   {"type": "regex", "options": {"pattern": "^▲.*", "result": {"color": CRITICAL, "index": 0}}},
                   {"type": "regex", "options": {"pattern": "^▼.*", "result": {"color": GOOD, "index": 1}}}]}]}]),
        bi(table, "Velocity list: every medicine ranked", "Rank, class, cold-chain flag and monthly average; "
           "the bottom of this list is the expiry-risk watch list", 0, 50, 12, 11, f"""
SELECT rank() OVER (ORDER BY "packs sold" DESC) AS rank, medicine, class, "cold chain", "packs sold",
       round("packs sold" / GREATEST(1, (SELECT count(DISTINCT month_start) FROM dwh.mv_medicine_monthly
                                           WHERE $__timeFilter(month_start))), 1) AS "avg packs / month"
FROM ({RANKED}) v ORDER BY 1, 2"""),
        bi(table, "Price changes (SCD Type 2 history)", "Medicines whose price changed: every version with its "
           "validity period. Empty until a data refresh changes prices", 12, 50, 12, 11, """
SELECT medicine_id, medicine_name AS medicine, version_no AS version, unit_price AS "unit price",
       valid_from AS "valid from", valid_to AS "valid to", is_current AS current
FROM dwh.dim_medicine
WHERE medicine_id IN (SELECT medicine_id FROM dwh.dim_medicine GROUP BY 1 HAVING count(*) > 1)
ORDER BY medicine_id, version_no"""),
    ]),
], variables=[variable("hospital", "Hospital", HOSPITALS, multi=True),
              variable("channel", "Channel", CHANNELS, multi=True),
              variable("cold", "Cold chain", COLD),
              {**variable("medicine", "Medicine", MEDICINES, multi=True), "includeAll": False, "current": {}}])

BI_BOARDS = {"bi1_sales_performance": sales_bi, "bi2_demand_supply_risk": demand_bi}

# ============================================================================= PHASE 2 BI dashboards
# Inventory, Expiry & Replenishment (folder "Pharma BI - Phase 2 Inventory"). Same design as Phase 1:
# KPI cards (last 12 months vs the 12 before + target) -> trends -> breakdowns -> details (closed).
# Most panels read dwh.mv_inventory_daily (day x warehouse x medicine x expiry band); production and
# delivery panels read the two small facts directly (561 / 999 rows).
INV = "dwh.mv_inventory_daily"
WAREHOUSES = "SELECT warehouse_name FROM dwh.dim_warehouse ORDER BY 1"
IW = "warehouse_name IN ($warehouse) AND ('$cold' = 'All' OR is_cold_chain = ('$cold' = 'Cold chain only'))"
IF = f"{IW} AND $__timeFilter(snapshot_date)"
LAST_DAY = f"(SELECT max(snapshot_date) FROM {INV})"
MFGF = ("(SELECT date_trunc('month', f.release_date)::date AS month_start, f.* FROM dwh.fact_manufacturing_batch f "
        "JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key "
        "WHERE ('$cold' = 'All' OR COALESCE(m.is_cold_chain, FALSE) = ('$cold' = 'Cold chain only'))) x")
DLVF = ("(SELECT date_trunc('month', f.delivery_date)::date AS month_start, f.*, w.warehouse_name, c.carrier_name, "
        "dp.delivery_exception_reason FROM dwh.fact_inbound_delivery f "
        "JOIN dwh.dim_warehouse w ON w.warehouse_key = f.destination_warehouse_key "
        "JOIN dwh.dim_carrier c ON c.carrier_key = f.carrier_key "
        "JOIN dwh.dim_delivery_profile dp ON dp.delivery_profile_key = f.delivery_profile_key "
        "JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key "
        "WHERE w.warehouse_name IN ($warehouse) "
        "AND ('$cold' = 'All' OR COALESCE(m.is_cold_chain, FALSE) = ('$cold' = 'Cold chain only'))) x")
P2_VARS = [variable("warehouse", "Warehouse", WAREHOUSES, multi=True), variable("cold", "Cold chain", COLD)]
COVER_BANDS = """CASE WHEN cover < 14 THEN '1 Stockout risk (< 14 days)' WHEN cover < 30 THEN '2 Low (14-30 days)'
            WHEN cover <= 90 THEN '3 Healthy (30-90 days)' WHEN cover <= 180 THEN '4 High (90-180 days)'
            WHEN cover > 180 THEN '5 Overstock (> 180 days)' ELSE '6 No shipments in 90 days' END"""
PAIR_COVER_90D = f"""
SELECT warehouse_name, medicine_name,
       sum(available_qty) FILTER (WHERE snapshot_date = {LAST_DAY}) AS available_today,
       round(sum(shipped_qty)::numeric / 90, 1) AS avg_daily_shipped,
       round(sum(available_qty) FILTER (WHERE snapshot_date = {LAST_DAY})::numeric
             / NULLIF(sum(shipped_qty)::numeric / 90, 0), 1) AS cover
FROM {INV} WHERE {IW} AND snapshot_date > {LAST_DAY} - 90
GROUP BY 1, 2 HAVING sum(available_qty) FILTER (WHERE snapshot_date = {LAST_DAY}) IS NOT NULL"""

# supply on the way per warehouse x medicine: delivery lines that have not arrived by the latest day, from production
# orders already placed by then (in production or on the road) - Oracle's "pending replenishment"
SUPPLY_ON_WAY = f"""
SELECT w.warehouse_name, m.medicine_name, sum(f.shipped_qty) AS on_the_way, min(f.delivery_date) AS next_arrival
FROM dwh.fact_inbound_delivery f
JOIN dwh.fact_manufacturing_batch mb ON mb.batch_key = f.batch_key
JOIN dwh.dim_warehouse w ON w.warehouse_key = f.destination_warehouse_key
JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key
WHERE f.delivery_date > {LAST_DAY} AND mb.order_date <= {LAST_DAY}
GROUP BY 1, 2"""


def freshness(x, y, w, h):
    """Small card at the top: which day the stock data runs to and when the pipeline last loaded a file
    (lecture: show freshness so users can trust the numbers). Updates itself after every load."""
    p = _base("Data freshness", "Stock data up to = newest day in the warehouse stock table; last loaded = when the "
              "pipeline last finished loading a source file (UTC)", "stat", x, y, w, h, """
SELECT 'Stock data up to ' || to_char((SELECT max(snapshot_date) FROM dwh.mv_inventory_daily), 'DD Mon YYYY') AS "data",
       'Last loaded ' || to_char((SELECT max(finished_at) FROM audit.batch_load_log WHERE status = 'success')
                                 AT TIME ZONE 'UTC', 'DD Mon YYYY HH24:MI') || ' UTC' AS loaded
""")
    p["fieldConfig"]["defaults"] = {"color": {"mode": "fixed", "fixedColor": KPI_INK}}
    p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/^(data|loaded)$/", "values": False},
                    "colorMode": "none", "graphMode": "none", "textMode": "value", "orientation": "vertical",
                    "justifyMode": "center", "wideLayout": True, "text": {"valueSize": 15}}
    return p


LAST_LOADED_SQL = {
    "stock": """
SELECT to_char(max(finished_at) AT TIME ZONE 'UTC', 'DD Mon YYYY HH24:MI') || ' UTC  ·  stock data up to '
       || to_char((SELECT max(snapshot_date) FROM dwh.mv_inventory_daily), 'DD Mon YYYY')
FROM audit.batch_load_log WHERE status = 'success'""",
    "sensor": """
SELECT COALESCE(to_char(max(window_end) AT TIME ZONE 'UTC', 'DD Mon YYYY HH24:MI') || ' UTC', 'not yet')
       || '  ·  sensor data up to ' || to_char((SELECT max(day) FROM dwh.mv_cold_chain_daily), 'DD Mon YYYY')
FROM audit.stream_metrics""",
}


def last_loaded_var(kind="stock"):
    """Hidden variable holding the freshness text; shown as plain text by last_loaded_line()."""
    v = variable("last_loaded", "Last loaded", LAST_LOADED_SQL[kind].strip())
    v["refresh"] = 2          # re-run when the dashboard refreshes / the time range changes
    v["skipUrlSync"] = True
    v["hide"] = 2             # not shown in the filter bar
    return v


def last_loaded_line(name, desc):
    """Plain text (no box, no title) directly under the filter bar: when the data was last loaded, then the
    dashboard name in bold and a one-line description of the question it answers."""
    p = text(f"Last loaded: ${{last_loaded}}\n\n### **{name}**\n\n##### {desc}", 0, 0, w=24, h=4)
    p["transparent"] = True
    return p


def p2_dashboard(uid, title, panels, extra_vars=()):
    board = bi_dashboard(uid, title, panels, variables=P2_VARS + list(extra_vars))
    has_header = board["panels"][0]["type"] == "text"
    extra = (board["panels"][0]["gridPos"]["h"] if has_header else 0) - 2   # panels are laid out under a 2-row header
    for p in board["panels"][1 if has_header else 0:]:
        if has_header and p["gridPos"]["y"] == 0:          # sits next to the header (e.g. data freshness): stays on top
            continue
        for q in [p] + p.get("panels", []):
            q["gridPos"]["y"] += extra
    board["tags"] = ["phase2", "pharma", "bi", "inventory"]
    return board


def _tf(col):
    return f"$__timeFilter({col})"


# ----------------------------------------------------------------------------- BI 3. stock health & replenishment
stock_bi = p2_dashboard("pharma-bi-stock", "BI 3 · Stock Health & Replenishment", [
    last_loaded_line("BI 3 · Stock Health & Replenishment", "What will run out, what is overstocked, and are the plants refilling stock in time?"),
    row("1 · Stock KPIs (last 12 months vs the 12 months before)", 2),
    kpi("Days of cover", "Available stock / average daily shipments: how many days the stock would last. Target "
        "30-90 days: below 30 risks running out, above 90 ties up money and risks expiry", 0, 3, INV,
        f"SELECT round(sum(available_qty)::numeric / NULLIF(sum(shipped_qty), 0), 1) AS v FROM {INV}, b "
        f"WHERE {IW} AND {{win}}", "days1", None, ("between", (30, 90), "30 - 90 days"), w=5, card_label="Days of cover"),
    kpi("Stockout rate", "% of warehouse x medicine days with no available stock. Target: at most 2%", 5, 3, INV,
        f"SELECT round(100.0 * count(*) FILTER (WHERE a = 0) / NULLIF(count(*), 0), 2) AS v FROM ("
        f"SELECT snapshot_date, warehouse_name, medicine_id, sum(available_qty) AS a FROM {INV}, b "
        f"WHERE {IW} AND {{win}} GROUP BY 1, 2, 3) x", "pct2", False, ("<=", 2, "≤ 2%"), w=5, card_label="Stockout rate"),
    kpi("Warehouse space used", "Average closing stock / total capacity of the selected warehouses. Target: at most "
        "85% (above that a warehouse is overstocked and cannot receive). The New England Cold Chain Hub is usually the "
        "fullest, because refrigerated space is limited; use the Warehouse filter to see one site", 10, 3, INV,
        f"SELECT round(100.0 * avg(c) / NULLIF(max(k.cap), 0), 1) AS v FROM ("
        f"SELECT snapshot_date, sum(closing_qty) AS c FROM {INV}, b WHERE {IW} AND {{win}} GROUP BY 1) x, "
        f"(SELECT sum(total_capacity_packs) AS cap FROM dwh.dim_warehouse WHERE warehouse_name IN ($warehouse)) k",
        "pct", False, ("<=", 85, "≤ 85%"), w=5, card_label="Warehouse space used"),
    kpi("Replenishment lead time (days)", "Average days from production order to batch release. Target: at most "
        "28 days (4 weeks)", 15, 3, INV,
        f"SELECT round(avg(order_to_release_days), 1) AS v FROM {MFGF}, b WHERE {{win}}",
        "days1", False, ("<=", 28, "≤ 28 days"), w=5, card_label="Replenishment lead time"),
    kpi("Production orders finished late", "% of orders whose actual completion was after the planned date. "
        "Target: at most 25%", 20, 3, INV,
        f"SELECT round(100.0 * avg((completion_delay_days > 0)::int), 1) AS v FROM {MFGF}, b WHERE {{win}}",
        "pct", False, ("<=", 25, "≤ 25%"), w=4, card_label="Orders finished late"),
    row("2 · Trends", 10),
    target_line(bi(timeseries, "Monthly days of cover · target 30-90 days (dashed lines)",
       "Available stock / daily shipments, per month. Between the two dashed lines (30 and 90 days) is healthy",
       0, 11, 12, 9, f"""
SELECT month_start::timestamp AS time, 'days of cover' AS metric,
       round(sum(available_qty)::numeric / NULLIF(sum(shipped_qty), 0), 1) AS value
FROM {INV} WHERE {IF} GROUP BY 1 ORDER BY 1""", unit="suffix: days", color=BLUE), [30, 90], 100),
    bi(timeseries, "Monthly packs in vs out: released by plants vs shipped from warehouses", "Is replenishment "
       "keeping up with demand? (released: all plants; shipped: selected warehouses)", 12, 11, 12, 9, f"""
SELECT time, metric, value FROM (
  SELECT month_start::timestamp AS time, 'shipped from warehouses' AS metric, sum(shipped_qty) AS value
  FROM {INV} WHERE {IF} GROUP BY 1
  UNION ALL
  SELECT date_trunc('month', release_date)::timestamp, 'released by plants', sum(released_qty)
  FROM dwh.fact_manufacturing_batch WHERE {_tf('release_date')} GROUP BY 1) u ORDER BY 1""", unit="short",
       multi=True, colors={"released by plants": PLUM, "shipped from warehouses": TEAL}),
    row("3 · Stockout vs overstock (last 90 days of data)", 20),
    bi(bar, "Warehouse-medicine pairs by days of cover", "How many warehouse x medicine combinations are at "
       "stockout risk, healthy or overstocked (stock today / average daily shipments over the last 90 days). Pairs with "
       "no shipments at all in 90 days have their own group: their days of cover cannot be calculated, and no demand "
       "is a different problem from overstock",
       0, 21, 12, 10, f"""
SELECT {COVER_BANDS} AS "cover band", count(*) AS pairs FROM ({PAIR_COVER_90D}) p GROUP BY 1 ORDER BY 1""",
       "cover band", unit="short", color_one=SIENNA),
    target_line(bi(bar, "Days of cover by warehouse · target 30-90 days (dashed lines)",
       "Available stock today / average daily shipments (last 90 days)", 12, 21, 12, 10, f"""
SELECT warehouse_name AS warehouse,
       round(sum(available_qty) FILTER (WHERE snapshot_date = {LAST_DAY})::numeric
             / NULLIF(sum(shipped_qty)::numeric / 90, 0), 1) AS "days of cover"
FROM {INV} WHERE {IW} AND snapshot_date > {LAST_DAY} - 90 GROUP BY 1 ORDER BY 2""", "warehouse", unit="suffix: days",
       color_one=VIOLET), [30, 90], 100),
    row("4 · Replenishment", 31),
    target_line(bi(bar, "Late production orders by plant (%) · target ≤ 25% (dashed line)",
       "% of each plant's production orders that finished after the planned date: which plant to talk to first. "
       "The label shows how many orders the % is based on and the plant's average lead time (order to release), "
       "which is similar at every plant and within its 28-day target", 0, 32, 12, 9, f"""
SELECT p.plant_name || ' (' || count(*) || ' orders, ' || round(avg(f.order_to_release_days), 1) || ' days lead time)' AS plant,
       round(100.0 * avg((f.completion_delay_days > 0)::int), 1) AS "late %"
FROM dwh.fact_manufacturing_batch f JOIN dwh.dim_plant p ON p.plant_key = f.plant_key
WHERE {_tf('f.release_date')} GROUP BY p.plant_name ORDER BY 2 DESC""", "plant", unit="percent",
       color_one=BROWN_DK), [25], 50),
    bi(bar, "Late production orders by delay reason", "Orders finished after the planned date, by the reason given. "
       "'No reason recorded' = the plant did not record why the order was late (a data-quality gap to close)",
       12, 32, 12, 9, f"""
SELECT CASE WHEN pp.delay_reason = 'None' THEN 'No reason recorded' ELSE pp.delay_reason END AS reason,
       count(*) AS "late orders"
FROM dwh.fact_manufacturing_batch f JOIN dwh.dim_production_profile pp ON pp.production_profile_key = f.production_profile_key
WHERE {_tf('f.release_date')} AND f.completion_delay_days > 0 GROUP BY 1 ORDER BY 2 DESC""", "reason",
       unit="short", color_one=LAVENDER),
    collapsed_row("Details: stockout and overstock watch list (click to open)", 41, [
        bi(table, "Watch list: stockout risk and overstock, with supply on the way",
           "Warehouse-medicine pairs with fewer than 14 or more than 180 days of cover (stock today / average daily "
           "shipments over the last 90 days). 'Packs on the way' = deliveries to that warehouse that have not arrived "
           "by the latest day, from production orders already placed (in production or on the road), with the date "
           "the next one arrives. Act first on 'Stockout risk - nothing coming'; 'Overstock - more on the way' means "
           "more stock is still coming where there is already too much (idea from Oracle's Replenishment Dashboard: "
           "low stock combined with pending replenishment)", 0, 42, 24, 11, f"""
SELECT p.warehouse_name AS warehouse, p.medicine_name AS medicine, p.available_today AS "available today",
       p.avg_daily_shipped AS "avg daily shipped", p.cover AS "days of cover",
       COALESCE(s.on_the_way, 0) AS "packs on the way", s.next_arrival AS "next arrival",
       CASE WHEN p.cover < 14 AND s.on_the_way > 0 THEN 'Stockout risk - supply on the way'
            WHEN p.cover < 14 THEN 'Stockout risk - nothing coming'
            WHEN s.on_the_way > 0 THEN 'Overstock - more on the way'
            ELSE 'Overstock' END AS status
FROM ({PAIR_COVER_90D}) p
LEFT JOIN ({SUPPLY_ON_WAY}) s ON s.warehouse_name = p.warehouse_name AND s.medicine_name = p.medicine_name
WHERE p.cover < 14 OR p.cover > 180
ORDER BY CASE WHEN p.cover < 14 AND s.on_the_way IS NULL THEN 1 WHEN p.cover < 14 THEN 2
              WHEN s.on_the_way > 0 THEN 3 ELSE 4 END, p.cover""",
           overrides=[{"matcher": {"id": "byName", "options": "status"}, "properties": [
               {"id": "custom.cellOptions", "value": {"type": "color-text"}},
               {"id": "mappings", "value": [
                   {"type": "value", "options": {
                       "Stockout risk - nothing coming": {"color": CRITICAL, "index": 0},
                       "Stockout risk - supply on the way": {"color": AMBER, "index": 1},
                       "Overstock - more on the way": {"color": SIENNA, "index": 2},
                       "Overstock": {"color": AMBER, "index": 3}}}]}]},
               {"matcher": {"id": "byName", "options": "next arrival"},
                "properties": [{"id": "unit", "value": "time:YYYY-MM-DD"}]}]),
    ]),
], extra_vars=[last_loaded_var()])

# ----------------------------------------------------------------------------- BI 4. expiry risk & write-offs
NEAR_BANDS = "('1-30 days', '31-60 days', '61-90 days', '91-180 days')"
expiry_bi = p2_dashboard("pharma-bi-expiry", "BI 4 · Expiry Risk & Write-offs", [
    last_loaded_line("BI 4 · Expiry Risk & Write-offs", "How much stock is about to expire, where is it, and how much are we losing to expiry and damage?"),
    row("1 · Expiry KPIs (last 12 months vs the 12 months before)", 2),
    kpi("Value at risk, within 90 days (avg per day)", "Average daily value of stock that expires within 90 days. "
        "Lower is better", 0, 3, INV,
        f"SELECT round(sum(at_risk_value_usd) / NULLIF(count(DISTINCT snapshot_date), 0)) AS v FROM {INV}, b "
        f"WHERE {IW} AND {{win}}", "usd_day", False, w=5, card_label="Value at risk, ≤ 90 days"),
    kpi("Near-expiry stock (avg packs per day)", "Packs with 1-180 days of shelf life left, average per day. Lower "
        "is better", 5, 3, INV,
        f"SELECT round(sum(closing_qty) FILTER (WHERE band_label IN {NEAR_BANDS})::numeric "
        f"/ NULLIF(count(DISTINCT snapshot_date), 0)) AS v FROM {INV}, b WHERE {IW} AND {{win}}", "count_day", False,
        w=5, card_label="Near-expiry stock (packs)"),
    kpi("Share of stock value at risk", "Value expiring within 90 days / total stock value. Target: at most 2%",
        10, 3, INV,
        f"SELECT round(100 * sum(at_risk_value_usd) / NULLIF(sum(inventory_value_usd), 0), 2) AS v FROM {INV}, b "
        f"WHERE {IW} AND {{win}}", "pct2", False, ("<=", 2, "≤ 2%"), w=5, card_label="Share of stock value at risk"),
    kpi("Expired packs written off", "Packs that reached their expiry date in the warehouse. Target: 0 (expired "
        "medicine is pure waste)", 15, 3, INV,
        f"SELECT sum(expired_qty) AS v FROM {INV}, b WHERE {IW} AND {{win}}", "count", False, ("=", 0, "0"), w=5,
        card_label="Expired packs written off"),
    kpi("Write-off value (expired + damaged)", "Money lost to expired and damaged stock. Lower is better", 20, 3, INV,
        f"SELECT round(sum(expired_value_usd) + sum(damaged_value_usd)) AS v FROM {INV}, b WHERE {IW} AND {{win}}",
        "usd", False, w=4, card_label="Write-off value"),
    row("2 · Trends", 10),
    bi(timeseries, "Monthly value at risk (expires within 90 days, avg per day)", "Is the expiry risk growing? Note: stock starts building in January 2023 and batches last about 2 years, so the first batches reach their expiry date in 2025 - that is why expiry losses start in 2025, not a data error.",
       0, 11, 12, 9, f"""
SELECT month_start::timestamp AS time, 'value at risk' AS metric,
       round(sum(at_risk_value_usd) / NULLIF(count(DISTINCT snapshot_date), 0)) AS value
FROM {INV} WHERE {IF} GROUP BY 1 ORDER BY 1""", unit="currencyUSD", color=BLUE, area=True),
    stacked(bi(timeseries, "Monthly write-offs: expired + damaged ($, stacked)", "Money lost each month; the whole "
       "bar is the month's total write-off, split into expired and damaged stock. Note: stock starts building in January 2023 and batches last about 2 years, so the first batches reach their expiry date in 2025 - that is why expiry losses start in 2025, not a data error.", 12, 11, 12, 9, f"""
SELECT month_start::timestamp AS time, m.metric, m.value FROM (
  SELECT month_start, sum(expired_value_usd) AS e, sum(damaged_value_usd) AS d FROM {INV} WHERE {IF} GROUP BY 1) x
CROSS JOIN LATERAL (VALUES ('expired', e), ('damaged', d)) AS m(metric, value) ORDER BY 1""", unit="currencyUSD",
       multi=True, colors={"expired": VIOLET, "damaged": PLUM}, draw="bars")),
    row("3 · Where the risk is", 20),
    bi(pie, "At-Risk Stock Value by Expiry Band (within 90 days)", "Latest day: stock value that expires within "
       "90 days, split by how soon. Healthy stock (more than 90 days left) is left out so it does not dwarf the risk; "
       "red = most urgent", 0, 21, 12, 10, f"""
SELECT band_label AS band, round(sum(at_risk_value_usd)) AS "value at risk"
FROM {INV} WHERE {IW} AND snapshot_date = {LAST_DAY} AND band_label IN ('1-30 days', '31-60 days', '61-90 days')
GROUP BY band_label, band_sort ORDER BY band_sort""", unit="currencyUSD",
       colors={"1-30 days": RISK_1_30, "31-60 days": RISK_31_60, "61-90 days": RISK_61_90}, labels=["value", "percent"],
       legend_sort={"sortBy": "Name", "sortDesc": False}),
    bi(bar, "Top 10 medicines by value expiring within 90 days", "Latest day: where to act first (move, sell or "
       "use these lots before they expire)", 12, 21, 12, 10, f"""
SELECT medicine_name AS medicine, round(sum(at_risk_value_usd)) AS "value at risk"
FROM {INV} WHERE {IW} AND snapshot_date = {LAST_DAY} GROUP BY 1 HAVING sum(at_risk_value_usd) > 0
ORDER BY 2 DESC LIMIT 10""", "medicine", unit="currencyUSD", color_one=BROWN_DK),
    collapsed_row("Details: lots expiring within 90 days (click to open)", 31, [
        bi(table, "Lots expiring within 90 days (latest day)", "Every lot to act on: where it is, how long it has "
           "left and what it is worth", 0, 32, 24, 11, f"""
SELECT f.warehouse_lot_id AS lot, b.production_batch_id AS batch, m.medicine_name AS medicine,
       w.warehouse_name AS warehouse, z.storage_zone_id AS zone, f.days_to_expiry AS "days left",
       f.closing_qty AS packs, f.inventory_value_usd AS "value $"
FROM dwh.fact_inventory_snapshot f
JOIN dwh.dim_batch b ON b.batch_key = f.batch_key
JOIN dwh.dim_medicine m ON m.medicine_key = f.medicine_key
JOIN dwh.dim_warehouse w ON w.warehouse_key = f.warehouse_key
JOIN dwh.dim_storage_zone z ON z.storage_zone_key = f.storage_zone_key
WHERE f.snapshot_date = (SELECT max(snapshot_date) FROM dwh.fact_inventory_snapshot)
  AND f.days_to_expiry BETWEEN 1 AND 90 AND f.closing_qty > 0 AND w.warehouse_name IN ($warehouse)
  AND ('$cold' = 'All' OR m.is_cold_chain = ('$cold' = 'Cold chain only'))
ORDER BY f.days_to_expiry, f.inventory_value_usd DESC""",
           overrides=[{"matcher": {"id": "byName", "options": "value $"},
                       "properties": [{"id": "unit", "value": "currencyUSD"}, {"id": "decimals", "value": 0}]}]),
    ]),
], extra_vars=[last_loaded_var()])

# ----------------------------------------------------------------------------- BI 5. FEFO & warehouse operations
ops_bi = p2_dashboard("pharma-bi-ops", "BI 5 · FEFO & Warehouse Operations", [
    last_loaded_line("BI 5 · FEFO & Warehouse Operations", "Are our warehouses picking the oldest stock first, keeping stock records right and putting deliveries away on time?"),
    row("1 · Operations KPIs (last 12 months vs the 12 months before)", 2),
    kpi("FEFO compliance", "% of picking days on which the earliest-expiring lot was picked first. Target: at least "
        "98%", 0, 3, INV,
        f"SELECT round(100.0 * sum(fefo_ok_lot_days) / NULLIF(sum(picked_lot_days), 0), 2) AS v FROM {INV}, b "
        f"WHERE {IW} AND {{win}}", "pct2", True, (">=", 98, "≥ 98%"), w=6, card_label="FEFO compliance"),
    kpi("Inventory record accuracy", "% of cycle counts where the counted stock matched the system exactly. "
        "Target: at least 95%", 6, 3, INV,
        f"SELECT round(100.0 * sum(cycle_counts_exact) / NULLIF(sum(cycle_counts), 0), 1) AS v FROM {INV}, b "
        f"WHERE {IW} AND {{win}}", "pct", True, (">=", 95, "≥ 95%"), w=6, card_label="Inventory record accuracy"),
    kpi("Picking accuracy", "Average order-picking accuracy. Target: at least 99%", 12, 3, INV,
        f"SELECT round(sum(accuracy_sum) / NULLIF(sum(accuracy_n), 0), 2) AS v FROM {INV}, b WHERE {IW} AND {{win}}",
        "pct2", True, (">=", 99, "≥ 99%"), w=6, card_label="Picking accuracy"),
    kpi("Dock-to-stock time (hours)", "Average hours from arrival at the dock to put-away. Target: at most 24 hours",
        18, 3, INV,
        f"SELECT round(sum(dock_hours_sum) / NULLIF(sum(dock_n), 0), 1) AS v FROM {INV}, b WHERE {IW} AND {{win}}",
        "hours1", False, ("<=", 24, "≤ 24 h"), w=6, card_label="Dock-to-stock time"),
    row("2 · Trends", 10),
    target_line(bi(timeseries, "Monthly FEFO compliance (%) · target ≥ 98% (dashed line)",
       "Picking days that followed FEFO. The axis starts at 90% (not 0) so the gap to the 98% target is visible; "
       "all months are between about 96% and 97%", 0, 11, 12, 9, f"""
SELECT month_start::timestamp AS time, 'FEFO compliance' AS metric,
       round(100.0 * sum(fefo_ok_lot_days) / NULLIF(sum(picked_lot_days), 0), 2) AS value
FROM {INV} WHERE {IF} GROUP BY 1 ORDER BY 1""", unit="percent", color=BLUE), [98], 100, soft_min=90),
    record_accuracy_with_counts(target_line(bi(timeseries, "Monthly inventory record accuracy (%) · target ≥ 95% (dashed line)",
       "Cycle counts with no difference between the shelf and the system. Hover over a month to see how many "
       "counts its % is based on (a month with only a few counts is not reliable)", 12, 11, 12, 9, f"""
SELECT month_start::timestamp AS time, 'record accuracy' AS metric,
       round(100.0 * sum(cycle_counts_exact) / NULLIF(sum(cycle_counts), 0), 1) AS value
FROM {INV} WHERE {IF} GROUP BY 1
UNION ALL
SELECT month_start::timestamp, 'cycle counts', sum(cycle_counts)
FROM {INV} WHERE {IF} GROUP BY 1 ORDER BY 1, 2 DESC""", unit="percent", color=PLUM), [95], 100)),
    row("3 · By warehouse", 20),
    target_line(bi(bar, "FEFO compliance by warehouse (%) · target ≥ 98% (dashed line)",
       "Which warehouses do not pick the oldest stock first", 0, 21, 12, 10, f"""
SELECT warehouse_name AS warehouse, round(100.0 * sum(fefo_ok_lot_days) / NULLIF(sum(picked_lot_days), 0), 2) AS "FEFO %"
FROM {INV} WHERE {IF} GROUP BY 1 ORDER BY 2""", "warehouse", unit="percent", color_one=TEAL), [98], 100),
    target_line(bi(bar, "Inventory record accuracy by warehouse (%) · target ≥ 95% (dashed line)",
       "Cycle counts with no difference. The label shows how many counts each % is based on", 12, 21, 12, 10, f"""
SELECT warehouse_name || ' (' || sum(cycle_counts) || ' counts)' AS warehouse,
       round(100.0 * sum(cycle_counts_exact) / NULLIF(sum(cycle_counts), 0), 1) AS "accuracy %"
FROM {INV} WHERE {IF} GROUP BY warehouse_name ORDER BY 2""", "warehouse", unit="percent", color_one=SIENNA), [95], 100),
    collapsed_row("Details: warehouse operations scorecard (click to open)", 31, [
        bi(table, "Warehouse operations scorecard", "All operations measures per warehouse (selected time range)",
           0, 32, 24, 8, f"""
SELECT warehouse_name AS warehouse,
       round(100.0 * sum(fefo_ok_lot_days) / NULLIF(sum(picked_lot_days), 0), 2) AS "FEFO %",
       round(sum(accuracy_sum) / NULLIF(sum(accuracy_n), 0), 2) AS "picking accuracy %",
       round(sum(dock_hours_sum) / NULLIF(sum(dock_n), 0), 1) AS "dock-to-stock h",
       round(100.0 * sum(cycle_counts_exact) / NULLIF(sum(cycle_counts), 0), 1) AS "record accuracy %",
       sum(cycle_counts) AS "cycle counts", sum(damaged_qty) AS "damaged in warehouse (packs)"
FROM {INV} WHERE {IF} GROUP BY 1 ORDER BY 2"""),
    ]),
], extra_vars=[last_loaded_var()])

BI_P2_BOARDS = {"bi3_stock_health_replenishment": stock_bi, "bi4_expiry_risk_writeoffs": expiry_bi,
                "bi5_fefo_warehouse_operations": ops_bi}

# ============================================================================= PHASE 3 BI
# End-to-End Traceability & Cold Chain Performance: BI 6 cold-chain excursions, BI 7 carrier OTIF & freight,
# BI 8 batch traceability. Sources: dwh.mv_cold_chain_daily, dwh.fact_shipment_cold_chain, dwh.mv_batch_traceability,
# dwh.fact_sensor_reading / fact_thermal_exposure_hourly (detail panels).
CCD = "dwh.mv_cold_chain_daily"
DATA_DAY = f"(SELECT max(day) FROM {CCD})"          # newest day of sensor data = "today" for Phase 3
PROFILES = "SELECT 'All' UNION ALL SELECT 'Cold chain (2-8 C)' UNION ALL SELECT 'Ambient (15-25 C)'"
F6 = "warehouse_name IN ($warehouse) AND ('$profile' = 'All' OR temperature_profile = '$profile')"
F6T = f"{F6} AND $__timeFilter(day)"
CARRIERS = "SELECT carrier_name FROM dwh.dim_carrier ORDER BY 1"
SCF = ("(SELECT date_trunc('month', f.delivery_date)::date AS month_start, f.*, c.carrier_name, c.transport_mode, "
       "w.warehouse_name, s.temperature_profile FROM dwh.fact_shipment_cold_chain f "
       "JOIN dwh.dim_carrier c ON c.carrier_key = f.carrier_key "
       "JOIN dwh.dim_shipment s ON s.shipment_key = f.shipment_key "
       "LEFT JOIN dwh.dim_warehouse w ON w.warehouse_key = f.destination_warehouse_key "
       f"WHERE c.carrier_name IN ($carrier) AND f.delivery_date <= {DATA_DAY}) x")
TRC = ("(SELECT date_trunc('month', t.delivery_date)::date AS month_start, t.*, sc.max_shock_g, "
       "dm.disease_category AS disease_area "
       "FROM dwh.mv_batch_traceability t LEFT JOIN dwh.fact_shipment_cold_chain sc ON sc.shipment_id = t.shipment_id "
       "LEFT JOIN dwh.dim_medicine dm ON dm.medicine_name = t.medicine_name AND dm.is_current "
       f"WHERE t.delivery_date <= {DATA_DAY}) x")
# A batch "needs review" when one of its lots was in a room during an out-of-range reading, or it travelled on a
# trip with a critical knock (3.5 g or more) - the same rules as the BI 8 KPI cards.
NEEDS_REVIEW = "(COALESCE(zone_excursions, 0) > 0 OR COALESCE(max_shock_g, 0) >= 3.5)"
BI8_PICK = ("('$area' = 'All' OR disease_area = '$area') AND ('$medicine' = 'All' OR medicine_name = '$medicine') "
            f"AND ('$show' = 'All batches' OR {NEEDS_REVIEW})")
# Disease area = dim_medicine.disease_category from the source master data (7 areas x 9 medicines)
AREAS = ("SELECT 'All' UNION ALL (SELECT DISTINCT disease_category FROM dwh.dim_medicine "
         "WHERE is_current AND disease_category IS NOT NULL ORDER BY 1)")
MEDICINES = ("SELECT 'All' UNION ALL (SELECT DISTINCT medicine_name FROM dwh.dim_medicine WHERE is_current "
             "AND ('$area' = 'All' OR disease_category = '$area') AND medicine_name IN "
             "(SELECT medicine_name FROM dwh.mv_batch_traceability WHERE warehouse_lot_id IS NOT NULL) ORDER BY 1)")
# one row per batch with its review reason, for the two drill-down charts
BATCH_STATUS = ("(SELECT disease_area AS area, medicine_name AS medicine, production_batch_id, "
                "bool_or(COALESCE(zone_excursions, 0) > 0) AS r, bool_or(COALESCE(max_shock_g, 0) >= 3.5) AS k "
                f"FROM {TRC} WHERE warehouse_lot_id IS NOT NULL AND $__timeFilter(delivery_date) GROUP BY 1, 2, 3) b")
STATUS_COUNTS = ('count(*) FILTER (WHERE r AND k) AS "room excursion + knock", '
                 'count(*) FILTER (WHERE r AND NOT k) AS "room excursion", '
                 'count(*) FILTER (WHERE k AND NOT r) AS "knocked in transit", '
                 'count(*) FILTER (WHERE NOT r AND NOT k) AS "no issue"')
STATUS_COLORS = {"room excursion + knock": NAVY_DK, "room excursion": PLUM, "knocked in transit": BLUE,
                 "no issue": "#c7ccd4"}
SHOW_BATCHES = "SELECT 'Needs review' UNION ALL SELECT 'All batches'"
# Readable dropdown: "B23-PLT01-000064 · Insulin Aspart · ⚠ room excursion" (value = the batch number only).
# Needs-review batches first, then batches whose room has a logger (so the room chart is not empty), newest first.
BATCHES = ("SELECT production_batch_id || ' · ' || min(medicine_name) || CASE "
           "WHEN bool_or(COALESCE(zone_excursions, 0) > 0) AND bool_or(COALESCE(max_shock_g, 0) >= 3.5) "
           "THEN ' · ⚠ room excursion + knock' "
           "WHEN bool_or(COALESCE(zone_excursions, 0) > 0) THEN ' · ⚠ room excursion' "
           "WHEN bool_or(COALESCE(max_shock_g, 0) >= 3.5) THEN ' · ⚠ knocked in transit' ELSE '' END AS __text, "
           "production_batch_id AS __value "
           f"FROM {TRC} WHERE warehouse_lot_id IS NOT NULL AND {BI8_PICK} "
           f"GROUP BY production_batch_id ORDER BY bool_or({NEEDS_REVIEW}) DESC, "
           "max((COALESCE(zone_readings, 0) > 0)::int) DESC, max(delivery_date) DESC, production_batch_id")
HEAT_STEPS = [{"color": "#f2f6fa", "value": None}, {"color": RISK_61_90, "value": 1},
              {"color": RISK_31_60, "value": 3}, {"color": RISK_1_30, "value": 6}]


def status_history(title, desc, x, y, w, h, sql, steps, unit="short"):
    """Heatmap-style grid: one row per series (zone / carrier), one cell per time bucket, coloured by value."""
    p = _base(title, desc, "status-history", x, y, w, h, sql, fmt="time_series")
    p["fieldConfig"]["defaults"] = {"unit": unit, "color": {"mode": "thresholds"},
                                    "thresholds": {"mode": "absolute", "steps": steps},
                                    "custom": {"fillOpacity": 85, "lineWidth": 1}}
    p["options"] = {"showValue": "auto", "rowHeight": 0.85, "colWidth": 0.92,
                    "legend": {"showLegend": True, "displayMode": "list", "placement": "bottom"},
                    "tooltip": {"mode": "single", "sort": "none"}}
    return p


def trend(title, desc, x, y, w, h, sql, x_field, unit="none", colors=None, dashed=()):
    """Line chart over a numeric x axis (e.g. hours since dispatch), independent of the dashboard time range."""
    p = _base(title, desc, "trend", x, y, w, h, sql)
    p["fieldConfig"]["defaults"] = {"unit": unit, "color": {"mode": "palette-classic"},
                                    "custom": {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 0,
                                               "showPoints": "never", "spanNulls": True}}
    ov = [{"matcher": {"id": "byName", "options": n}, "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
          for n, c in (colors or {}).items()]
    ov += [{"matcher": {"id": "byName", "options": n}, "properties": [
              {"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [8, 6]}}, {"id": "custom.lineWidth", "value": 1}]}
           for n in dashed]
    p["fieldConfig"]["overrides"] = ov
    p["options"] = {"xField": x_field, "legend": {"showLegend": True, "displayMode": "list", "placement": "bottom"},
                    "tooltip": {"mode": "multi", "sort": "none"}}
    return p


def freshness_iot(x, y, w, h):
    p = _base("Data freshness", "Sensor data up to = newest sensor reading in the warehouse; last streamed = when the "
              "streaming pipeline last committed a micro-batch (UTC)", "stat", x, y, w, h, """
SELECT 'Sensor data up to ' || to_char((SELECT max(day) FROM dwh.mv_cold_chain_daily), 'DD Mon YYYY') AS "data",
       'Last streamed ' || COALESCE(to_char((SELECT max(window_end) FROM audit.stream_metrics) AT TIME ZONE 'UTC',
                                            'DD Mon YYYY HH24:MI') || ' UTC', 'not yet') AS streamed
""")
    p["fieldConfig"]["defaults"] = {"color": {"mode": "fixed", "fixedColor": KPI_INK}}
    p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/^(data|streamed)$/", "values": False},
                    "colorMode": "none", "graphMode": "none", "textMode": "value", "orientation": "vertical",
                    "justifyMode": "center", "wideLayout": True, "text": {"valueSize": 15}}
    return p


def p3_dashboard(uid, title, panels, variables):
    board = bi_dashboard(uid, title, panels, variables=variables)
    has_header = board["panels"][0]["type"] == "text"
    extra = (board["panels"][0]["gridPos"]["h"] if has_header else 0) - 2
    for p in board["panels"][1 if has_header else 0:]:
        if has_header and p["gridPos"]["y"] == 0:
            continue
        for q in [p] + p.get("panels", []):
            q["gridPos"]["y"] += extra
    board["tags"] = ["phase3", "pharma", "bi", "cold-chain"]
    return board


COMPLIANCE = "round(100 - 100.0 * sum(excursion_readings) / NULLIF(sum(readings), 0), 2)"

# ----------------------------------------------------------------------------- BI 6. cold-chain excursions
coldchain_bi = p3_dashboard("pharma-bi-coldchain", "BI 6 · Cold Chain Excursions: Warehouse Zones & In-Transit", [
    last_loaded_line("BI 6 · Cold Chain Excursions", "Are medicines kept inside their allowed temperature range in warehouse rooms and on trucks, and where does it go wrong?"),
    row("1 · Cold-chain KPIs (last 12 months vs the 12 months before)", 2),
    kpi("Temperature compliance", "% of all sensor readings inside the allowed range of the medicines they protect. "
        "Target: at least 99.5%", 0, 3, CCD,
        f"SELECT {COMPLIANCE} AS v FROM {CCD}, b WHERE {F6} AND {{win}}", "pct2", True, (">=", 99.5, "≥ 99.5%"),
        w=4, card_label="Temperature compliance"),
    kpi("Cold-room compliance", "% of readings in the refrigerated (2-8 C) warehouse rooms inside the range. "
        "Target: at least 99.5%", 4, 3, CCD,
        f"SELECT {COMPLIANCE} AS v FROM {CCD}, b WHERE {F6} AND zone_type = 'COLD' AND {{win}}", "pct2", True,
        (">=", 99.5, "≥ 99.5%"), w=4, card_label="Cold-room compliance"),
    kpi("In-transit compliance", "% of truck logger readings inside the range of the medicines on board. "
        "Target: at least 99.5%", 8, 3, CCD,
        f"SELECT {COMPLIANCE} AS v FROM {CCD}, b WHERE {F6} AND asset_type = 'Shipment' AND {{win}}", "pct2", True,
        (">=", 99.5, "≥ 99.5%"), w=4, card_label="In-transit compliance"),
    kpi("Excursion readings", "Readings outside the allowed range. Lower is better", 12, 3, CCD,
        f"SELECT sum(excursion_readings) AS v FROM {CCD}, b WHERE {F6} AND {{win}}", "count", False,
        w=4, card_label="Excursion readings"),
    kpi("Time out of range", "Hours medicines spent outside their allowed range (each out-of-range reading counts "
        "for its reading interval: 3 h in rooms, 1 h on trucks). Lower is better", 16, 3, CCD,
        f"SELECT round(sum(exposure_minutes) / 60.0) AS v FROM {CCD}, b WHERE {F6} AND {{win}}", "hours0", False,
        w=4, card_label="Time out of range"),
    kpi("Critical alerts", "Readings 3 C or more outside the range, or a shock of 3.5 g or more. Target: 0", 20, 3, CCD,
        f"SELECT sum(critical_readings) AS v FROM {CCD}, b WHERE {F6} AND {{win}}", "count", False, ("=", 0, "0"),
        w=4, card_label="Critical alerts"),
    row("2 · Trends", 10),
    bi(timeseries, "Monthly excursion readings: cold rooms, ambient rooms, trucks",
       "Readings outside the allowed range each month, by where they happened", 0, 11, 12, 8, f"""
SELECT month_start::timestamp AS time,
       CASE WHEN asset_type = 'Shipment' THEN 'trucks' WHEN zone_type = 'COLD' THEN 'cold rooms (2-8 C)'
            ELSE 'ambient rooms (15-25 C)' END AS metric,
       sum(excursion_readings) AS value
FROM {CCD} WHERE {F6T} GROUP BY 1, 2 ORDER BY 1""", unit="short", multi=True,
       colors={"cold rooms (2-8 C)": BLUE, "ambient rooms (15-25 C)": AMBER, "trucks": PLUM}),
    target_line(bi(timeseries, "Monthly temperature compliance (%) · target ≥ 99.5% (dashed line)",
       "% of readings inside the allowed range each month", 12, 11, 12, 8, f"""
SELECT month_start::timestamp AS time, 'compliance' AS metric, {COMPLIANCE} AS value
FROM {CCD} WHERE {F6T} GROUP BY 1 ORDER BY 1""", unit="percent", color=TEAL), [99.5], 100),
    row("3 · Excursion heatmaps", 19),
    bi(status_history, "Warehouse zone heatmap: excursion readings per room and month",
       "One row per storage room, one cell per month; darker = more readings outside the allowed range "
       "(light = none, amber = 1-2, orange = 3-5, crimson = 6 or more)", 0, 20, 24, 13, f"""
SELECT month_start::timestamp AS time, storage_zone_id AS metric, sum(excursion_readings) AS value
FROM {CCD} WHERE {F6T} AND asset_type = 'WarehouseZone' GROUP BY 1, 2 ORDER BY 1""", HEAT_STEPS),
    bi(status_history, "In-transit heatmap: shock events per carrier and month",
       "Trucks never left the allowed temperature range, so the in-transit risk shown here is shocks (2.5 g or "
       "more, e.g. a dropped or bumped pallet): one row per carrier, one cell per month", 0, 33, 24, 7, f"""
SELECT month_start::timestamp AS time, carrier_name AS metric, sum(shock_events) AS value
FROM {CCD} WHERE {F6T} AND asset_type = 'Shipment' GROUP BY 1, 2 ORDER BY 1""", HEAT_STEPS),
    row("4 · Where and how bad", 40),
    bi(bar, "Rooms with the most excursions: too warm vs too cold",
       "Top 10 storage rooms by readings outside the range, split into too warm and too cold", 0, 41, 8, 10, f"""
SELECT storage_zone_id AS room, sum(high_readings) AS "too warm", sum(low_readings) AS "too cold"
FROM {CCD} WHERE {F6T} AND asset_type = 'WarehouseZone' GROUP BY 1
ORDER BY sum(excursion_readings) DESC LIMIT 10""", "room", unit="short", stacked=True,
       colors={"too warm": SIENNA, "too cold": VIOLET}),
    bi(bar, "How far outside the range (size of excursions)",
       "Every out-of-range reading grouped by how many degrees it was outside the allowed range; "
       "3 C or more is critical", 8, 41, 8, 10, f"""
SELECT CASE WHEN f.degrees_outside < 1 THEN '1 under 1 C' WHEN f.degrees_outside < 2 THEN '2 1-2 C'
            WHEN f.degrees_outside < 3 THEN '3 2-3 C' ELSE '4 3 C or more (critical)' END AS "degrees outside",
       count(*) AS readings
FROM dwh.fact_sensor_reading f
LEFT JOIN dwh.dim_warehouse w ON w.warehouse_key = f.warehouse_key
WHERE f.temp_excursion_ind = 1 AND $__timeFilter(f.event_ts) AND w.warehouse_name IN ($warehouse)
  AND ('$profile' = 'All' OR (f.allowed_max_c <= 8) = ('$profile' = 'Cold chain (2-8 C)'))
GROUP BY 1 ORDER BY 1""", "degrees outside", unit="short", horizontal=False, color_one=NAVY_DK),
    bi(bar, "Humidity excursions by warehouse", "Readings above the logger's maximum humidity", 16, 41, 8, 10, f"""
SELECT warehouse_name AS warehouse, sum(humidity_excursions) AS "humidity excursions"
FROM {CCD} WHERE {F6T} GROUP BY 1 ORDER BY 2 DESC""", "warehouse", unit="short", color_one=BROWN_DK),
    collapsed_row("Details: latest out-of-range readings (click to open)", 51, [
        bi(table, "Latest out-of-range readings", "The newest 200 readings outside the allowed range: where, when, "
           "how warm or cold, and the allowed range", 0, 52, 24, 11, f"""
SELECT f.event_ts AS "time (UTC)", COALESCE(w.warehouse_name, '-') AS warehouse,
       COALESCE(z.storage_zone_id, 'truck ' || s.shipment_id) AS "room / truck", f.temperature_c AS "temp C",
       f.allowed_min_c || ' to ' || f.allowed_max_c || ' C' AS "allowed range", f.degrees_outside AS "degrees outside",
       CASE WHEN f.critical_ind = 1 THEN 'Critical' ELSE 'Warning' END AS level
FROM dwh.fact_sensor_reading f
LEFT JOIN dwh.dim_storage_zone z ON z.storage_zone_key = f.storage_zone_key
LEFT JOIN dwh.dim_shipment s ON s.shipment_key = f.shipment_key
LEFT JOIN dwh.dim_warehouse w ON w.warehouse_key = COALESCE(f.warehouse_key, s.destination_warehouse_key)
WHERE f.temp_excursion_ind = 1 AND $__timeFilter(f.event_ts) AND w.warehouse_name IN ($warehouse)
  AND ('$profile' = 'All' OR (f.allowed_max_c <= 8) = ('$profile' = 'Cold chain (2-8 C)'))
ORDER BY f.event_ts DESC LIMIT 200""",
           overrides=[{"matcher": {"id": "byName", "options": "level"}, "properties": [
               {"id": "custom.cellOptions", "value": {"type": "color-text"}},
               {"id": "mappings", "value": [{"type": "value", "options": {
                   "Critical": {"color": CRITICAL, "index": 0}, "Warning": {"color": AMBER, "index": 1}}}]}]}]),
    ]),
], [variable("warehouse", "Warehouse", WAREHOUSES, multi=True), variable("profile", "Temperature profile", PROFILES),
    last_loaded_var("sensor")])

# ----------------------------------------------------------------------------- BI 7. carrier OTIF & freight cost
SHOCK_SHARE = "round(100.0 * avg((COALESCE(max_shock_g, 0) >= 2.5)::int), 1)"
carrier_bi = p3_dashboard("pharma-bi-carriers", "BI 7 · Carrier Delivery Performance & Freight Cost", [
    last_loaded_line("BI 7 · Carrier Delivery Performance & Freight Cost", "Which carriers deliver on time, complete and undamaged, and what does each one cost?"),
    row("1 · Delivery & cost KPIs (last 12 months vs the 12 months before)", 2),
    kpi("Inbound OTIF", "% of shipments where every line arrived on time and in full. Target: at least 95%", 0, 3, SCF,
        f"SELECT round(100.0 * avg(otif_ind), 1) AS v FROM {SCF}, b WHERE {{win}}", "pct", True, (">=", 95, "≥ 95%"),
        w=4, card_label="Inbound OTIF"),
    kpi("On-time delivery", "% of shipments delivered by the promised date. Target: at least 95%", 4, 3, SCF,
        f"SELECT round(100.0 * avg(on_time_ind), 1) AS v FROM {SCF}, b WHERE {{win}}", "pct", True, (">=", 95, "≥ 95%"),
        w=4, card_label="On-time delivery"),
    kpi("In-full delivery", "% of shipments where every pack arrived (nothing short or damaged). Target: at least 98%",
        8, 3, SCF, f"SELECT round(100.0 * avg(in_full_ind), 1) AS v FROM {SCF}, b WHERE {{win}}", "pct", True,
        (">=", 98, "≥ 98%"), w=4, card_label="In-full delivery"),
    kpi("Damaged or short on arrival", "Damaged + missing packs / packs shipped. Target: at most 0.5%", 12, 3, SCF,
        f"SELECT round(100.0 * (sum(damaged_qty) + sum(short_qty)) / NULLIF(sum(shipped_qty), 0), 3) AS v "
        f"FROM {SCF}, b WHERE {{win}}", "pct2", False, ("<=", 0.5, "≤ 0.5%"), w=4, card_label="Damaged or short on arrival"),
    kpi("Freight cost per pack", "Freight bill / packs shipped. Lower is better (no fixed target: air and refrigerated "
        "trucks cost more for a reason)", 16, 3, SCF,
        f"SELECT round(sum(freight_cost_usd) / NULLIF(sum(shipped_qty), 0), 2) AS v FROM {SCF}, b WHERE {{win}}",
        "usd2", False, w=4, card_label="Freight cost per pack"),
    kpi("Shipments with a shock", "% of trips whose logger recorded a shock of 2.5 g or more. Lower is better. "
        "Shocks per carrier and month: heat map on BI 6; per carrier: the scorecard below", 20, 3,
        SCF, f"SELECT {SHOCK_SHARE} AS v FROM {SCF}, b WHERE {{win}}", "pct", False, w=4,
        card_label="Shipments with a shock"),
    row("2 · Trends", 10),
    target_line(bi(timeseries, "Monthly inbound OTIF (%) · target ≥ 95% (dashed line)",
       "% of shipments on time and in full each month. Only about 25 shipments a month, so one late shipment moves a "
       "month by about 4 points; the small chart below shows how many shipments each month is based on",
       0, 11, 12, 5, f"""
SELECT month_start::timestamp AS time, 'OTIF' AS metric, round(100.0 * avg(otif_ind), 1) AS value
FROM {SCF} WHERE $__timeFilter(delivery_date) GROUP BY 1 ORDER BY 1""", unit="percent", color=BLUE), [95], 100),
    bi(timeseries, "Shipments per month (what each OTIF % above is based on)", "Number of shipments delivered each "
       "month", 0, 16, 12, 4, f"""
SELECT month_start::timestamp AS time, 'shipments' AS metric, count(*) AS value
FROM {SCF} WHERE $__timeFilter(delivery_date) GROUP BY 1 ORDER BY 1""", unit="short", color=BLUE, draw="bars"),
    bi(timeseries, "Monthly freight cost per pack ($)", "Freight bill / packs shipped each month", 12, 11, 12, 9, f"""
SELECT month_start::timestamp AS time, 'cost per pack' AS metric,
       round(sum(freight_cost_usd) / NULLIF(sum(shipped_qty), 0), 3) AS value
FROM {SCF} WHERE $__timeFilter(delivery_date) GROUP BY 1 ORDER BY 1""", unit="currencyUSD", color=AMBER),
    row("3 · By carrier", 20),
    bi(bar, "On time vs in full by carrier (%)", "Which part of OTIF each carrier misses: being late or arriving "
       "incomplete. The label shows how many shipments each carrier made", 0, 21, 12, 9, f"""
SELECT carrier_name || ' (' || count(*) || ')' AS carrier, round(100.0 * avg(on_time_ind), 1) AS "on time %",
       round(100.0 * avg(in_full_ind), 1) AS "in full %"
FROM {SCF} WHERE $__timeFilter(delivery_date) GROUP BY carrier_name ORDER BY avg(otif_ind)""", "carrier",
       unit="percent", colors={"on time %": TEAL, "in full %": PLUM}),
    bi(bar, "Freight cost per pack by carrier ($)", "Freight bill / packs shipped; the label shows the transport mode",
       12, 21, 12, 9, f"""
SELECT carrier_name || ' (' || min(transport_mode) || ')' AS carrier,
       round(sum(freight_cost_usd) / NULLIF(sum(shipped_qty), 0), 3) AS "cost per pack"
FROM {SCF} WHERE $__timeFilter(delivery_date) GROUP BY carrier_name ORDER BY 2 DESC""", "carrier",
       unit="currencyUSD", color_one=VIOLET),
    row("4 · Damage, exceptions and cost per mile", 30),
    target_line(bi(bar, "Damaged or short on arrival by carrier (%) · target ≤ 0.5% (dashed line)",
       "Damaged + missing packs / packs shipped, per carrier (the label shows the number of shipments)", 0, 31, 8, 9, f"""
SELECT carrier_name || ' (' || count(*) || ')' AS carrier,
       round(100.0 * (sum(damaged_qty) + sum(short_qty)) / NULLIF(sum(shipped_qty), 0), 3) AS "damaged or short %"
FROM {SCF} WHERE $__timeFilter(delivery_date) GROUP BY carrier_name ORDER BY 2 DESC""", "carrier", unit="percent",
       color_one=SIENNA), [0.5], 0.6),
    bi(bar, "Delivery exceptions by reason", "Why delivery lines were late or not in full (one shipment can have "
       "several lines)", 8, 31, 8, 9, f"""
SELECT dp.delivery_exception_reason AS reason, count(*) AS "delivery lines"
FROM dwh.fact_inbound_delivery f
JOIN dwh.dim_carrier c ON c.carrier_key = f.carrier_key
JOIN dwh.dim_delivery_profile dp ON dp.delivery_profile_key = f.delivery_profile_key
WHERE c.carrier_name IN ($carrier) AND f.delivery_date <= {DATA_DAY} AND $__timeFilter(f.delivery_date)
  AND dp.delivery_exception_reason <> 'None'
GROUP BY 1 ORDER BY 2 DESC""", "reason", unit="short", color_one=LAVENDER),
    bi(bar, "Freight cost per mile by transport mode ($)", "Road, refrigerated road and air compared", 16, 31, 8, 9, f"""
SELECT transport_mode AS mode, round(sum(freight_cost_usd) / NULLIF(sum(distance_miles), 0), 2) AS "cost per mile"
FROM {SCF} WHERE $__timeFilter(delivery_date) GROUP BY 1 ORDER BY 2 DESC""", "mode", unit="currencyUSD",
       horizontal=False, color_one=NAVY_DK),
    collapsed_row("Details: carrier scorecard (click to open)", 40, [
        bi(table, "Carrier scorecard", "Every measure per carrier for the selected time range", 0, 41, 24, 8, f"""
SELECT carrier_name AS carrier, min(transport_mode) AS mode, count(*) AS shipments,
       round(100.0 * avg(otif_ind), 1) AS "OTIF %", round(100.0 * avg(on_time_ind), 1) AS "on time %",
       round(100.0 * avg(in_full_ind), 1) AS "in full %", round(avg(delivery_delay_days), 2) AS "avg delay days", sum(damaged_qty) AS "damaged packs",
       sum(short_qty) AS "short packs",
       round(sum(freight_cost_usd)) AS "freight $", round(sum(freight_cost_usd) / NULLIF(sum(shipped_qty), 0), 3) AS "$ per pack",
       round(sum(freight_cost_usd) / NULLIF(sum(distance_miles), 0), 2) AS "$ per mile",
       {SHOCK_SHARE} AS "shock trips %", round(100.0 * avg(cold_chain_intact_ind), 1) AS "temp intact %"
FROM {SCF} WHERE $__timeFilter(delivery_date) GROUP BY carrier_name ORDER BY "OTIF %" DESC"""),
    ]),
], [variable("carrier", "Carrier", CARRIERS, multi=True), last_loaded_var("sensor")])

# ----------------------------------------------------------------------------- BI 8. batch traceability
trace_bi = p3_dashboard("pharma-bi-trace", "BI 8 · Batch Traceability: Plant to Warehouse Shelf", [
    last_loaded_line("BI 8 · Batch Traceability", "Click a disease area, then a medicine, then a batch number to follow that batch from plant to truck to room."),
    row("1 · Traceability KPIs (all batches, last 12 months vs the 12 months before)", 2),
    kpi("Traceability coverage", "% of delivery lines that can be followed to a warehouse lot (batch -> truck -> "
        "shelf). Target: 100%", 0, 3, TRC,
        f"SELECT round(100.0 * count(warehouse_lot_id) / NULLIF(count(*), 0), 1) AS v FROM {TRC}, b WHERE {{win}}",
        "pct", True, (">=", 100, "100%"), w=4, card_label="Traceability coverage"),
    kpi("Batches with a critical knock in transit", "Batches carried on a trip whose logger recorded a shock of "
        "3.5 g or more (a critical alert: the packs may be damaged and QA should inspect them). Truck temperatures "
        "are on BI 6. Lower is better", 4, 3, TRC,
        f"SELECT count(DISTINCT production_batch_id) FILTER (WHERE max_shock_g >= 3.5) AS v FROM {TRC}, b WHERE {{win}}",
        "count", False, w=4, card_label="Batches knocked in transit"),
    kpi("Batches stored during an excursion", "Batches with a lot in a room that had at least one out-of-range "
        "reading while the lot was there (for quality review). Lower is better", 8, 3, TRC,
        f"SELECT count(DISTINCT production_batch_id) FILTER (WHERE zone_excursions > 0) AS v FROM {TRC}, b WHERE {{win}}",
        "count", False, w=4, card_label="Batches exposed to an excursion"),
    kpi("Share of batches exposed", "Exposed batches / all batches delivered. Lower is better", 12, 3, TRC,
        f"SELECT round(100.0 * count(DISTINCT production_batch_id) FILTER (WHERE zone_excursions > 0) "
        f"/ NULLIF(count(DISTINCT production_batch_id), 0), 1) AS v FROM {TRC}, b WHERE {{win}}",
        "pct", False, w=4, card_label="Share of batches exposed"),
    kpi("Lots in a monitored room", "% of warehouse lots stored in a room that has a temperature logger, so the "
        "storage conditions can be proven. Target: 100% (Good Distribution Practice expects every storage area "
        "holding medicines to be temperature-mapped and monitored)", 16, 3, TRC,
        f"SELECT round(100.0 * count(*) FILTER (WHERE zone_readings > 0) / NULLIF(count(warehouse_lot_id), 0), 1) AS v "
        f"FROM {TRC}, b WHERE {{win}}", "pct", True, (">=", 100, "100%"), w=4, card_label="Lots in a monitored room"),
    kpi("Batches traced", "Distinct batches delivered (and traceable). No target", 20, 3, TRC,
        f"SELECT count(DISTINCT production_batch_id) AS v FROM {TRC}, b WHERE {{win}}", "count", None, w=4,
        card_label="Batches traced"),
    row("2 · Find batches to check: click a disease area, then a medicine", 10),
    drill_links(bi(bar, "Batches by disease area: click a bar to see its medicines",
       "Every batch delivered in the selected time range, split by why it needs a quality check (no issue = grey). "
       "Hover for the numbers; click a bar to set the Disease area filter", 0, 11, 12, 9, f"""
SELECT area, {STATUS_COUNTS} FROM {BATCH_STATUS}
GROUP BY 1 ORDER BY count(*) FILTER (WHERE r OR k) DESC""", "area", unit="short", colors=STATUS_COLORS,
       stacked=True), "area"),
    drill_links(bi(bar, "Batches by medicine: click a bar to list its batches below",
       "Medicines of the selected disease area (top 15 by batches needing review when the area is All), split by why "
       "the batches need a check. Hover for the numbers; click a bar to set the Medicine filter", 12, 11, 12, 9, f"""
SELECT medicine, {STATUS_COUNTS} FROM {BATCH_STATUS}
WHERE ('$area' = 'All' OR area = '$area')
GROUP BY 1 ORDER BY count(*) FILTER (WHERE r OR k) DESC, count(*) DESC LIMIT 15""", "medicine", unit="short",
       colors=STATUS_COLORS, stacked=True), "medicine"),
    row("3 · Batches to check: click a batch number to open its journey below", 20),
    batch_links(bi(table, "Batches to check", "One row per warehouse lot. Follows the Medicine and Show filters "
       "(Needs review = the lot was in a room during an out-of-range reading, or the batch was knocked 3.5 g or more "
       "in transit). Click a batch number to open its journey in the section below", 0, 21, 24, 10, f"""
SELECT production_batch_id AS batch, medicine_name AS medicine, CASE WHEN is_cold_chain THEN 'yes' ELSE 'no' END AS "cold chain",
       CASE WHEN COALESCE(zone_excursions, 0) > 0 AND COALESCE(max_shock_g, 0) >= 3.5 THEN 'room excursion + knock'
            WHEN COALESCE(zone_excursions, 0) > 0 THEN 'room excursion'
            WHEN COALESCE(max_shock_g, 0) >= 3.5 THEN 'knocked in transit' ELSE '-' END AS "why check",
       warehouse_name AS warehouse, storage_zone_id AS room, warehouse_lot_id AS lot, lot_first_day AS "in stock from",
       lot_last_day AS "to", zone_excursions AS "room excursions", zone_min_temp_c AS "room min C",
       zone_max_temp_c AS "room max C", round(max_shock_g, 1) AS "truck max shock g",
       packs_on_last_day AS "packs now", last_status AS status
FROM {TRC} WHERE warehouse_lot_id IS NOT NULL AND {BI8_PICK} AND $__timeFilter(delivery_date)
ORDER BY {NEEDS_REVIEW} DESC, zone_excursions DESC NULLS LAST, max_shock_g DESC NULLS LAST, lot_last_day DESC""")),
    row("4 · The selected batch ($batch)", 31),
    bi(table, "Journey of the selected batch", "Every delivery line of the batch: plant -> truck -> warehouse lot -> room",
       0, 32, 24, 6, """
SELECT plant_name AS plant, release_date AS released, expiry_date AS expires, shipment_id AS shipment,
       carrier_name AS carrier, dispatch_date AS dispatched, delivery_date AS delivered,
       CASE WHEN otif_ind = 1 THEN 'yes' ELSE 'no' END AS "on time & in full",
       transit_min_temp_c || ' to ' || transit_max_temp_c || ' C' AS "truck temp", transit_excursions AS "truck excursions",
       warehouse_name AS warehouse, warehouse_lot_id AS lot, storage_zone_id AS room,
       lot_first_day AS "in stock from", lot_last_day AS "to", packs_on_last_day AS "packs now", last_status AS status,
       zone_excursions AS "room excursions while stored", zone_max_temp_c AS "room max C"
FROM dwh.mv_batch_traceability WHERE production_batch_id = '$batch'
  AND delivery_date <= (SELECT max(day) FROM dwh.mv_cold_chain_daily)
ORDER BY dispatch_date, shipment_line_no"""),
    bi(trend, "Truck temperature during transport (selected batch)",
       "Hours since dispatch on the x axis. If the batch went on several trucks, the lines show the coldest and the "
       "warmest truck reading for each hour; dashed lines = allowed range", 0, 38, 12, 9, """
SELECT floor(extract(epoch FROM f.event_ts - s.dispatch_date::timestamptz) / 3600)::int AS "hours since dispatch",
       min(f.temperature_c) AS "coldest truck", max(f.temperature_c) AS "warmest truck",
       max(f.allowed_min_c) AS "allowed min", min(f.allowed_max_c) AS "allowed max"
FROM dwh.fact_sensor_reading f JOIN dwh.dim_shipment s ON s.shipment_key = f.shipment_key
WHERE s.shipment_id IN (SELECT shipment_id FROM dwh.mv_batch_traceability WHERE production_batch_id = '$batch'
                        AND delivery_date <= (SELECT max(day) FROM dwh.mv_cold_chain_daily))
GROUP BY 1 ORDER BY 1""", "hours since dispatch", unit="celsius",
       colors={"coldest truck": BLUE, "warmest truck": SIENNA, "allowed min": TARGET_INK, "allowed max": TARGET_INK},
       dashed=("allowed min", "allowed max")),
    bi(trend, "Room temperature while in stock (selected batch)",
       "Days since the lot arrived on the x axis: the coldest and warmest reading of the batch's rooms each day; "
       "dashed lines = allowed range. Empty when the batch's room has no temperature logger (see the monitored-room KPI); "
       "batches whose rooms are monitored are listed first in the Batch filter", 12, 38, 12, 9, """
SELECT (h.hour_start::date - t.lot_first_day) AS "days in stock",
       min(h.min_temp_c) AS "coldest reading", max(h.max_temp_c) AS "warmest reading",
       max(z.temp_min_c) AS "allowed min", min(z.temp_max_c) AS "allowed max"
FROM dwh.mv_batch_traceability t
JOIN dwh.dim_storage_zone z ON z.storage_zone_id = t.storage_zone_id
JOIN dwh.fact_thermal_exposure_hourly h ON h.storage_zone_key = z.storage_zone_key
     AND h.hour_start >= t.lot_first_day::timestamptz AND h.hour_start < (t.lot_last_day + 1)::timestamptz
WHERE t.production_batch_id = '$batch'
GROUP BY 1 ORDER BY 1""", "days in stock", unit="celsius",
       colors={"coldest reading": TEAL, "warmest reading": AMBER, "allowed min": TARGET_INK, "allowed max": TARGET_INK},
       dashed=("allowed min", "allowed max")),
    row("5 · By warehouse", 47),
    bi(bar, "Batches stored during an excursion, by warehouse", "Distinct batches with a lot in a room that had an "
       "out-of-range reading while the lot was there (selected time range, disease area and medicine)", 0, 48, 24, 8, f"""
SELECT warehouse_name AS warehouse, count(DISTINCT production_batch_id) AS batches
FROM {TRC} WHERE zone_excursions > 0 AND ('$area' = 'All' OR disease_area = '$area')
  AND ('$medicine' = 'All' OR medicine_name = '$medicine') AND $__timeFilter(delivery_date)
GROUP BY 1 ORDER BY 2 DESC""", "warehouse", unit="short", color_one=PLUM_DK),
], [variable("area", "Disease area", AREAS), variable("medicine", "Medicine", MEDICINES),
    variable("show", "Show", SHOW_BATCHES),
    variable("batch", "Batch", BATCHES), last_loaded_var("sensor")])

BI_P3_BOARDS = {"bi6_cold_chain_excursions": coldchain_bi, "bi7_carrier_otif_freight": carrier_bi,
                "bi8_batch_traceability": trace_bi}

PROVIDER = """apiVersion: 1
providers:
  - name: pharma-phase1
    folder: "Pharma DWH - Phase 1"
    type: file
    disableDeletion: false
    allowUiUpdates: true
    updateIntervalSeconds: 30
    options:
      path: /etc/grafana/provisioning/dashboards/json
  - name: pharma-phase1-bi
    folder: "Pharma BI - Phase 1 SDI"
    type: file
    disableDeletion: false
    allowUiUpdates: true
    updateIntervalSeconds: 30
    options:
      path: /etc/grafana/provisioning/dashboards/bi
  - name: pharma-phase2-bi
    folder: "Pharma BI - Phase 2 Inventory"
    type: file
    disableDeletion: false
    allowUiUpdates: true
    updateIntervalSeconds: 30
    options:
      path: /etc/grafana/provisioning/dashboards/bi_phase2
  - name: pharma-phase3-bi
    folder: "Pharma BI - Phase 3 Cold Chain"
    type: file
    disableDeletion: false
    allowUiUpdates: true
    updateIntervalSeconds: 30
    options:
      path: /etc/grafana/provisioning/dashboards/bi_phase3
"""

if __name__ == "__main__":
    boards = {"1_batch_ingestion": batch, "2_stream_ingestion": stream, "3_storage": storage,
              "4_transformation": transform, "5_query_layer": query}
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for old in OUT_DIR.glob("*.json"):          # removed / renamed dashboards disappear from Grafana
        old.unlink()
    (OUT_DIR.parent / "dashboards.yml").write_text(PROVIDER, newline="\n")
    for name, board in boards.items():
        (OUT_DIR / f"{name}.json").write_text(json.dumps(board, indent=2, ensure_ascii=False), encoding="utf-8")
    BI_DIR.mkdir(parents=True, exist_ok=True)
    for old in BI_DIR.glob("*.json"):
        old.unlink()
    for name, board in BI_BOARDS.items():
        (BI_DIR / f"{name}.json").write_text(json.dumps(board, indent=2, ensure_ascii=False), encoding="utf-8")
    BI2_DIR.mkdir(parents=True, exist_ok=True)
    for old in BI2_DIR.glob("*.json"):
        old.unlink()
    for name, board in BI_P2_BOARDS.items():
        (BI2_DIR / f"{name}.json").write_text(json.dumps(board, indent=2, ensure_ascii=False), encoding="utf-8")
    BI3_DIR.mkdir(parents=True, exist_ok=True)
    for old in BI3_DIR.glob("*.json"):
        old.unlink()
    for name, board in BI_P3_BOARDS.items():
        (BI3_DIR / f"{name}.json").write_text(json.dumps(board, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"wrote {len(boards)} DE dashboards, {len(BI_BOARDS)} Phase 1 BI, {len(BI_P2_BOARDS)} Phase 2 BI "
          f"and {len(BI_P3_BOARDS)} Phase 3 BI dashboards")
