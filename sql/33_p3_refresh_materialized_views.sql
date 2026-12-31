-- =====================================================================================
-- 33  PHASE 3 - refresh the Phase 3 summary table after every streaming micro-batch
--   CONCURRENTLY: the dashboards can keep reading the old version while the new one is built.
-- =====================================================================================
REFRESH MATERIALIZED VIEW CONCURRENTLY dwh.mv_cold_chain_daily;
ANALYZE dwh.mv_cold_chain_daily;
