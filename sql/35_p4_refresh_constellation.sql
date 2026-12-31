-- =====================================================================================
-- 35  PHASE 4 - refresh the constellation summary tables (run by the master DAG after both marts are loaded)
--   CONCURRENTLY: the 360 dashboard keeps reading the old version while the new one is built.
-- =====================================================================================
REFRESH MATERIALIZED VIEW CONCURRENTLY dwh.mv_enterprise_360_monthly;
REFRESH MATERIALIZED VIEW CONCURRENTLY dwh.mv_enterprise_demand_monthly;
REFRESH MATERIALIZED VIEW CONCURRENTLY dwh.mv_replenishment_actions;
ANALYZE dwh.mv_enterprise_360_monthly;
ANALYZE dwh.mv_enterprise_demand_monthly;
ANALYZE dwh.mv_replenishment_actions;
