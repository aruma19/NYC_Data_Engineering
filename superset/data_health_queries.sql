-- =============================================================================
-- Query PostgreSQL untuk Dashboard #5 "Data Health" (Superset).
-- Database Superset: "Pipeline Control (PostgreSQL)"
--   URI: postgresql://pipeline:pipeline@postgres:5432/pipeline
-- Sumber: control table pipeline_control.run_log, error_summary, v_run_monitoring
-- (lihat src/audit/control_table_sql.sql). Ini laporan "Trip Quality / Data
-- Health" di repo acuan: seberapa bisa dipercaya data tiap sumber, dan aturan
-- mana yang paling banyak menolak baris.
-- =============================================================================


-- Dataset: health_run_terakhir
--   Run terakhir per pipeline & bulan (rerun bulan yang sama tidak dihitung dobel).
--   Big Number "Total baris masuk"        : SUM(source_count)
--   Big Number "Rejection rate keseluruhan": 100.0 * SUM(error_count) / NULLIF(SUM(source_count), 0)
--   Bar (stacked) "Baris bersih vs quarantine per layanan": X pipeline_name,
--       Metrics SUM(cleansed_count) & SUM(error_count)
SELECT DISTINCT ON (pipeline_name, loading_date)
       pipeline_name, loading_date, run_id, status, source_count, cleansed_count, error_count,
       rejection_rate_pct, duration_minutes, started_time, finished_time
FROM pipeline_control.v_run_monitoring
ORDER BY pipeline_name, loading_date, started_time DESC


-- Dataset: health_error_per_aturan
--   % baris yang gagal tiap aturan bisnis, dari run SUKSES terakhir per pipeline & bulan.
--   Satu baris bisa gagal di beberapa aturan sekaligus, jadi jumlah % antar aturan
--   bisa lebih besar dari rejection rate.
--   Bar (horizontal) "% baris gagal per aturan": X rule_name, Metric SUM(error_pct),
--       Dimension pipeline_name
WITH latest AS (
  SELECT DISTINCT ON (pipeline_name, loading_date) run_id, pipeline_name, loading_date, source_count
  FROM pipeline_control.run_log
  WHERE status = 'success'
  ORDER BY pipeline_name, loading_date, started_time DESC
)
SELECT l.pipeline_name, l.loading_date, e.rule_name, e.error_count,
       ROUND(100.0 * e.error_count / NULLIF(l.source_count, 0), 2) AS error_pct
FROM latest l
JOIN pipeline_control.error_summary e ON e.run_id = l.run_id


-- Dataset: health_riwayat_run
--   Semua run (termasuk yang gagal) + monitoring volume & durasi.
--   Table (Raw records) "Riwayat run pipeline", urutkan started_time menurun.
SELECT pipeline_name, loading_date, run_id, status, current_step, source_count,
       cleansed_count, error_count, rejection_rate_pct, volume_change_pct, duration_minutes,
       started_time, error_message
FROM pipeline_control.v_run_monitoring
