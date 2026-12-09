-- =============================================================================
-- FILE   : src/audit/control_table_sql.sql
-- FUNGSI : DDL (definisi tabel) control table pipeline di PostgreSQL.
-- DIPAKAI: otomatis dijalankan oleh control_table.ensure_schema() setiap
--          task start_run. Semua statement idempotent (IF NOT EXISTS /
--          OR REPLACE), jadi aman dijalankan berulang kali.
--
-- Struktur pipeline_control.run_log DISAMAKAN dengan repo acuan
-- (SaiD-MH/NYC-Taxi-Data-Lake-E2E):
--   run_id, pipeline_name, loading_date, source_count, cleansed_count,
--   error_count, status, started_time, finished_time
-- Ditambah 3 kolom opsional di akhir (current_step, gx_success,
-- error_message) untuk memudahkan investigasi saat run gagal.
--
-- Kenapa PostgreSQL, bukan HDFS? Satu baris di-UPDATE berkali-kali selama
-- satu run (started -> count -> success/failed); Parquet di HDFS tidak
-- cocok untuk update kecil-kecil. Database 'pipeline' terpisah dari
-- metadata Airflow supaya siklus hidupnya independen.
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS pipeline_control;

CREATE TABLE IF NOT EXISTS pipeline_control.run_log (
    run_id          TEXT        PRIMARY KEY,                -- 1 baris per run; rerun run_id yang sama menimpa barisnya
    pipeline_name   TEXT        NOT NULL,                   -- YELLOW_PIPELINE / GREEN_PIPELINE / FHV_PIPELINE / HVFHV_PIPELINE
    loading_date    DATE        NOT NULL,                   -- hari pertama bulan yang dimuat, mis. 2022-01-01
    source_count    BIGINT,                                 -- jumlah baris di Bronze (diisi saat ingestion)
    cleansed_count  BIGINT,                                 -- jumlah baris lolos ke Silver cleansed
    error_count     BIGINT,                                 -- jumlah baris masuk quarantine
    status          TEXT        NOT NULL
                    CHECK (status IN ('started', 'success', 'failed')),
    started_time    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_time   TIMESTAMPTZ,
    -- ---- kolom tambahan (tidak ada di repo acuan) ----
    current_step    TEXT,                                   -- step terakhir yang dijalankan
    gx_success      BOOLEAN,                                -- hasil Great Expectations gate
    error_message   TEXT                                    -- alasan gagal
);

CREATE INDEX IF NOT EXISTS idx_run_log_pipeline
    ON pipeline_control.run_log (pipeline_name, status, loading_date);

-- Ringkasan quarantine: berapa baris gagal per aturan bisnis per run.
-- Sumber laporan "Data Health / Trip Quality".
CREATE TABLE IF NOT EXISTS pipeline_control.error_summary (
    run_id          TEXT    NOT NULL REFERENCES pipeline_control.run_log (run_id) ON DELETE CASCADE,
    rule_name       TEXT    NOT NULL,
    error_count     BIGINT  NOT NULL,
    PRIMARY KEY (run_id, rule_name)
);

-- View monitoring (sesuai bagian monitoring di repo acuan):
--   * volume vs rata-rata 7 run SUKSES sebelumnya (alert kalau beda > 50%)
--   * rejection rate (error / source)
--   * durasi run
CREATE OR REPLACE VIEW pipeline_control.v_run_monitoring AS
WITH ordered AS (
    SELECT r.*,
           AVG(r.source_count) FILTER (WHERE r.status = 'success') OVER (
               PARTITION BY r.pipeline_name ORDER BY r.started_time
               ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
           ) AS avg_source_count_prev7
      FROM pipeline_control.run_log r
)
SELECT
    pipeline_name,
    loading_date,
    run_id,
    status,
    current_step,
    source_count,
    cleansed_count,
    error_count,
    ROUND(100.0 * error_count / NULLIF(source_count, 0), 2)                         AS rejection_rate_pct,
    ROUND(avg_source_count_prev7, 0)                                                AS avg_source_count_prev7,
    ROUND(100.0 * (source_count - avg_source_count_prev7) / NULLIF(avg_source_count_prev7, 0), 2)
                                                                                    AS volume_change_pct,
    ROUND(EXTRACT(EPOCH FROM (finished_time - started_time)) / 60.0, 1)             AS duration_minutes,
    started_time,
    finished_time,
    error_message
FROM ordered;

-- Bulan berikutnya yang akan dimuat per pipeline (= bulan setelah sukses terakhir)
CREATE OR REPLACE VIEW pipeline_control.v_next_loading_date AS
SELECT pipeline_name,
       MAX(loading_date)                          AS last_success_loading_date,
       (MAX(loading_date) + INTERVAL '1 month')::date AS next_loading_date
  FROM pipeline_control.run_log
 WHERE status = 'success'
 GROUP BY pipeline_name;
