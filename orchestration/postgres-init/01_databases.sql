-- Dijalankan otomatis oleh image postgres saat volume masih kosong (start pertama).
-- Database 'airflow' (metadata Airflow) dibuat lewat POSTGRES_DB di docker-compose.

-- Control table pipeline (terpisah dari metadata Airflow)
CREATE USER pipeline WITH PASSWORD 'pipeline';
CREATE DATABASE pipeline OWNER pipeline;

-- Backend Hive Metastore
CREATE USER hive WITH PASSWORD 'hive';
CREATE DATABASE metastore OWNER hive;
