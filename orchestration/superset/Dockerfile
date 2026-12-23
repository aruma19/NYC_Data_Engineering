# Superset + driver Hive (PyHive) untuk query tabel Gold lewat HiveServer2
# + driver PostgreSQL (psycopg2) untuk dashboard Data Health dari control table
FROM apache/superset:4.1.1
USER root
RUN pip install --no-cache-dir "pyhive[hive_pure_sasl]==0.7.0" "thrift>=0.16" "psycopg2-binary==2.9.10"
USER superset
