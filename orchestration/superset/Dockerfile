# Superset + driver Hive (PyHive) untuk query tabel Gold lewat HiveServer2
FROM apache/superset:4.1.1
USER root
RUN pip install --no-cache-dir "pyhive[hive_pure_sasl]==0.7.0" "thrift>=0.16"
USER superset
