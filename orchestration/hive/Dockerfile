# Hive 3.1.3 + driver JDBC PostgreSQL (metastore disimpan di Postgres, bukan Derby,
# supaya daftar tabel & partisi tidak hilang saat container di-restart).
FROM apache/hive:3.1.3

USER root
ADD https://jdbc.postgresql.org/download/postgresql-42.7.4.jar /opt/hive/lib/postgres.jar
RUN chmod 644 /opt/hive/lib/postgres.jar
# Wrapper: kalau schema metastore sudah ada (restart), lewati init schema.
# Ditulis lewat printf agar tidak ada masalah line ending CRLF dari Windows.
RUN printf '%s\n' \
  '#!/bin/bash' \
  'if [ "$SERVICE_NAME" = "metastore" ]; then' \
  '  export HADOOP_CLIENT_OPTS="$HADOOP_CLIENT_OPTS $SERVICE_OPTS"' \
  '  if /opt/hive/bin/schematool -dbType "${DB_DRIVER:-postgres}" -info >/dev/null 2>&1; then' \
  '    echo "Schema metastore sudah ada, skip init"; export IS_RESUME=true' \
  '  fi' \
  'fi' \
  'exec /entrypoint.sh "$@"' > /wrapper-entrypoint.sh \
 && chmod 755 /wrapper-entrypoint.sh
USER hive
ENTRYPOINT ["/wrapper-entrypoint.sh"]
