# Image Airflow + Java + PySpark + Great Expectations + BigQuery client.
# Spark berjalan dalam mode local di dalam container Airflow (cukup untuk laptop).
FROM apache/airflow:2.10.4-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
# Path JAVA_HOME berbeda untuk amd64 / arm64, jadi dibuat symlink netral
RUN ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /usr/lib/jvm/default-java-17
ENV JAVA_HOME=/usr/lib/jvm/default-java-17

USER airflow
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
# apache-airflow ikut dipin supaya pip tidak meng-upgrade/downgrade Airflow
RUN pip install --no-cache-dir "apache-airflow==2.10.4" -r /tmp/requirements-airflow.txt
