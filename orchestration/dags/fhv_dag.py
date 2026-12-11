"""DAG pipeline NYC fhv. Logika lengkap ada di pipeline_factory.py.

Trigger manual untuk bulan tertentu (backfill / rerun):
    airflow dags trigger nyc_fhv_pipeline --conf '{"month": "2022-03"}'
Tanpa conf, bulan ditentukan otomatis dari control table
(bulan setelah run sukses terakhir).
"""
from pipeline_factory import create_pipeline_dag

dag = create_pipeline_dag("fhv")
printf("") haloi