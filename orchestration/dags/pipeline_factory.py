"""
FILE   : orchestration/dags/pipeline_factory.py
FUNGSI : "Pabrik" DAG Airflow. Fungsi create_pipeline_dag(service) membuat
         DAG yang identik untuk setiap sumber data (yellow, green, fhv, hvfhv).
DIPAKAI: yellow_dag.py, green_dag.py, fhv_dag.py, hvfhv_dag.py

Alur satu DAG run (satu service x satu bulan):

    start_run -> extract_to_stg -> load_bronze -> schema_contract_gate
      -> silver_transform -> gx_quality_gate -> load_gold
      -> register_hive_partitions -> mark_success

    mark_failed (trigger_rule=one_failed) jalan kalau ADA task yang gagal.

Setiap kotak (kecuali start/mark_*) adalah BashOperator yang menjalankan
    python -m src.main <step> --service <s> --month <YYYY-MM> --run-id <run_id>
jadi step yang sama bisa dijalankan manual dari terminal untuk debugging.

Kenapa satu DAG per sumber? Supaya kegagalan di FHV tidak menghentikan
Yellow, dan tiap sumber bisa di-backfill sendiri-sendiri.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from mail_notification_msg import notify_failure, notify_warning

PROJECT_DIR = os.environ.get("PROJECT_DIR", "/opt/project")


def _start_run(service: str, **context) -> str:
    """Task start_run: daftarkan run di control table, return loading month (jadi XCom).

    Kalau DAG di-trigger dengan config {"month": "2022-03"}, bulan itu yang dipakai.
    """
    from src.audit import control_table

    conf = context["dag_run"].conf or {}
    return control_table.start_run(service, context["run_id"], conf.get("month"))


def _mark_success(service: str, **context) -> None:
    """Task mark_success: rekonsiliasi count, set status 'success', kirim email peringatan
    kalau ada anomali monitoring (volume/rejection)."""
    from src.audit import control_table

    warnings = control_table.mark_success(service, context["run_id"])
    month = context["ti"].xcom_pull(task_ids="start_run")
    notify_warning(context["dag"].dag_id, month, warnings)


def _mark_failed(service: str, **context) -> None:
    """Task mark_failed: set status 'failed' di control table + daftar task yang gagal."""
    from src.audit import control_table

    failed = [ti.task_id for ti in context["dag_run"].get_task_instances(state="failed")]
    control_table.mark_failed(service, context["run_id"], f"Task gagal: {failed}")


def create_pipeline_dag(service: str, schedule: str | None = "@monthly") -> DAG:
    """Buat DAG lengkap untuk satu sumber data.

    Parameter:
        service  : 'yellow' / 'green' / 'fhv' / 'hvfhv'
        schedule : jadwal Airflow (default bulanan). None = hanya trigger manual.
    Return:
        objek DAG dengan id 'nyc_<service>_pipeline'.
    """
    default_args = {
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": notify_failure,  # email setiap task gagal
    }
    with DAG(
        dag_id=f"nyc_{service}_pipeline",
        description=f"NYC TLC {service}: BigQuery/TLC -> STG -> Bronze -> Silver -> Gold -> Hive",
        start_date=datetime(2024, 1, 1),
        schedule=schedule,
        catchup=False,
        max_active_runs=1,  # satu bulan diproses pada satu waktu
        default_args=default_args,
        tags=["nyc-taxi", service],
        doc_md=__doc__,
    ) as dag:
        start = PythonOperator(task_id="start_run", python_callable=_start_run,
                               op_kwargs={"service": service})

        # Template Jinja: diisi Airflow saat task jalan dengan hasil XCom start_run
        month = "{{ ti.xcom_pull(task_ids='start_run') }}"

        def step(task_id: str, cmd: str, retries: int = 1) -> BashOperator:
            """Buat satu task BashOperator yang memanggil `python -m src.main <cmd>`."""
            return BashOperator(
                task_id=task_id,
                bash_command=(f"cd {PROJECT_DIR} && python -m src.main {cmd} "
                              f"--service {service} --month {month} --run-id '{{{{ run_id }}}}'"),
                retries=retries,
            )

        extract = step("extract_to_stg", "extract", retries=2)                  # jaringan bisa flaky -> retry
        bronze = step("load_bronze", "bronze")
        schema_gate = step("schema_contract_gate", "schema-check", retries=0)  # gate: retry tidak berguna
        silver = step("silver_transform", "silver")
        gx_gate = step("gx_quality_gate", "quality-gate", retries=0)
        gold = step("load_gold", "gold")
        register = step("register_hive_partitions", "register")

        success = PythonOperator(task_id="mark_success", python_callable=_mark_success,
                                 op_kwargs={"service": service}, trigger_rule=TriggerRule.ALL_SUCCESS)
        failed = PythonOperator(task_id="mark_failed", python_callable=_mark_failed,
                                op_kwargs={"service": service}, trigger_rule=TriggerRule.ONE_FAILED,
                                on_failure_callback=None, retries=0)

        chain = [start, extract, bronze, schema_gate, silver, gx_gate, gold, register]
        for upstream, downstream in zip(chain, chain[1:]):
            upstream >> downstream
        register >> success
        chain >> failed
    return dag
