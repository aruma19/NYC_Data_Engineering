"""DAG sekali jalan: bangun dimensi statis Gold dan daftarkan ke Hive.

Jalankan SEKALI sebelum DAG per sumber (atau kapan pun data dictionary
berubah). Idempotent: aman dijalankan berulang kali.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from mail_notification_msg import notify_failure

PROJECT_DIR = os.environ.get("PROJECT_DIR", "/opt/project")

with DAG(
    dag_id="nyc_gold_dimensions",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=2),
                  "on_failure_callback": notify_failure},
    tags=["nyc-taxi", "gold", "dimensions"],
    doc_md=__doc__,
) as dag:
    BashOperator(task_id="build_and_register_dims", bash_command=f"cd {PROJECT_DIR} && python -m src.main dims")
