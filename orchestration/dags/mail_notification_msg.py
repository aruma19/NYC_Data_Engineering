"""
FILE   : orchestration/dags/mail_notification_msg.py
FUNGSI : Membuat dan mengirim email alert pipeline.
         - notify_failure : email saat sebuah task GAGAL (dipasang sebagai
                            on_failure_callback di default_args setiap DAG).
         - notify_warning : email PERINGATAN monitoring saat run sukses tapi
                            ada anomali (volume ±50%, rejection rate).
DIPAKAI: pipeline_factory.py, gold_dimensions_dag.py

Di lokal semua email ditangkap MailHog (http://localhost:8025). Untuk email
sungguhan, ganti konfigurasi AIRFLOW__SMTP__* di docker-compose (mis. SMTP Gmail).
Penerima diatur lewat env ALERT_EMAIL di file .env.
"""
from __future__ import annotations

import html
import logging
import os

log = logging.getLogger(__name__)


def _recipient() -> str:
    """Alamat penerima alert dari env ALERT_EMAIL."""
    return os.environ.get("ALERT_EMAIL", "data-team@example.com")


def build_message(context) -> tuple[str, str]:
    """Susun subject + body HTML email kegagalan dari context Airflow.

    Isi email: nama DAG, task yang gagal, loading month, run_id, percobaan
    ke berapa, pesan error, dan link ke log task.
    Return: (subject, body_html)
    """
    ti = context["task_instance"]
    dag_id = ti.dag_id
    month = ti.xcom_pull(task_ids="start_run") or "-"
    exc = context.get("exception")
    subject = f"[NYC Pipeline GAGAL] {dag_id} / {ti.task_id} / bulan {month}"
    body = f"""
    <h3>Pipeline gagal</h3>
    <table border="1" cellpadding="4" cellspacing="0">
      <tr><td><b>DAG</b></td><td>{html.escape(dag_id)}</td></tr>
      <tr><td><b>Task</b></td><td>{html.escape(ti.task_id)}</td></tr>
      <tr><td><b>Loading month</b></td><td>{html.escape(str(month))}</td></tr>
      <tr><td><b>Run ID</b></td><td>{html.escape(context['run_id'])}</td></tr>
      <tr><td><b>Percobaan ke</b></td><td>{ti.try_number}</td></tr>
      <tr><td><b>Error</b></td><td><pre>{html.escape(str(exc))[:3000]}</pre></td></tr>
      <tr><td><b>Log</b></td><td><a href="{ti.log_url}">{ti.log_url}</a></td></tr>
    </table>
    <p>Downstream task dihentikan. Status di control table: <code>failed</code>.
    Setelah masalah diperbaiki, clear task yang gagal di Airflow untuk melanjutkan.</p>
    """
    return subject, body


def notify_failure(context) -> None:
    """on_failure_callback: kirim email kegagalan. Error saat kirim email hanya di-log
    (callback tidak boleh crash, supaya status task tetap tercatat benar)."""
    try:
        from airflow.utils.email import send_email

        subject, body = build_message(context)
        send_email(to=_recipient(), subject=subject, html_content=body)
    except Exception:  # noqa: BLE001
        log.exception("Gagal mengirim email alert")


def notify_warning(dag_id: str, month: str, warnings: list[str]) -> None:
    """Kirim email PERINGATAN monitoring (run tetap sukses).

    Parameter:
        dag_id   : nama DAG
        month    : loading month 'YYYY-MM'
        warnings : daftar kalimat peringatan dari control_table.mark_success()
    """
    if not warnings:
        return
    try:
        from airflow.utils.email import send_email

        items = "".join(f"<li>{html.escape(w)}</li>" for w in warnings)
        send_email(
            to=_recipient(),
            subject=f"[NYC Pipeline PERINGATAN] {dag_id} / bulan {month}",
            html_content=f"<h3>Run sukses dengan catatan monitoring</h3><ul>{items}</ul>"
                         "<p>Detail: view <code>pipeline_control.v_run_monitoring</code>.</p>",
        )
    except Exception:  # noqa: BLE001
        log.exception("Gagal mengirim email peringatan")
