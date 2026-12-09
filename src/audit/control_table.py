"""
FILE   : src/audit/control_table.py
FUNGSI : Mencatat status setiap pipeline run di PostgreSQL (tabel
         pipeline_control.run_log). Ibaratnya "buku log": bulan apa yang
         sudah sukses, berapa baris masuk, berapa yang ditolak, kapan gagal.
DIPAKAI: - orchestration/dags/pipeline_factory.py (start_run, mark_success, mark_failed)
         - src/main.py (set_step sebelum setiap step)
         - load_bronze.py, silver_transform.py, gx_gate.py (update_counts)

Aturan (disamakan dengan repo acuan SaiD-MH/NYC-Taxi-Data-Lake-E2E):
  1. Satu baris per run, primary key run_id. Rerun dengan run_id yang sama
     MENIMPA barisnya sendiri (upsert).
  2. Bulan yang dimuat = bulan setelah run SUKSES terakhir; kalau belum
     pernah ada, mulai dari start_month di config.
  3. start_run MENOLAK kalau masih ada run 'started' untuk pipeline yang
     sama yang umurnya < timeout (3 jam). Run 'started' yang lebih tua dari
     timeout dianggap macet (stale) dan ditandai 'failed'.
  4. Rekonsiliasi saat selesai: kalau source_count != cleansed_count +
     error_count, status 'success' DITURUNKAN menjadi 'failed'.
  5. Monitoring: volume dibandingkan rata-rata 7 run sukses terakhir
     (peringatan kalau beda > 50%), plus rejection rate dan durasi.

Siklus hidup satu run:
    start_run() -> set_step() -> update_counts() ... -> mark_success() / mark_failed()

Catatan run_id: Airflow memberi run_id yang SAMA ke keempat DAG yang
terjadwal bersamaan (mis. "scheduled__2024-02-01T00:00:00+00:00"). Supaya
baris yellow tidak menimpa baris green, run_id di tabel ini disimpan
sebagai "<PIPELINE_NAME>__<run_id Airflow>" (lihat make_run_key).
"""
from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from src.common.config import load_config, source_config
from src.common.months import month_start, next_month, validate_month

log = logging.getLogger(__name__)

DDL_PATH = Path(__file__).with_name("control_table_sql.sql")
_DDL_LOCK_ID = 7_202_601  # angka bebas untuk pg_advisory_xact_lock


class ConcurrentRunError(RuntimeError):
    """Dilempar start_run() kalau masih ada run lain yang aktif untuk pipeline yang sama."""


# =============================================================================
# Helper nama & key
# =============================================================================
def pipeline_name(service: str) -> str:
    """Nama pipeline di control table, mis. 'yellow' -> 'YELLOW_PIPELINE' (format repo acuan)."""
    return f"{service.upper()}_PIPELINE"


def make_run_key(service: str, airflow_run_id: str) -> str:
    """Primary key run_log: gabungan nama pipeline + run_id Airflow.

    Contoh: make_run_key("yellow", "manual__2024-01-01T00:00:00")
            -> "YELLOW_PIPELINE__manual__2024-01-01T00:00:00"
    """
    return f"{pipeline_name(service)}__{airflow_run_id}"


def _now() -> datetime:
    """Waktu sekarang (UTC, timezone-aware) untuk kolom TIMESTAMPTZ."""
    return datetime.now(timezone.utc)


# =============================================================================
# Logika murni (tanpa database) -> mudah di-unit-test
# =============================================================================
def decide_loading_month(requested: str | None, last_success: str | None, start_month: str) -> str:
    """Tentukan bulan (YYYY-MM) yang akan dimuat.

    Prioritas:
      1. `requested`   : bulan yang diminta user lewat dag_run.conf (backfill / rerun).
      2. `last_success`: kalau ada run sukses sebelumnya, ambil bulan SETELAHNYA.
      3. `start_month` : run pertama kali, mulai dari config.
    Run yang gagal tidak menggeser bulan, jadi run berikutnya otomatis mengulang bulan itu.
    """
    if requested:
        return validate_month(requested)
    if last_success:
        return next_month(validate_month(last_success))
    return validate_month(start_month)


def reconcile_counts(source: int | None, cleansed: int | None, error: int | None) -> tuple[bool, str]:
    """Cek bahwa tidak ada baris yang hilang: source == cleansed + error.

    Return: (True, "ok") kalau cocok, atau (False, pesan_alasan) kalau tidak.
    """
    if source is None or cleansed is None or error is None:
        return False, f"Count belum lengkap: source={source}, cleansed={cleansed}, error={error}"
    if source != cleansed + error:
        return False, (
            f"Rekonsiliasi gagal: source_count ({source}) != cleansed ({cleansed}) + error ({error})"
        )
    return True, "ok"


def volume_warnings(source: int | None, error: int | None, prev_avg: float | None,
                    tolerance_pct: float) -> list[str]:
    """Daftar peringatan monitoring (tidak menggagalkan run).

    - Volume: source_count beda lebih dari `tolerance_pct`% dari rata-rata 7 run sukses sebelumnya.
      Butuh histori; kalau prev_avg None (run-run awal), dilewati.
    - Rejection rate: dilaporkan kalau > 0 supaya terlihat di email/log.
    """
    warnings: list[str] = []
    if source and prev_avg:
        change = 100.0 * (source - prev_avg) / prev_avg
        if abs(change) > tolerance_pct:
            warnings.append(f"Volume {source:,} baris berubah {change:+.1f}% dari rata-rata "
                            f"7 run terakhir ({prev_avg:,.0f}); batas ±{tolerance_pct}%")
    if source and error:
        warnings.append(f"Rejection rate {100.0 * error / source:.2f}% ({error:,} baris di quarantine)")
    return warnings


# =============================================================================
# Akses database
# =============================================================================
@contextmanager
def _conn() -> Iterator:
    """Buka koneksi PostgreSQL dari env PIPELINE_DB_DSN.

    Dipakai dengan `with _conn() as conn:`; otomatis COMMIT kalau blok sukses,
    ROLLBACK kalau ada error, dan koneksi selalu ditutup.
    """
    import psycopg2  # import di sini supaya unit test logika murni tidak butuh psycopg2

    dsn_env = load_config()["control_table"]["dsn_env"]
    dsn = os.environ.get(dsn_env)
    if not dsn:
        raise RuntimeError(f"Environment variable {dsn_env} belum di-set")
    conn = psycopg2.connect(dsn)
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def ensure_schema() -> None:
    """Buat schema, tabel, index, dan view kalau belum ada (menjalankan control_table_sql.sql).

    Memakai advisory lock supaya 4 DAG yang start bersamaan tidak bentrok saat CREATE VIEW.
    """
    with _conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (_DDL_LOCK_ID,))
        cur.execute(DDL_PATH.read_text(encoding="utf-8"))


def start_run(service: str, run_id: str, requested_month: str | None = None) -> str:
    """Task pertama setiap DAG: daftarkan run baru dan tentukan bulan yang dimuat.

    Parameter:
        service         : 'yellow' / 'green' / 'fhv' / 'hvfhv'
        run_id          : run_id dari Airflow
        requested_month : 'YYYY-MM' dari dag_run.conf (opsional)
    Return:
        loading month 'YYYY-MM' -> disimpan Airflow sebagai XCom dan dipakai task lain.
    Raise:
        ConcurrentRunError kalau ada run lain yang masih aktif (< timeout).
    """
    ensure_schema()
    name, key = pipeline_name(service), make_run_key(service, run_id)
    timeout = int(load_config()["control_table"]["stale_timeout_minutes"])
    with _conn() as conn, conn.cursor() as cur:
        # 1) Run 'started' yang lebih tua dari timeout = proses mati mendadak -> tandai failed
        cur.execute(
            """
            UPDATE pipeline_control.run_log
               SET status = 'failed', finished_time = now(),
                   error_message = 'stale: melewati timeout, kemungkinan proses mati'
             WHERE pipeline_name = %s AND status = 'started' AND run_id <> %s
               AND started_time < now() - (%s || ' minutes')::interval
            """,
            (name, key, str(timeout)),
        )
        # 2) Masih ada run lain yang aktif (umurnya < timeout)? Tolak.
        cur.execute(
            """SELECT run_id FROM pipeline_control.run_log
                WHERE pipeline_name = %s AND status = 'started' AND run_id <> %s""",
            (name, key),
        )
        active = cur.fetchone()
        if active:
            raise ConcurrentRunError(f"Run {active[0]} untuk {name} masih berjalan")

        # 3) Bulan setelah sukses terakhir
        cur.execute(
            """SELECT to_char(max(loading_date), 'YYYY-MM') FROM pipeline_control.run_log
                WHERE pipeline_name = %s AND status = 'success'""",
            (name,),
        )
        last_success = cur.fetchone()[0]
        month = decide_loading_month(requested_month, last_success, source_config(service)["start_month"])

        # 4) Upsert: rerun dengan run_id yang sama menimpa barisnya sendiri
        cur.execute(
            """
            INSERT INTO pipeline_control.run_log
                (run_id, pipeline_name, loading_date, status, current_step, started_time)
            VALUES (%s, %s, %s, 'started', 'start_run', now())
            ON CONFLICT (run_id) DO UPDATE SET
                loading_date = EXCLUDED.loading_date, status = 'started',
                current_step = 'start_run', source_count = NULL, cleansed_count = NULL,
                error_count = NULL, gx_success = NULL, error_message = NULL,
                started_time = now(), finished_time = NULL
            """,
            (key, name, month_start(month)),
        )
    log.info("Run %s mulai untuk bulan %s", key, month)
    return month


def set_step(service: str, run_id: str, step: str) -> None:
    """Catat step yang sedang berjalan (dipanggil src/main.py sebelum setiap step).

    Status dikembalikan ke 'started', sehingga kalau task yang gagal di-clear
    dan dijalankan ulang di Airflow, baris yang tadinya 'failed' aktif lagi.
    """
    _update(service, run_id, current_step=step, status="started", error_message=None)


def update_counts(service: str, run_id: str, **counts) -> None:
    """Isi kolom angka. Contoh: update_counts("yellow", rid, cleansed_count=10, error_count=2).

    Kolom yang boleh: source_count, cleansed_count, error_count, gx_success.
    """
    allowed = {"source_count", "cleansed_count", "error_count", "gx_success"}
    bad = set(counts) - allowed
    if bad:
        raise ValueError(f"Kolom tidak dikenal: {bad}")
    _update(service, run_id, **counts)


def _update(service: str, run_id: str, **values) -> None:
    """UPDATE generik satu baris run_log. Nama kolom berasal dari kode (bukan input user)."""
    if not values:
        return
    cols = ", ".join(f"{k} = %s" for k in values)
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            f"UPDATE pipeline_control.run_log SET {cols} WHERE run_id = %s",
            (*values.values(), make_run_key(service, run_id)),
        )


def write_error_summary(service: str, run_id: str, rule_counts: dict[str, int]) -> None:
    """Simpan jumlah pelanggaran per aturan bisnis untuk run ini (hapus dulu yang lama -> idempotent)."""
    key = make_run_key(service, run_id)
    with _conn() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM pipeline_control.error_summary WHERE run_id = %s", (key,))
        for rule, cnt in sorted(rule_counts.items()):
            cur.execute(
                "INSERT INTO pipeline_control.error_summary (run_id, rule_name, error_count) VALUES (%s, %s, %s)",
                (key, rule, int(cnt)),
            )


def get_run(service: str, run_id: str) -> dict | None:
    """Ambil satu baris run_log sebagai dict (None kalau tidak ada).

    Juga menghitung `avg_source_count_prev7`: rata-rata source_count dari
    7 run SUKSES sebelumnya untuk pipeline yang sama (untuk monitoring volume).
    """
    key = make_run_key(service, run_id)
    with _conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT r.source_count, r.cleansed_count, r.error_count, r.status, r.current_step,
                   to_char(r.loading_date, 'YYYY-MM'),
                   (SELECT AVG(p.source_count) FROM (
                        SELECT source_count FROM pipeline_control.run_log
                         WHERE pipeline_name = r.pipeline_name AND status = 'success'
                           AND run_id <> r.run_id
                         ORDER BY started_time DESC LIMIT 7) p)
              FROM pipeline_control.run_log r
             WHERE r.run_id = %s
            """,
            (key,),
        )
        row = cur.fetchone()
    if not row:
        return None
    keys = ("source_count", "cleansed_count", "error_count", "status", "current_step",
            "loading_month", "avg_source_count_prev7")
    out = dict(zip(keys, row))
    if out["avg_source_count_prev7"] is not None:
        out["avg_source_count_prev7"] = float(out["avg_source_count_prev7"])
    return out


def mark_success(service: str, run_id: str) -> list[str]:
    """Task terakhir DAG (kalau semua task sukses).

    1. Rekonsiliasi count. Kalau tidak cocok -> status 'failed' + raise error.
    2. Kalau cocok -> status 'success', finished_time diisi.
    Return: daftar peringatan monitoring (volume/rejection); DAG mengirimnya
            sebagai email peringatan, tapi run tetap dianggap sukses.
    """
    run = get_run(service, run_id)
    if run is None:
        raise RuntimeError(f"Run {make_run_key(service, run_id)} tidak ditemukan di control table")
    ok, msg = reconcile_counts(run["source_count"], run["cleansed_count"], run["error_count"])
    if not ok:
        mark_failed(service, run_id, msg)
        raise RuntimeError(msg)
    _update(service, run_id, status="success", current_step="done", finished_time=_now())
    tolerance = float(load_config()["control_table"]["volume_tolerance_pct"])
    return volume_warnings(run["source_count"], run["error_count"], run["avg_source_count_prev7"], tolerance)


def mark_failed(service: str, run_id: str, message: str) -> None:
    """Tandai run 'failed' + simpan pesan error (dipanggil task mark_failed di DAG)."""
    _update(service, run_id, status="failed", error_message=message[:4000], finished_time=_now())
