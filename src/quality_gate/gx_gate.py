"""
FILE   : src/quality_gate/gx_gate.py
FUNGSI : STEP 5 - GREAT EXPECTATIONS GATE (antara Silver dan Gold).
DIPAKAI: src/main.py perintah `quality-gate` <- task Airflow `gx_quality_gate`.
         Daftar expectation-nya ada di expectations.py.

Memvalidasi partisi Silver cleansed bulan ini. Kalau ada SATU expectation
yang gagal, step ini raise error -> task Airflow gagal -> Gold tidak diisi,
control table 'failed', email alert terkirim.

Hasil validasi lengkap disimpan sebagai JSON di quality_reports/ supaya
bisa dibaca saat investigasi.
"""
from __future__ import annotations

import json
import logging

from pyspark.sql import functions as F

from src.audit import control_table
from src.common.config import PROJECT_ROOT, silver_dir
from src.common.spark_session import get_spark
from src.quality_gate.expectations import expectation_specs

log = logging.getLogger(__name__)

REPORT_DIR = PROJECT_ROOT / "quality_reports"


class DataQualityGateFailed(RuntimeError):
    """Dilempar kalau minimal satu expectation gagal -> task Airflow gagal, Gold tidak diisi."""


def validate(df, service: str, month: str) -> tuple[bool, list[dict]]:
    """Validasi Spark DataFrame dengan Great Expectations (context ephemeral, tidak menulis file).

    Return: (lolos_semua, detail) di mana detail = list dict per expectation:
            {"expectation", "kwargs", "success", "unexpected_count", "observed_value"}
    """
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name=f"spark_{service}")
    asset = source.add_dataframe_asset(name=f"silver_{service}")
    batch_def = asset.add_batch_definition_whole_dataframe(f"silver_{service}_{month}")
    batch = batch_def.get_batch(batch_parameters={"dataframe": df})

    suite = context.suites.add(gx.ExpectationSuite(name=f"{service}_silver_suite"))
    for class_name, kwargs in expectation_specs(service):
        suite.add_expectation(getattr(gx.expectations, class_name)(**kwargs))

    result = batch.validate(suite)
    details = []
    for r in result.results:
        cfg = r.expectation_config
        details.append({
            "expectation": cfg.type,
            "kwargs": {k: v for k, v in cfg.kwargs.items() if k != "batch_id"},
            "success": bool(r.success),
            "unexpected_count": (r.result or {}).get("unexpected_count"),
            "observed_value": (r.result or {}).get("observed_value"),
        })
    return bool(result.success), details


def run(service: str, month: str, run_id: str) -> bool:
    """Jalankan GX gate: baca partisi Silver cleansed bulan ini, validasi, simpan laporan
    JSON ke quality_reports/, catat gx_success di control table, raise kalau gagal."""
    spark = get_spark(f"gx_{service}_{month}")
    df = spark.read.parquet(silver_dir(service, "cleansed")).where(F.col("load_month") == month)
    success, details = validate(df, service, month)

    REPORT_DIR.mkdir(exist_ok=True)
    report = REPORT_DIR / f"{service}_{month}.json"
    report.write_text(json.dumps({"service": service, "month": month, "run_id": run_id,
                                  "success": success, "results": details}, indent=2, default=str),
                      encoding="utf-8")
    control_table.update_counts(service, run_id, gx_success=success)

    failed = [d for d in details if not d["success"]]
    if failed:
        raise DataQualityGateFailed(
            f"GX gate {service} {month} gagal ({len(failed)} expectation): "
            + "; ".join(f"{d['expectation']} {d['kwargs']} unexpected={d['unexpected_count']}" for d in failed)
        )
    log.info("GX gate %s %s lolos (%s expectation)", service, month, len(details))
    return success
