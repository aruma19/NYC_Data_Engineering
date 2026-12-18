"""
FILE   : src/schema_contract/schema_check.py
FUNGSI : STEP 3 - SCHEMA CONTRACT GATE (antara Bronze dan Silver).
DIPAKAI: src/main.py perintah `schema-check` <- task Airflow `schema_contract_gate`.

"Kontrak" = daftar kolom + tipe yang sudah DISEPAKATI dengan pemilik data,
disimpan sebagai file JSON yang di-versioning di git:
    src/schema_contract/contracts/yellow_schema_contract.json

Sebelum transformasi jalan, schema file Bronze dibandingkan dengan kontrak.
Kalau ada kolom hilang / kolom baru / tipe berubah, pipeline BERHENTI DI SINI
dan mengirim alert, daripada gagal di tengah transformasi (atau lebih buruk:
diam-diam menghasilkan data salah).

Cara menyelesaikan pelanggaran kontrak:
- perubahan sah (mis. TLC menambah kolom cbd_congestion_fee) -> update file
  kontrak, naikkan "version", tulis alasan di "change_log", commit ke git;
- data rusak -> kembalikan ke tim sumber.

Kontrak pertama dibuat otomatis dari bulan pertama yang dimuat (baseline).
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from src.common.config import PROJECT_ROOT, bronze_dir

log = logging.getLogger(__name__)

CONTRACT_DIR = Path(__file__).parent / "contracts"
OBSERVED_DIR = PROJECT_ROOT / "src" / "data_source_schema"


class SchemaContractViolation(RuntimeError):
    """Dilempar kalau schema data yang datang tidak sesuai kontrak -> task Airflow gagal."""


def contract_path(service: str) -> Path:
    """Lokasi file kontrak, mis. src/schema_contract/contracts/yellow_schema_contract.json."""
    return CONTRACT_DIR / f"{service}_schema_contract.json"


def compare_schemas(contract: dict[str, str], observed: dict[str, str]) -> dict[str, list]:
    """Bandingkan dua schema {kolom: tipe}. Nama kolom dibandingkan case-insensitive.

    Return dict berisi 3 list:
        missing_columns : ada di kontrak, tidak ada di data
        new_columns     : ada di data, tidak ada di kontrak
        type_changes    : (kolom, tipe_kontrak, tipe_data) yang berbeda
    """
    c = {k.lower(): (k, v) for k, v in contract.items()}
    o = {k.lower(): (k, v) for k, v in observed.items()}
    return {
        "missing_columns": sorted(c[k][0] for k in c.keys() - o.keys()),
        "new_columns": sorted(o[k][0] for k in o.keys() - c.keys()),
        "type_changes": sorted(
            (c[k][0], c[k][1], o[k][1]) for k in c.keys() & o.keys() if c[k][1] != o[k][1]
        ),
    }


def has_violation(diff: dict[str, list]) -> bool:
    """True kalau hasil compare_schemas() berisi perbedaan apa pun."""
    return any(diff[k] for k in ("missing_columns", "new_columns", "type_changes"))

printf("")
def observed_schema(service: str, month: str) -> dict[str, str]:
    """Schema file Bronze bulan ini sebagai {kolom: tipe Spark}. Hanya membaca footer Parquet (cepat)."""
    from src.common.spark_session import get_spark  # lazy: compare_schemas bisa dites tanpa Spark

    spark = get_spark(f"schema_{service}_{month}")
    df = spark.read.parquet(bronze_dir(service, month))  # hanya baca footer Parquet
    return {f.name: f.dataType.simpleString() for f in df.schema.fields}


def write_contract(service: str, month: str, schema: dict[str, str]) -> Path:
    """Buat file kontrak versi 1 dari schema bulan baseline. Return: path file kontrak."""
    path = contract_path(service)
    path.parent.mkdir(parents=True, exist_ok=True)
    doc = {
        "service": service,
        "version": 1,
        "baseline_month": month,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "columns": schema,
        "change_log": [f"v1: baseline dibuat otomatis dari bulan {month}"],
    }
    path.write_text(json.dumps(doc, indent=2), encoding="utf-8")
    return path


def run(service: str, month: str) -> dict[str, list]:
    """Jalankan schema gate.

    1. Baca schema Bronze dan simpan salinannya ke src/data_source_schema/ (jejak audit).
    2. Kalau kontrak belum ada -> buat dari bulan ini (baseline), lolos.
    3. Kalau ada -> bandingkan; ada perbedaan -> raise SchemaContractViolation.
    """
    observed = observed_schema(service, month)

    # Simpan schema yang datang (audit trail) -> src/data_source_schema/<service>/load_month=<m>/
    out = OBSERVED_DIR / service / f"load_month={month}" / "source_loaded_schema.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(observed, indent=2), encoding="utf-8")

    path = contract_path(service)
    if not path.exists():
        write_contract(service, month, observed)
        log.warning("Kontrak %s belum ada -> dibuat dari baseline %s: %s", service, month, path)
        return {"missing_columns": [], "new_columns": [], "type_changes": []}

    contract = json.loads(path.read_text(encoding="utf-8"))
    diff = compare_schemas(contract["columns"], observed)
    if has_violation(diff):
        msg = (f"Schema contract {service} v{contract.get('version')} dilanggar oleh bulan {month}: "
               f"hilang={diff['missing_columns']}, baru={diff['new_columns']}, "
               f"tipe_berubah={diff['type_changes']}")
        raise SchemaContractViolation(msg)
    log.info("Schema %s %s sesuai kontrak v%s", service, month, contract.get("version"))
    return diff
