"""
FILE   : src/transformation/standardize.py
FUNGSI : Standarisasi kolom: nama kolom sumber (beragam) -> nama kanonik + tipe benar,
         isi NULL biaya opsional dengan 0, dan buat trip_id deterministik.
DIPAKAI: silver_transform.py, data_profiling/profile_source.py

Contoh: BigQuery menamai kolom `pickup_location_id` bertipe STRING,
file TLC menamai `PULocationID` bertipe INT64. Setelah standarisasi,
keduanya menjadi `pu_location_id` bertipe int.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from src.common.config import column_spec

_INTEGER_TYPES = {"int", "long", "bigint"}


def pick_column(available: list[str], candidates: list[str]) -> str | None:
    """Kolom pertama dari `candidates` yang ada di `available` (case-insensitive)."""
    lower = {c.lower(): c for c in available}
    for cand in candidates:
        if cand.lower() in lower:
            return lower[cand.lower()]
    return None


def _cast(col: Column, target: str) -> Column:
    """Ubah tipe kolom. Tipe bilangan bulat dilewatkan double dulu supaya "1.0" / decimal tetap jadi 1."""
    if target in _INTEGER_TYPES:
        # lewat double dulu supaya string "1.0" atau decimal tetap jadi 1
        return col.cast("double").cast(target)
    return col.cast(target)


def standardize(df: DataFrame, service: str, month: str) -> DataFrame:
    """Ubah DataFrame Bronze (mentah) menjadi DataFrame berkolom kanonik.

    Untuk setiap kolom di config `columns.<service>`:
      - cari nama kolom sumber dari daftar `candidates`;
      - tidak ketemu + required -> error; tidak ketemu + opsional -> NULL;
      - cast ke tipe target; fill_zero -> NULL jadi 0; kolom *_flag di-uppercase.
    Tambahan:
      - hvfhv: originating_base_num kosong diisi dispatching_base_num (+ flag imputasi);
      - trip_id : SHA-256 seluruh isi baris (sama setiap run -> idempotent);
      - service_type, load_month : kolom metadata.
    """
    spec = column_spec(service)
    exprs: list[Column] = []
    missing_required = []
    for name, s in spec.items():
        src = pick_column(df.columns, s["candidates"])
        if src is None:
            if s.get("required"):
                missing_required.append(name)
            expr = F.lit(None).cast(s["type"])
        else:
            expr = _cast(F.col(f"`{src}`"), s["type"])
        if s.get("fill_zero"):
            expr = F.coalesce(expr, F.lit(0).cast(s["type"]))
        if s["type"] == "string" and name.endswith("_flag"):
            expr = F.upper(F.trim(expr))
        exprs.append(expr.alias(name))

    if missing_required:
        raise ValueError(f"Kolom wajib {missing_required} tidak ditemukan di sumber {service}: {df.columns}")

    out = df.select(*exprs)

    if service == "hvfhv":
        # Keputusan dari profiling: Lyft tidak pernah mengisi originating_base_num.
        # Diisi dengan dispatching_base_num + flag supaya imputasi ini transparan.
        out = (out.withColumn("originating_base_imputed", F.col("originating_base_num").isNull())
                  .withColumn("originating_base_num",
                              F.coalesce("originating_base_num", "dispatching_base_num")))

    canonical = list(spec.keys())
    # trip_id deterministik: hash dari seluruh isi baris. Run ulang -> id yang sama.
    out = out.withColumn(
        "trip_id",
        F.sha2(F.concat_ws("||", F.lit(service),
                           *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in canonical]), 256),
    )
    return out.withColumn("service_type", F.lit(service)).withColumn("load_month", F.lit(month))
