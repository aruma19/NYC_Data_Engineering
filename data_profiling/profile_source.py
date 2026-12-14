"""
FILE   : data_profiling/profile_source.py
FUNGSI : Profiling data sumber (Phase 0): kenali masalah data SEBELUM menulis aturan.
DIPAKAI: src/main.py perintah `profile` (dijalankan manual, bukan bagian DAG).

Membaca partisi Bronze satu bulan, lalu menulis laporan Markdown ke
data_profiling/md/<service>_<month>_profile.md berisi:
- jumlah baris
- % NULL per kolom, min, max, jumlah nilai unik (untuk kolom kategori)
- jumlah pelanggaran tiap aturan bisnis (pakai aturan yang sama dengan Silver)
- jumlah duplikat

Jalankan:  python -m src.main profile --service yellow --month 2022-01
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import NumericType, TimestampType

from src.common.config import bronze_dir
from src.common.spark_session import get_spark
from src.transformation.rules import build_rules, classify, rule_counts
from src.transformation.standardize import standardize

OUT_DIR = Path(__file__).parent / "md"


def profile(service: str, month: str) -> Path:
    """Buat laporan profiling Markdown untuk satu service & bulan dari data Bronze.
    Return: path file laporan (data_profiling/md/<service>_<month>_profile.md)."""
    spark = get_spark(f"profile_{service}_{month}")
    raw = spark.read.parquet(bronze_dir(service, month))
    total = raw.count()

    aggs = []
    for f in raw.schema.fields:
        c = F.col(f"`{f.name}`")
        aggs.append(F.sum(c.isNull().cast("long")).alias(f"{f.name}__nulls"))
        if isinstance(f.dataType, (NumericType, TimestampType)):
            aggs += [F.min(c).alias(f"{f.name}__min"), F.max(c).alias(f"{f.name}__max")]
        aggs.append(F.approx_count_distinct(c).alias(f"{f.name}__distinct"))
    stats = raw.agg(*aggs).first().asDict()

    lines = [f"# Profil {service} {month}", "", f"Total baris: **{total:,}**", "",
             "| Kolom | Tipe | Null | Null % | Min | Max | ~Distinct |",
             "|---|---|---|---|---|---|---|"]
    for f in raw.schema.fields:
        nulls = stats[f"{f.name}__nulls"] or 0
        pct = 100.0 * nulls / total if total else 0
        lines.append(
            f"| {f.name} | {f.dataType.simpleString()} | {nulls:,} | {pct:.2f}% | "
            f"{stats.get(f'{f.name}__min', '')} | {stats.get(f'{f.name}__max', '')} | "
            f"{stats[f'{f.name}__distinct']:,} |"
        )

    classified = classify(standardize(raw, service, month), build_rules(service, month))
    violations = rule_counts(classified)
    bad_rows = classified.where(F.size("_failed_rules") > 0).count()
    lines += ["", "## Pelanggaran aturan bisnis", "",
              "| Aturan | Jumlah baris | % |", "|---|---|---|"]
    for rule, cnt in sorted(violations.items(), key=lambda x: -x[1]):
        lines.append(f"| {rule} | {cnt:,} | {100.0 * cnt / total:.2f}% |")
    lines += ["", f"Baris yang melanggar minimal satu aturan: **{bad_rows:,}** "
                  f"({100.0 * bad_rows / max(total, 1):.2f}%)", "",
              "## Catatan analis", "", "_Tulis interpretasi & keputusan di sini (mis. aturan mana "
              "yang dikarantina, mana yang diisi default, dan alasannya)._", ""]
printf("")       
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = OUT_DIR / f"{service}_{month}_profile.md"
    out.write_text("\n".join(lines), encoding="utf-8")
    return out
