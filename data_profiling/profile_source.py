"""
FILE   : data_profiling/profile_source.py
FUNGSI : Profiling data sumber (Phase 0): kenali masalah data SEBELUM menulis aturan.
DIPAKAI: src/main.py perintah `profile` (dijalankan manual, bukan bagian DAG).

Membaca partisi Bronze satu bulan, lalu menulis laporan Markdown ke
data_profiling/md/<service>_<month>_profile.md berisi:
- jumlah baris
- % NULL per kolom, min, max, jumlah nilai unik (untuk kolom kategori)
- nilai terbanyak untuk kolom kategori (string dengan sedikit nilai unik)
- sebaran per tanggal pickup (untuk memastikan sampel mencakup sebulan penuh)
- jumlah pelanggaran tiap aturan bisnis (pakai aturan yang sama dengan Silver)

Bagian "Catatan analis" dipertahankan kalau laporan dibuat ulang, jadi catatan
yang sudah ditulis tidak hilang.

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
NOTES_HEADER = "## Catatan analis"
DEFAULT_NOTES = ("_Tulis interpretasi & keputusan di sini (mis. aturan mana yang dikarantina, "
                 "mana yang diisi default, dan alasannya)._")
MAX_CATEGORIES = 12   # kolom string dengan nilai unik <= ini ditampilkan nilai terbanyaknya


def _existing_notes(path: Path) -> str:
    """Ambil isi bagian Catatan analis dari laporan lama (kalau ada)."""
    if not path.exists():
        return DEFAULT_NOTES
    text = path.read_text(encoding="utf-8")
    if NOTES_HEADER not in text:
        return DEFAULT_NOTES
    return text.split(NOTES_HEADER, 1)[1].strip() or DEFAULT_NOTES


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

    # Nilai terbanyak untuk kolom kategori
    cat_cols = [f.name for f in raw.schema.fields
                if f.dataType.simpleString() == "string" and (stats[f"{f.name}__distinct"] or 0) <= MAX_CATEGORIES]
    if cat_cols:
        lines += ["", "## Nilai kolom kategori", "", "| Kolom | Nilai (jumlah, %) |", "|---|---|"]
        for name in cat_cols:
            rows = raw.groupBy(F.col(f"`{name}`").alias("v")).count().orderBy(F.desc("count")).collect()
            vals = ", ".join(f"`{r['v']}` ({r['count']:,}, {100.0 * r['count'] / total:.1f}%)" for r in rows)
            lines.append(f"| {name} | {vals} |")

    std = standardize(raw, service, month)

    # Sebaran per tanggal: sampel yang baik mencakup semua hari dalam bulan
    per_day = (std.where(F.date_format("pickup_datetime", "yyyy-MM") == month)
               .groupBy(F.to_date("pickup_datetime").alias("d")).count().collect())
    if per_day:
        counts = sorted(r["count"] for r in per_day)
        lines += ["", "## Sebaran per tanggal pickup", "",
                  f"- Jumlah hari yang punya data: **{len(per_day)}**",
                  f"- Tanggal pertama / terakhir: {min(r['d'] for r in per_day)} / {max(r['d'] for r in per_day)}",
                  f"- Trip per hari: min {counts[0]:,}, median {counts[len(counts) // 2]:,}, max {counts[-1]:,}"]

    classified = classify(std, build_rules(service, month))
    violations = rule_counts(classified)
    bad_rows = classified.where(F.size("_failed_rules") > 0).count()
    lines += ["", "## Pelanggaran aturan bisnis", "",
              "| Aturan | Jumlah baris | % |", "|---|---|---|"]
    for rule, cnt in sorted(violations.items(), key=lambda x: -x[1]):
        lines.append(f"| {rule} | {cnt:,} | {100.0 * cnt / total:.2f}% |")
    lines += ["", f"Baris yang melanggar minimal satu aturan: **{bad_rows:,}** "
                  f"({100.0 * bad_rows / max(total, 1):.2f}%)"]

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = OUT_DIR / f"{service}_{month}_profile.md"
    lines += ["", NOTES_HEADER, "", _existing_notes(out), ""]
    out.write_text("\n".join(lines), encoding="utf-8")
    return out
