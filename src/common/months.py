"""
FILE   : src/common/months.py
FUNGSI : Utilitas untuk 'loading month' (format teks YYYY-MM).
DIPAKAI: control_table.py, rules.py, bigquery_extractor.py, main.py

Loading month = bulan file sumber yang sedang diproses. Ini unit kerja
pipeline: satu DAG run = satu service x satu bulan.
"""
from __future__ import annotations

import re
from datetime import date

_MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def validate_month(month: str) -> str:
    """Pastikan format 'YYYY-MM' valid (bulan 01-12). Return string yang sama, atau raise ValueError."""
    if not isinstance(month, str) or not _MONTH_RE.match(month):
        raise ValueError(f"Format bulan harus YYYY-MM, didapat: {month!r}")
    return month


def month_start(month: str) -> date:
    """'2022-03' -> date(2022, 3, 1). Dipakai untuk kolom loading_date di control table."""
    validate_month(month)
    year, mon = map(int, month.split("-"))
    return date(year, mon, 1)


def next_month(month: str) -> str:
    """Bulan berikutnya: '2022-12' -> '2023-01'."""
    d = month_start(month)
    if d.month == 12:
        return f"{d.year + 1}-01"
    return f"{d.year}-{d.month + 1:02d}"


def month_bounds(month: str) -> tuple[date, date]:
    """Rentang setengah terbuka [awal bulan, awal bulan berikutnya).

    Contoh: '2022-01' -> (date(2022,1,1), date(2022,2,1)). Dipakai untuk filter
    BigQuery dan aturan 'pickup_in_load_month'.
    """
    return month_start(month), month_start(next_month(month))


def month_of(d: date) -> str:
    """date(2022, 3, 15) -> '2022-03'."""
    return f"{d.year}-{d.month:02d}"
