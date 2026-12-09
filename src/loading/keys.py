"""
FILE   : src/loading/keys.py
FUNGSI : Aturan pembuatan key dimensi, dipakai bersama oleh dims dan facts.
DIPAKAI: semua file di src/loading/facts/ dan src/loading/dims/

Keputusan desain: key dibuat DETERMINISTIK dari nilai bisnis, bukan
sequence/auto-increment. Contoh:
    date_key  = 20220115   (yyyyMMdd)
    time_key  = 1430       (HHmm)
    zone_key  = LocationID (1..265), -1 = tidak diketahui
Keuntungannya: fact bisa dibangun tanpa lookup ke tabel dim, run ulang
selalu menghasilkan key yang sama (idempotent), dan tiap sumber bisa
diproses paralel tanpa saling menunggu.
"""
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

UNKNOWN_KEY = -1

PLATFORMS = {  # hvfhs_license_num -> (platform_key, nama)
    "HV0002": (2, "Juno"),
    "HV0003": (3, "Uber"),
    "HV0004": (4, "Via"),
    "HV0005": (5, "Lyft"),
}
NON_PLATFORM_KEY = 0  # trip bukan dari aplikasi HV-FHV (taxi / FHV biasa)

AIRPORT_ZONES = (1, 132, 138)  # EWR, JFK, LaGuardia


def date_key(ts: str | Column) -> Column:
    """Timestamp -> date_key integer yyyyMMdd. Contoh: 2022-01-10 08:30 -> 20220110."""
    return F.date_format(ts, "yyyyMMdd").cast("int")


def time_key(ts: str | Column) -> Column:
    """Timestamp -> time_key integer HHmm. Contoh: 08:30 -> 830, 17:45 -> 1745."""
    return (F.hour(ts) * 100 + F.minute(ts)).cast("int")


def or_unknown(col: str | Column) -> Column:
    """Ubah kolom jadi int; NULL diganti -1 (baris 'Unknown' di dimensi)."""
    c = F.col(col) if isinstance(col, str) else col
    return F.coalesce(c.cast("int"), F.lit(UNKNOWN_KEY))


def platform_key(license_col: str) -> Column:
    """hvfhs_license_num -> platform_key. HV0003 -> 3 (Uber), HV0005 -> 5 (Lyft), lain-lain -> -1."""
    expr = F.lit(UNKNOWN_KEY)
    for lic, (key, _) in PLATFORMS.items():
        expr = F.when(F.col(license_col) == lic, F.lit(key)).otherwise(expr)
    return expr.cast("int")
