"""
FILE   : src/transformation/rules.py
FUNGSI : Aturan bisnis (business rules) untuk memisahkan data bersih vs quarantine.
DIPAKAI: silver_transform.py, data_profiling/profile_source.py

Setiap aturan = (nama_aturan, kondisi). Kondisi bernilai TRUE artinya baris
LOLOS. Kalau kondisi FALSE atau NULL, nama aturan dicatat di kolom
`failed_rules` dan baris masuk tabel error/quarantine.

Aturan-aturan ini berasal dari hasil profiling (lihat data_profiling/),
misalnya: dropoff sebelum pickup, jarak 0, total_amount negatif.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from src.common.config import rules_config
from src.common.months import month_bounds

Rule = tuple[str, Column]


def _between(col: str, lo, hi) -> Column:
    """Kondisi lo <= col <= hi."""
    return F.col(col).between(lo, hi)


def _duration_sec() -> Column:
    """Durasi trip dalam detik (dropoff - pickup)."""
    return F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")


def build_rules(service: str, month: str) -> list[Rule]:
    """Daftar aturan untuk satu service & bulan.

    Return: list of (nama_aturan, kondisi_lolos). Contoh aturan:
      semua : pickup_in_load_month, dropoff_after_pickup, trip_duration_max, lokasi 1..265
      taxi  : passenger_count_valid, trip_distance_valid, speed_plausible,
              fare_amount_non_negative, total_amount_positive, rate_code_valid, payment_type_valid
      green : trip_type_valid
      fhv   : dropoff & lokasi boleh kosong, dispatching_base_not_null
      hvfhv : hvfhs_license_valid, trip_miles_valid, driver_pay_non_negative, request_before_pickup, ...
    Batas angka diambil dari bagian `rules` di config.
    """
    r = rules_config()
    start, end = month_bounds(month)
    start_ts = F.to_timestamp(F.lit(f"{start} 00:00:00"))
    end_ts = F.to_timestamp(F.lit(f"{end} 00:00:00"))
    loc_lo, loc_hi = r["min_location_id"], r["max_location_id"]
    max_sec = r["max_trip_hours"] * 3600

    rules: list[Rule] = [
        ("pickup_in_load_month", (F.col("pickup_datetime") >= start_ts) & (F.col("pickup_datetime") < end_ts)),
    ]

    if service == "fhv":
        # FHV: dropoff & lokasi boleh kosong (keterbatasan data sumber), tapi kalau ada harus masuk akal
        rules += [
            ("dropoff_after_pickup", F.col("dropoff_datetime").isNull()
             | (F.col("dropoff_datetime") > F.col("pickup_datetime"))),
            ("trip_duration_max", F.col("dropoff_datetime").isNull() | (_duration_sec() <= max_sec)),
            ("pu_location_valid", F.col("pu_location_id").isNull() | _between("pu_location_id", loc_lo, loc_hi)),
            ("do_location_valid", F.col("do_location_id").isNull() | _between("do_location_id", loc_lo, loc_hi)),
            ("dispatching_base_not_null", F.length(F.trim("dispatching_base_num")) > 0),
        ]
        return rules

    rules += [
        ("dropoff_after_pickup", F.col("dropoff_datetime") > F.col("pickup_datetime")),
        ("trip_duration_max", _duration_sec() <= max_sec),
        ("pu_location_valid", _between("pu_location_id", loc_lo, loc_hi)),
        ("do_location_valid", _between("do_location_id", loc_lo, loc_hi)),
    ]

    if service in ("yellow", "green"):
        hours = _duration_sec() / 3600.0
        rules += [
            # passenger_count & rate_code boleh KOSONG: di data TLC 2022 sekitar 19% trip Yellow
            # (umumnya trip yang tarifnya dicatat lewat aplikasi/street-hail app) tidak mengisi
            # kedua kolom ini, padahal tarif, jarak, dan lokasinya lengkap. Kalau diisi, nilainya
            # tetap harus valid (passenger 0 atau rate code 7 tetap dikarantina).
            ("passenger_count_valid",
             F.col("passenger_count").isNull() | _between("passenger_count", 1, r["max_passenger_count"])),
            ("trip_distance_valid", (F.col("trip_distance") > 0) & (F.col("trip_distance") <= r["max_trip_distance"])),
            ("speed_plausible", (F.col("trip_distance") / hours) <= r["max_speed_mph"]),
            ("fare_amount_non_negative", F.col("fare_amount") >= 0),
            ("total_amount_positive", F.col("total_amount") > 0),
            ("rate_code_valid", F.col("rate_code_id").isNull() | F.col("rate_code_id").isin(r["valid_rate_codes"])),
            # Sama seperti di atas: Green 2022 punya ~10% baris dengan payment_type kosong
            # (bersamaan dengan passenger/rate_code/trip_type kosong). Di Gold dipetakan ke "Unknown".
            ("payment_type_valid", F.col("payment_type").isNull() | F.col("payment_type").isin(r["valid_payment_types"])),
        ]
    if service == "green":
        rules += [
            ("trip_type_valid", F.col("trip_type").isNull() | F.col("trip_type").isin(r["valid_trip_types"])),
        ]
    if service == "hvfhv":
        rules += [
            ("hvfhs_license_valid", F.col("hvfhs_license_num").isin(r["valid_hvfhs_licenses"])),
            ("trip_miles_valid", (F.col("trip_miles") > 0) & (F.col("trip_miles") <= r["max_trip_distance"])),
            ("trip_time_positive", F.col("trip_time") > 0),
            ("speed_plausible", (F.col("trip_miles") / (F.col("trip_time") / 3600.0)) <= r["max_speed_mph"]),
            ("base_passenger_fare_non_negative", F.col("base_passenger_fare") >= 0),
            ("driver_pay_non_negative", F.col("driver_pay") >= 0),
            ("request_before_pickup", F.col("request_datetime").isNull()
             | (F.col("request_datetime") <= F.col("pickup_datetime"))),
        ]
    return rules


def classify(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Tambah kolom `_failed_rules` (array). Array kosong = baris bersih.

    Duplikat: baris dengan trip_id sama (isi identik) -> salinan kedua dst.
    ditandai 'duplicate_record'. Salinan pertama tetap masuk data bersih.
    """
    checks = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules]
    failed = F.filter(F.array(*checks), lambda x: x.isNotNull())

    w = Window.partitionBy("trip_id").orderBy(F.lit(1))
    dup = F.row_number().over(w) > 1
    failed = F.when(dup, F.concat(failed, F.array(F.lit("duplicate_record")))).otherwise(failed)
    return df.withColumn("_failed_rules", failed)


def split(classified: DataFrame, run_id: str) -> tuple[DataFrame, DataFrame]:
    """Pisahkan menjadi (cleansed, error)."""
    is_clean = F.size("_failed_rules") == 0
    cleansed = classified.filter(is_clean).drop("_failed_rules")
    error = (
        classified.filter(~is_clean)
        .withColumn("failed_rules", F.concat_ws(",", "_failed_rules"))
        .withColumn("processing_ts", F.current_timestamp())
        .withColumn("run_id", F.lit(run_id))
        .drop("_failed_rules")
    )
    return cleansed, error


def rule_counts(classified: DataFrame) -> dict[str, int]:
    """Jumlah pelanggaran per aturan (satu baris bisa melanggar beberapa aturan)."""
    rows = (classified.select(F.explode("_failed_rules").alias("rule"))
            .groupBy("rule").count().collect())
    return {row["rule"]: row["count"] for row in rows}
