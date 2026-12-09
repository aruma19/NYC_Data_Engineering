"""
FILE   : src/loading/dims/static_dims.py
FUNGSI : Membangun dimensi kecil yang isinya tetap (dari data dictionary resmi TLC):
         service_type_dim, vendor_dim, payment_type_dim, rate_code_dim,
         trip_type_dim, platform_dim.
DIPAKAI: src/loading/build_dims.py (DAG nyc_gold_dimensions)

Setiap dim punya baris -1 'Unknown' supaya fact dengan nilai NULL tetap
bisa di-join (tidak hilang dari dashboard karena inner join).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from src.common.config import load_config
from src.loading.keys import NON_PLATFORM_KEY, PLATFORMS, UNKNOWN_KEY


def service_type_dim(spark: SparkSession) -> DataFrame:
    """Jenis layanan: 1 yellow, 2 green, 3 fhv, 4 hvfhv (diambil dari config `sources`)."""
    rows = [(s["service_type_key"], code, s["description"]) for code, s in load_config()["sources"].items()]
    return spark.createDataFrame(rows, "service_type_key int, service_type_code string, service_type_desc string")


def vendor_dim(spark: SparkSession) -> DataFrame:
    """Penyedia teknologi argometer taksi (VendorID). BUKAN ID mobil/driver."""
    rows = [
        (1, "Creative Mobile Technologies, LLC"),
        (2, "Curb Mobility, LLC (VeriFone)"),
        (6, "Myle Technologies Inc"),
        (7, "Helix"),
        (UNKNOWN_KEY, "Unknown / not applicable"),
    ]
    return spark.createDataFrame(rows, "vendor_key int, vendor_name string")


def payment_type_dim(spark: SparkSession) -> DataFrame:
    """Metode pembayaran taksi (0 Flex Fare, 1 kartu kredit, 2 tunai, ...)."""
    rows = [
        (0, "Flex Fare trip"), (1, "Credit card"), (2, "Cash"), (3, "No charge"),
        (4, "Dispute"), (5, "Unknown"), (6, "Voided trip"),
        (UNKNOWN_KEY, "Unknown / not applicable"),
    ]
    return spark.createDataFrame(rows, "payment_type_key int, payment_type_desc string")


def rate_code_dim(spark: SparkSession) -> DataFrame:
    """Jenis tarif (1 standar, 2 JFK, 3 Newark, ... 99 sentinel unknown dari sumber)."""
    rows = [
        (1, "Standard rate"), (2, "JFK"), (3, "Newark"), (4, "Nassau or Westchester"),
        (5, "Negotiated fare"), (6, "Group ride"), (99, "Null/unknown (sentinel dari sumber)"),
        (UNKNOWN_KEY, "Unknown / not applicable"),
    ]
    return spark.createDataFrame(rows, "rate_code_key int, rate_code_desc string")


def trip_type_dim(spark: SparkSession) -> DataFrame:
    """Cara mendapat penumpang: 1 street-hail (dicegat di jalan), 2 dispatch (dipesan)."""
    rows = [(1, "Street-hail"), (2, "Dispatch"), (UNKNOWN_KEY, "Unknown")]
    return spark.createDataFrame(rows, "trip_type_key int, trip_type_desc string")


def platform_dim(spark: SparkSession) -> DataFrame:
    """Platform HV-FHV (Juno, Uber, Via, Lyft) + 0 untuk trip non-HV-FHV."""
    rows = [(key, lic, name) for lic, (key, name) in PLATFORMS.items()]
    rows += [(NON_PLATFORM_KEY, "NA", "Bukan HV-FHV (taxi / FHV biasa)"), (UNKNOWN_KEY, "UNKNOWN", "Unknown")]
    return spark.createDataFrame(rows, "platform_key int, hvfhs_license_num string, platform_name string")
