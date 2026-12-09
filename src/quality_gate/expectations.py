"""
FILE   : src/quality_gate/expectations.py
FUNGSI : Daftar expectation Great Expectations per service (apa saja yang dicek).
DIPAKAI: gx_gate.py

Kenapa dicek lagi padahal Silver sudah memfilter dengan aturan yang mirip?
Karena GX gate menguji HASIL transformasi, bukan data mentah. Kalau ada bug
di kode transformasi (mis. aturan tidak sengaja terhapus, join salah,
duplikasi), GX yang menangkapnya SEBELUM data masuk Gold dan dashboard.
Ini disebut "defense in depth".
"""
from __future__ import annotations

from typing import Any

from src.common.config import rules_config


def expectation_specs(service: str) -> list[tuple[str, dict[str, Any]]]:
    """Return list (nama_class_expectation, kwargs). Dipisah dari GX supaya mudah dites."""
    r = rules_config()
    loc = {"min_value": r["min_location_id"], "max_value": r["max_location_id"]}
    specs: list[tuple[str, dict[str, Any]]] = [
        ("ExpectTableRowCountToBeBetween", {"min_value": 1}),
        ("ExpectColumnValuesToNotBeNull", {"column": "trip_id"}),
        ("ExpectColumnValuesToBeUnique", {"column": "trip_id"}),
        ("ExpectColumnValuesToNotBeNull", {"column": "pickup_datetime"}),
    ]
    if service == "fhv":
        specs += [
            ("ExpectColumnValuesToNotBeNull", {"column": "dispatching_base_num"}),
            ("ExpectColumnValuesToBeBetween", {"column": "pu_location_id", **loc}),  # null diabaikan GX
        ]
        return specs

    specs += [
        ("ExpectColumnValuesToNotBeNull", {"column": "dropoff_datetime"}),
        ("ExpectColumnPairValuesAToBeGreaterThanB",
         {"column_A": "dropoff_datetime", "column_B": "pickup_datetime", "or_equal": False}),
        ("ExpectColumnValuesToNotBeNull", {"column": "pu_location_id"}),
        ("ExpectColumnValuesToBeBetween", {"column": "pu_location_id", **loc}),
        ("ExpectColumnValuesToNotBeNull", {"column": "do_location_id"}),
        ("ExpectColumnValuesToBeBetween", {"column": "do_location_id", **loc}),
    ]
    if service in ("yellow", "green"):
        specs += [
            ("ExpectColumnValuesToBeBetween",
             {"column": "passenger_count", "min_value": 1, "max_value": r["max_passenger_count"]}),
            ("ExpectColumnValuesToBeBetween",
             {"column": "trip_distance", "min_value": 0, "max_value": r["max_trip_distance"],
              "strict_min": True}),
            ("ExpectColumnValuesToBeBetween", {"column": "total_amount", "min_value": 0, "strict_min": True}),
            ("ExpectColumnValuesToBeInSet", {"column": "rate_code_id", "value_set": r["valid_rate_codes"]}),
            ("ExpectColumnValuesToBeInSet", {"column": "payment_type", "value_set": r["valid_payment_types"]}),
        ]
    if service == "hvfhv":
        specs += [
            ("ExpectColumnValuesToBeInSet",
             {"column": "hvfhs_license_num", "value_set": r["valid_hvfhs_licenses"]}),
            ("ExpectColumnValuesToBeBetween", {"column": "base_passenger_fare", "min_value": 0}),
            ("ExpectColumnValuesToBeBetween", {"column": "driver_pay", "min_value": 0}),
            ("ExpectColumnValuesToBeBetween", {"column": "trip_miles", "min_value": 0, "strict_min": True}),
            ("ExpectColumnValuesToNotBeNull", {"column": "originating_base_num"}),
        ]
    return specs
