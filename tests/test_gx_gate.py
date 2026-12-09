"""Test Great Expectations gate: data bersih lolos, data rusak ditolak."""
from __future__ import annotations

import pytest

pytest.importorskip("great_expectations")
pytest.importorskip("pyspark")

from src.quality_gate.gx_gate import validate  # noqa: E402
from src.transformation.rules import build_rules, classify, split  # noqa: E402
from src.transformation.standardize import standardize  # noqa: E402
from tests.test_spark_transformations import MONTH, ts, yellow_df, yellow_row  # noqa: E402


def _cleansed(spark, rows):
    std = standardize(yellow_df(spark, rows), "yellow", MONTH)
    cleansed, _ = split(classify(std, build_rules("yellow", MONTH)), "r")
    return cleansed


def test_gx_passes_on_cleansed_silver(spark):
    rows = [yellow_row(), yellow_row(fare_amount=30.0, total_amount=33.0), yellow_row(trip_distance=0.0)]
    success, details = validate(_cleansed(spark, rows), "yellow", MONTH)
    assert success, [d for d in details if not d["success"]]


def test_gx_catches_bug_that_skipped_the_rules(spark):
    # Simulasi bug: data TIDAK difilter aturan bisnis sebelum masuk gate
    bad = standardize(yellow_df(spark, [yellow_row(), yellow_row(dropoff_datetime=ts(2022, 1, 10, 8, 0)),
                                        yellow_row(trip_distance=0.0)]), "yellow", MONTH)
    success, details = validate(bad, "yellow", MONTH)
    assert not success
    failed = {d["expectation"] for d in details if not d["success"]}
    assert "expect_column_pair_values_a_to_be_greater_than_b" in failed
    assert "expect_column_values_to_be_between" in failed
