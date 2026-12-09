"""Test dimensi statis & generated."""
from __future__ import annotations

import pytest

pytest.importorskip("pyspark")

from src.loading.dims import date_time_dims, static_dims  # noqa: E402


def test_date_dim(spark):
    d = date_time_dims.date_dim(spark, "2022-01-01", "2022-12-31")
    assert d.count() == 365
    row = d.where("date_key = 20220101").first()
    assert row.day_name == "Saturday" and row.is_weekend is True and row.quarter == 1


def test_time_dim_one_row_per_minute(spark):
    t = date_time_dims.time_dim(spark)
    assert t.count() == 1440
    assert t.select("time_key").distinct().count() == 1440
    assert t.where("time_key = 1745").first().is_rush_hour is True


@pytest.mark.parametrize("builder", [
    static_dims.service_type_dim, static_dims.vendor_dim, static_dims.payment_type_dim,
    static_dims.rate_code_dim, static_dims.trip_type_dim, static_dims.platform_dim,
])
def test_static_dims_have_unique_keys(spark, builder):
    df = builder(spark)
    key = df.columns[0]
    assert df.count() == df.select(key).distinct().count()
