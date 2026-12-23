"""Unit test untuk logika yang tidak butuh Spark / database."""
from __future__ import annotations

import pytest

from src.audit.control_table import (
    decide_loading_month,
    make_run_key,
    pipeline_name,
    reconcile_counts,
    volume_warnings,
)
from src.common.config import column_spec, load_config
from src.common.months import month_bounds, next_month, validate_month
from src.ingestion.bigquery_extractor import build_query
from src.quality_gate.expectations import expectation_specs
from src.schema_contract.schema_check import compare_schemas, has_violation


# ------------------------------------------------------------------ months
def test_next_month_rolls_over_year():
    assert next_month("2022-12") == "2023-01"
    assert next_month("2022-01") == "2022-02"


def test_month_bounds():
    start, end = month_bounds("2024-02")
    assert str(start) == "2024-02-01" and str(end) == "2024-03-01"


@pytest.mark.parametrize("bad", ["2022-13", "22-01", "2022/01", "", None])
def test_validate_month_rejects_bad_format(bad):
    with pytest.raises(ValueError):
        validate_month(bad)


# ----------------------------------------------------------- control table
def test_loading_month_priority():
    assert decide_loading_month("2022-05", "2022-01", "2021-01") == "2022-05"  # request menang
    assert decide_loading_month(None, "2022-01", "2021-01") == "2022-02"       # lanjut dari sukses terakhir
    assert decide_loading_month(None, None, "2021-01") == "2021-01"            # run pertama


def test_reconcile_counts():
    assert reconcile_counts(100, 90, 10)[0] is True
    ok, msg = reconcile_counts(100, 90, 5)
    assert ok is False and "Rekonsiliasi gagal" in msg
    assert reconcile_counts(None, 90, 10)[0] is False


def test_pipeline_name_and_run_key_follow_reference_repo_format():
    assert pipeline_name("yellow") == "YELLOW_PIPELINE"
    # run_id Airflow yang sama di dua DAG tidak boleh bentrok di primary key
    rid = "scheduled__2024-02-01T00:00:00+00:00"
    assert make_run_key("yellow", rid) != make_run_key("green", rid)
    assert make_run_key("yellow", rid) == f"YELLOW_PIPELINE__{rid}"


def test_volume_warning_only_when_beyond_tolerance():
    assert volume_warnings(1000, 0, 900.0, 50) == []             # +11%: aman
    warn = volume_warnings(2000, 0, 1000.0, 50)                  # +100%: peringatan
    assert len(warn) == 1 and "+100.0%" in warn[0]
    assert volume_warnings(400, 0, 1000.0, 50)                   # -60%: peringatan
    assert volume_warnings(1000, 0, None, 50) == []              # belum ada histori
    assert "Rejection rate 5.00%" in volume_warnings(1000, 50, None, 50)[0]


# ---------------------------------------------------------- schema contract
def test_schema_contract_detects_all_change_types():
    contract = {"VendorID": "int", "fare": "double", "old_col": "string"}
    observed = {"vendorid": "int", "fare": "decimal(38,9)", "new_col": "string"}
    diff = compare_schemas(contract, observed)
    assert diff["missing_columns"] == ["old_col"]
    assert diff["new_columns"] == ["new_col"]
    assert diff["type_changes"] == [("fare", "double", "decimal(38,9)")]
    assert has_violation(diff)


def test_schema_contract_identical_passes():
    s = {"a": "int", "b": "string"}
    assert not has_violation(compare_schemas(s, dict(s)))


# ------------------------------------------------------------ BigQuery SQL
def test_build_query_uses_file_month_columns_when_available():
    sql = build_query("p.d.t", ["a", "b"], "pickup_datetime", "2022-03", True, None)
    assert "t.data_file_year = 2022 AND t.data_file_month = 3" in sql
    assert "LIMIT" not in sql


def test_build_query_falls_back_to_pickup_date_and_limit():
    sql = build_query("p.d.t", ["a"], "pickup_datetime", "2022-12", False, 500)
    assert "DATE(t.`pickup_datetime`) >= DATE '2022-12-01'" in sql
    assert "< DATE '2023-01-01'" in sql
    assert sql.endswith("LIMIT 500")
    # sampel diurutkan menurut hash baris (tersebar merata), bukan N baris pertama
    assert "ORDER BY FARM_FINGERPRINT(TO_JSON_STRING(t))" in sql


def test_sample_indices_spread_evenly_over_whole_file():
    from src.ingestion.tlc_downloader import sample_indices

    idx = sample_indices(1000, 4)
    assert idx == [0, 250, 500, 750]
    assert sample_indices(3, 10) == [0, 1, 2]
    big = sample_indices(14_000_000, 200_000)
    assert len(big) == 200_000 and len(set(big)) == 200_000
    assert big[-1] > 13_900_000  # menjangkau sampai akhir file (akhir bulan)


# ------------------------------------------------------------------ config
def test_every_service_has_required_columns():
    for service in load_config()["sources"]:
        spec = column_spec(service)
        assert "pickup_datetime" in spec, service
        assert spec["pickup_datetime"]["required"] is True


def test_yaml_anchor_merge_green_extends_taxi():
    green = column_spec("green")
    assert "trip_type" in green and "fare_amount" in green
    assert "trip_type" not in column_spec("yellow")


@pytest.mark.parametrize("service", ["yellow", "green", "fhv", "hvfhv"])
def test_expectations_reference_known_columns(service):
    known = set(column_spec(service)) | {"trip_id", "service_type", "load_month"}
    for name, kwargs in expectation_specs(service):
        for key in ("column", "column_A", "column_B"):
            if key in kwargs:
                assert kwargs[key] in known, f"{service}: {name} pakai kolom tak dikenal {kwargs[key]}"
