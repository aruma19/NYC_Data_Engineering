"""
FILE   : src/loading/catalog.py
FUNGSI : Daftar tabel Gold (facts & dims), kolom partisinya, dan fact apa saja
         yang diisi oleh tiap service. Satu sumber kebenaran untuk
         load_gold.py, build_dims.py dan hive_register.py.
"""
from __future__ import annotations

FACTS: dict[str, list[str]] = {
    "trip_fact": ["service_type", "load_month"],
    "revenue_fact": ["service_type", "load_month"],
    "hvfhv_driver_payout_fact": ["load_month"],
    "zone_supply_demand_fact": ["service_type", "load_month"],
}

STATIC_DIMS = [
    "date_dim", "time_dim", "service_type_dim", "vendor_dim", "payment_type_dim",
    "rate_code_dim", "trip_type_dim", "platform_dim", "zone_dim",
]
DYNAMIC_DIMS = ["hvfhv_base_dim"]
ALL_DIMS = STATIC_DIMS + DYNAMIC_DIMS

# Fact apa saja yang diisi oleh tiap service
FACTS_BY_SERVICE: dict[str, list[str]] = {
    "yellow": ["trip_fact", "revenue_fact", "zone_supply_demand_fact"],
    "green": ["trip_fact", "revenue_fact", "zone_supply_demand_fact"],
    "fhv": ["trip_fact", "zone_supply_demand_fact"],
    "hvfhv": ["trip_fact", "revenue_fact", "hvfhv_driver_payout_fact", "zone_supply_demand_fact"],
}
