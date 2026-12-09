"""
FILE   : src/main.py
FUNGSI : Pintu masuk command-line (CLI). Setiap step pipeline = satu sub-command.
DIPAKAI: task BashOperator di orchestration/dags/pipeline_factory.py,
         atau dijalankan manual dari terminal untuk debugging.

Airflow memanggil perintah-perintah ini lewat BashOperator, dan kamu juga
bisa menjalankannya manual untuk debugging:

    python -m src.main extract       --service yellow --month 2022-01
    python -m src.main bronze        --service yellow --month 2022-01 --run-id manual_1
    python -m src.main schema-check  --service yellow --month 2022-01
    python -m src.main silver        --service yellow --month 2022-01 --run-id manual_1
    python -m src.main quality-gate  --service yellow --month 2022-01 --run-id manual_1
    python -m src.main gold          --service yellow --month 2022-01
    python -m src.main register      --service yellow --month 2022-01
    python -m src.main dims          (bangun dimensi statis + daftarkan ke Hive)
    python -m src.main profile       --service yellow --month 2022-01
    python -m src.main inspect-source --service yellow --month 2022-01

Exit code != 0 kalau gagal -> task Airflow ikut gagal.
"""
from __future__ import annotations

import argparse
import logging
import sys

from src.common.config import SERVICES
from src.common.months import validate_month


def _parser() -> argparse.ArgumentParser:
    """Definisi semua sub-command beserta argumennya (--service, --month, --run-id)."""
    p = argparse.ArgumentParser(prog="python -m src.main", description="NYC Taxi pipeline steps")
    sub = p.add_subparsers(dest="cmd", required=True)

    def add(name: str, run_id: bool = False, needs_service: bool = True):
        """Daftarkan satu sub-command. run_id=True -> --run-id wajib diisi."""
        sp = sub.add_parser(name)
        if needs_service:
            sp.add_argument("--service", required=True, choices=SERVICES)
            sp.add_argument("--month", required=True, type=validate_month, help="YYYY-MM")
            # --run-id opsional untuk semua step: kalau ada, step dicatat di control table
            sp.add_argument("--run-id", required=run_id, default=None)
        return sp

    add("extract")
    add("bronze", run_id=True)
    add("schema-check")
    add("silver", run_id=True)
    add("quality-gate", run_id=True)
    add("gold")
    add("register")
    add("dims", needs_service=False)
    add("profile")
    add("inspect-source")
    return p


def main(argv: list[str] | None = None) -> int:
    """Parse argumen, catat step di control table (kalau ada --run-id), lalu jalankan step.
    Modul step di-import di dalam cabang masing-masing supaya hanya yang dipakai yang dimuat."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    args = _parser().parse_args(argv)
    log = logging.getLogger("src.main")

    if getattr(args, "run_id", None) and args.cmd not in ("profile", "inspect-source"):
        from src.audit import control_table
        control_table.set_step(args.service, args.run_id, args.cmd)

    if args.cmd == "extract":
        from src.ingestion import extract_to_stg
        extract_to_stg.run(args.service, args.month)
    elif args.cmd == "bronze":
        from src.ingestion import load_bronze
        load_bronze.run(args.service, args.month, args.run_id)
    elif args.cmd == "schema-check":
        from src.schema_contract import schema_check
        schema_check.run(args.service, args.month)
    elif args.cmd == "silver":
        from src.transformation import silver_transform
        silver_transform.run(args.service, args.month, args.run_id)
    elif args.cmd == "quality-gate":
        from src.quality_gate import gx_gate
        gx_gate.run(args.service, args.month, args.run_id)
    elif args.cmd == "gold":
        from src.loading import load_gold
        load_gold.run(args.service, args.month)
    elif args.cmd == "register":
        from src.loading import hive_register
        hive_register.register_facts(args.service, args.month)
    elif args.cmd == "dims":
        from src.loading import build_dims, hive_register
        build_dims.run()
        hive_register.register_dims()
    elif args.cmd == "profile":
        from data_profiling.profile_source import profile
        log.info("Laporan profiling: %s", profile(args.service, args.month))
    elif args.cmd == "inspect-source":
        from src.common.config import source_config
        if source_config(args.service)["source_type"] != "bigquery":
            log.info("%s bukan sumber BigQuery", args.service)
        else:
            from src.ingestion import bigquery_extractor as bq
            log.info("Tabel di dataset: %s", bq.list_tables())
            for name, typ in bq.describe_table(args.service, args.month):
                print(f"{name:35s} {typ}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
