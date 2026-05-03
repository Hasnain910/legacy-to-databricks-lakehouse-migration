#!/usr/bin/env python3
"""
Legacy to Databricks Lakehouse Migration

Messy legacy orders CSV in, clean lakehouse tables out.
"""

import argparse
import csv
from pathlib import Path


SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_DEMO_INPUT = SCRIPT_DIR / "demo_data" / "legacy_orders_messy.csv"

RAW_COLUMNS = [
    "order_id",
    "customer_id",
    "dealer_group",
    "region",
    "order_date",
    "product_category",
    "sales_rep",
    "currency",
    "gross_revenue",
    "discount_amount",
    "payment_status",
    "source_system",
]


def read_csv(path):
    with path.open("r", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(path, rows, columns):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def run_local_pipeline(output_dir, input_path):
    raw_rows = read_csv(input_path)
    write_csv(output_dir / "bronze_legacy_orders.csv", raw_rows, RAW_COLUMNS)
    return len(raw_rows)


def parse_args():
    parser = argparse.ArgumentParser(description="Legacy to Databricks Lakehouse migration.")
    parser.add_argument("--mode", choices=["local", "spark"], default="local")
    parser.add_argument("--input", type=Path, help=f"Input legacy orders CSV path. Defaults to {DEFAULT_DEMO_INPUT}.")
    parser.add_argument("--output", type=Path, default=Path("lakehouse_demo_output"))
    return parser.parse_args()


def main():
    args = parse_args()

    if args.mode != "local":
        raise SystemExit("Only local mode is wired up right now.")

    input_path = args.input or DEFAULT_DEMO_INPUT
    if not input_path.exists():
        raise SystemExit(f"Input CSV does not exist: {input_path}")

    raw_count = run_local_pipeline(args.output, input_path)
    print(f"Bronze rows: {raw_count:,}")
    print(f"Output folder: {args.output.resolve()}")


if __name__ == "__main__":
    main()
