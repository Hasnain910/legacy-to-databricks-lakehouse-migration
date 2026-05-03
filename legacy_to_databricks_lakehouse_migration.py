#!/usr/bin/env python3
"""
Legacy to Databricks Lakehouse Migration

Messy legacy orders CSV in, clean lakehouse tables out.
"""

import argparse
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


def parse_args():
    parser = argparse.ArgumentParser(description="Legacy to Databricks Lakehouse migration.")
    parser.add_argument("--mode", choices=["local", "spark"], default="local")
    parser.add_argument("--input", type=Path, help=f"Input legacy orders CSV path. Defaults to {DEFAULT_DEMO_INPUT}.")
    parser.add_argument("--output", type=Path, default=Path("lakehouse_demo_output"))
    return parser.parse_args()


def main():
    args = parse_args()
    print(f"Mode: {args.mode}")
    print(f"Output folder: {args.output.resolve()}")


if __name__ == "__main__":
    main()
