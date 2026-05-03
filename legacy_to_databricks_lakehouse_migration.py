#!/usr/bin/env python3
"""
Legacy to Databricks Lakehouse Migration

Messy legacy orders CSV in, clean lakehouse tables out.
"""

import argparse
import csv
import os
from collections import defaultdict
from dataclasses import dataclass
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

CLEAN_COLUMNS = [
    "order_id",
    "customer_id",
    "dealer_group",
    "region",
    "order_month",
    "product_category",
    "sales_rep",
    "currency",
    "net_revenue",
    "payment_status",
    "quality_status",
    "load_batch",
]

QUARANTINE_COLUMNS = [
    *RAW_COLUMNS,
    "reason_code",
    "recommended_action",
    "load_batch",
]

GOLD_COLUMNS = [
    "order_month",
    "region",
    "product_category",
    "orders",
    "net_revenue",
]


@dataclass(frozen=True)
class MigrationStats:
    raw_rows: int
    clean_rows: int
    quarantine_rows: int
    duplicate_keys: int
    negative_revenue: int
    missing_customer_ids: int

    @property
    def quality_score(self):
        return 0.0 if self.raw_rows == 0 else round(self.clean_rows / self.raw_rows * 100, 2)


def read_csv(path):
    with path.open("r", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def write_csv(path, rows, columns):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def parse_money(value):
    try:
        return float(str(value).replace(",", "").replace("$", "").strip())
    except ValueError:
        return 0.0


REGION_ALIASES = {
    "W.": "West", "WEST": "West",
    "EAST": "East", "NORTH": "North", "CENTRAL": "Central",
}


def normalize_region(raw):
    val = str(raw or "").strip()
    return REGION_ALIASES.get(val.upper(), REGION_ALIASES.get(val, val.title()))


def normalize_payment_status(status):
    return "reviewed" if status == "failed" else status or "unknown"


def recommend_action(reasons):
    if any("negative" in r for r in reasons):
        return "finance review"
    if any("duplicate" in r for r in reasons):
        return "keep first valid row"
    return "source-system review"


def transform_to_silver(rows, load_batch):
    seen_ids = set()
    clean_rows = []
    quarantine_rows = []
    dup_count = 0
    neg_rev_count = 0
    missing_cust_count = 0

    for row in rows:
        order_id = row.get("order_id", "").strip()
        customer_id = row.get("customer_id", "").strip()
        gross_revenue = parse_money(row.get("gross_revenue", "0"))
        discount_amount = parse_money(row.get("discount_amount", "0"))
        reasons = []

        if not order_id:
            reasons.append("missing_order_id")
        elif order_id in seen_ids:
            dup_count += 1
            reasons.append("duplicate_order_id")
        else:
            seen_ids.add(order_id)

        if not customer_id:
            missing_cust_count += 1
            reasons.append("missing_customer_id")

        if gross_revenue < 0:
            neg_rev_count += 1
            reasons.append("negative_revenue")

        if reasons:
            quarantine_rows.append(
                {
                    **row,
                    "reason_code": " | ".join(reasons),
                    "recommended_action": recommend_action(reasons),
                    "load_batch": load_batch,
                }
            )
            continue

        clean_rows.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "dealer_group": row.get("dealer_group", "").strip(),
                "region": normalize_region(row.get("region", "")),
                "order_month": row.get("order_date", "")[:7],
                "product_category": row.get("product_category", "").strip(),
                "sales_rep": row.get("sales_rep", "").strip(),
                "currency": row.get("currency", "USD").strip() or "USD",
                "net_revenue": round(max(0.0, gross_revenue - discount_amount), 2),
                "payment_status": normalize_payment_status(row.get("payment_status", "")),
                "quality_status": "passed",
                "load_batch": load_batch,
            }
        )

    stats = MigrationStats(
        raw_rows=len(rows),
        clean_rows=len(clean_rows),
        quarantine_rows=len(quarantine_rows),
        duplicate_keys=dup_count,
        negative_revenue=neg_rev_count,
        missing_customer_ids=missing_cust_count,
    )
    return clean_rows, quarantine_rows, stats


def build_gold_revenue_table(clean_rows):
    agg = defaultdict(lambda: {"orders": 0, "net_revenue": 0.0})

    for row in clean_rows:
        k = (str(row["order_month"]), str(row["region"]), str(row["product_category"]))
        agg[k]["orders"] += 1
        agg[k]["net_revenue"] += float(row["net_revenue"])

    return [
        {"order_month": m, "region": r, "product_category": c,
         "orders": v["orders"], "net_revenue": round(v["net_revenue"], 2)}
        for (m, r, c), v in sorted(agg.items())
    ]


def run_local_pipeline(output_dir, input_path, load_batch="demo_batch_042"):
    raw_rows = read_csv(input_path)
    clean_rows, quarantine_rows, stats = transform_to_silver(raw_rows, load_batch)
    gold_rows = build_gold_revenue_table(clean_rows)

    write_csv(output_dir / "bronze_legacy_orders.csv", raw_rows, RAW_COLUMNS)
    write_csv(output_dir / "silver_orders_clean.csv", clean_rows, CLEAN_COLUMNS)
    write_csv(output_dir / "silver_orders_quarantine.csv", quarantine_rows, QUARANTINE_COLUMNS)
    write_csv(output_dir / "gold_revenue_by_month_region.csv", gold_rows, GOLD_COLUMNS)
    return stats


def run_spark_pipeline(input_path, database="portfolio_lakehouse", load_batch="demo_batch_042"):
    """PySpark + Delta version for Databricks jobs or notebooks."""
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F

    spark = SparkSession.builder.appName("legacy-to-databricks-lakehouse").getOrCreate()
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")

    bronze = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .option("mergeSchema", "true")
        .csv(input_path)
        .withColumn("load_batch", F.lit(load_batch))
        .withColumn("ingested_at", F.current_timestamp())
    )
    bronze.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{database}.bronze_legacy_orders"
    )

    duplicate_window = Window.partitionBy("order_id").orderBy(F.col("ingested_at").desc())
    checked = (
        bronze.withColumn("rn", F.row_number().over(duplicate_window))
        .withColumn(
            "reason_code",
            F.concat_ws(
                " | ",
                F.when(F.col("rn") > 1, F.lit("duplicate_order_id")),
                F.when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), F.lit("missing_customer_id")),
                F.when(F.col("gross_revenue").cast("double") < 0, F.lit("negative_revenue")),
            ),
        )
    )

    quarantine = checked.filter(F.col("reason_code") != "").drop("rn")
    quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{database}.silver_orders_quarantine"
    )

    clean = (
        checked.filter(F.col("reason_code") == "")
        .drop("reason_code", "rn")
        .withColumn("region", F.initcap(F.regexp_replace("region", r"^W\\.$", "West")))
        .withColumn("order_month", F.date_format(F.to_date("order_date"), "yyyy-MM"))
        .withColumn("net_revenue", F.col("gross_revenue").cast("double") - F.col("discount_amount").cast("double"))
        .withColumn("payment_status", F.when(F.col("payment_status") == "failed", "reviewed").otherwise(F.col("payment_status")))
        .withColumn("quality_status", F.lit("passed"))
        .select(CLEAN_COLUMNS)
    )
    clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{database}.silver_orders_clean"
    )

    gold = (
        clean.groupBy("order_month", "region", "product_category")
        .agg(
            F.count("*").alias("orders"),
            F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
        )
        .select(GOLD_COLUMNS)
    )
    gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{database}.gold_revenue_by_month_region"
    )


def parse_args():
    parser = argparse.ArgumentParser(description="Legacy to Databricks Lakehouse migration.")
    parser.add_argument("--mode", choices=["local", "spark"], default="local")
    parser.add_argument("--input", type=Path, help=f"Input legacy orders CSV path. Defaults to {DEFAULT_DEMO_INPUT}.")
    parser.add_argument("--output", type=Path, default=Path("lakehouse_demo_output"))
    parser.add_argument("--database", default=os.environ.get("LAKEHOUSE_DATABASE", "portfolio_lakehouse"))
    parser.add_argument("--load-batch", default=os.environ.get("LAKEHOUSE_LOAD_BATCH", "demo_batch_042"))
    return parser.parse_args()


def main():
    args = parse_args()

    if args.mode == "spark":
        if not args.input:
            raise SystemExit("--input is required for --mode spark")
        run_spark_pipeline(str(args.input), args.database, args.load_batch)
        print(f"Spark Lakehouse tables written to database: {args.database}")
        return

    input_path = args.input or DEFAULT_DEMO_INPUT
    if not input_path.exists():
        raise SystemExit(f"Input CSV does not exist: {input_path}")

    stats = run_local_pipeline(args.output, input_path, args.load_batch)
    print(f"Bronze rows: {stats.raw_rows:,}")
    print(f"Silver clean rows: {stats.clean_rows:,}")
    print(f"Quarantine rows: {stats.quarantine_rows:,}")
    print(f"Quality score: {stats.quality_score}%")
    print(f"Output folder: {args.output.resolve()}")


if __name__ == "__main__":
    main()
