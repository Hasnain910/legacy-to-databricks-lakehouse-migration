# Legacy to Databricks Lakehouse Migration

Messy legacy orders CSV in, clean lakehouse tables out.

Bronze keeps the raw dump untouched. Silver validates, removes duplicates and normalizes. Quarantine catches bad records (duplicate order IDs, missing customers, negative revenue). Gold aggregates net revenue by month/region/category.

```bash
python legacy_to_databricks_lakehouse_migration.py --mode local --output ./lakehouse_demo
```

```
Bronze rows: 20
Silver clean rows: 15
Quarantine rows: 5
Quality score: 75.0%
Output folder: ./lakehouse_demo
```

## How it's structured

The input is `demo_data/legacy_orders_messy.csv`, deliberately messy with duplicates, blanks, negative amounts, and inconsistent region values like `"W."` and `"EAST"`.

Output is four CSVs:

- `bronze_legacy_orders.csv` : raw, unchanged
- `silver_orders_clean.csv` : validated rows with normalized regions, net revenue calculated
- `silver_orders_quarantine.csv` : rejected rows with a reason code and recommended action
- `gold_revenue_by_month_region.csv` : aggregated revenue table

## Spark version

`run_spark_pipeline()` does the same thing with PySpark + Delta; window-based dedup with `row_number()`, `concat_ws` for multi-reason quarantine codes, Delta `overwriteSchema` for schema evolution. Meant for a Databricks job, not local execution.

```bash
python legacy_to_databricks_lakehouse_migration.py --mode spark --input /mnt/raw/orders.csv
```

## Decisions worth mentioning

I quarantine instead of dropping because dropped rows are invisible problems. The quarantine file has a `recommended_action` column so it's not just a dump; there's a next step attached to each rejection.

The Gold table is intentionally simple (groupBy + sum). In practice I'd probably materialize this as a Delta table with OPTIMIZE + ZORDER on the region column, but for demo purposes, I think the logic matters more than the tuning.
