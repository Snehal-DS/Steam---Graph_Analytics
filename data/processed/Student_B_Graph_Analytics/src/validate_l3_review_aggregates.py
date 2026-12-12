"""Validate existing L3 monthly review aggregates without calculating controversy."""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import functions as F

from project_utils import configure_logging, load_config, resolve_project_path, save_json_report, start_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate the prepared L3 monthly review aggregates.")
    parser.add_argument("--config", default="config/project_config.json")
    args = parser.parse_args()
    configure_logging()
    config = load_config(args.config)
    spark = start_spark(config, include_graphframes=False)

    try:
        path = resolve_project_path(config, "l3_monthly_parquet")
        if not path.exists():
            raise FileNotFoundError(f"L3 monthly aggregate Parquet not found: {path}")
        c = config["columns"]
        data = spark.read.parquet(str(path))
        required = [c["l3_app_id"], c["l3_period"], c["l3_positive_count"], c["l3_negative_count"], c["l3_total_reviews"], c["l3_positive_share"], c["l3_controversy"]]
        missing = [name for name in required if name not in data.columns]
        if missing:
            raise ValueError(f"L3 monthly aggregate is missing columns: {missing}")

        app, period = c["l3_app_id"], c["l3_period"]
        positive, negative, total = c["l3_positive_count"], c["l3_negative_count"], c["l3_total_reviews"]
        share, controversy = c["l3_positive_share"], c["l3_controversy"]
        null_key_rows = data.filter(F.col(app).isNull() | F.col(period).isNull()).count()
        duplicate_keys = data.groupBy(app, period).count().filter(F.col("count") > 1).count()
        inconsistent_counts = data.filter(F.col(positive) + F.col(negative) != F.col(total)).count()
        negative_counts = data.filter((F.col(positive) < 0) | (F.col(negative) < 0) | (F.col(total) < 0)).count()
        # A proportion is only defined when the positive + negative count is > 0.
        # Zero-total rows are counted separately rather than being assigned a guessed share.
        bad_share = data.filter(
            (F.col(total) > 0)
            & (
                F.col(share).isNull()
                | (F.col(share) < 0)
                | (F.col(share) > 1)
                | (F.abs(F.col(share) - (F.col(positive) / F.col(total))) > F.lit(1e-9))
            )
        ).count()
        zero_total_rows = data.filter(F.col(total) == 0).count()
        null_controversy = data.filter(F.col(controversy).isNull()).count()
        nonnull_controversy = data.filter(F.col(controversy).isNotNull()).count()
        period_bounds = data.agg(F.min(period).alias("min_period"), F.max(period).alias("max_period")).first().asDict()
        counts = {
            "rows": data.count(),
            "distinct_games": data.select(app).distinct().count(),
            "distinct_periods": data.select(period).distinct().count(),
            "null_key_rows": null_key_rows,
            "duplicate_app_period_keys": duplicate_keys,
            "inconsistent_positive_negative_totals": inconsistent_counts,
            "negative_count_rows": negative_counts,
            "zero_total_rows": zero_total_rows,
            "invalid_positive_share_rows": bad_share,
            "null_controversy_rows": null_controversy,
            "nonnull_controversy_rows": nonnull_controversy,
            **period_bounds,
        }
        passed = (
            null_key_rows == 0 and duplicate_keys == 0 and inconsistent_counts == 0
            and negative_counts == 0 and bad_share == 0
            and nonnull_controversy == 0
            and period_bounds.get("min_period") == "2020-01"
            and period_bounds.get("max_period") == "2024-12"
        )
        report = {
            "status": "PASS" if passed else "REVIEW_REQUIRED",
            "input": str(path),
            "checks": counts,
            "controversy_action": "No controversy values were calculated or modified. All values are expected to remain NULL pending verified formula and team approval.",
        }
        output = resolve_project_path(config, "report_output_root") / "l3_monthly_aggregate_validation.json"
        save_json_report(report, output)
        logging.info("L3 monthly aggregate validation: %s", report["status"])
        logging.info("Report saved to %s", output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
