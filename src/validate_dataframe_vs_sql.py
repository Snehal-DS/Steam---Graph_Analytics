"""Validate equivalence between Spark DataFrame API and Spark SQL on L1 interactions.

Preserves Student A's exact validation logic (summary metrics, full per-game
popularity via EXCEPT ALL in both directions, and top-20 tie-broken ranking)
while running cleanly from the project root and recording Spark runtime config.
"""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


BASE = Path(__file__).resolve().parents[1]
INPUT_PATH = BASE / "data" / "processed" / "scgrec_l1_train_parquet"
OUTPUT_DIR = BASE / "data" / "processed" / "sql_dataframe_validation_v1"
REPORT_JSON = BASE / "reports" / "experiments" / "sql_dataframe_validation_v1.json"


def main() -> None:
    if not INPUT_PATH.exists():
        raise FileNotFoundError(f"L1 training Parquet not found: {INPUT_PATH}")
    if OUTPUT_DIR.exists():
        raise FileExistsError(f"Output already exists: {OUTPUT_DIR}. Refusing to overwrite.")

    OUTPUT_DIR.mkdir(parents=True)
    REPORT_JSON.parent.mkdir(parents=True, exist_ok=True)

    # Use local[2] with 4g driver memory and 8 shuffle partitions (local execution only).
    spark = (
        SparkSession.builder
        .appName("DataFrameVsSQLValidation")
        .master("local[2]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = spark.read.parquet(str(INPUT_PATH)).persist()
        df.createOrReplaceTempView("steam_interactions")

        # 1. Global summary via DataFrame API and equivalent Spark SQL.
        df_summary = df.agg(
            F.count("*").alias("total_interactions"),
            F.countDistinct("user_id").alias("distinct_users"),
            F.countDistinct("app_id").alias("distinct_games"),
        ).first()

        sql_summary = spark.sql("""
            SELECT
                COUNT(*) AS total_interactions,
                COUNT(DISTINCT user_id) AS distinct_users,
                COUNT(DISTINCT app_id) AS distinct_games
            FROM steam_interactions
        """).first()

        summary_checks = {
            "total_interactions": (int(df_summary["total_interactions"]), int(sql_summary["total_interactions"])),
            "distinct_users": (int(df_summary["distinct_users"]), int(sql_summary["distinct_users"])),
            "distinct_games": (int(df_summary["distinct_games"]), int(sql_summary["distinct_games"])),
        }

        # 2. Per-game interaction counts via DataFrame API and Spark SQL.
        df_popularity = df.groupBy("app_id").agg(F.count("*").alias("interaction_count"))
        sql_popularity = spark.sql("""
            SELECT app_id, COUNT(*) AS interaction_count
            FROM steam_interactions
            GROUP BY app_id
        """)

        df_popularity.createOrReplaceTempView("dataframe_popularity")
        sql_popularity.createOrReplaceTempView("sql_popularity")

        df_only_count = spark.sql("""
            SELECT app_id, interaction_count FROM dataframe_popularity
            EXCEPT ALL
            SELECT app_id, interaction_count FROM sql_popularity
        """).count()

        sql_only_count = spark.sql("""
            SELECT app_id, interaction_count FROM sql_popularity
            EXCEPT ALL
            SELECT app_id, interaction_count FROM dataframe_popularity
        """).count()

        # 3. Top-20 ranking equivalence with deterministic tie-breaking on app_id ASC.
        df_top20 = (
            df_popularity.orderBy(F.desc("interaction_count"), F.asc("app_id"))
            .limit(20)
            .collect()
        )
        sql_top20 = spark.sql("""
            SELECT app_id, COUNT(*) AS interaction_count
            FROM steam_interactions
            GROUP BY app_id
            ORDER BY interaction_count DESC, app_id ASC
            LIMIT 20
        """).collect()

        top20_equal = [
            (int(r["app_id"]), int(r["interaction_count"])) for r in df_top20
        ] == [
            (int(r["app_id"]), int(r["interaction_count"])) for r in sql_top20
        ]

        # 4. Save CSV and text artifacts.
        summary_file = OUTPUT_DIR / "summary_comparison.csv"
        with summary_file.open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(["metric", "dataframe_value", "sql_value", "equal"])
            for metric, (left, right) in summary_checks.items():
                writer.writerow([metric, left, right, left == right])

        top20_file = OUTPUT_DIR / "top20_comparison.csv"
        with top20_file.open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(["rank", "dataframe_app_id", "dataframe_count", "sql_app_id", "sql_count", "equal"])
            for rank, (df_row, sql_row) in enumerate(zip(df_top20, sql_top20), start=1):
                eq = (int(df_row["app_id"]) == int(sql_row["app_id"])) and (
                    int(df_row["interaction_count"]) == int(sql_row["interaction_count"])
                )
                writer.writerow([
                    rank,
                    int(df_row["app_id"]),
                    int(df_row["interaction_count"]),
                    int(sql_row["app_id"]),
                    int(sql_row["interaction_count"]),
                    eq,
                ])

        checks = {
            "summary_equal": all(l == r for l, r in summary_checks.values()),
            "dataframe_only_rows": int(df_only_count),
            "sql_only_rows": int(sql_only_count),
            "popularity_equal": (df_only_count == 0 and sql_only_count == 0),
            "top20_equal": top20_equal,
        }
        success = checks["summary_equal"] and checks["popularity_equal"] and checks["top20_equal"]

        report_file = OUTPUT_DIR / "validation_report.txt"
        with report_file.open("w", encoding="utf-8") as file:
            file.write("SPARK DATAFRAME VS SQL VALIDATION\n")
            file.write("================================\n\n")
            for k, v in checks.items():
                file.write(f"{k}: {v}\n")
            file.write("\nSummary comparison:\n")
            for metric, (l, r) in summary_checks.items():
                file.write(f"{metric}: DataFrame={l}, SQL={r}, Equal={l == r}\n")

        with REPORT_JSON.open("w", encoding="utf-8") as file:
            json.dump(
                {
                    "status": "PASS" if success else "FAIL",
                    "spark_version": spark.version,
                    "master": "local[2]",
                    "driver_memory": "4g",
                    "shuffle_partitions": 8,
                    "input_path": str(INPUT_PATH),
                    "output_dir": str(OUTPUT_DIR),
                    "summary_checks": {
                        k: {"dataframe": v[0], "sql": v[1], "equal": v[0] == v[1]}
                        for k, v in summary_checks.items()
                    },
                    "checks": checks,
                },
                file,
                indent=2,
            )

        print("========== VALIDATION RESULTS ==========")
        for metric, (l, r) in summary_checks.items():
            print(f"{metric}: DataFrame={l:,}, SQL={r:,}, Equal={l == r}")
        print("DataFrame-only popularity rows:", df_only_count)
        print("SQL-only popularity rows:", sql_only_count)
        print("Popularity results equal:", checks["popularity_equal"])
        print("Top 20 rankings equal:", top20_equal)
        print("DATAFRAME AND SQL VALIDATION PASSED." if success else "DATAFRAME AND SQL VALIDATION FAILED.")

        if not success:
            sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
