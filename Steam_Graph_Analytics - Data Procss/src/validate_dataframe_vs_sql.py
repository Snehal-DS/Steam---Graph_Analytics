
from pathlib import Path
import csv
import sys

from pyspark.sql import SparkSession, functions as F


BASE = Path(__file__).resolve().parents[1]

INPUT_PATH = BASE / "data" / "processed" / "scgrec_l1_train_parquet"
OUTPUT_DIR = BASE / "data" / "processed" / "sql_dataframe_validation_v1"

if OUTPUT_DIR.exists():
    raise FileExistsError(
        f"Output already exists: {OUTPUT_DIR}\n"
        "Inspect it before running again."
    )

OUTPUT_DIR.mkdir(parents=True)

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
    print("Reading L1 Parquet data...")

    df = spark.read.parquet(str(INPUT_PATH)).persist()

    df.createOrReplaceTempView("steam_interactions")

    # -----------------------------------------------
    # 1. Overall summary: DataFrame API
    # -----------------------------------------------

    print("Running DataFrame summary...")

    dataframe_summary = df.agg(
        F.count("*").alias("total_interactions"),
        F.countDistinct("user_id").alias("distinct_users"),
        F.countDistinct("app_id").alias("distinct_games")
    ).first()

    # -----------------------------------------------
    # 2. Overall summary: Spark SQL
    # -----------------------------------------------

    print("Running SQL summary...")

    sql_summary = spark.sql("""
        SELECT
            COUNT(*) AS total_interactions,
            COUNT(DISTINCT user_id) AS distinct_users,
            COUNT(DISTINCT app_id) AS distinct_games
        FROM steam_interactions
    """).first()

    summary_checks = {
        "total_interactions": (
            dataframe_summary["total_interactions"],
            sql_summary["total_interactions"]
        ),
        "distinct_users": (
            dataframe_summary["distinct_users"],
            sql_summary["distinct_users"]
        ),
        "distinct_games": (
            dataframe_summary["distinct_games"],
            sql_summary["distinct_games"]
        )
    }

    # -----------------------------------------------
    # 3. Popularity by game: DataFrame API
    # -----------------------------------------------

    print("Comparing game popularity...")

    dataframe_popularity = (
        df.groupBy("app_id")
        .agg(F.count("*").alias("interaction_count"))
    )

    # -----------------------------------------------
    # 4. Popularity by game: Spark SQL
    # -----------------------------------------------

    sql_popularity = spark.sql("""
        SELECT
            app_id,
            COUNT(*) AS interaction_count
        FROM steam_interactions
        GROUP BY app_id
    """)

    dataframe_popularity.createOrReplaceTempView("dataframe_popularity")
    sql_popularity.createOrReplaceTempView("sql_popularity")

    # Check both directions using EXCEPT ALL.
    dataframe_only = spark.sql("""
        SELECT app_id, interaction_count FROM dataframe_popularity
        EXCEPT ALL
        SELECT app_id, interaction_count FROM sql_popularity
    """)

    sql_only = spark.sql("""
        SELECT app_id, interaction_count FROM sql_popularity
        EXCEPT ALL
        SELECT app_id, interaction_count FROM dataframe_popularity
    """)

    dataframe_only_count = dataframe_only.count()
    sql_only_count = sql_only.count()

    # -----------------------------------------------
    # 5. Compare top 20 rankings
    # -----------------------------------------------

    dataframe_top20 = (
        dataframe_popularity
        .orderBy(F.desc("interaction_count"), F.asc("app_id"))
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
        (row["app_id"], row["interaction_count"])
        for row in dataframe_top20
    ] == [
        (row["app_id"], row["interaction_count"])
        for row in sql_top20
    ]

    # -----------------------------------------------
    # 6. Save evidence
    # -----------------------------------------------

    summary_file = OUTPUT_DIR / "summary_comparison.csv"

    with open(summary_file, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow([
            "metric",
            "dataframe_value",
            "sql_value",
            "equal"
        ])

        for metric, values in summary_checks.items():
            writer.writerow([
                metric,
                values[0],
                values[1],
                values[0] == values[1]
            ])

    top20_file = OUTPUT_DIR / "top20_comparison.csv"

    with open(top20_file, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow([
            "rank",
            "dataframe_app_id",
            "dataframe_count",
            "sql_app_id",
            "sql_count",
            "equal"
        ])

        for rank, (df_row, sql_row) in enumerate(
            zip(dataframe_top20, sql_top20),
            start=1
        ):
            equal = (
                df_row["app_id"] == sql_row["app_id"]
                and df_row["interaction_count"] == sql_row["interaction_count"]
            )

            writer.writerow([
                rank,
                df_row["app_id"],
                df_row["interaction_count"],
                sql_row["app_id"],
                sql_row["interaction_count"],
                equal
            ])

    checks = {
        "summary_equal": all(
            left == right for left, right in summary_checks.values()
        ),
        "dataframe_only_rows": dataframe_only_count,
        "sql_only_rows": sql_only_count,
        "popularity_equal": (
            dataframe_only_count == 0 and sql_only_count == 0
        ),
        "top20_equal": top20_equal
    }

    report_file = OUTPUT_DIR / "validation_report.txt"

    with open(report_file, "w", encoding="utf-8") as file:
        file.write("SPARK DATAFRAME VS SQL VALIDATION\n")
        file.write("================================\n\n")

        for key, value in checks.items():
            file.write(f"{key}: {value}\n")

        file.write("\nSummary comparison:\n")

        for metric, values in summary_checks.items():
            file.write(
                f"{metric}: DataFrame={values[0]}, "
                f"SQL={values[1]}, Equal={values[0] == values[1]}\n"
            )

    # -----------------------------------------------
    # 7. Print results
    # -----------------------------------------------

    print("\n========== VALIDATION RESULTS ==========")

    for metric, values in summary_checks.items():
        print(
            f"{metric}: DataFrame={values[0]}, "
            f"SQL={values[1]}, Equal={values[0] == values[1]}"
        )

    print("DataFrame-only popularity rows:", dataframe_only_count)
    print("SQL-only popularity rows:", sql_only_count)
    print("Popularity results equal:", checks["popularity_equal"])
    print("Top 20 rankings equal:", top20_equal)

    success = (
        checks["summary_equal"]
        and checks["popularity_equal"]
        and checks["top20_equal"]
    )

    print("\nValidation report:", report_file)
    print("Summary CSV:", summary_file)
    print("Top 20 CSV:", top20_file)

    if success:
        print("\nDATAFRAME AND SQL VALIDATION PASSED.")
    else:
        print("\nDATAFRAME AND SQL VALIDATION FAILED.")
        sys.exitCode = 1
        raise RuntimeError("DataFrame and SQL results do not match.")

finally:
    spark.stop()
