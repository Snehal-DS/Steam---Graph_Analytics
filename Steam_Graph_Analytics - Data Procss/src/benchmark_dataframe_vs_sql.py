
from pathlib import Path
import csv
import statistics
import time

from pyspark.sql import SparkSession, functions as F


BASE = Path(__file__).resolve().parents[1]

INPUT_PATH = BASE / "data" / "processed" / "scgrec_l1_train_parquet"
OUTPUT_DIR = BASE / "data" / "processed" / "spark_benchmark_v1"

if OUTPUT_DIR.exists():
    raise FileExistsError(
        f"Output already exists: {OUTPUT_DIR}\n"
        "Inspect it before running again."
    )

OUTPUT_DIR.mkdir(parents=True)

spark = (
    SparkSession.builder
    .appName("SteamDataFrameSQLBenchmark")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    print("Reading and caching L1 training data...")

    df = spark.read.parquet(str(INPUT_PATH)).cache()

    # Materialize cache before timing.
    total_rows = df.count()

    df.createOrReplaceTempView("steam_interactions")

    def dataframe_query():
        return (
            df.groupBy("app_id")
            .agg(F.count("*").alias("interaction_count"))
            .orderBy("app_id")
            .collect()
        )

    def sql_query():
        return spark.sql("""
            SELECT
                app_id,
                COUNT(*) AS interaction_count
            FROM steam_interactions
            GROUP BY app_id
            ORDER BY app_id
        """).collect()

    print("Training interactions:", total_rows)

    # -----------------------------------------------
    # Warm-up runs (not included in measured results)
    # -----------------------------------------------

    print("\nRunning DataFrame warm-up...")
    df_warmup = dataframe_query()

    print("Running SQL warm-up...")
    sql_warmup = sql_query()

    def normalize(rows):
        return [
            (row["app_id"], row["interaction_count"])
            for row in rows
        ]

    if normalize(df_warmup) != normalize(sql_warmup):
        raise RuntimeError("Warm-up results do not match.")

    print("Warm-up equality check: PASSED")

    # -----------------------------------------------
    # Three measured runs per method
    # -----------------------------------------------

    dataframe_times = []
    sql_times = []
    records = []

    for run_number in range(1, 4):
        print(f"\nMeasured run {run_number}/3")

        # Alternate order to reduce systematic ordering bias.
        methods = (
            [("DataFrame", dataframe_query),
             ("SQL", sql_query)]
            if run_number % 2 == 1
            else [("SQL", sql_query),
                  ("DataFrame", dataframe_query)]
        )

        for method_name, query_function in methods:
            start = time.perf_counter()
            result = query_function()
            elapsed = time.perf_counter() - start

            if normalize(result) != normalize(df_warmup):
                raise RuntimeError(
                    f"{method_name} results changed in run {run_number}."
                )

            if method_name == "DataFrame":
                dataframe_times.append(elapsed)
            else:
                sql_times.append(elapsed)

            records.append({
                "method": method_name,
                "run": run_number,
                "runtime_seconds": round(elapsed, 6),
                "result_rows": len(result),
                "result_equal": True
            })

            print(
                f"{method_name}: {elapsed:.3f} seconds "
                f"({len(result)} result rows)"
            )

    # -----------------------------------------------
    # Calculate median runtimes
    # -----------------------------------------------

    dataframe_median = statistics.median(dataframe_times)
    sql_median = statistics.median(sql_times)

    if sql_median < dataframe_median:
        faster = "SQL"
        speed_difference = dataframe_median / sql_median
    elif dataframe_median < sql_median:
        faster = "DataFrame"
        speed_difference = sql_median / dataframe_median
    else:
        faster = "Equal"
        speed_difference = 1.0

    # -----------------------------------------------
    # Save detailed benchmark CSV
    # -----------------------------------------------

    csv_path = OUTPUT_DIR / "benchmark_run_results.csv"

    with open(csv_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "method",
                "run",
                "runtime_seconds",
                "result_rows",
                "result_equal"
            ]
        )
        writer.writeheader()
        writer.writerows(records)

    # -----------------------------------------------
    # Save summary report
    # -----------------------------------------------

    report_path = OUTPUT_DIR / "benchmark_summary.txt"

    with open(report_path, "w", encoding="utf-8") as file:
        file.write("SPARK DATAFRAME VS SQL PERFORMANCE BENCHMARK\n")
        file.write("============================================\n\n")
        file.write(f"Input interactions: {total_rows}\n")
        file.write("Operation: group interactions by app_id and count\n")
        file.write("Warm-up runs: 1 per method\n")
        file.write("Measured runs: 3 per method\n")
        file.write("Input cached before timing: Yes\n")
        file.write("Results checked for equality: Yes\n\n")

        file.write("DataFrame runtimes:\n")
        for value in dataframe_times:
            file.write(f"{value:.6f} seconds\n")

        file.write(f"DataFrame median: {dataframe_median:.6f} seconds\n\n")

        file.write("SQL runtimes:\n")
        for value in sql_times:
            file.write(f"{value:.6f} seconds\n")

        file.write(f"SQL median: {sql_median:.6f} seconds\n\n")
        file.write(f"Faster median result: {faster}\n")
        file.write(f"Median runtime ratio: {speed_difference:.3f}x\n")

    print("\n========== BENCHMARK SUMMARY ==========")
    print("DataFrame runtimes:", [round(x, 3) for x in dataframe_times])
    print("SQL runtimes:", [round(x, 3) for x in sql_times])
    print(f"DataFrame median: {dataframe_median:.3f} seconds")
    print(f"SQL median: {sql_median:.3f} seconds")
    print("Faster median result:", faster)
    print(f"Median runtime ratio: {speed_difference:.3f}x")

    print("\nCSV:", csv_path)
    print("Report:", report_path)
    print("BENCHMARK COMPLETED.")

finally:
    spark.stop()
