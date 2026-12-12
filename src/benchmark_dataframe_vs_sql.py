"""Benchmark Spark DataFrame API vs equivalent Spark SQL across 3 measured runs.

Follows Student A's benchmark methodology:
- Cache L1 training Parquet (95,208,806 rows) before timing.
- Run 1 warm-up pass per method (excluded from timed results).
- Run 3 alternating measured passes (DataFrame then SQL on odd runs, reversed on even).
- Verify exact row-level result equality on every run and report median runtime.
- Record local hardware, memory, partitions, and Spark master (local[2] only).
"""

from __future__ import annotations

import csv
import ctypes
import json
import os
import platform
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


BASE = Path(__file__).resolve().parents[1]
INPUT_PATH = BASE / "data" / "processed" / "scgrec_l1_train_parquet"
OUTPUT_DIR = BASE / "data" / "processed" / "spark_benchmark_v1"
REPORT_JSON = BASE / "reports" / "experiments" / "spark_benchmark_v1.json"


def get_system_specs() -> dict[str, object]:
    """Read local CPU, OS, and physical RAM without modifying system state."""
    class MemoryStatusEx(ctypes.Structure):
        _fields_ = [
            ("dwLength", ctypes.c_ulong),
            ("dwMemoryLoad", ctypes.c_ulong),
            ("ullTotalPhys", ctypes.c_ulonglong),
            ("ullAvailPhys", ctypes.c_ulonglong),
            ("ullTotalPageFile", ctypes.c_ulonglong),
            ("ullAvailPageFile", ctypes.c_ulonglong),
            ("ullTotalVirtual", ctypes.c_ulonglong),
            ("ullAvailVirtual", ctypes.c_ulonglong),
            ("sullAvailExtendedVirtual", ctypes.c_ulonglong),
        ]

    mem = MemoryStatusEx()
    mem.dwLength = ctypes.sizeof(MemoryStatusEx)
    ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(mem))
    return {
        "os": platform.platform(),
        "processor": platform.processor(),
        "logical_cpus": os.cpu_count(),
        "total_ram_gb": round(mem.ullTotalPhys / (1024**3), 2),
    }


def main() -> None:
    if not INPUT_PATH.exists():
        raise FileNotFoundError(f"L1 training Parquet not found: {INPUT_PATH}")
    if OUTPUT_DIR.exists():
        raise FileExistsError(f"Output already exists: {OUTPUT_DIR}. Refusing to overwrite.")

    OUTPUT_DIR.mkdir(parents=True)
    REPORT_JSON.parent.mkdir(parents=True, exist_ok=True)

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
        specs = get_system_specs()
        df = spark.read.parquet(str(INPUT_PATH)).cache()
        # Materialize the Spark memory/disk cache before starting timers.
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
                SELECT app_id, COUNT(*) AS interaction_count
                FROM steam_interactions
                GROUP BY app_id
                ORDER BY app_id
            """).collect()

        def normalize(rows):
            return [(int(r["app_id"]), int(r["interaction_count"])) for r in rows]

        df_warmup = dataframe_query()
        sql_warmup = sql_query()
        if normalize(df_warmup) != normalize(sql_warmup):
            raise RuntimeError("Warm-up DataFrame and SQL results do not match.")

        dataframe_times: list[float] = []
        sql_times: list[float] = []
        records: list[dict[str, object]] = []

        for run_number in range(1, 4):
            methods = (
                [("DataFrame", dataframe_query), ("SQL", sql_query)]
                if run_number % 2 == 1
                else [("SQL", sql_query), ("DataFrame", dataframe_query)]
            )
            for method_name, fn in methods:
                t0 = time.perf_counter()
                result = fn()
                elapsed = time.perf_counter() - t0
                if normalize(result) != normalize(df_warmup):
                    raise RuntimeError(f"{method_name} results changed on run {run_number}.")
                if method_name == "DataFrame":
                    dataframe_times.append(elapsed)
                else:
                    sql_times.append(elapsed)
                records.append({
                    "method": method_name,
                    "run": run_number,
                    "runtime_seconds": round(elapsed, 6),
                    "result_rows": len(result),
                    "result_equal": True,
                })
                print(f"Run {run_number}/3 | {method_name}: {elapsed:.3f}s ({len(result)} rows)")

        df_median = statistics.median(dataframe_times)
        sql_median = statistics.median(sql_times)
        faster = "SQL" if sql_median < df_median else ("DataFrame" if df_median < sql_median else "Equal")
        ratio = (df_median / sql_median) if sql_median < df_median else (sql_median / df_median if df_median < sql_median else 1.0)

        csv_path = OUTPUT_DIR / "benchmark_run_results.csv"
        with csv_path.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(
                file, fieldnames=["method", "run", "runtime_seconds", "result_rows", "result_equal"]
            )
            writer.writeheader()
            writer.writerows(records)

        summary_path = OUTPUT_DIR / "benchmark_summary.txt"
        with summary_path.open("w", encoding="utf-8") as file:
            file.write("SPARK DATAFRAME VS SQL PERFORMANCE BENCHMARK\n")
            file.write("============================================\n\n")
            file.write(f"Spark version: {spark.version}\n")
            file.write("Master: local[2]\n")
            file.write("Driver memory: 4g\n")
            file.write("Shuffle partitions: 8\n")
            file.write(f"Hardware: {specs}\n")
            file.write(f"Input interactions: {total_rows}\n")
            file.write("Warm-up runs: 1 per method\nMeasured runs: 3 per method\n\n")
            file.write("DataFrame runtimes: " + ", ".join(f"{x:.6f}s" for x in dataframe_times) + "\n")
            file.write(f"DataFrame median: {df_median:.6f} seconds\n\n")
            file.write("SQL runtimes: " + ", ".join(f"{x:.6f}s" for x in sql_times) + "\n")
            file.write(f"SQL median: {sql_median:.6f} seconds\n\n")
            file.write(f"Faster median result: {faster}\nMedian runtime ratio: {ratio:.3f}x\n")
            file.write("Note: Local execution only (2 threads); not a multi-node cluster scaling test.\n")

        with REPORT_JSON.open("w", encoding="utf-8") as file:
            json.dump(
                {
                    "spark_version": spark.version,
                    "master": "local[2]",
                    "driver_memory": "4g",
                    "shuffle_partitions": 8,
                    "system_specs": specs,
                    "input_interactions": total_rows,
                    "dataframe_times_seconds": [round(x, 6) for x in dataframe_times],
                    "sql_times_seconds": [round(x, 6) for x in sql_times],
                    "dataframe_median_seconds": round(df_median, 6),
                    "sql_median_seconds": round(sql_median, 6),
                    "faster_median": faster,
                    "median_ratio": round(ratio, 4),
                    "records": records,
                },
                file,
                indent=2,
            )

        print("========== BENCHMARK SUMMARY ==========")
        print(f"DataFrame median: {df_median:.3f}s | SQL median: {sql_median:.3f}s | Ratio: {ratio:.3f}x")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
