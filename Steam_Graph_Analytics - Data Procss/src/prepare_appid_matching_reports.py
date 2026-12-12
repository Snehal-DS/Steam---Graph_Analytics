
from pathlib import Path
import csv

from pyspark.sql import SparkSession, functions as F

BASE = Path(__file__).resolve().parents[1]

L1_PATH = BASE / "data" / "processed" / "scgrec_l1_train_parquet"
L2_PATH = BASE / "data" / "processed" / "scgrec_l2_game_metadata_parquet"
L3_PATH = BASE / "data" / "processed" / "steam_reviews_l3_monthly_metrics_parquet"

OUTPUT_PATH = BASE / "data" / "processed" / "appid_matching_reports_v2"

for path in [L1_PATH, L2_PATH, L3_PATH]:
    if not path.exists():
        raise FileNotFoundError(f"Input not found: {path}")

if OUTPUT_PATH.exists():
    raise FileExistsError(f"Output already exists: {OUTPUT_PATH}")

OUTPUT_PATH.mkdir(parents=True)

spark = (
    SparkSession.builder
    .appName("SteamAppIDMatchingReportsV2")
    .master("local[2]")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def load_app_ids(path, dataset_name):
    print(f"\nReading {dataset_name} AppIDs...")
    df = spark.read.parquet(str(path))

    if "app_id" not in df.columns:
        raise ValueError(f"{dataset_name} has no app_id column.")

    null_count = df.filter(F.col("app_id").isNull()).count()

    ids = {
        int(row["app_id"])
        for row in (
            df.select("app_id")
            .filter(F.col("app_id").isNotNull())
            .distinct()
            .collect()
        )
    }

    print(f"{dataset_name} unique AppIDs: {len(ids):,}")
    print(f"{dataset_name} null AppID rows: {null_count:,}")

    return ids, null_count


def write_id_csv(filename, ids):
    filepath = OUTPUT_PATH / filename

    with open(filepath, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["app_id"])
        writer.writerows([[app_id] for app_id in sorted(ids)])

    print(f"Saved {filename}: {len(ids):,} IDs")


try:
    l1_ids, l1_nulls = load_app_ids(L1_PATH, "L1 interactions")
    l2_ids, l2_nulls = load_app_ids(L2_PATH, "L2 metadata")
    l3_ids, l3_nulls = load_app_ids(L3_PATH, "L3 reviews")

    # Dataset counts
    with open(OUTPUT_PATH / "dataset_counts.csv", "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["dataset", "unique_app_ids", "null_app_id_rows"])
        writer.writerows([
            ["L1_interactions", len(l1_ids), l1_nulls],
            ["L2_metadata", len(l2_ids), l2_nulls],
            ["L3_reviews", len(l3_ids), l3_nulls],
        ])

    # Pairwise reports with unique filenames
    pairs = [
        ("L1", l1_ids, "L2", l2_ids),
        ("L1", l1_ids, "L3", l3_ids),
        ("L2", l2_ids, "L3", l3_ids),
    ]

    pairwise_rows = [[
        "dataset_a", "dataset_b", "dataset_a_unique",
        "dataset_b_unique", "intersection_count",
        "a_only_count", "b_only_count", "union_count"
    ]]

    for name_a, ids_a, name_b, ids_b in pairs:
        common = ids_a & ids_b
        a_only = ids_a - ids_b
        b_only = ids_b - ids_a

        print(f"\n========== {name_a} vs {name_b} ==========")
        print("Shared:", len(common))
        print(f"{name_a} only:", len(a_only))
        print(f"{name_b} only:", len(b_only))

        pairwise_rows.append([
            name_a, name_b, len(ids_a), len(ids_b),
            len(common), len(a_only), len(b_only),
            len(ids_a | ids_b)
        ])

        write_id_csv(f"{name_a}_{name_b}_shared_ids.csv", common)
        write_id_csv(f"{name_a}_only_vs_{name_b}.csv", a_only)
        write_id_csv(f"{name_b}_only_vs_{name_a}.csv", b_only)

    with open(OUTPUT_PATH / "pairwise_summary.csv", "w", newline="", encoding="utf-8") as file:
        csv.writer(file).writerows(pairwise_rows)

    # Three-way exclusive sets and intersections
    all_three = l1_ids & l2_ids & l3_ids

    l1_only = l1_ids - (l2_ids | l3_ids)
    l2_only = l2_ids - (l1_ids | l3_ids)
    l3_only = l3_ids - (l1_ids | l2_ids)

    at_least_two = (
        (l1_ids & l2_ids) |
        (l1_ids & l3_ids) |
        (l2_ids & l3_ids)
    )

    three_way_rows = [
        ["measure", "app_id_count"],
        ["present_in_all_three", len(all_three)],
        ["present_only_in_l1", len(l1_only)],
        ["present_only_in_l2", len(l2_only)],
        ["present_only_in_l3", len(l3_only)],
        ["present_in_at_least_two", len(at_least_two)],
    ]

    with open(OUTPUT_PATH / "three_way_summary.csv", "w", newline="", encoding="utf-8") as file:
        csv.writer(file).writerows(three_way_rows)

    write_id_csv("all_three_shared_ids.csv", all_three)
    write_id_csv("L1_only_all_three.csv", l1_only)
    write_id_csv("L2_only_all_three.csv", l2_only)
    write_id_csv("L3_only_all_three.csv", l3_only)

    # Final summary
    print("\n========== THREE-WAY MATCHING ==========")
    print("Present in all three:", len(all_three))
    print("Only in L1:", len(l1_only))
    print("Only in L2:", len(l2_only))
    print("Only in L3:", len(l3_only))
    print("Present in at least two:", len(at_least_two))

    print("\nAPPID MATCHING REPORTS V2 COMPLETED.")
    print("Output:", OUTPUT_PATH)

finally:
    spark.stop()
