from pathlib import Path
from pyspark.sql import SparkSession

project = Path(__file__).resolve().parent.parent
path = project / "data/processed/steam_games_2020_2025.csv"

spark = SparkSession.builder \
    .appName("InspectSteamCatalogue") \
    .master("local[2]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

try:
    df = spark.read.option("header", True).csv(str(path))

    print("\n========== ORIGINAL CATALOGUE SCHEMA ==========")
    df.printSchema()

    print("\n========== DEVELOPER EXAMPLES ==========")
    df.select("AppID", "Name", "Developers").show(20, truncate=False)

    print("\n========== PUBLISHER EXAMPLES ==========")
    df.select("Name", "Publishers").show(10, truncate=False)

finally:
    spark.stop()
