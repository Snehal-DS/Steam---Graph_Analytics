"""Shared helpers for the Student B Spark scripts.

Keep this module intentionally small. The project is designed for a student who
is learning PySpark, so each helper performs one clear task.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any


def load_config(config_path: str | Path) -> dict[str, Any]:
    """Read the project JSON configuration and check its basic structure."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {path}. Copy project_config.example.json "
            "to project_config.json and edit the paths first."
        )
    with path.open("r", encoding="utf-8") as file:
        config = json.load(file)
    for section in ("project", "spark", "paths", "columns"):
        if section not in config:
            raise ValueError(f"Missing required configuration section: {section}")
    return config


def project_root(config: dict[str, Any]) -> Path:
    """Return the configured project root."""
    return Path(config["project"]["project_root"]).expanduser()


def resolve_project_path(config: dict[str, Any], path_key: str) -> Path:
    """Resolve a configured path relative to the project root."""
    if path_key not in config["paths"]:
        raise KeyError(f"No path named '{path_key}' exists in the configuration.")
    value = Path(config["paths"][path_key]).expanduser()
    if value.is_absolute():
        return value
    return project_root(config) / value


def start_spark(config: dict[str, Any], include_graphframes: bool = False):
    """Create a SparkSession using the environment recorded by Student A.

    GraphFrames needs BOTH the Python package and the matching JVM package.
    The JVM package is added before SparkContext starts.
    """
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise RuntimeError(
            "PySpark is not installed in the active Python environment. "
            "Activate the project's .venv and install the recorded requirements."
        ) from exc

    spark_config = config["spark"]
    builder = (
        SparkSession.builder.appName(spark_config.get("app_name", "SteamGraphAnalytics_StudentB"))
        .master(spark_config.get("master", "local[2]"))
        .config("spark.driver.memory", spark_config.get("driver_memory", "4g"))
        .config("spark.sql.shuffle.partitions", str(spark_config.get("shuffle_partitions", 16)))
        .config("spark.sql.adaptive.enabled", str(spark_config.get("adaptive_enabled", True)).lower())
        .config("spark.sql.session.timeZone", config.get("project", {}).get("timezone", "UTC"))
    )

    if include_graphframes:
        maven_package = spark_config.get("graphframes_maven_package", "").strip()
        if not maven_package:
            raise ValueError("Set spark.graphframes_maven_package in the config before using GraphFrames.")
        builder = builder.config("spark.jars.packages", maven_package)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def ensure_output_is_new(path: Path) -> None:
    """Protect existing project results; this package has no overwrite mode."""
    if path.exists():
        raise FileExistsError(
            f"Output already exists: {path}\n"
            "The script will not overwrite project evidence. Choose a new output path or --output-name."
        )


def save_json_report(report: dict[str, Any], path: Path) -> None:
    """Write a readable JSON report, creating its parent directory first."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as file:
        json.dump(report, file, ensure_ascii=False, indent=2, default=str)


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%H:%M:%S",
    )


def dataframe_schema_report(dataframe) -> list[dict[str, str]]:
    """Return column names and Spark data types without collecting rows."""
    return [
        {"column": field.name, "data_type": field.dataType.simpleString(), "nullable": str(field.nullable)}
        for field in dataframe.schema.fields
    ]


def dataframe_sample(dataframe, rows: int = 5) -> list[dict[str, Any]]:
    """Collect only a small sample, never an entire large DataFrame."""
    return [row.asDict(recursive=True) for row in dataframe.limit(rows).collect()]
