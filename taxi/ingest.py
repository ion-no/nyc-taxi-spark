import glob
import os
import re

from pyspark.sql import DataFrame, SparkSession

REQUIRED_TRIP_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
]

ZONE_SCHEMA = "LocationID INT, Borough STRING, Zone STRING, service_zone STRING"

_MONTH_PATTERN = re.compile(r"yellow_tripdata_(\d{4}-\d{2})\.parquet$")


def trip_files(data_dir: str, months: list[str] | None = None) -> list[str]:
    """Monthly trip files in data_dir, optionally limited to months like "2024-01"."""
    files = sorted(glob.glob(os.path.join(data_dir, "yellow_tripdata_*.parquet")))
    if months:
        wanted = set(months)
        files = [f for f in files if _MONTH_PATTERN.search(f).group(1) in wanted]
    if not files:
        raise FileNotFoundError(f"No yellow_tripdata_*.parquet files found in {data_dir} for months={months}")
    return files


def read_trips(spark: SparkSession, files: list[str]) -> DataFrame:
    # Passing explicit file paths instead of the directory: Spark lists directories through
    # Hadoop's native IO, which fails on Windows without winutils.exe.
    trips = spark.read.parquet(*files)
    missing = [c for c in REQUIRED_TRIP_COLUMNS if c not in trips.columns]
    if missing:
        raise ValueError(f"Trip files are missing required columns: {missing}")
    return trips


def read_zones(spark: SparkSession, data_dir: str) -> DataFrame:
    return spark.read.csv(os.path.join(data_dir, "taxi_zone_lookup.csv"), header=True, schema=ZONE_SCHEMA)
