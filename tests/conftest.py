from datetime import datetime, timedelta

import pytest
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StructField,
    StructType,
    TimestampNTZType,
)

from taxi.ingest import ZONE_SCHEMA
from taxi.session import build_spark

TRIP_SCHEMA = StructType(
    [
        StructField("tpep_pickup_datetime", TimestampNTZType()),
        StructField("tpep_dropoff_datetime", TimestampNTZType()),
        StructField("passenger_count", LongType()),
        StructField("trip_distance", DoubleType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("payment_type", LongType()),
        StructField("fare_amount", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("total_amount", DoubleType()),
    ]
)

ZONES = [
    (1, "EWR", "Newark Airport", "EWR"),
    (61, "Brooklyn", "Crown Heights North", "Boro Zone"),
    (132, "Queens", "JFK Airport", "Airports"),
    (138, "Queens", "LaGuardia Airport", "Airports"),
    (161, "Manhattan", "Midtown Center", "Yellow Zone"),
    (236, "Manhattan", "Upper East Side North", "Yellow Zone"),
    (264, "Unknown", "N/A", "N/A"),
    (265, "N/A", "Outside of NYC", "N/A"),
]

DEFAULT_PICKUP = datetime(2024, 3, 5, 8, 0)


@pytest.fixture(scope="session")
def spark():
    session = build_spark(
        app_name="nyc-taxi-spark-tests",
        master="local[2]",
        driver_memory="1g",
        extra_conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
    )
    yield session
    session.stop()


def in_jvm(df):
    # DataFrames built from Python lists are re-read through Python worker processes on every query,
    # which is slow on Windows; checkpointing copies the rows into Spark's JVM once.
    return df.localCheckpoint()


@pytest.fixture
def zones(spark):
    return in_jvm(spark.createDataFrame(ZONES, ZONE_SCHEMA))


@pytest.fixture
def make_trips(spark):
    """Builds a raw-trips DataFrame; each argument is a dict of overrides on a valid default trip."""

    def build(*overrides: dict):
        rows = []
        for override in overrides:
            trip = {
                "tpep_pickup_datetime": DEFAULT_PICKUP,
                "duration_min": 15,
                "passenger_count": 1,
                "trip_distance": 3.0,
                "PULocationID": 161,
                "DOLocationID": 236,
                "payment_type": 1,
                "fare_amount": 15.0,
                "tip_amount": 3.0,
                "total_amount": 22.0,
            }
            trip.update(override)
            duration = trip.pop("duration_min")
            if "tpep_dropoff_datetime" not in trip:
                pickup = trip["tpep_pickup_datetime"]
                trip["tpep_dropoff_datetime"] = None if pickup is None else pickup + timedelta(minutes=duration)
            rows.append(tuple(trip[field.name] for field in TRIP_SCHEMA.fields))
        return in_jvm(spark.createDataFrame(rows, TRIP_SCHEMA))

    return build
