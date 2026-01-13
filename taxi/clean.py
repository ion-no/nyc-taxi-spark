from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StructField, StructType

MAX_DURATION_MIN = 6 * 60
MAX_DISTANCE_MI = 100
MAX_SPEED_MPH = 100
MAX_FARE_USD = 500
UNKNOWN_ZONE_IDS = (264, 265)
CARD_PAYMENT_TYPE = 1


def with_trip_metrics(trips: DataFrame) -> DataFrame:
    duration_s = F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")
    # Only card tips are recorded; cash tips show up as 0 and would drag the average down.
    is_card = (F.col("payment_type") == CARD_PAYMENT_TYPE) & (F.col("fare_amount") > 0)
    return trips.withColumns(
        {
            "duration_min": duration_s / 60,
            # try_divide: Spark 4 runs in ANSI mode, where dividing by a zero duration raises instead of returning null.
            "speed_mph": F.try_divide(F.col("trip_distance"), duration_s / 3600),
            "tip_pct": F.when(is_card, F.col("tip_amount") / F.col("fare_amount") * 100),
        }
    )


_METRICS_TYPE = StructType(
    [
        StructField("duration_min", DoubleType()),
        StructField("speed_mph", DoubleType()),
        StructField("tip_pct", DoubleType()),
    ]
)


@F.udf(_METRICS_TYPE)
def _trip_metrics_udf(pickup, dropoff, distance, payment_type, tip, fare):
    duration_min = None if pickup is None or dropoff is None else (dropoff - pickup).total_seconds() / 60
    speed_mph = None
    if distance is not None and duration_min:
        speed_mph = distance / (duration_min / 60)
    tip_pct = None
    if payment_type == CARD_PAYMENT_TYPE and fare is not None and fare > 0 and tip is not None:
        tip_pct = tip / fare * 100
    return duration_min, speed_mph, tip_pct


def with_trip_metrics_udf(trips: DataFrame) -> DataFrame:
    """Same columns as with_trip_metrics, computed row by row in Python (benchmark baseline only)."""
    metrics = _trip_metrics_udf(
        "tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance", "payment_type", "tip_amount", "fare_amount"
    )
    return (
        trips.withColumn("_metrics", metrics)
        .withColumns({name: F.col(f"_metrics.{name}") for name in _METRICS_TYPE.fieldNames()})
        .drop("_metrics")
    )


def reject_rules(year: int) -> list[tuple[str, Column]]:
    """Ordered rules; a trip is tagged with the first rule it fails."""
    return [
        (
            "missing_required_field",
            F.col("tpep_pickup_datetime").isNull()
            | F.col("tpep_dropoff_datetime").isNull()
            | F.col("trip_distance").isNull()
            | F.col("fare_amount").isNull()
            | F.col("PULocationID").isNull()
            | F.col("DOLocationID").isNull(),
        ),
        ("pickup_outside_year", F.year("tpep_pickup_datetime") != year),
        ("non_positive_duration", F.col("duration_min") <= 0),
        ("duration_over_6h", F.col("duration_min") > MAX_DURATION_MIN),
        ("non_positive_distance", F.col("trip_distance") <= 0),
        ("distance_over_100mi", F.col("trip_distance") > MAX_DISTANCE_MI),
        ("speed_over_100mph", F.col("speed_mph") > MAX_SPEED_MPH),
        ("non_positive_fare", F.col("fare_amount") <= 0),
        ("fare_over_500", F.col("fare_amount") > MAX_FARE_USD),
        (
            "unknown_zone",
            F.col("PULocationID").isin(*UNKNOWN_ZONE_IDS) | F.col("DOLocationID").isin(*UNKNOWN_ZONE_IDS),
        ),
    ]


def with_reject_reason(trips: DataFrame, year: int) -> DataFrame:
    reason = F.lit(None).cast("string")
    for name, failed in reversed(reject_rules(year)):
        reason = F.when(failed, F.lit(name)).otherwise(reason)
    return trips.withColumn("reject_reason", reason)


def quality_report(flagged: DataFrame) -> DataFrame:
    total = F.sum("trips").over(Window.partitionBy())
    return (
        flagged.groupBy(F.coalesce("reject_reason", F.lit("kept")).alias("outcome"))
        .agg(F.count("*").alias("trips"))
        .withColumn("pct_of_trips", F.round(F.col("trips") * 100 / total, 3))
        .orderBy(F.desc("trips"), "outcome")
    )
